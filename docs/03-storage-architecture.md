# Storage, publication and recovery

Byte layouts, table definitions and file properties are in [11 — Specifications](11-specifications.md). This document explains the model and the invariants those layouts must satisfy.

## Core concepts

A **durable inbox** holds accepted data waiting to become analytical files. A **catalog** names the files and records that are visible. An **immutable segment** is a finalized Parquet file that never changes. A **snapshot** fixes one consistent view of inbox plus files. A **derived index** or dashboard projection can be rebuilt from retained observations. None of those indexes is allowed to become the only copy of an accepted observation.

Each shard keeps two redb files with different roles:

| File | Contents | Role | Backed up |
|---|---|---|---|
| `catalog.redb` | Inbox, segment manifest, jobs, tombstones, keys/policy, bounded dedup identity window | Authoritative; atomic acceptance and publication | Yes (identity window excluded and rebuilt) |
| `index.redb` | Case→segment index, case summaries, content locators, rollups | Acceleration only; deletable and rebuildable | No |

Keeping hundreds of millions of rebuildable index rows out of the authoritative file keeps acceptance transactions, backups and restarts small. redb copy-on-write transactions replace a custom application WAL. Request `Durability::Immediate` explicitly and return success only after commit succeeds. The guarantee applies to the tested storage/fsync environment; it is not replication. [redb durability API](https://docs.rs/redb/latest/redb/enum.Durability.html)

**Segments live in object storage in production.** A segment is uploaded and verified before the manifest commit that makes it visible, so a published observation survives local disk loss. The local disk holds the inbox, the catalog, staging files and a byte-bounded read cache. A local-filesystem mode exists for development and for single-host deployments without a bucket; it uses the first-party fsync publication protocol and needs full segment backups.

```mermaid
flowchart LR
    SDK[Aelioscope Python / Node] --> RX[Rust OTLP receiver]
    RX --> V[Authenticate / validate / reserve bytes]
    V --> TX[Durable transaction in catalog.redb]
    TX --> IN[Inbox + identity window + pending jobs]
    TX --> ACK[OTLP acknowledgment]
    IN --> W[Arrow / Parquet writer]
    W --> OS[Object store: immutable segments]
    OS --> PUB[Catalog publish transaction]
    PUB --> Q[Scoped DataFusion providers]
    IN --> Q
    PUB --> D[index.redb: cases / locators / rollups]
    D --> API[/api/v1 + built-in console/]
    Q --> API
```

## Invariants

1. No successful acceptance response precedes its immediate durable transaction.
2. At a read snapshot, each accepted record has exactly one authoritative location: inbox or one published segment. During file construction the inbox remains authoritative.
3. One accepted span identity contributes at most once to exact counts and sums across admissible retries retaining the original event time, restarts and compactions; changing event time after the bounded identity window is not a supported correction protocol. Content rows are never counted; content coverage counts distinct content keys.
4. No query chooses data outside its authenticated namespace set. No file name, object key or SQL expression grants access.
5. A segment becomes visible only after verified durable bytes, a committed remote recovery operation in object-store mode, and the local manifest transaction; replay completes remote/local commit gaps ([11 §11.1](11-specifications.md)).
6. A segment can be removed only when no live catalog entry, registered read snapshot, backup job or retention hold references it.
7. Derived watermarks advance only with the corresponding output publication, never when work merely starts.
8. Tombstones override source rows, old indexes, caches, snapshots, restores and replay.
9. Losing `index.redb` loses no data and no correctness, only speed.

## Process organization and concurrency

One `aelioinfra serve` binary runs independently bounded tasks: HTTP admission, decode/validation, durable writer, segment writer/uploader, query execution, analytics, indexing, maintenance. One writer queue serializes `catalog.redb` mutations. Decode and query work must not run inside a redb write transaction. Use dedicated blocking storage workers; no fsync or redb commit on a Tokio core thread.

The writer may group admitted requests for up to 5 ms or 4 MiB typed data while retaining per-request replies. The grouping target is not a record limit: a valid 8 MiB body executes alone under the writer byte budget. It rechecks quotas, key revocation and identities within its transaction. An acknowledgment lost after commit is resolved by record identity on retry. Reservations release on completion/cancellation; cancellation cannot cancel an already committed observation.

Use one fenced process owner per data directory and fail startup if already locked. redb file locking is a last line of protection, not an HA election protocol. Never put two writers behind a load balancer with the same shard.

## Acceptance transaction

Within one `catalog.redb` transaction:

1. Validate writer-side policy epoch and remaining disk/inbox quotas.
2. Look up each span identity in every live `span_ident_d*` table (all retained day tables) and each content key in `content_ident_d*`; classify new, identical duplicate and conflicting records.
3. Assign a shard-local monotonic acceptance sequence to new observations; preserve source event time separately.
4. Insert typed observations into `inbox_spans` / `inbox_contents` / `inbox_content_observations` with distinct reserved sequences and today's identity entries. Content-window misses first consult retained metadata outside the transaction, then revalidate their generation/policy and concurrent inbox state here.
5. Insert or coalesce derived-work entries by namespace/case.
6. Update receipt counters, accepted watermark and safe diagnostics. Commit with `Durability::Immediate`.

Content references are **not** expanded into per-reference rows. Each LLM span carries its full ordered input history, so per-reference indexing grows quadratically with conversation length (about 700 M rows/day at the launch envelope with 40-message histories). References stay as ordered list columns on the span; content availability is resolved when data is read ([04](04-data-model.md)).

**Dedup identity window.** Live admission accepts event time within `[now − 24 h, now + 10 min]`. A span accepted at *A* can only be resent admissibly before *A* + 24 h 10 min, so three acceptance-day identity tables cover retries retaining their original event time under the default window; enforce [11 §4](11-specifications.md) for configuration changes and clock rollback, while staying bounded (34.6–51.8 M span rows, plus content/provenance identities, at the launch envelope). Old day tables are dropped whole. SDK retries span seconds, so the window is generous. Administrative backfills use a separate importer path that deduplicates against segments (Phase C).

Typed observations retain all accepted contract fields, canonical content bytes and provenance. Raw network requests are not retained. Content bytes stay in the inbox until segment publication, which avoids a content-file/catalog dual commit on the receiver path; T00 measures the write amplification.

## Segment publication protocol

Segments are **cross-namespace per shard**: one file per `(table, UTC day)` per flush, sorted by `(namespace_id, start_ns, trace_id, span_id)` for spans and `(namespace_id, hash)` for contents. Row-group/page statistics and the manifest's per-segment namespace list prune by tenant; the provider's mandatory namespace predicate enforces isolation. Grouping files by namespace with a 5-second seal would create millions of tiny files per day; the inbox is already queryable, so frequent flushing buys no freshness.

Seal a table when its oldest unflushed row is 30 s old, or at 128 MiB, or at 500,000 rows. Compaction (below) merges sealed files.

1. **Plan:** allow at most one active flush per table and create a flush job `{table, seq_lo, seq_hi}`; membership is every row of that table in the range not yet published. Members remain queryable in the inbox.
2. **Build:** outside the writer transaction, read members in bounded chunks (short read transactions), build typed Arrow batches, sort, and write a uniquely named staging file. Track actual allocated buffers; cap large strings/lists. Close, reopen, verify schema and row count, compute SHA-256.
3. **Make durable:** upload with create-only semantics to a UUID object key and verify length and full SHA-256 (object-store mode), or rename + fsync file and parent directory (local mode). Propagate all failures.
4. **Commit:** through the serialized metadata coordinator, re-check membership and tombstones, then commit the complete output set via [11 §11.1](11-specifications.md). The idempotent local transaction marks members `inbox_published`, advances generation and enqueues derived jobs. No redb transaction spans network I/O.
5. **Cache:** keep the staging file as a local cache entry.
6. **Reclaim:** physically delete published inbox rows only when no registered snapshot predates their publication generation.

A crash before remote commit leaves the inbox authoritative. After remote commit, replay finishes local publication. GC excludes active jobs, committed journal references, live snapshots and retained backup closures; uploaded files are not orphans solely because a local manifest entry is absent. Multiple tables publish independently; references resolve asynchronously and this is visible in API metadata.

Every segment carries self-describing Parquet key/value metadata (segment ID, table, day, schema, sequence range, namespaces, replaced segments). If `catalog.redb` is lost, replay the committed recovery journal from a complete backup; file metadata alone cannot establish publication ([11 §10](11-specifications.md)).

Row-group limits are in **rows** for `set_max_row_group_size`; byte limits are enforced by flushing the row group on measured buffered bytes. Spans use large row groups for scans. Contents use **small row groups (≤ 1,024 rows or 8 MiB) with page and offset indexes and a hash bloom filter**, so a content lookup reads at most a few MiB instead of a 64k-row group. This is a T04 benchmark gate against the case-detail latency target; if it fails, design an immutable blob-pack layout with its own publication protocol.

## Snapshot and hot/cold consistency

Each query obtains a `ReadSnapshot`: catalog generation, accepted watermark, namespace set, deletion epoch and the list of published segments. Snapshots are registered in memory with a maximum lifetime (15 s interactive, 5 min export). Queries do **not** hold a redb read transaction for their duration; under constant inbox churn a long reader would pin old pages and grow the file. Instead:

- segments visible at the snapshot generation are pinned via the registry, so GC and compaction cannot delete them;
- inbox rows are read in bounded chunks, each in its own short read transaction, selecting rows with `seq ≤ accepted_seq` that were unpublished at the snapshot generation;
- reclamation of published inbox rows waits until no registered snapshot predates their publication generation.

Inbox and segment subsets are therefore disjoint for every snapshot. Custom DataFusion providers expose only authorized rows/files from it. Scan inbox rows incrementally into bounded Arrow batches; never copy the inbox or a tenant dataset into a MemTable. Register snapshots atomically with capture under the reclamation lock. Cache keys include the accepted watermark as well as generation, scope/ACL/policy/deletion epochs and derivation versions; inbox changes need not change generation.

Do not claim arbitrary historical `AS OF` support from a generation number. Frozen dashboard snapshots (materialized bounded projected rows with explicit expiry) are a Phase C feature; Phase A pagination uses keyset cursors over live data and reports `catalog_generation`.

## Recovery and failures

| Failure point | Required restart behavior |
|---|---|
| Before/within failed acceptance transaction | No acknowledgment; partial transaction not visible |
| After commit, before HTTP response | Data present once; retry returns duplicate acceptance |
| During Arrow/Parquet write or upload | Inbox intact; discard staging; orphan object GC'd after grace |
| After upload, before catalog commit | Inbox intact; reconcile by flush job; no double visibility |
| After publication, before index build | Facts visible; index job retries; lag shown in `index_watermark` |
| During analytics publication | Old complete projection or new complete projection; retry job |
| Missing/corrupt manifest-referenced object | Fail affected query with `integrity_error`; quarantine segment; restore from bucket version/backup, never substitute empty results |
| `catalog.redb` corruption / unsupported schema | Fail readiness and refuse writes; recovery works on a copy; no automatic empty catalog |
| `index.redb` missing or corrupt | Serve with degraded speed and explicit `index_watermark`; rebuild in background |
| Local disk loss | Restore catalog backup, replay only committed recovery operations, reconcile inbox/segment overlap, rebuild identity window and index ([06](06-production-operations.md)) |
| Disk pressure | Stop admitting new writes at reserve threshold; keep accepted rows; read if safe |

**Startup must be fast** (REL-02: ready ≤ 5 s after a kill at qualified inbox size). The SDKs give up within about a second when connections are refused. Startup verifies ownership, catalog version, pending jobs and manifest consistency; it does not list the bucket, hash segments or rebuild indexes before readiness. Measure redb recovery after unclean shutdown with and without `set_quick_repair(true)`. Verify full checksums on first cache fill and by scheduled scrubbing.

## Compaction and maintenance

| Level | Trigger | Target |
|---|---|---|
| L1 | ≥ 32 sealed files for a `(table, day)` or oldest ≥ 15 min | ≤ 512 MiB |
| L2 | Day closed (day end + admission window) | 256 MiB–1 GiB, final sort |

Read bounded batches, write new immutable segments listing the replaced IDs in their metadata, and publish a compare-and-swap transaction replacing the exact old set. If membership/retention changed, retry. Registered snapshots keep old files alive; GC only after snapshots and backup references are released. Compaction also merges duplicate content/provenance rows by stable key (keeping earliest acceptance and expiry, preserving bodyless expiry markers, raising a conflict if full digests differ) and verifies span record-ID uniqueness, counting any violation as an integrity alert.

Use bounded per-case re-aggregation on late observations, replacing the old case projection transactionally. Rollups recompute affected time buckets; an append-only increment job without idempotency is forbidden.

No custom ingestion WAL, Kafka or replicated ingestion in launch. The small remote catalog recovery journal is required for safe disk-loss restore; it does not replicate each accepted inbox row.
