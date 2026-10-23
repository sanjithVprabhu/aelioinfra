# Architecture

## Crates

```text
Cargo.toml / Cargo.lock / rust-toolchain.toml   # toolchain 1.94.0, edition 2024
crates/
  infra-contract/    # registry, OTLP decode, validation, JCS, hash, limits, compat
  infra-model/       # IDs, records, Arrow schemas, key/record codecs
  infra-storage/     # catalog.redb, index.redb, inbox, segments, object store, jobs, GC, backup
  infra-query/       # scoped providers, snapshots, structured query; SQL policy is Phase C
  infra-analytics/   # usage, cost, cases, rollups, graphs; variants are Phase C
  infra-search/      # text extraction, exact scan; Tantivy is Phase C
  infra-server/      # Axum OTLP + JSON API, OpenAPI, metrics, maud console
  infra-cli/         # serve, admin, inspect, index rebuild, backup/restore/migrate
  xtask/             # fixtures, loadgen, crash harness, qualification
contracts/aelioscope-0.2/   # already present; byte-preserving; do not rewrite goldens
fixtures/infra/             # server-specific expected outcomes, created during implementation
tests/e2e/
deploy/ config/
```

Dependency direction: `infra-model` at the bottom. `infra-contract` depends on model. Storage depends on model, Arrow, Parquet, redb, object_store. Query depends on storage snapshot interfaces. Analytics and search read snapshots and publish through storage jobs. Server and CLI call facades. The console uses the same facades as `/api/v1`.

Storage must not depend on HTTP handlers. Analytics must not bypass scope checks. Query must not infer tenant identity from SQL text or record fields. Tenant comes only from authentication.

Do not copy OpenWit’s workspace manifest. Do not add sibling path dependencies. Do not initialize or overwrite the special `.git` placeholder unless the user asks.

## Process tasks inside `aelioinfra serve`

Independently bounded tasks: HTTP admission, decode/validation, durable writer, segment writer/uploader, query execution, analytics, indexing, maintenance.

One writer queue serializes `catalog.redb` mutations. One fenced owner lock per data directory; fail startup if locked. redb’s own lock is a last line, not an election. Decode and query work never run inside a redb write transaction. fsync and redb commit run on dedicated blocking threads, never on a Tokio core thread.

The writer may group admitted requests for up to 5 ms or 4 MiB of typed data, and still reply per request. A valid larger record runs alone within the writer budget; grouping is not a record-size cap. It rechecks quotas, key revocation and identities inside the transaction. A lost ACK after commit is resolved by identity on retry. Reservations release on completion or cancellation. Cancellation cannot undo a committed observation.

## Data flow

```text
SDK  --protobuf-->  authenticate / validate / reserve bytes
                 --writer txn-->  inbox + identity-day tables + coalesced jobs
                 --only then-->   OTLP 200 (or partial_success)
inbox  --outside txn-->  Arrow/Parquet staging, verify, create-only upload
       --writer txn-->   manifest publish, inbox_published, catalog_generation++
published segments + inbox (short reads)  -->  scoped DataFusion providers
publication jobs  -->  index.redb (cases, locators, rollups)
facades  -->  /api/v1 and /console
```

## Authoritative versus derived

| Store | Holds | If lost |
|---|---|---|
| `catalog.redb` | Inbox, manifest, jobs, tombstones, keys, policy, 3-day identity window | Restore from backup + committed recovery chain, with exact inbox/segment overlap reconciliation. Never open an empty catalog over a corrupt file. |
| Object store (or local segment dir) | Immutable Parquet | Source of published facts. Missing referenced object → `integrity_error`, quarantine, restore. Never substitute empty results. |
| `index.redb` | Case→segment, summaries, content locators, minute rollups | Delete and rebuild. Queries stay correct and slower. Expose `index_watermark`. |
| In-memory snapshot registry | Pins segments and blocks inbox reclamation | Cleared on restart. Not durable. |

## Invariants (every task must preserve these)

1. No successful acceptance response before an immediate durable commit.
2. At one read snapshot, each accepted record has exactly one authoritative location: inbox or one published segment. During file construction the inbox stays authoritative.
3. One accepted span identity contributes at most once to exact counts and sums, across retries, restarts and compaction. Content rows are never counted as calls. Content coverage counts distinct content keys.
4. No query reads outside its authenticated namespace set. File names, object keys and SQL text are not authorization.
5. A segment becomes visible only after bytes are durable at the final location (verified upload, or file + directory fsync locally) and the manifest transaction commits.
6. A segment is removed only when no live catalog entry, registered snapshot, backup job or retention hold references it.
7. Derived watermarks advance only when the corresponding output is published, never when work merely starts.
8. Tombstones override source rows, indexes, caches, snapshots, restores and replay. `deleted` cannot be resurrected.
9. Losing `index.redb` loses no data and no correctness.

## Internal interfaces to keep stable

```rust
struct AuthScope { /* tenant, project, namespaces, roles, policy_epoch */ }
struct ValidatedBatch { /* bounded source records + permanent rejections */ }
struct IngestReceipt { /* new, duplicate, rejected by code, accepted_watermark */ }
struct ReadSnapshot { /* generation, accepted_seq, deletion_epoch, namespaces, pinned segments */ }

trait DurableIngest {
    async fn accept(&self, scope: &AuthScope, batch: ValidatedBatch)
        -> Result<IngestReceipt, IngestError>;
}

trait SnapshotSource {
    fn snapshot(&self, scope: &AuthScope, request: SnapshotRequest)
        -> Result<SnapshotHandle, QueryError>;
}

trait SegmentStore {
    async fn put_new(&self, key: &SegmentKey, staged: &StagedFile) -> Result<StoredObject, StoreError>;
    async fn open(&self, rec: &SegmentRec) -> Result<CachedSegment, StoreError>;
}
```

No tenantless `get_record(id)` outside storage internals. Errors distinguish permanent input faults, transient capacity, conflicts, corruption and version incompatibility.

## Why the storage shape is this way

Earlier designs kept 30 days of span identities (~518 M rows) and a row per content reference inside one authoritative redb file. That made commits, backups and restarts scale with retained history.

Current shape:

- Span dedup identity defaults to three acceptance-day tables (34.6–51.8 M span identities, plus content/provenance; measure total size). Live admission only accepts `start_ns` in `[now − 24h, now + 10min]`, so a resend is only admissible inside that window and the strict window inequality in doc 11 §4 keeps event-time-preserving retries covered. A 48 h past window requires four day tables with positive skew. Older spans are `event_time_out_of_window`. Backfill is a separate importer (T19) that dedups against segments.
- Content references stay as ordered list columns on the span. A per-reference table would be quadratic (~700 M rows/day at 40-message histories). Availability is computed at read time. Reverse lookup checks every reference column; input-hash bloom filters prune only the input branch.
- Segments are cross-namespace per `(table, UTC day)` per flush, not one file per namespace. A 5-second per-namespace seal would create millions of tiny files. Isolation is a mandatory namespace predicate plus the manifest’s namespace list, not the object path. Consequence: deleting or moving a tenant rewrites or extracts from shared files.
- Seal when the oldest unflushed row is 30 s old, or 128 MiB, or 500,000 rows. The inbox is already queryable, so frequent tiny flushes do not buy freshness.

## Read snapshot rule

Queries do not hold a redb read transaction for their whole duration (long readers pin old pages and grow the file).

`ReadSnapshot` is registered in memory (15 s interactive, 5 min export) and pins:

- published segments with `generation_added ≤ generation < generation_removed`
- inbox rows with `seq ≤ accepted_seq` that are unpublished at that generation

Inbox reads happen in bounded chunks, each in its own short read transaction. Reclamation of published inbox rows waits until no registered snapshot predates their publication generation. Inbox and segment subsets are disjoint. Capture/register snapshots under the reclamation lock. Cache keys include accepted watermark, generation, scope/ACL/policy/deletion epochs and derivation versions.

A generation number is not arbitrary historical `AS OF`. Frozen dashboard snapshots are Phase C. Phase A pagination is HMAC-signed keyset cursors over live data and reports `catalog_generation`. New arrivals can shift pages; say so in metadata. Never silently restart a cursor.

## Startup

Ready in ≤ 5 s at qualified inbox size (REL-02). Startup checks ownership, catalog version, pending jobs and manifest consistency. It does not list the bucket, hash every segment, or rebuild indexes before readiness. Checksums happen on first cache fill and on a scrub schedule. Corrupt or unknown-version `catalog.redb` fails readiness and refuses writes. Recovery works on a copy. No automatic empty catalog.

`index.redb` missing or corrupt: serve degraded, show `index_watermark`, rebuild in the background.
