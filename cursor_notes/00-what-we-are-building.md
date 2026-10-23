# What we are building

One Rust observability datastore for Aelioscope schema 0.2. It receives model-call evidence, keeps accepted observations durable, indexes identity and content, queries them, and explains them. Server-derived conclusions (cost, graphs, variants, activity state) stay versioned and separate from source evidence.

The service is not implemented. This repo currently holds design, pinned producer fixtures, and a review of four sibling repos. It must build without path dependencies on those siblings.

## The workload

Aelioscope records a model HTTP request as an LLM span. It hashes already-redacted messages and emits each new body as a separate log (`event_name = aelio.content`). Later spans can cite that body without resending it. Tool spans are reconstructed from model traffic; they do not instrument real tool processes.

The server joins records that arrive independently, tolerates repeats and missing bodies, and never pretends an inference was an observation.

This is append-heavy analytical storage plus exact identity lookup, content-addressed bodies, and incremental graphs. It is not a vector database, a parent/child trace viewer, or an application transaction database.

Producer facts that shape the server:

- Python (httpx/requests) and Node (fetch) export binary OTLP protobuf. Logs are sent before traces in a batch. A failed content export does not block the following trace request.
- The server sees final observations, not provider streaming chunks.
- SDK success is not end-to-end completeness. Queues are volatile. Content can arrive late, never, or be reused from a 200,000-entry client hash cache.
- Default SDK shape: 4 MiB capture cap, 200 ms schedule delay, 5 s export timeout, 3 attempts, 120 s retry association, 300 s pending-tool TTL, up to 256 envelopes per export (not 256 records, and not byte-split).
- On refused connections all three attempts finish in well under a second. A restart that drops the listen socket loses batches. REL-02 exists because of this.
- A rejected record is dropped by the SDK, not retried. Unknown additive `aelio.*` fields must be preserved, not rejected (CON-07). Forbidden prefixes and unsupported schema versions stay strict.
- `aelio.case.id` equals the trace id (lowercase hex). Parent span id is empty. All spans are roots.
- Forbidden prefixes: `aelio.cost`, `aelio.outcome`, `aelio.variant`, `aelio.intent`, `aelio.terminal`.

## Recommended stack

| Piece | Choice |
|---|---|
| HTTP | Tokio, Axum, Prost, Rustls |
| Authoritative state | `catalog.redb`, `Durability::Immediate` |
| Rebuildable indexes | `index.redb` (deletable; never the only copy) |
| Analytical files | Arrow + Parquet (Snappy), cross-namespace per shard |
| Segment durability | S3-compatible object storage via `object_store`; local fsync mode for dev |
| Queries | DataFusion with custom scoped table providers |
| Product API | `/api/v1` JSON and optional Arrow IPC; OpenAPI via `utoipa` |
| Built-in console | `maud` SSR, one CSS file, inline SVG; no JavaScript required |
| Lexical search at launch | Bounded exact scan; Tantivy is Phase C |
| Semantic/graph search | Astrolobe `.vss` only as an optional post-launch sidecar |

All first-party runtime, tools, migrations, load generators and the acceptance harness are Rust. No Python service, DuckDB, PostgreSQL, RocksDB, Kafka, or JavaScript application.

## What ships when

**Phase A — Pilot (T00–T07, Gate P).** Own Aelioscope traffic stored durably, queryable on `/api/v1`, visible in the built-in console. A separate product frontend integrates only through that API.

**Phase B — First customer (T08–T12, Gate L).** Evidence graphs, content search, retention/deletion, backup/restore, qualification, release.

**Phase C — After launch (T13–T19).** Variants, analyst SQL and Flight/Postgres wire, frozen snapshots, Tantivy, multi-shard routing, backfill importer, VSS experiment. Each needs its own ADR. None of these block facts.

Planning ranges in doc 08 are 14–18 sequential engineer-weeks for Phase A. They are not commitments. T00 spikes can force a rewrite of docs 03 and 11 before T02.

## First release must include

Authenticated OTLP/HTTP traces and content logs; durable acknowledgments; record-level dedup; typed historical queries; case and content lookup; lexical search; usage and versioned cost coverage; case timelines and evidence graphs; operational dashboards; bounded resources; restart/recovery; export; retention/deletion; verified backup and restore; a documented single-node failure model.

Dashboard “complete” means every supported view works with filters, drilldowns, pagination, permissions, errors and freshness. It does not mean inventing task outcomes the SDK never sends.

## Explicitly excluded from the first release

Generic OTLP metrics and arbitrary logs; framework adapters; autonomous tool enforcement; workflow execution; claimed business-success evaluation; automatic semantic intent classification; distributed SQL; replicated consensus; active-active writers; mandatory embeddings.

## Capacity assumptions (qualification targets, not measured)

Linux x86-64, 8 vCPU, 32 GiB RAM, 1 TB SSD. 100 tenants, 1,000 namespaces, skewed traffic. 100 LLM calls/s plus 100 tool observations/s. Burst 5× for 60 s with visible backpressure. Typical row ~2 KiB metadata and ~4 KiB unique content. Facts 30 days, content 7 days from first acceptance. 10 concurrent interactive users.

Process crash with intact disk: no acknowledged observation lost. Disk loss: published segments in the bucket survive; unpublished inbox since the last seal/catalog backup can be lost. Catalog backup every 5 min. Steady-state disk-loss RPO ≈ seal interval (30 s) plus publication latency, ≤ 5 min only while a verified recovery point remains ≤ 5 min old. RTO ≤ 15 min. Kill-to-ready ≤ 5 s with socket activation.

Uncompressed span metadata and unique content are each about 35.4 GB/day before compression at that envelope. Span size grows with conversation length because every LLM span carries its full input-hash list. Segments live in the bucket. Local disk holds inbox, catalog (complete identity/inbox footprint measured in T00), `index.redb`, staging and a byte-bounded cache.

If a customer needs availability across node/disk failure or RPO=0 for that class, the single-node launch is the wrong promise. Do not invent consensus under launch pressure.

## Selective reuse (do not fork)

**OpenWit:** useful Arrow writer, batching, job-state and object-store ideas. Do not copy its HTTP handler (JSON, continues after forward failure), first-span-only parser, unfinished pruning, age-based WAL cleanup, SQL-as-auth, or its WAL. Preserve license notices in `docs/provenance.json`.

**Aeliofable:** port analytics semantics and tests (unknown values, versioned pricing, stable graphs, atomic publication, snapshots). Do not copy its normalizer. Its fields (`aelio.run_id`, `gen_ai.*`) are not schema 0.2. Do not import revised-event overwrite. Do not port Python/JS UI.

**Astrolobe:** real format and tests, but recovery fails open (`Database::open` can hide a damaged catalog). Not authoritative storage. Phase C sidecar only. See `docs/09-vss-decision.md`.

## Deployment shape

One fenced writer process per shard. systemd socket activation (`listenfd`) so the socket outlives the process. TLS. Encrypted versioned bucket. Dedicated unprivileged user. No NFS, no two writers on one shard, no load-balanced writers.

Local mode is for development and single-host installs without a bucket. It uses a first-party fsync publication protocol. `object_store::local::LocalFileSystem` does not meet that protocol. Local mode needs full segment backups and is not the production recommendation.
