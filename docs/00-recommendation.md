# Recommendation and launch boundary

Build an observability database specialized for AI application evidence: receive Aelioscope exports, durably retain accepted observations, index their identities and content, query them, and explain them in dashboards. The database should preserve what the SDK actually observed and keep server-derived conclusions separately versioned.

## Implementation readiness (2026-10-21)

**Ready to begin implementation at T00.** The final review corrected recovery commits, retry/expiry rules, snapshot/index consistency, API identity and pilot prerequisites. Read [the review and handoff](12-implementation-readiness.md) with [08](08-implementation-plan.md) and [11](11-specifications.md). This is approval of the implementation plan; no runtime, performance or launch gate has passed yet. T00 must produce the dependency lock/build and risk measurements before the storage design is frozen.

## The workload in plain language

Aelioscope records a model HTTP request as an LLM span. It hashes redacted messages and emits each new content body separately as a log record. Later spans can reference that body without sending it again. Tool spans describe requests and observed results reconstructed from model traffic; they do not instrument actual tool execution. The server must join these independently delivered records, tolerate repeats and missing records, and retain the distinction between observation and inference.

This is a combination of append-heavy analytical storage, exact identity lookup, content-addressed storage, and incremental graph construction. It is not primarily a vector database, a conventional parent/child trace viewer, or an application transaction database.

## Recommended components

| Component | Choice | Reason |
|---|---|---|
| Receiver/API | Rust, Tokio, Axum, Prost, Rustls | Bounded async networking and native OTLP protobuf |
| Durable inbox and catalog | redb (`catalog.redb`), immediate durable transactions | Commit observations, bounded dedup window and work scheduling atomically; no new homegrown WAL required |
| Rebuildable indexes | redb (`index.redb`) | Case→segment index, content locators, case summaries, rollups; deletable and rebuildable, never authoritative |
| In-memory query batches | Apache Arrow Rust | Typed columnar batches shared with the analytical engine |
| Historical facts/content | Apache Parquet Rust, cross-namespace segments per shard | Established columnar storage with projection, statistics and bloom filters; independently inspectable, self-describing files |
| Segment durability | Object storage (S3-compatible) via `object_store` | Published segments survive local disk loss; local disk is inbox + catalog + cache. Local-filesystem mode for development |
| SQL and aggregation | Apache DataFusion | Rust query execution, custom table providers, established relational operators |
| Exact indexes | redb keys and manifest statistics | Case/span/hash lookups and tenant/time/file pruning from day one |
| Lexical search | Bounded exact scan first; Tantivy acceleration in the search milestone | Ship a correct search baseline, then benchmark an explicitly rebuildable index |
| Query API | Versioned `/api/v1` JSON (+ Arrow IPC), OpenAPI via `utoipa` | Primary product surface; the separate product frontend consumes only this API |
| Built-in console | Rust SSR (`maud`), vanilla HTML/CSS, inline SVG; no JavaScript required | Minimal operator/developer view, query and dashboards shipped with the service; visual polish belongs to the separate frontend |
| Optional semantic/graph search | Astrolobe VSS experiment after launch gates | Potentially useful combined vector/text/graph access without committing source-of-truth data to a young format |

Arrow/Parquet/DataFusion are libraries inside the service. redb is a Rust embedded store, not a separate database server. It provides transactions and concurrent readers around a single writer; the service still needs admission control, file lifecycle management and recovery tests. [redb documentation](https://docs.rs/redb/latest/redb/)

All first-party runtime code, tools, migrations, benchmark generators and acceptance harnesses should be Rust. Python/Node remain external SDK clients and optional reference-test environments. No Python service, DuckDB runtime, PostgreSQL, RocksDB, Kafka or JavaScript application is required. HTML, CSS, SQL, protobuf definitions and configuration are declarative artifacts. Default to Parquet's Rust Snappy implementation; audit Cargo features for native dependencies, and only add other codecs through a documented decision. Rust does not by itself guarantee durable acknowledgments or correct isolation.

## Scope of the first customer release

Required: authenticated OTLP/HTTP traces and content logs; durable acknowledgments; record-level deduplication; typed historical queries; case/content lookup; lexical search; usage and versioned cost coverage; case timelines and evidence graphs; operational dashboards; bounded resource use; restart/recovery; export; retention/deletion; verified backup and restore; a documented single-node failure model.

Exclude from the first release: broad generic OTLP metrics/log support, framework-specific adapters, autonomous tool enforcement, workflow execution, claimed business-success evaluation, automatic semantic intent classification, distributed SQL, replicated consensus, active-active writers and mandatory embeddings. These are separate products or later capabilities, not prerequisites for receiving current Aelioscope data.

Dashboard scope is explicit in [05](05-queries-and-dashboards.md). “Complete” means every supported view is usable with filters, drilldowns, pagination, permission enforcement, error states and freshness indicators. It does not mean inventing task outcomes that the SDK never sends.

## Launch deployment and capacity assumptions

No customer volume, cloud choice or retention requirement was supplied. Use the following **provisional benchmark envelope**, not a sales commitment:

| Dimension | Qualification assumption |
|---|---|
| Host | Linux x86-64, 8 dedicated vCPU, 32 GiB RAM, 1 TB persistent SSD, tested filesystem and fsync semantics |
| Tenancy | 100 tenants, 1,000 service/environment namespaces, highly skewed traffic |
| Sustained ingest | 100 LLM calls/s plus 100 tool observations/s; measure content bytes independently |
| Burst | 5× sustained for 60 s; allow explicit backpressure, never silent server loss |
| Typical fixture | 2 KiB normalized metadata/span, 4 KiB unique content/LLM call; include heavy-tail cases |
| Fact retention | 30 days |
| Content retention | 7 days by default; shorter or disabled per project |
| Queries | 10 concurrent interactive users; 24-hour overview and 7-day filtered investigations |
| Durability | Process crash with intact disk: no acknowledged observations lost. Disk loss: published segments (object store) lost = none; unpublished inbox rows since the last seal/catalog backup are lost |
| Backup objective | Catalog backup every 5 min plus synchronous remote deletion/admin journals; steady-state disk-loss RPO target ≈ seal interval (30 s) + publication latency; ≤ 5 min only while a verified recovery point is no more than 5 min old; RTO ≤ 15 min to resume ingest |
| Restart continuity | Kill-to-ready ≤ 5 s with socket activation; SDKs drop a batch after ~1 s of refused connections |

At these assumptions, span metadata is about 35.4 GB/day and unique content about 35.4 GB/day **before compression**. Thirty days of metadata alone is about 1.06 TB uncompressed. Segments therefore live in object storage, and the local SSD holds only the inbox, the catalog (full identity/inbox footprint to be measured in T00), `index.redb`, staging and a byte-bounded segment cache. Measure both records/s and bytes/s; low call count can still produce large prompts. Note that every LLM span carries its full input-message hash list, so span size grows with conversation length.

Suggested production deployment: one fenced writer per shard on a Linux VM with persistent local/block storage, systemd socket activation, TLS endpoint and an encrypted, versioned S3-compatible bucket for segments, catalog backups and journals. The unreplicated local inbox is not durable against host-volume loss. Publication/backup outages extend that exposure beyond the normal seal interval; expose recovery-point age and do not claim a fixed RPO during an outage.

If the first customer requires availability across node/disk failure or RPO=0 for that failure class, the single-node launch is insufficient. Finish synchronous durable replication or choose an independently replicated ingestion boundary before making that promise. Do not invent a new consensus implementation under launch pressure.

## Why selective reuse

OpenWit's architecture is a useful starting point, but the supplied checkout is not sufficient proof of the complete battle-tested system described in its README. The audit found incompatible HTTP responses, a first-span-only conversion helper, unfinished pruning, and unsafe-to-copy cleanup behavior. We should retain its experience and useful code patterns while testing the exact extracted components.

Aeliofable contributes product semantics: unknown values, versioned pricing, stable graphs, durable publication, reproducible snapshots and test cases. Its modern and legacy ingestion formats differ from Aelioscope 0.2, so copying its normalizer would be incorrect.

Astrolobe contributes a real Rust file format and hybrid-query implementation, plus valuable corruption and model-based tests. Its present read path and recovery behavior need further work before it can hold the only authoritative copy of customer data. [VSS analysis](09-vss-decision.md)
