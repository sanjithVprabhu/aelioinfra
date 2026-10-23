# Where Astrolobe's `.vss` belongs

**Decision:** keep Parquet as authoritative analytical storage for launch. Evaluate VSS afterward as a tenant-scoped, rebuildable hybrid-search sidecar for retained redacted content and evidence graphs. VSS has a plausible place here; replacing the entire storage/query substrate now would expand the critical path substantially.

## Actual implemented format

Sources: [preamble](../../astrolobe/crates/ll-format/src/preamble.rs), [file reader/writer](../../astrolobe/crates/ll-format/src/file.rs), [footer](../../astrolobe/crates/ll-format/src/footer.rs), [column types](../../astrolobe/crates/ll-format/src/types.rs), [query executor](../../astrolobe/crates/ll-query/src/exec.rs), and [database facade](../../astrolobe/crates/ll-query/src/database.rs). The architectural/byte-layout specifications describe a broader design than this implementation.

| Region/capability | Observed implementation | Meaning for AelioInfra |
|---|---|---|
| Identity | `VSS1` magic, format version 1, fixed 64-byte preamble | Explicit binary format/version boundary |
| Preamble | UUID, LSN range, rows, schema fingerprint, creation nanoseconds | Useful immutable segment identity/provenance |
| Columns | Nullable Bool/I32/I64/F32/F64/Utf8/Vector/TimestampNanos | Scalar/vector projection possible; no native general nested lists/maps in this enum |
| Column encoding | Current column codec is plain | Do not assume production Parquet-like compression from the specification |
| Sections | ColumnChunk, Hnsw, Text, Edge, OptimizerStats, TranslationTable | One artifact can carry data plus several access paths |
| Footer | Handwritten little-endian codec; `footer.fbs` is not the active FlatBuffers serializer | Version migration/reader compatibility remains our responsibility |
| Statistics | Per-column/page zone maps; optional vector centroid/radius/statistics | Potential pruning and search-strategy information |
| Integrity | Footer and section CRC32C, trailer length/end magic, checked decoding | Detects covered corruption; not encryption/authenticity or backup |
| Read/write path | Writer assembles bytes in memory; `read_file` uses `fs::read` and decodes file | Large-file memory and remote range-read work still needed |
| Row translation | Local offsets → global u64 row IDs | Can map search hits back to stable Aelio content/record IDs |
| Query | Scalar filters, vector/text ranking, graph reachability, RRF, version resolution across sources | Useful investigation retrieval, not a full SQL aggregate engine |
| Durability facade | WAL + memtable + segments + catalog/manifest; flush/compact ordering | Valuable design/tests but not a drop-in primary production engine |

A file format alone does not provide authenticated ingestion, tenant isolation, transactions across metadata/files, retention, SQL, distributed ownership or operational repair. These are separate components even if the format stores indexes elegantly.

## What is valuable

An investigation could ask: “Within this tenant and release, find conversations similar to this failed tool interaction, containing a particular term, connected to a specific observed tool.” VSS can represent vector, text and graph projections in one segment and merge candidates. Its filter-aware vector strategy is relevant because naive global nearest-neighbor retrieval followed by a selective tenant/time filter can lose recall.

Useful components to consider extracting: `ll-format` section framing/checksums; `ll-index` filtered search and serialized HNSW views; `ll-text` token/posting index; `ll-graph` edge views; `ll-cost` measured strategy selection; `ll-query` source/version resolution; corruption/fuzz-view tests and the engine's deterministic oracle simulation. Extract small coherent modules with their tests and notices, not the unauthenticated optional server or full database facade.

## Why it is not the launch source of truth

1. Aelioscope exports no vectors. Embeddings require a new projection, model/dimension versioning, privacy/egress policy, cost budget, retry and deletion lifecycle. They do not help the initial receiver or exact usage dashboards.
2. The inspected `HybridQuery` executor is not a general SQL OLAP engine with the required GROUP BY, joins, time buckets and dashboard aggregations. Adopting it would still require DataFusion integration or another analytical engine.
3. Nested ordered message hashes and safe dynamic OTLP values need a representation/adapter. Encoding them as opaque strings would impair typed querying unless parallel columns are designed.
4. The full-file read/write paths amplify memory for large datasets; remote object-storage range reads, compression and pruning need workload-specific engineering.
5. `Database::open` treats failed manifest decoding as default and failed catalog loading as a new catalog. An existing damaged database could appear empty or incomplete. Primary storage must fail closed.
6. WAL replay stops at the first CRC-invalid record and `open_append` truncates after it. A torn uncommitted tail differs from corruption of previously committed records; silently truncating both is insufficient for our acknowledged-data guarantee.
7. `checkpoint_truncate` sets file length to zero before writing the new header. A crash there needs a safe-generation rotation/recovery protocol. Several directory-sync helpers suppress sync failures. Primary storage must propagate or explicitly handle them.
8. `ll-server` uses a database-wide RwLock and permits open mode when keys are absent. Table identity filters are not tenant authentication/authorization. No inference of SaaS isolation is justified from that server.
9. Existing benchmark shapes, including tens of thousands of low-dimensional vectors, do not establish retained observability throughput, hundreds of millions of span identities, multi-tenant search isolation or availability guarantees.

Selected local tests passed in this review, but those tests do not cover every crash window or scale property above. The future VSS benchmark must report its own evidence.

## Sidecar integration contract

For each authorized projection namespace, emit immutable VSS index segments from a fixed source snapshot. Proposed projection fields: stable content ID, source segment ID/version, schema/policy/deletion epoch, service/environment/model/time dimensions, extracted redacted text, optional embedding and local graph edges. Keep an exact mapping from VSS row ID to Aelio record/content ID; never derive authority from a VSS hit alone.

Index manifest records source snapshot/watermark, embedding model/provider/version/dimension/distance metric, tokenizer version, graph projection version, index format version, build tool digest, file SHA-256 and quality metrics. Build offline from retained source data, then publish one new index generation. On search, authorize namespaces before candidate selection and recheck ACL/tombstone/source visibility before returning text. Cross-tenant HNSW graphs are forbidden initially: post-filtering a shared graph is not an adequate isolation design.

Stale index coverage is explicit. Either search an exact recent tail plus the immutable index with measured merge semantics, or mark the search non-exhaustive/refuse exhaustive mode. A missing/corrupt sidecar can be discarded/rebuilt without losing authoritative facts. If source content expired, do not rebuild it from a sidecar; purge the corresponding projection as well.

No external embedding service by default. A tenant must explicitly enable content egress and select a model/provider. Reuse vectors only inside compatible policy/model/dimension namespaces. Local embedding runtime would need its own Rust/dependency/performance decision.

## Go/no-go experiment

Create a new optional `infra-vss` crate as Phase C task T18, after Gate L. Compare against bounded exact scans and the chosen lexical baseline on identical retained redacted Aelio content; compare vectors against exact filtered distance search. Test 100k and 1M content items, realistic dimensions (including ≥768), filter selectivities 0.001/0.01/0.1/1.0, 100 namespaces, high graph degree, deletes, updates, compaction and cold/warm caches.

Measure build time, CPU, memory, bytes/document, write amplification, p50/p95/p99 search latency, recall@10 against exact ground truth, results after deletion, restart/rebuild time and graph traversal budget. Report no-result cases separately; normalize distance/embedding model across competitors.

Go criteria: zero isolation/deletion errors; deterministic version/source mapping; exact scalar/text semantics where advertised; measured vector recall@10 ≥0.95 on the chosen workload with confidence/sample details; at least 2× p95 latency improvement or ≥30% total storage/index cost reduction at equal quality versus the baseline; bounded memory under the launch shard budget; all corrupt-input/rebuild tests pass. These are proposed decision thresholds, not existing results. Empirical HNSW recall curves are estimates, not a universal per-query guarantee; exact mode remains the ground truth.

No-go: no material advantage, excessive memory/build cost, missing filter recall, or unsafe deletion/isolation. Keep it optional and document why. A future decision to make VSS authoritative would additionally require transactional recovery redesign, file-format evolution policy, columnar/SQL integration, remote storage support, compaction/retention/backup qualification and an independent operational audit.
