# Repository audit and extraction map

Review date: 2026-10-21. Scope: targeted source tracing through producer/export/validation, receiver/storage/query/recovery paths, analytics and relevant tests. This is not a claim that every line or historical deployment was audited. Source-level findings below are distinguished from execution evidence in [the evidence record](evidence/README.md).

## Checkouts inspected

| Alias | Local root relative to AelioInfra | HEAD | Working tree at inspection |
|---|---|---|---|
| S | `../Aelioscope` | `1f8cf533ad643d47caf0a1d8803d9e8a9e25c935` | Clean |
| O | `../openwit-private/openwit-private` | `f123669a1f58019cdf167d65499e384599d92ed9` | Untracked `openwit-v1/` |
| F | `../AelioFable` | `8c3f9cef6700e91d44a4acb16646107cc602aa69` | Modified `docs/contracts.md`; preserved |
| V | `../astrolobe` | `82a9ead3dab1fede368132324f212a10cda3d0df` | Clean |

The supplied OpenWit root has a nested repository. Its `openwit-v1/` and `openwit-v2/` directories contain lockfiles and, for v1, local data, not another complete source tree. Do not assume those directories contain the later production implementation. AelioInfra initially contained no application files and its `.git` placeholder did not function as a Git repository.

## Aelioscope: what the implementation actually sends

Primary sources: [wire contract](../../Aelioscope/Docs/agent/04-wire-contract.md), [field registry](../../Aelioscope/contracts/schema/0.2/fields.json), [Python exporter](../../Aelioscope/packages/python/src/aelio/exporter.py), [Node exporter](../../Aelioscope/packages/node/src/exporter.ts), [sandbox receiver](../../Aelioscope/sandbox/aelio_sandbox/collector.py), and [status/evidence caveats](../../Aelioscope/Docs/agent/STATUS.md).

The capture adapters feed bounded workers; provider normalization, redaction, canonical hashing and case assignment precede export. Python captures httpx/requests; Node wraps fetch. Supported APIs are OpenAI Chat Completions, OpenAI Responses and Anthropic Messages, including configured compatible hosts. The database receives final observations, not provider streaming chunks.

Both exporters send binary protobuf, logs before traces in an export batch. A failed content export does **not** prevent the following trace request. Successful content acknowledgments populate a 200,000-entry local hash cache. Queues and retries are bounded and volatile. The server must tolerate content arriving late, never arriving, or being reused without retransmission. SDK success does not establish global end-to-end completeness.

Default configuration inspected: 4 MiB capture cap, 200 ms scheduling delay, 5 s export timeout, three export attempts, 120 s retry association TTL and 300 s pending-tool TTL. Export batches hold up to 256 queued envelopes, not necessarily 256 span/content records. Therefore the SDK currently has no matching per-request byte splitter for the receiver limit proposed here. This is a required compatibility gate, not a reason to accept unbounded bodies.

Source status reports a repaired Python/Node implementation but also a dedicated performance-runner and runtime-matrix qualification gap. Local selected checks in this review do not close those producer release gaps.

## OpenWit: extraction decisions

| Source file/module under O | Useful contribution | Decision and required changes | Validation gate |
|---|---|---|---|
| `src/openwit-storage/src/parquet_writer.rs` | ArrowWriter usage; accumulate batches; size/time flush separation; blocking worker | Extract small writer patterns, rewrite lifecycle and limits | ST-01–06, PERF-01 |
| `src/openwit_ingestion/src/arrow_transform.rs` | Core columns + promoted attributes + retained attributes model | Adapt schema-design idea only; implement typed Aelio decoder anew | CON-01–06 |
| `src/openwit-config/src/arrow_schema_builder.rs`, `index_schema.rs` | Central schema construction | Adapt to a versioned, fixed Aelio registry; no arbitrary customer schema mutation at launch | SCH-01 |
| `src/openwit-grpc/src/batcher.rs` | Flush triggers and bounded batch concepts | Extract algorithm/tests after removing message and control-plane coupling | ING-03, PERF-01 |
| `src/openwit-grpc/src/wal.rs` | Explicit durable-write-before-processing intent | Do not import WAL; use transactional inbox | DUR-01–04 |
| `src/openwit-postgres/src/batch_tracker.rs` | Pipeline progress and stuck-batch visibility | Port state-machine semantics into redb jobs/receipts; no PostgreSQL dependency | JOB-01 |
| `src/openwit-search/src/optimizations/query_cache.rs` | Cache metrics and tenant parameterization | Reimplement with byte weights, immutable snapshot/version key and ACL epoch | QRY-04, SEC-01 |
| `src/openwit-search/src/query_engine.rs` | Query timing/timeout/error surface | Reference only; rebuild auth-aware query facade | QRY-01–05 |
| `src/openwit-search/src/optimizations/partition_pruning.rs` | Intended pruning hook | Do not copy; unfinished implementation | QRY-03 |
| `src/openwit-janitor/src/wal_cleanup.rs` | Maintenance loop concept | Do not copy deletion predicate; GC uses committed references and pins | ST-05, RET-01 |
| `src/openwit-http/src/otlp_handlers.rs` | Axum route shape | Do not use as Aelioscope receiver | CON-01, DUR-01 |
| `src/openwit-storage`, `src/openwit-search` (`object_store` usage) | Existing object-storage upload/read integration | Audit upload/verification/retry code for reuse in `SegmentStore`; require create-only puts and verification; not yet inspected in depth | ST-08, DUR-03 |
| Control plane, Kafka, Ballista, Flight, gossip | Later distributed-system experience | Defer; no first-release dependency | Separate scaling ADR |

Concrete reasons for these boundaries:

1. The inspected HTTP handler uses `Json<OtlpTracesRequest>` and returns a custom JSON status. Aelioscope sends protobuf and decodes a protobuf OTLP response. The handler also continues toward success after forwarding failure. This path cannot meet our acknowledgment contract.
2. `parse_otlp_trace_json` returns the first valid span from the nested request. Its own comment acknowledges the limitation. It must not be used to decode whole SDK export batches.
3. The Parquet accumulator removes a batch group before writing; a write error does not reinsert it there. The new design retains authoritative inbox records until a manifest transaction commits. The old writer creates the final filename directly and does not perform the required directory-sync publication protocol. Its `set_max_row_group_size(128 * 1024 * 1024)` argument is rows despite a “128MB” comment, and its size estimator assumes 100 bytes per cell.
4. The gRPC WAL uses pretty JSON, file fsync and rename, but the inspected path has no checksum framing or propagated parent-directory sync. README-wide CRC/zero-loss claims cannot be assigned to that implementation without additional proof.
5. The partition-pruning helper calls a `todo!()` constructor. The file may be inactive in a build; either way, it is not reusable working pruning.
6. WAL cleanup checks indexed sequence only when a filename parses as `wal_<number>`; an unrecognized old filename can fall through to age-based deletion. No age-only deletion is allowed in AelioInfra's durable inbox.
7. Search derives client identity from request fields or SQL text. AelioInfra derives identity exclusively from authentication. Its SQL parser is never an authorization mechanism.
8. Query cache capacity assumes an average result size and lacks our catalog-generation/deletion-epoch semantics. Reusing it unchanged risks memory overshoot and stale results.

OpenWit's manifest pins Arrow/Parquet 55.2 and DataFusion 48.0 and includes many unrelated integrations and git dependencies. Preserve provenance of extracted code, but resolve a fresh coherent dependency set and commit a lockfile. Workspace metadata was inspected; a full OpenWit compile, benchmark and deployment were not performed here.

## Aeliofable: port semantics and reference tests

There are two relevant generations: legacy `events.py`/`store.py` and modern `canonical.py`/`ingest.py`/`catalog.py`/`analytics.py`. The legacy “case = session” comment, source-specific token mapping and dropped-content assumptions are unsuitable for Aelioscope. The modern normalizer still expects fields such as `aelio.run_id`, `aelio.task_id`, `aelio.kind` and `gen_ai.*`; current Aelioscope instead uses `aelio.case.id`, `aelio.span.kind`, `aelio.llm.*`, and dedicated content logs.

| Source under F | Port into | What to retain/change |
|---|---|---|
| `aelio/ingest.py` | `infra-storage` publication/jobs | Accepted versus published state, atomic part publication, idempotent replay; replace JSON spool + SQLite with redb inbox/catalog; propagate sync errors |
| `aelio/evgraph.py` | `infra-analytics::graph` | Typed edges, evidence reasons, bounded graph canonicalization, run-scoped unresolved identity; replace most-recent-model dispatch inference with explicit `requested_by` |
| `aelio/ir.py` | Later analysis module | Separate data/control relations and provenance; do not infer dependency from common values alone |
| `aelio/analytics.py` | `infra-analytics::metrics` | Metric object with units, sample counts, unknown reason, denominator, low-support display policy |
| `aelio/snapshots.py` | `infra-query::snapshots` | Frozen membership, stable pagination, versioned derivations; deletion still overrides old snapshots |
| `aelio/pricing.py` | `infra-analytics::pricing` | Dated rate data, unknown prices, negotiated overrides; replace float arithmetic and model-only fallback; support all token categories |
| `aelio/processmap.py`, `variants.py` | Graph/variant dashboard | Server-calculated denominators, samples, separation of execution shape and tool strategy |
| `aelio/dashboard.py`, `console.py`, `demo/*.html` | Console screens and the separate frontend | UX reference for which views, filters and drilldowns matter; do not port the Python/JS rendering |
| `aelio/index.py` | Search projections | Embedding provenance/mismatch detection; defer external embeddings and semantic search |
| `aelio/severity.py`, findings | Later evidence features | Explicit thresholds and confidence; no unmeasured savings claims |
| Policy/gate/workflows/demo runtime | Outside launch | Do not mix passive observation with production tool dispatch or fixture task outcomes |

Reference suites: `tests/test_durability.py`, `test_variant_identity.py`, `test_analytics_snapshots.py`, `test_store.py`, `test_pricing.py`, `test_ir_regressions.py`, `test_repair_fixtures.py`. Their scenarios are more valuable than copying a Python service. Port relevant assertions to Rust and add schema-0.2-specific fixtures. Preserve difference between soft exception injection and actual killed-process/power-failure testing.

The repair report records substantial earlier testing but also 96 partial acceptance items. Those historical counts are not current review results. Reuse does not inherit an automatic production certification. [Repair report](../../AelioFable/docs/REPAIR-REPORT.md)

## Astrolobe: extract only after a gate

Implemented crates include `ll-format`, `ll-wal`, `ll-engine`, `ll-catalog`, `ll-query`, `ll-index`, `ll-text`, `ll-graph` and `ll-cost`. The format supports embedded text, HNSW, edges and optimizer statistics with section checksums and row-ID translation. The database facade joins mutable and flushed data with version resolution. These are useful foundations for an optional search projection.

Do not adopt `ll-server` authentication or `Database::open` as the primary datastore. The server can run unauthenticated when no keys are configured. The database opener defaults a missing/invalid manifest to an empty manifest and a failed catalog load to a new catalog, which can hide stored segments. Recovery must fail closed for an existing corrupted database. The WAL truncates its existing file before writing a new header; the crash window needs explicit qualification. More details and benchmarks are specified in [09](09-vss-decision.md).

## Provenance and licensing

OpenWit declares MIT in its Cargo workspace/README; Astrolobe declares Apache-2.0 in Cargo; AelioFable contains a LICENSE. Before extracting implementation, inventory the actual copyright/license/NOTICE files for each copied path and transitive dependency. Manifest declarations alone are not a complete provenance record. Preserve notices and record source SHA, path, source digest, local destination, adaptations and ported tests in `docs/provenance.json`. Do not import secrets, local production data, generated targets or historical artifacts.

The SDK contract fixture copy is intentionally byte-preserving and pinned. All four source repositories remain separate; AelioInfra must build without sibling path dependencies.
