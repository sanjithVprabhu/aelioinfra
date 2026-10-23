# Concrete specifications (implementation appendix)

This appendix turns the rules in [02](02-ingestion-contract.md)–[06](06-production-operations.md) into concrete types, byte layouts, file layouts, DTOs and configuration. A coding agent implements these exactly unless a task records a written deviation and its reason. If this appendix conflicts with the pinned producer registry, the registry wins and this file is corrected.

## 1. Pinned dependency baseline

Proposed baseline, with the core crate sources present in the local Cargo cache on 2026-10-21. DataFusion 55.2.0 declares Rust 1.94.0 and compatible Arrow/Parquet 59.x dependencies. No scratch-resolution lockfile or build log is retained in this repository, so this table is not proof that the complete feature set builds together. T00 must resolve, compile and commit the lockfile and evidence before treating the baseline as verified.

| Crate | Version | Use / note |
|---|---|---|
| Rust toolchain | 1.94.0 (MSRV; DataFusion 55.2 requires 1.94) | `rust-toolchain.toml`, edition 2024 |
| `datafusion` | 55.2.0 | Query engine; default features off, enable only `parquet` and needed function groups |
| `arrow`, `parquet` | 59.3.1 (from DataFusion) | Never add a second major version; `parquet` features `arrow`, `snap`, `async`, `object_store` |
| `object_store` | 0.14.2 | S3/GCS/Azure segment storage; **not** used for local durable publication (see §6) |
| `redb` | 4.4.0 | `catalog.redb` and `index.redb`; `Durability::Immediate`, `set_quick_repair`, `delete_table`, `compact` exist in this version |
| `tokio` | 1.54 | Runtime; storage work on dedicated blocking threads |
| `axum` / `hyper` | 0.8.9 / 1.12 | HTTP |
| `tower-http` | 0.7 | Body limits, decompression with limits, CORS, tracing |
| `tokio-rustls` / `rustls` | 0.26.6 / 0.23.x | TLS; `rustls` 0.24 is a pre-release, do not use |
| `prost` | 0.14.4 | Protobuf |
| `opentelemetry-proto` | 0.33.1 (`gen-tonic-messages`, `trace`, `logs`) | Verified to contain `LogRecord.event_name`; pin exactly, and fall back to vendored protos + `prost-build` if it drifts |
| `flate2` | 1.1 (`rust_backend`) | Bounded gzip decode, pure Rust backend |
| `serde`, `serde_json` | 1.x / 1.0.154 | DTOs; JCS canonicalization is first-party, see below |
| `ryu-js` | 1.0 | ECMAScript number serialization for JCS |
| `sha2` | 0.11 | SHA-256 |
| `subtle` | 2.6 | Constant-time secret comparison |
| `uuid` | 1.28 (`v7`) | Segment, job, request IDs |
| `postcard` | 1.1 | Versioned redb value codec (stable wire format) |
| `rust_decimal` | 1.43 | Money |
| `maud` | 0.27 | Built-in console HTML (compile-time, auto-escaping) |
| `utoipa` | 6.0 | OpenAPI generation for `/api/v1` |
| `listenfd` | latest 1.x | systemd socket activation (REL-02) |
| `toml` | 1.1 | Config |
| `tracing`, `metrics`, `metrics-exporter-prometheus` | 0.1.44 / matching / 0.18 | Self-observability |
| `fail` | 0.5 | Failpoints in test builds only |
| `proptest` | 1.12 | Property/model tests |
| `tantivy` | 0.27 | Phase C only, behind a feature flag |

JCS: implement `infra-contract::canonical` first-party (UTF-16 code-unit key ordering, `ryu-js` numbers, duplicate-key rejection, no lone surrogates), qualified against the full pinned corpus; no implementation-size assumption is a correctness argument. `serde_jcs` may be used only as a test cross-check if it passes every pinned fixture.

Compression: Snappy (pure Rust) for all tables at launch. T04 measures LZ4_RAW (pure Rust `lz4_flex`) for `contents_v1`; ZSTD needs a native C library and an ADR before use.

## 2. Identifier formats

| Identifier | Internal | External (API) | Derivation |
|---|---|---|---|
| `namespace_id` | 16 bytes | `ns_` + 32 lowercase hex | Random at namespace creation |
| `tenant_id`, `project_id` | 16 bytes | `tn_…`, `pj_…` | Random |
| `trace_id` / `case_id` | 16 bytes | 32 hex | From OTLP; `case_id == trace_id` in schema 0.2 |
| `span_id` | 8 bytes | 16 hex | From OTLP |
| `span_record_id` | 16 bytes | 32 hex | `SHA-256("aelio.span.v1\0" ‖ ns ‖ trace ‖ span)[..16]`; deterministic, so it is stable through compaction and rebuilds |
| content short hash | 16 bytes | `c_` + 32 hex | Producer hash, verified |
| content full digest | 32 bytes | not exposed | SHA-256 of canonical bytes |
| `content_id` | 16 bytes | 32 hex | `SHA-256("aelio.content.v1\0" ‖ ns ‖ len(schema_utf8) ‖ schema_utf8 ‖ len(policy_utf8) ‖ policy_utf8 ‖ short_hash)[..16]`; lengths are u16 BE; never hash catalog-local dictionary IDs |
| chain hash | 16 bytes | `h_` + 32 hex | From producer |
| `segment_id`, `job_id`, `request_id` | UUIDv7 16 bytes | canonical UUID string | Random, time-ordered |
| `accepted_seq` | u64 | decimal string | Shard-local, monotonic, unique; gaps allowed after failed transactions or recovery; remote block reservation per §11.1 prevents reuse after disk loss |
| key IDs | 16 bytes | prefix + 32 hex (`aik_` ingest, `ark_` read, `ack_` content-read, `adk_` admin) | Random; secret is a separate 32-byte random value |

API key wire format: `<prefix><key_id_hex>.<secret_base64url>`. Store only SHA-256(secret) (high-entropy secret makes a slow hash unnecessary) and compare with `subtle`.

## 3. Key encoding rules

- Identity/range keys use fixed-layout byte strings; named meta/watermark keys are the explicit string-key exceptions shown in the tables. Integers are big-endian; variable-length components are prefixed by a u16 BE length. Strings never appear in identity keys; they are interned to u32 IDs first (`dict_*` tables).
- Intern only reusable dimensions, never arbitrary case/session/response IDs or error payloads. Enforce configured per-project and global dictionary-entry/byte caps before acceptance; existing IDs remain usable at the cap. Reclaim unused entries only by a verified offline catalog rebuild preserving references. Include dictionary growth in T00/PERF-01; interning is not automatically bounded.
- Every redb value is `[u8 codec_version] ‖ postcard(struct)`; decoders reject unknown versions and enforce a per-table maximum value size before decoding.
- Day numbers are `u32` days since 1970-01-01 UTC.

## 4. `catalog.redb` — authoritative state (backed up)

| Table | Key | Value | Notes |
|---|---|---|---|
| `meta` | `&str` | bytes | `format_version`, `shard_id`, `next_seq`, `catalog_generation`, `deletion_epoch`, `policy_epoch`, `created_at` |
| `dict_strings` / `dict_ids` | `(kind u8, len, utf8)` / `(kind u8, id u32)` | `id u32` / string | Interning for schema versions, redaction policies, service names, models |
| `tenants`, `projects` | id[16] | `TenantRec`, `ProjectRec` (limits, retention, content policy) | Admin writer |
| `namespaces` | ns[16] | `NamespaceRec {tenant, project, service_id, env_id, created_at, state}` | |
| `namespace_by_tuple` | `(tenant[16], project[16], service_id u32, env_id u32)` | ns[16] | Collision-free tuple |
| `api_keys` | key_id[16] | `KeyRec {secret_sha256[32], kind, tenant, project, namespaces, roles, status, created_at, expires_at, last_used_day}` | Never logged |
| `browser_sessions` | session_sha256[32] | `SessionRec {key_id, roles, expires_at, csrf_secret}` | Console only |
| `inbox_spans` | `accepted_seq u64` | `InboxSpanV1` (full typed span, §9) | Removed only by reclamation (§6) |
| `inbox_contents` | `accepted_seq u64` | `InboxContentV1` (canonical body inline) | Same |
| `inbox_content_observations` | `accepted_seq u64` | `InboxContentObservationV1` | Separate provenance row and sequence; same publication/reclamation protocol |
| `observation_ident_d{day}` | `observation_id[32]` | `{accepted_seq u64}` | Bounded retry window; stable provenance IDs also deduplicate historical reads |
| `inbox_published` | `accepted_seq u64` | `{segment_id[16], published_generation u64}` | Marks rows now owned by a segment |
| `span_ident_d{day}` | `ns[16] ‖ trace[16] ‖ span[8]` (40 B) | `{accepted_seq u64, source_digest[32]}` | One table per **acceptance** day; dropped whole via `delete_table` after the identity window; rebuildable (§10) |
| `content_ident_d{day}` | `ns[16] ‖ schema_id u32 ‖ policy_id u32 ‖ hash[16]` | `{accepted_seq u64, sha256[32], byte_len u32}` | Same lifecycle as spans |
| `segments` | segment_id[16] | `SegmentRec` (§5.4) | |
| `segments_by_day` | `(table u8, day u32, segment_id[16])` | `()` | Pruning and retention |
| `flush_jobs` | job_id[16] | `FlushJob {table, seq_lo, seq_hi, outputs: Vec<segment_id>, state, attempt, created_at}` | Membership = every row of `table` in `[seq_lo, seq_hi]` not in `inbox_published` at job creation; at most one active flush per table; immutable membership until completion/cancellation |
| `compaction_jobs` | job_id[16] | `{inputs, outputs, state, attempt}` | CAS against `segments` states |
| `jobs` | `(kind u8, scope bytes)` | `JobRec {target_seq, attempt, lease_until, status, safe_error}` | Coalesced derived work (case summary, rollup bucket, repricing) |
| `tombstones` | `(ns[16], kind u8, entity bytes)` | `{deletion_epoch, created_at, reason_code, purge_state, remote_journal_state}` | Kinds: namespace, case, content hash, project |
| `rate_cards` | `(scope[16] or zero, provider u32, model u32, currency u32, effective_from_ns u64)` | `RateRec` (decimal per-million rates per token category, source, version) | |
| `backups` | backup_id[16] | `{started, completed, catalog_generation, accepted_seq, object_key, state}` | |
| `admin_audit` | `seq u64` | `AuditRec` | Also journaled remotely (§11) |

Identity window: live admission accepts `start_ns ∈ [now − 24 h, now + 10 min]`. Keep the current acceptance-day table plus the previous `identity_window_days − 1` tables. Startup requires `(identity_window_days − 1) × 24 h > admission_past_window + admission_future_skew`; thus three tables cover the default, but a 48 h past window with positive skew requires four. Validate again before policy changes; do not widen admission until sufficient identity coverage has been rebuilt. Day rotation uses a persisted nondecreasing server time watermark; clock rollback pauses admission/rotation until the window is safe. Each acceptance checks every retained day table. Span conflicts remain immutable inside this window; the protocol cannot prevent a malicious producer from reusing an old span ID with a new admissible event time after the window.

Content identity-day tables are only a recent lookup accelerator. After a miss, consult authoritative retained content metadata through the scoped locator/fallback before accepting a body; the window must not reset first acceptance or expiry. Resolve storage reads outside the writer, then revalidate the catalog/deletion epoch and concurrent inbox identities in the acceptance transaction; retry the lookup if publication/retention invalidated it. See §7 for expiry markers and provenance.

At 200 spans/s, three acceptance-day tables contain about 34.6–51.8 M span identities depending on UTC time. At 100 new bodies/s, content identities add 17.3–25.9 M rows, plus provenance identities. The former 35 M / 3–6 GiB estimate covered neither the full day boundary nor content. T00 must measure the complete catalog, including the 10 GiB inbox budget, dictionary growth and redb overhead.

## 5. Segment files

### 5.1 Layout and grouping

One shard writes **cross-namespace** segments: one file per `(table, utc_day)` per flush, rows sorted so that row-group and page statistics prune by namespace and time. Tenancy is enforced by the provider's mandatory `namespace_id` predicate and the manifest's namespace list, never by paths.

Object key: `{bucket_prefix}/shard={shard_id}/{table}/day={yyyy-mm-dd}/{segment_uuid}.parquet`
Local cache path: `{data_dir}/cache/segments/{table}/{yyyy-mm-dd}/{segment_uuid}.parquet`

| Table | Group day | Sort order | Row-group cap | Page index | Bloom filters |
|---|---|---|---|---|---|
| `spans_v1` | `start_ns` day | `namespace_id, start_ns, trace_id, span_id` | 131,072 rows or 128 MiB buffered | Enabled | `trace_id` (fpp 0.01), `input_hashes.list.element` (fpp 0.05) |
| `contents_v1` | first-acceptance day | `namespace_id, hash` | 1,024 rows or 8 MiB buffered (a single larger body gets its own group) | Enabled | `hash` (fpp 0.01) |
| `content_observations_v1` | acceptance day | `namespace_id, hash, accepted_seq` | 131,072 rows | Enabled | none |

Row-group byte caps are enforced by the writer calling `ArrowWriter::flush()` when measured buffered bytes exceed the cap. `set_max_row_group_size` takes **rows**.

### 5.2 Seal and compaction

| Level | Trigger | Output target |
|---|---|---|
| L0 (seal) | Oldest unflushed inbox row of a table ≥ 30 s, or ≥ 128 MiB, or ≥ 500,000 rows | Whatever is buffered |
| L1 | ≥ 32 L0 files for `(table, day)`, or oldest L0 ≥ 15 min | ≤ 512 MiB |
| L2 | Day closed (day end + past admission window) | 256 MiB–1 GiB files, final sort |

With three active tables and a 30 s seal this is approximately 8,640 L0 files/day/shard before additional day splits and byte/row triggers. Measure compacted file count against actual compressed bytes; the ST-07 bound is a qualification target. Compaction merges content/provenance duplicates by stable key and verifies span record-ID uniqueness.

### 5.3 Parquet key/value metadata (self-describing segments)

Every file carries: `aelio.segment_id`, `aelio.shard_id`, `aelio.table`, `aelio.storage_schema` (integer), `aelio.normalizer_version`, `aelio.day`, `aelio.level`, `aelio.accepted_seq_min`, `aelio.accepted_seq_max`, `aelio.row_count`, `aelio.namespaces` (compact JSON `[["<ns hex>",rows],…]`), `aelio.replaces` (JSON list of segment IDs replaced by compaction), `aelio.created_at`. This describes the bytes, not whether publication committed. Only the recovery journal (§11.1) establishes committed membership; an orphan's `aelio.replaces` must never retire live inputs.

### 5.4 `SegmentRec`

`{table u8, day u32, level u8, object_key String, size u64, sha256[32], rows u64, seq_min u64, seq_max u64, start_min u64, start_max u64, namespaces Vec<(ns[16], rows u64)>, generation_added u64, generation_removed Option<u64>, state: Staged|Uploaded|Published|Replaced|Quarantined|Deleted, last_scrub_ns Option<u64>}`

## 6. Publication protocol (object-store mode, production)

1. **Plan.** In a write transaction, create `FlushJob {table, seq_lo, seq_hi}` where `seq_hi` is the current accepted watermark.
2. **Build.** Outside any transaction, read members in bounded chunks with short read transactions, build Arrow batches, write `staging/{job_id}/{segment_id}.parquet`, close, reopen, verify schema/row count, compute SHA-256.
3. **Upload.** `put_opts` with `PutMode::Create` (no overwrite) to the object key; verify length and full SHA-256, using a verified provider checksum or a read-back hash. Size or ETag alone is not a content checksum. Retry with the same key; `AlreadyExists` requires the same full verification.
4. **Commit.** Re-check job membership and tombstones, then durably publish the operation through §11.1. Its single local immediate transaction inserts all output `SegmentRec(Published)`/`segments_by_day` rows, marks every member in `inbox_published`, bumps `catalog_generation`, finishes the job and enqueues derived work. A table/day split or multi-output compaction commits as one operation, never one file at a time.
5. **Cache.** Move the staging file into the local cache (it is a cache, not authority).
6. **Reclaim.** Members are physically deleted from `inbox_*` and `inbox_published` only when no registered read snapshot has `generation < published_generation` (see read snapshots below).

A crash before the remote commit in step 4 leaves the inbox authoritative; unpublished objects are orphans only after excluding active jobs, journal commits and backup pins. After remote commit, replay must finish the local transaction before GC. Never abandon a remotely committed operation.

**Local mode** (development, or single-host deployments without a bucket): step 3 becomes rename into `segments/…` + fsync of the file and its parent directory, implemented first-party. `object_store::local::LocalFileSystem` does not provide the fsync guarantees required here. Local mode needs the full segment backup of [06](06-production-operations.md) and is not the recommended production mode.

### Read snapshots without long transactions

`ReadSnapshot {generation, accepted_seq, deletion_epoch, namespaces, segments: Vec<Arc<SegmentRec>>}` is registered in an in-memory registry (interactive ≤ 15 s, export ≤ 5 min). Readers see:

- every published segment with `generation_added ≤ generation < generation_removed`, and
- every inbox row with `seq ≤ accepted_seq` that is absent from `inbox_published` or has `published_generation > generation`.

These sets are disjoint. Snapshot capture and registry insertion share a lock with reclamation/segment retirement: capture generation, watermark and segment membership from one catalog read transaction, register pins, then release the lock. This closes the race where reclamation runs between capture and registration. Inbox rows are read in chunks with short transactions; replaced segments remain pinned. Restart clears the registry. Cache keys include `accepted_seq`, generation, scope/ACL/policy/deletion epochs, query parameters and derivation versions; inbox acceptance can change answers without changing catalog generation. Recheck current permissions, deletion policy and content expiry before each response chunk; cached bodies/results expire no later than their earliest relevant TTL.

## 7. Arrow schemas

Type shorthand: `Dict8` = `Dictionary(Int8, Utf8)` for bounded registry enums; `Dict32` = `Dictionary(Int32, Utf8)` for extensible strings; `FSB(n)` = `FixedSizeBinary(n)`; `Ts` = `Timestamp(Nanosecond, "UTC")`. "Req" means non-null for the stated span kind. Dictionary IDs are batch-local encoding, never persisted semantic identity. Providers normalize Parquet-read strings/dictionaries to the declared query schema.

### `spans_v1` (storage_schema = 1)

| Column | Type | Null | Source |
|---|---|---|---|
| `namespace_id` | FSB(16) | no | Auth |
| `span_record_id` | FSB(16) | no | §2 |
| `accepted_seq` | UInt64 | no | Server |
| `received_at` | Ts | no | Server |
| `source_digest` | FSB(32) | no | Server |
| `wire_schema_version` | Dict8 | no | `aelio.schema_version` |
| `normalizer_version` | UInt16 | no | Server |
| `service_name` | Dict32 | no | `service.name` |
| `service_version` | Dict32 | yes | `service.version` |
| `environment` | Dict32 | no (`""` if absent) | `deployment.environment.name` |
| `service_instance_id` | Utf8 | no | `service.instance.id` |
| `sdk_name` / `sdk_version` / `sdk_language` | Dict8 / Dict32 / Dict8 | no | `aelio.sdk.*` |
| `content_capture` | Boolean | no | `aelio.content.capture` |
| `redaction_policy` | Dict32 | no | `aelio.redaction.policy` |
| `scope_name` / `scope_version` | Dict32 / Dict32 | no / yes | Instrumentation scope |
| `trace_id` | FSB(16) | no | OTLP |
| `span_id` | FSB(8) | no | OTLP |
| `span_name` | Dict32 | no | OTLP |
| `otel_kind` / `status_code` | Int8 / Int8 | no | OTLP |
| `status_message` | Utf8 | yes | OTLP (safe contract) |
| `start_ns` / `end_ns` / `duration_ns` | UInt64 | no | OTLP; checked difference |
| `start_time` | Ts | yes (null if out of range) | Derived from `start_ns` |
| `span_kind` | Dict8 | no | `aelio.span.kind` |
| `capture_layer` / `timing_source` | Dict8 | no | `aelio.capture.layer`, `aelio.timing.source` |
| `capture_partial` | Boolean | no | `aelio.capture.partial` |
| `capture_reason` | Dict8 | yes | `aelio.capture.reason` |
| `server_address` | Dict32 | yes | `server.address` |
| `http_status` | UInt16 | yes | `http.response.status_code` |
| `error_type` | Dict32 | yes | `error.type` |
| `case_source` | Dict8 | no | `aelio.case.source` |
| `case_confidence` | Float64 | no | `aelio.case.confidence` |
| `case_key` / `session_id` | Utf8 | yes | `aelio.case.key`, `aelio.session.id` |
| `user_hash` | Utf8 | yes (reserved; null unless the registry permits) | `aelio.user.hash` |
| `llm_provider` / `llm_api` | Dict8 | Req llm | `aelio.llm.provider/api` |
| `request_model` / `response_model` | Dict32 | Req llm / yes | `aelio.llm.request.model`, `…response.model` |
| `response_id` / `previous_response_id` | Utf8 | yes | `aelio.llm.response.id`, `…request.previous_response_id` |
| `request_stream` | Boolean | Req llm | `aelio.llm.request.stream` |
| `temperature` / `top_p` | Float64 | yes | `aelio.llm.request.*` |
| `max_tokens` | UInt64 | yes | `aelio.llm.request.max_tokens` |
| `tool_choice` | Dict32 | yes | `aelio.llm.request.tool_choice` |
| `prompt_id` / `prompt_version` | Dict32 | yes | `aelio.prompt.*` |
| `finish_reason` | Dict8 | yes | `aelio.llm.finish_reason` |
| `finish_reason_raw` / `response_status` | Dict32 | yes | `aelio.llm.finish_reason.raw`, `…response.status` |
| `ttft_ms` | Float64 | yes (streams only) | `aelio.llm.ttft_ms` |
| `tool_calls_count` | UInt64 | yes | `aelio.llm.tool_calls.count` |
| `input_hashes` | List<FSB(16)> | Req llm | `aelio.llm.input.messages` (ordered; repeats kept) |
| `output_hashes` | List<FSB(16)> | yes; null = absent, empty list = observed empty | `aelio.llm.output.messages` |
| `tool_defs_hash` | FSB(16) | yes | `aelio.llm.tool_defs` |
| `chain_parent` / `chain_self` | FSB(16) | yes | `aelio.case.chain.parent/self` |
| `chain_alternatives` | List<FSB(16)> | yes | `aelio.case.chain.self_alternatives` |
| `retry_attempt` | UInt64 | yes (paired) | `aelio.llm.retry.attempt` |
| `retry_source` | Dict8 | yes (paired) | `aelio.llm.retry.source` |
| `usage_status` | Dict8 | Req llm | `aelio.usage.status` |
| `input_tokens` … `reasoning_tokens` | UInt64 ×5 | yes | `aelio.usage.{input,output,cache_read,cache_write,reasoning}_tokens` |
| `usage_raw` | Utf8 | yes | `aelio.usage.raw` |
| `tool_name` | Dict32 | Req tool | `aelio.tool.name` |
| `tool_call_id` | Utf8 | Req tool | `aelio.tool.call_id` |
| `requested_by_span_id` | FSB(8) | Req tool | `aelio.tool.requested_by` |
| `call_message_hash` | FSB(16) | Req tool | `aelio.tool.call.message` |
| `result_status` | Dict8 | Req tool | `aelio.tool.result.status` |
| `result_message_hash` | FSB(16) | yes | `aelio.tool.result.message` |
| `result_is_error` | Boolean | yes | `aelio.tool.result.is_error` |
| `result_reason` | Dict8 | yes | `aelio.tool.result.reason` |
| `source_metadata` | Binary | no | Versioned bounded typed codec for accepted resource/scope/span attributes and OTLP header fields, events/links; see below |
| `extra_attributes` | List<Struct{loc Int8, key Utf8, kind Int8, s Utf8, i Int64, d Float64, b Boolean, bytes Binary, json Utf8}> | yes | Non-promoted accepted attributes, typed, ordered (`loc`: 0 resource, 1 scope, 2 span); arrays/kvlists use typed JSON in `json` |

`source_metadata` preserves original types and presence (including int-versus-double), resource/scope schema URLs, dropped counts, trace state/flags, and bounded events/links after recursive validation and reserved-field filtering. It is decoded through a typed allowlisted projection, never exposed as an unfiltered blob to metadata readers. Parent span ID is validated empty, omitted physically and reconstructed empty on export; `aelio.case.id` is reconstructed from `trace_id`. `extra_attributes` is the convenient query projection of unpromoted attributes. CON-06 must cover accepted OTLP envelope fields as well as registry attributes; no claim of preserving rejected/unknown protobuf fields or original wire byte order. Enforce the full decoded-record cap across both projections.

The mapping-coverage test (CON-06) generates the list of registry fields and fails if any field is neither a column above nor routed into `extra_attributes`.

### `contents_v1`

`namespace_id FSB(16)`, `content_id FSB(16)`, `hash FSB(16)`, `sha256 FSB(32)`, `wire_schema_version Dict8`, `redaction_policy Dict32`, `kind Dict8`, `byte_len UInt32`, `body LargeUtf8` (exact canonical bytes, nullable only for an expired/suppressed metadata marker), `body_state Dict8` (`retained`, `expired`, `suppressed`), `first_accepted_seq UInt64`, `first_accepted_at Ts`, `expires_at Ts`, `storage_schema UInt16`.

Expiry hides the body immediately at read time. Physical purge rewrites it to a bodyless marker retaining full content identity, original digest, first acceptance and expiry. Keep that marker while any retained span references the key; GC proves no references at a fixed snapshot and rechecks the accepted watermark before removal. New references can extend metadata retention, never body TTL. A resend while metadata exists does not reset expiry or restore an expired body. After both metadata and all references are gone, a later valid emission may start a new retention lifecycle; this never overrides a permanent erasure tombstone. Return `expired` only with retained expiry evidence, otherwise `pending`/`missing`. This metadata is in segments, with a rebuildable locator, not an unbounded authoritative redb identity table.

### `content_observations_v1`

Required columns: `namespace_id FSB(16)`, `content_id FSB(16)`, `hash FSB(16)`, `wire_schema_version Dict8`, `redaction_policy Dict32`, `observation_id FSB(32)`, `accepted_seq UInt64`, `received_at Ts`, `service_name Utf8`, `service_instance_id Utf8`, `sdk_name Utf8`, `sdk_version Utf8`, `redacted Boolean`, `source_metadata Binary` (bounded typed resource/scope/log fields as above).

`observation_id = SHA-256("aelio.provenance.v1\0" ‖ content_id ‖ semantic_provenance_digest)`. The provenance digest includes accepted resource/scope attributes and redacted flag, excludes server receipt time and log transport timestamps. These are distinct provenance observations, not a count of model messages or exactly-once producer emissions: schema 0.2 provides no emission ID. A new provenance observation gets its own sequence and `inbox_content_observations` row, even when the body is a duplicate. New body and observation rows commit atomically with distinct sequences; publish/reclaim each table independently. Repeated provenance IDs after the retry window may exist physically; reads and compaction coalesce them before reporting provenance. Content references always use the full namespace/schema/policy/hash key.

## 8. `index.redb` — rebuildable acceleration (not backed up)

Can be deleted at any time; `aelioinfra index rebuild` recreates it from segments plus inbox. Every table records its proven `(catalog_generation, accepted_seq)` coverage; output and coverage commit atomically in `index.redb`. Completing the authoritative job afterward is idempotent. A generation-only watermark cannot cover new inbox data.

| Table | Key | Value |
|---|---|---|
| `case_segments` | `ns ‖ case_id ‖ segment_id` | `{rows u32, start_min u64, end_max u64}` |
| `case_summary` | `ns ‖ case_id` | `CaseSummaryV1` ([04](04-data-model.md) derived fields, revision, source seq) |
| `cases_by_last_seen` | `ns ‖ last_seen_ns BE ‖ case_id` | `()` (reverse-scanned for "most recent first") |
| `content_locator` | `ns ‖ schema_id ‖ policy_id ‖ hash` | `{segment_id, row_group u32, row u32, sha256[32], first_accepted_ns}` |
| `minute_rollup` | `ns ‖ minute u32 ‖ provider u32 ‖ model u32 ‖ env u32` | `RollupV1` (counts, exact sums, known-count denominators, latency histogram buckets) |
| `watermarks` | `&str` | `{generation u64, seq u64}` |

Case detail flow: `case_segments` → read those segments' row groups using the `trace_id` bloom filter plus inbox rows. If `case_segments` is not yet built for a generation, scan every authorized snapshot segment outside the index’s proven coverage, plus the indexed segments and inbox, using bloom filters. A stale summary time range must never exclude new or late facts. Apply the same fallback to content locators; failure to complete within budget is an explicit error, never a false `missing`. Report `index_watermark` accordingly.

Content availability is computed when data is read (from `content_locator`, inbox identity, tombstones, policy and expiry); it is never stored per reference. `pending` vs `missing` is derived from the span's `received_at` and the 15-minute window.

## 9. Inbox record codecs

`InboxSpanV1` mirrors `spans_v1` columns exactly (server fields included), with hashes as fixed arrays and dictionary columns as interned `u32`. `InboxContentV1` mirrors `contents_v1`; `InboxContentObservationV1` mirrors `content_observations_v1` and has its own inbox table and sequence. Limits: decoded span ≤ 4 MiB, content ≤ 8 MiB + 4 KiB; provenance metadata ≤ 256 KiB. Version 1 is frozen once T02 merges; new fields mean `V2` plus a decoder for both.

## 10. Recovery and rebuild order

| Lost item | Rebuild source |
|---|---|
| `index.redb` | All retained authoritative tables + inbox, including expired content metadata |
| Identity day tables | Recent `spans_v1.received_at`, `contents_v1.first_accepted_at`, `content_observations_v1.received_at` and inbox; respect original acceptance days |
| `catalog.redb` | Latest complete backup, then replay the committed recovery journal through a verified HEAD (§11.1); reconcile overlap, rebuild identities, then rebuild indexes |

Restore holds the destination owner lock from the start and fences the old writer before reading a final remote HEAD/cutting over. Reapply namespace, key, policy and erasure operations before serving any data. Reconcile backed-up inbox rows with replayed publications using exact table/sequence membership and stable record IDs; never drop an entire `[seq_min, seq_max]` interval because files can contain gaps. Remove backed-up inbox rows already owned by committed segments. Verify counts, digests and non-overlap, advance `next_seq` beyond the last remote reserved block, invalidate all browser sessions/cursors, then expose readiness. Reconstruct string interning from segment strings; external IDs never depend on newly assigned dictionary IDs. A missing backup, incomplete journal chain or unverifiable required object fails closed. Bucket listing alone is an inventory/repair aid, never an authority for adoption.

## 11. Object-store layout

```text
{prefix}/shard={shard_id}/
  spans_v1/day=YYYY-MM-DD/<uuid>.parquet
  contents_v1/day=YYYY-MM-DD/<uuid>.parquet
  content_observations_v1/day=YYYY-MM-DD/<uuid>.parquet
  catalog-backups/<yyyymmddThhmmss>-<backup_id>/{catalog.redb, manifest.json, COMPLETE}
  journal/operations/<operation_uuid>.json
  journal/HEAD.json
```

Enable bucket versioning, deny public access and use server-side encryption with a customer-managed key. The chosen backend must qualify conditional create/update, atomic object visibility and consistent reads; “S3-compatible” alone is not evidence. [object_store conditional operations](https://docs.rs/object_store/0.14.2/object_store/)

### 11.1 Committed recovery journal

This is a catalog recovery protocol, not an ingestion WAL or replicated ACK path. It is required in T04, before the pilot relies on object-store durability.

1. One metadata coordinator serializes publication, replacement/retirement, namespace/control changes and deletion journal operations. Persist a bounded prepared operation locally; validate exact input membership and deletion/policy epochs. Its record contains version, operation UUID, predecessor UUID/digest, monotonic recovery sequence, complete output descriptors/checksums, exact input IDs, policy/deletion epochs and replay data. Namespace creation and control-plane changes commit remotely before affected ingest may use them. Journal rate cards and complete namespace mappings (tenant/project IDs, service/environment strings and policy) too; replay can re-intern strings without changing namespace IDs. Never journal plaintext credentials.
2. Upload and verify every output first. Create the immutable operation object with `PutMode::Create`, then conditionally advance `HEAD.json` from the exact previous version to `{operation_id, digest, recovery_seq}`. This HEAD update is the remote commit boundary. Losing its response requires reading HEAD and resolving the outcome before retrying. A failed CAS fences the writer; it must not overwrite another head.
3. After remote commit, apply the idempotent operation in one immediate local catalog transaction and record its recovery sequence. Only then expose publication locally or report an admin operation complete. A crash between remote and local commit is recovered by replay, never abandonment. No redb transaction is held over network I/O. Ordinary accepts into existing namespaces continue independently; operations that change publication membership or policy serialize with the coordinator. A newly committed local deletion hides data immediately, then queues its remote operation; it cannot be reported disk-loss durable until remote commit.
4. Backup manifests record their applied recovery head/digest and pin their referenced segment closure. Restore follows only the chain reachable from the verified current HEAD back to that checkpoint. Uncommitted operation objects and uploaded files are excluded. Multi-output compaction replaces inputs atomically as one record; zero-output retention still has a committed retirement record. Never use file timestamps or `aelio.replaces` alone as commit proof.
5. GC excludes active jobs, locally/remote committed references, snapshots, retained backup closures and replay dependencies. Retain all journal records needed by every retained complete backup; journal pruning requires a newer verified checkpoint. Retired objects can be removed only when every supported restore can reconstruct without them (or retrieve a pinned version).
6. Reserve `accepted_seq` blocks remotely before issuing them (initial block size 1,000,000; prefetch one block). Persist the exclusive upper bound as a journal operation. Disk-loss restore skips beyond that bound to avoid reusing lost inbox sequences. Exhausting the reserved range during bucket outage refuses ingest visibly. Sequences are never row counts, and gap-free allocation is not promised.

Normal intact-disk restart resolves any prepared operation before maintenance or affected reads. A bucket outage may leave unrelated inbox ingestion available within budgets; ambiguous publication remains invisible until resolved. T04 must exercise every remote/local boundary and backend failure. Local-filesystem mode uses immediate local catalog commits and the fsync publication protocol; its backup is a complete pinned catalog-and-segment set and makes no remote-journal durability claim.

## 12. HTTP API v1 (consumed by your frontend and the built-in console)

The `/api/v1` contract is the product surface for the external frontend. Generate OpenAPI with `utoipa` at `GET /api/v1/openapi.json`; CI diffs it against a committed snapshot and fails on breaking changes. Breaking changes require `/api/v2`. Additive optional fields are allowed.

**Auth:** `Authorization: Bearer ark_…` (metadata reader) or `ack_…` (adds content read); browser console uses session cookies. CORS is off by default; `server.cors_allowed_origins` enables an explicit allowlist (no wildcard with credentials). Recommend the frontend calls this API from its own backend with a read key rather than shipping keys to browsers.

**Common envelope:**

```json
{
  "data": {},
  "meta": {
    "request_id": "0192c8e4-…",
    "catalog_generation": "48121",
    "accepted_watermark": "9811202",
    "projection_watermark": "9811150",
    "index_watermark": "9810990",
    "generated_at": "2026-10-21T10:15:02.113Z",
    "applied_filters": {"namespace_ids": ["ns_…"], "from": "…", "to": "…"},
    "warnings": [{"code": "index_lag", "message": "case index 8 s behind"}],
    "methods": {"llm_error_rate": "v1"},
    "next_cursor": null
  }
}
```

64-bit integers (sequences, timestamps in ns, token counts) are decimal strings; timestamps are also given as RFC 3339 strings. Metric objects use the shape in [05](05-queries-and-dashboards.md).

| Endpoint | Key parameters | `data` shape (abridged) |
|---|---|---|
| `GET /api/v1/namespaces` | — | `[{namespace_id, service_name, environment, project_id, first_seen, last_seen}]` |
| `GET /api/v1/overview` | `namespace_ids[]`, `from`, `to`, `step` (`1m`/`5m`/`1h`/`1d`), `group_by` (`provider`/`model`/`service`/`environment`) | `{series:[{key:{…}, points:[{t, llm_calls, tool_observations, errors, partial, latency_p50_ms, latency_p95_ms, ttft_p95_ms, tokens:{input:{sum,known_n,eligible_n}, …}}]}], totals:{metric objects}}` |
| `GET /api/v1/cases` | `namespace_ids[]`, `from`, `to`, `provider`, `model`, `has_error`, `capture_partial`, `session_id`, `sort` (`last_seen_desc` default), `limit` (50, max 500), `cursor` | `[{case_id, namespace_id, first_seen, last_seen, activity_state, llm_calls, tool_observations, errors, partial_captures, session_id, case_source, case_confidence_min, tokens, cost:{status, subtotal, currency, coverage}}]` |
| `GET /api/v1/cases/{case_id}` | `namespace_id` (required) | Case summary + `content_coverage` + `revision` |
| `GET /api/v1/cases/{case_id}/spans` | `namespace_id`, `limit`, `cursor` | `[{span_id, span_kind, start_ns, end_ns, start_time, duration_ms, timing_source, status_code, model…, usage…, tool…, inputs:[{hash, ordinal, availability}], outputs:[…], extra_attributes}]` |
| `GET /api/v1/cases/{case_id}/graph` | `namespace_id`, `max_nodes` (200) | `{nodes:[{id, kind, label, span_id}], edges:[{source, target, relation, provenance, confidence, evidence:[…]}], truncated, algorithm_version}` |
| `GET /api/v1/content/{hash}` | `namespace_id`, `wire_schema_version`, `redaction_policy` (all required) | `{hash, kind, byte_len, availability, body (JSON value, content-read role only), redaction_policy, first_accepted_at, expires_at, observations:[…]}` |
| `POST /api/v1/search` | `{namespace_ids, query, mode: "literal"\|"token", from, to, limit, cursor}` | `{hits:[{namespace_id, wire_schema_version, redaction_policy, hash, snippet, cases:[case_id…]}], exhaustive: bool, scanned_bytes}` |
| `POST /api/v1/query` | Structured query ([05](05-queries-and-dashboards.md) example) | `{columns:[{name,type,unit}], rows:[[…]]}`; `Accept: application/vnd.apache.arrow.stream` returns Arrow IPC |
| `GET /api/v1/health/data` | `namespace_ids[]`, `from`, `to` | Receipt counters, conflicts, unknown attributes by SDK version, missing/expired refs, lags |
| `GET/POST/DELETE /api/v1/admin/keys` | admin role | Key lifecycle; secret returned once on create |
| `POST /api/v1/exports` | Phase B; structured query, format (`jsonl`/`arrow`), optional content, `Idempotency-Key` | `{job_id, state}`; owner-scoped snapshot and budgets |
| `GET /api/v1/exports/{id}/download` | Owner scope; current permissions and deletion epoch rechecked | Authenticated stream; never a public bucket URL |
| `POST /api/v1/admin/deletions` | `Idempotency-Key` header | `{job_id, deletion_epoch, state}` |
| `GET /api/v1/jobs/{id}` | — | `{job_id, kind, state, progress, safe_error}` |

Cursors are opaque base64url, HMAC-SHA-256 signed with a server key, and contain `{v, filter_digest, sort_key, last_tuple, namespace_set_digest, deletion_epoch, issued_at}`. Phase A cursors use keyset pagination against live data (results can shift as data arrives; `meta.catalog_generation` tells the client). Frozen snapshots arrive in Phase C. Cursor TTL is 15 minutes; payload also binds the authenticated principal and policy epoch. Case sort tuples end in `(namespace_id, case_id)`; span tuples end in `(namespace_id, trace_id, span_id)`. Reject changed scope/policy/deletion epoch. JSON snippets are plain text; HTML/SVG consumers escape exactly once.

All time filters are UTC half-open `[from, to)`. Overview spans use `start_ns`; a case list includes cases with at least one span starting in the interval and reports whole retained-case totals explicitly. Search time bounds select referencing spans in that interval, then join their full content keys (including input/output/tool-definition/call/result references); they do not filter content by its first-acceptance day. Unreferenced content is excluded from this investigation search.

Export jobs use a registered read snapshot for at most five minutes, persist only fully completed artifacts and expose expiry/status/bytes/rows/checksum. Interrupted jobs fail explicitly; retries create a fresh snapshot. Download and every streaming chunk recheck permissions/deletion; invalidated artifacts are hidden and purged. Include schema/normalizer versions and content availability; metadata-only exports contain no bodies. API-02 covers both formats, cancellation, budgets, expiry and cross-tenant/deletion denial. Rate-card administration, scoped policy edits and backup status must receive concrete OpenAPI DTOs in T10 before their console controls are enabled; unsupported phase features are omitted, never fake-success stubs.

### Error codes

`{"error":{"code","message","request_id","retryable"}}`

| Code | HTTP | Retryable |
|---|---|---|
| `unauthenticated` | 401 | no |
| `forbidden` | 403 | no |
| `not_found` (also for other tenants' IDs) | 404 | no |
| `invalid_request` / `invalid_filter` | 400 / 422 | no |
| `cursor_invalid` / `cursor_expired` | 400 / 410 | no |
| `query_budget_exceeded` | 429 | yes (narrow the query) |
| `overloaded` | 429 / 503 + `Retry-After` | yes |
| `index_not_ready` | 503 | yes |
| `integrity_error` | 503 | no (operator) |
| `internal` | 500 | yes |

OTLP `partial_success.error_message` uses a bounded `;`-joined list of `code=count`: `schema_version_unsupported`, `required_field_missing`, `type_mismatch`, `enum_invalid`, `cross_field_invalid`, `forbidden_attribute`, `hash_mismatch`, `canonical_mismatch`, `span_conflict`, `content_conflict`, `event_time_out_of_window`, `limit_exceeded`.

## 13. Built-in console

Path `/console`. Rust (`maud`) server-rendered HTML, one hand-written CSS file (served with a content hash in the URL), inline SVG charts generated in Rust, and **no JavaScript required** for any function. An optional `console.js` of ≤ 150 lines of vanilla JS may add progressive enhancement only (auto-refresh toggle, local-time rendering, copy buttons). CSP: `default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; frame-ancestors 'none'`.

Screens: Overview, Cases, Case detail (timeline, spans table, content viewer, graph as layered SVG), Query (structured form, SQL in Phase C), Search, Data health, Admin (keys, retention, backups, deletions). The console calls the same internal facades as `/api/v1`; it has no private data path. It aims to be usable and clear; visual polish belongs to the separate frontend.

## 14. Configuration (`aelioinfra.toml`)

Reject unknown configuration keys. Validate cross-field window/budget invariants, TLS requirements and journal backend capabilities before readiness.

```toml
[server]
listen = "0.0.0.0:4318"            # or systemd socket activation (listenfd) when present
base_path = ""                     # optional prefix, no redirects
tls_cert = "/etc/aelioinfra/tls.crt"
tls_key = "/etc/aelioinfra/tls.key"
trusted_proxies = []
cors_allowed_origins = []
shutdown_drain_s = 3

[storage]
data_dir = "/var/lib/aelioinfra"
mode = "object_store"              # or "local" (dev/single host)
shard_id = "shard-0001"
quick_repair = true                # verify REL-02 restart budget with and without
disk_reserve_stop_pct = 20
disk_reserve_alert_pct = 30
cache_max_bytes = "400GiB"

[object_store]
url = "s3://aelio-prod-segments/v1"
region = "eu-west-1"
# credentials from the environment / instance role only

[ingest]
max_wire_bytes = "16MiB"
max_expanded_bytes = "32MiB"
max_records = 8192
admission_past_window = "24h"
admission_future_skew = "10m"
identity_window_days = 3
accept_unknown_aelio_attributes = true   # see 02 compatibility policy
supported_schema_versions = ["0.2"]
writer_group_max_ms = 5
writer_group_max_bytes = "4MiB"

[segments]
seal_max_age = "30s"
seal_max_bytes = "128MiB"
seal_max_rows = 500000
l1_min_files = 32
l1_max_age = "15m"

[query]
interactive_timeout = "15s"
export_timeout = "5m"
memory_global = "8GiB"
memory_per_query = "1GiB"
max_concurrent = 10
max_concurrent_per_tenant = 2
max_scan_bytes = "2GiB"
max_result_rows = 10000

[retention]
facts_days = 30
content_days = 7

[backup]
catalog_interval = "5m"
keep = 288
```

## 15. Self-observability metric names

Prefix `aelioinfra_`. Counters: `ingest_requests_total{signal,status}`, `ingest_records_total{signal,outcome}` (`accepted`, `duplicate`, `rejected`, `refused`), `ingest_rejections_total{code}`, `publication_failures_total{stage}`. Histograms: `ingest_commit_seconds`, `ingest_request_seconds{signal}`, `query_seconds{endpoint}`, `publication_seconds{stage}`. Gauges: `inbox_rows{table}`, `inbox_bytes`, `inbox_oldest_age_seconds{table}`, `segments{table,level}`, `catalog_bytes`, `index_lag_generations`, `oldest_snapshot_age_seconds`, `disk_free_ratio`, `backup_age_seconds`, `remote_recovery_point_age_seconds`, `startup_to_ready_seconds`. Tenant labels only where bounded by configuration; never case, span or content identifiers.
