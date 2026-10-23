# Data model and indexes

Wire schema version, stored schema version, normalizer version, graph version, pricing version and index version are separate identifiers. A new server algorithm must not rewrite source evidence or pretend the producer sent its result.

## Common types and identity

`namespace_id` is a server-generated opaque ID for the tuple in [02](02-ingestion-contract.md). All tables also carry tenant/project identity in their authorized provider context. Store trace/case IDs as fixed 16-byte binary, span IDs as fixed 8-byte binary and SHA-256 as 32 bytes. External APIs use lowercase hex/prefixed strings. Content `c_` hashes have a 16-byte digest payload but retain full internal SHA-256 for collision detection.

Nanoseconds use UInt64 in the source record; only values representable by the chosen Arrow `Timestamp(Nanosecond, UTC)` range may be promoted to a timestamp column. Validate before casting; keep the original integer. Durations are checked UInt64 differences. Token counts are optional UInt64, money is Decimal128(28, 12) with checked arithmetic and half-even display rounding, and confidence/TTFT are finite Float64. Null, zero, false and empty arrays remain distinct. API money is a decimal string.

Keys use versioned length-prefixed binary components and big-endian integers where lexicographic range order matters. No JSON/delimiter string keys for identity. Every disk record codec is versioned and independently bounded before allocation.

## Authoritative analytical tables

### `spans_v1`

One row per accepted `(namespace_id, trace_id, span_id)`. `case_id = trace_id` for Aelioscope 0.2. Flatten useful resource fields. The physical `source_metadata` codec preserves accepted typed resource/scope/span attributes and OTLP metadata; `resource_attributes`/`scope_attributes`/`span_attributes` below are logical projections, not additional physical columns. Validate an empty parent and reconstruct it on export. The exact schema is [11 §7](11-specifications.md).

| Column group | Columns / source | Nullability / rule |
|---|---|---|
| Server envelope | `record_id`, `namespace_id`, `accepted_seq`, `received_ns`, `wire_schema_version`, `storage_schema_version`, `normalizer_version`, `source_digest` | Required; record_id stable through compaction |
| Resource | `service_name`, `service_version`, `environment`, `service_instance_id`, `sdk_name`, `sdk_version`, `sdk_language`, `content_capture`, `redaction_policy` | Registry-required fields nonnull; absent environment grouped as empty string |
| Scope | `scope_name`, `scope_version`, typed `scope_attributes` | Retain observed values; no assumed SDK version substitution |
| OTLP | `trace_id`, `span_id`, `parent_span_id`, `span_name`, `otel_kind`, `status_code`, `status_message`, `start_ns`, `end_ns`, `duration_ns` | Parent must be empty; status_message follows safe contract, not arbitrary error payload |
| Capture | `span_kind`, `capture_layer`, `timing_source`, `capture_partial`, `capture_reason`, `server_address`, `http_status`, `error_type` | Preserve independent failure/capture/timing facts |
| Case | `case_source`, `case_confidence`, `case_key`, `session_id`, reserved `user_hash` if permitted | No inferred user/task ID |
| Model | `llm_provider`, `llm_api`, `request_model`, `response_model`, `response_id`, `previous_response_id`, `request_stream` | Required LLM fields nonnull for llm; null for tools |
| Parameters | `temperature`, `top_p`, `max_tokens`, `tool_choice`, `prompt_id`, `prompt_version` | Optional observed values |
| Responses | `finish_reason`, `finish_reason_raw`, `response_status`, `ttft_ms`, `tool_calls_count` | Independent from business outcome |
| References | ordered `input_hashes`, optional ordered `output_hashes`, `tool_defs_hash`, `chain_parent`, `chain_self`, ordered `chain_alternatives` | Arrow lists; missing output differs from empty output |
| Retry | `retry_attempt`, `retry_source` | Both present or both absent; no invented predecessor |
| Usage | `usage_status`, `input_tokens`, `output_tokens`, `cache_read_tokens`, `cache_write_tokens`, `reasoning_tokens`, `usage_raw` | Input is uncached; output already includes reasoning; raw is safe JSON string |
| Tool | `tool_name`, `tool_call_id`, `requested_by_span_id`, `call_message_hash`, `result_status`, `result_message_hash`, `result_is_error`, `result_reason` | Required/absent pairs from registry |
| Extension preservation | typed `resource_attributes`, `span_attributes`, approved events/links | Versioned typed encoding; not arbitrary raw JSON passthrough |

The pinned field registry is the exhaustive mapping source. Implement a mapping-coverage test: every allowed source field must be either a promoted column or losslessly preserved approved attribute. `requested_by_span_id` joins on namespace **and case**; a span ID is not globally unique.

### `contents_v1`

One logical retained body per `(namespace_id, wire_schema_version, redaction_policy, content_hash)`. Columns: stable content ID, short hash, full SHA-256, kind, canonical body UTF-8, byte count, first acceptance sequence/time, expiry time and storage schema. After body expiry, retain a bodyless metadata marker while retained references exist; retries cannot renew its TTL. The marker and admission lookup rules are in [11 §4 and §7](11-specifications.md). Canonical bodies stay separate from span Parquet so ordinary counts/latency queries cannot accidentally read prompts. Keep redacted-at-observation flags and SDK/resource provenance in distinct `content_observations` keyed by the stable provenance ID in 11; two identical bodies may have different redaction histories. Content hash equality alone is not provenance equality.

For lookup, the rebuildable `content_locator` in `index.redb` maps each content key to `(segment_id, row_group, row)`; the inbox identity window covers unpublished bodies. `contents_v1` uses small row groups (≤ 1,024 rows or 8 MiB) with page/offset indexes and a hash bloom filter, so a point read touches at most a few MiB ([11 §5](11-specifications.md)). T04 benchmarks this against the case-detail target; an immutable blob-pack layout is the fallback and needs its own publication protocol.

### Content references (no separate reference table)

References stay as ordered list columns on `spans_v1` (`input_hashes`, `output_hashes`, `tool_defs_hash`, `call_message_hash`, `result_message_hash`). Each LLM span carries its **entire** input history (`recorder.py:216`), so a per-reference row table grows quadratically with conversation length; at the launch envelope with 40-message histories, forward plus reverse rows would be ≈ 700 M/day. Instead:

- **Availability** of a reference is computed when data is read from the content locator, inbox identity, tombstones, policy and expiry. It is never stored per reference, so late content resolves itself with no job.
- **Reverse lookup** (hash → spans), used for "cases referencing this content" and deletion impact, checks every reference column (input, output, tool definitions, call and result). A bloom filter on input hashes prunes only the input branch; it cannot prove absence from the other branches. Scan other columns or add tested bloom filters for each branch, then union distinct scoped matches. Deletion is rare and asynchronous; search results bound the number of referencing cases returned.
- Order and repeats are preserved by the list itself.

### `conflict_diagnostics_v1` and receipts

Store safe code, namespace, signal, identity digest, existing/incoming full digests, receive time, count and first/last occurrence. Never persist rejected content or authentication headers. Coalesce repeat diagnostics and enforce a size/rate cap. Receipt counts distinguish records received, accepted new, identical duplicates, permanently rejected and temporarily refused. Request-level and record-level metrics must not be confused.

## Operational tables in redb

Exact definitions and byte layouts are in [11 §4 and §8](11-specifications.md). The split:

| File | Tables | Size driver |
|---|---|---|
| `catalog.redb` (authoritative) | meta, dictionaries, tenants/projects/namespaces, API keys, sessions, `inbox_spans`/`inbox_contents`/`inbox_content_observations`/`inbox_published`, `span_ident_d{day}`/`content_ident_d{day}`, segments, flush/compaction jobs, derived-work jobs, tombstones, rate cards, backups, admin audit | Inbox backlog plus three acceptance-day tables (34.6–51.8 M span identities plus content/provenance identities; T00 measures full footprint) |
| `index.redb` (rebuildable) | `case_segments`, `case_summary`, `cases_by_last_seen`, `content_locator`, `minute_rollup`, watermarks | Cases × segments touched, unique content keys, rollup buckets |

The earlier design kept all 518 M span identities for 30 days plus per-reference rows in one authoritative redb file. That layout would have made acceptance transactions, retention deletes, backups and restart repair scale with total retained data. The bounded identity window is exact for admissible retries retaining the original event time (see [02](02-ingestion-contract.md)). Dedup does not authorize changing an old span’s event time after the window. Case membership comes from `case_segments` plus the `trace_id` bloom filter, not a per-span index.

## Derived tables

`case_summary_v1`: namespace/case, revision, source watermark, first/last observed times, counts by kind/status, capture completeness counts, content coverage, optional session ID, known usage sums and component coverage, priced subtotal and coverage, graph/variant version, activity state. Activity states are `active`/`quiescent`; they do not mean success/completion. Default 15-minute inactivity window is a display policy, reversible on late arrival.

`case_edges_v1`: namespace/case, source/target record IDs, typed relation, observed/declared/inferred provenance, rule version, confidence, evidence record IDs and unresolved reason. Explicit `requested_by` supports an LLM-to-tool edge. Time ordering is a separate `observed_before` edge, not a causal dependency. Candidate cross-case links live in a separate table with candidate count; source case IDs remain unchanged.

`span_cost_v1`: span ID, rate-card version/effective interval, currency, per-component exact decimal amounts, subtotal, status `known`/`partial`/`unknown`, missing components and derivation version. Never set source `aelio.cost.*` attributes.

`minute_rollup_v1`: namespace/time bucket/provider/model/deployment with counts, exact sums and corresponding known-count denominators. Do not roll up case cardinality by summing daily distinct counts. Do not average precomputed p95s. Quantile sketches, if introduced, need a version, error characterization and explicit approximate labeling.

`case_projection_v1` and graph revisions are rebuildable from retained spans/content. Retention can make future reconstruction less complete; preserve the source watermark and evidence version of existing projections and disclose the limit.

## Index policy

1. Always: bounded exact identity window, case→segment index, content locator, table/day manifest with per-segment namespace lists, event-time min/max, sorted Parquet statistics with page index, bloom filters on `trace_id`, `input_hashes` elements and content `hash`. Verify actual bytes/files pruned.
2. Dashboard filters: promote low/medium cardinality dimensions (provider, model, service, environment, deployment, kind, error type). Use dictionaries where cardinality measurements justify it.
3. Arbitrary high-cardinality span/case IDs: exact catalog lookup; do not create a separate Parquet partition for each case/model/user.
4. Text: indexed extracted redacted text keyed by stable content ID and source version, scoped per namespace/policy. A tokenizer change creates a new index generation. A missing index falls back within scan limits or returns `index_not_ready`; it never returns a silently incomplete exact result.
5. Vectors/graph acceleration: optional later VSS sidecar; not a source of analytical totals.

## Schema evolution and retention

Add nullable columns with explicit version metadata; read older segments with null projection, never invented zero values. Breaking type/meaning changes create a new physical version and adapter. Migrations run offline against a consistent backup/copy first; startup must not silently rewrite unknown newer schemas.

Event retention uses server policy and validated source event time, with clock-skew/admission rules. Content TTL uses first acceptance as documented. Erasure first publishes durable tombstones/deletion epoch, then rewrites affected files and removes old pinned references as allowed. Retention operations update all exact indexes and invalidate projections/search. Handle orphan content with explicit grace rather than permanent reference counts that can leak bodies forever.
