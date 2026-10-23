# Spec index

Implement layouts from `docs/11-specifications.md`. This file is the lookup, not a second spec. If a note and doc 11 disagree, doc 11 wins unless the pinned registry disagrees with both.

## Dependencies (`docs/11` §1)

Toolchain 1.94.0, edition 2024. DataFusion 55.2.0 with default features off (`parquet` plus needed function groups). Arrow and Parquet 59.3.1 only — one major version. `object_store` 0.14.2 for remote segments, not for local durable publication. redb 4.4.0. Tokio 1.54. Axum 0.8.9 / hyper 1.12. tower-http 0.7. tokio-rustls 0.26.6 / rustls 0.23 (not 0.24). prost 0.14.4. opentelemetry-proto 0.33.1 with `gen-tonic-messages`, `trace`, `logs`. flate2 1.1 rust backend. serde_json 1.0.154. ryu-js 1.0. sha2 0.11. subtle 2.6. uuid 1.28 v7. postcard 1.1. rust_decimal 1.43. maud 0.27. utoipa 6.0. listenfd 1.x. toml 1.1. tracing 0.1.44, metrics, metrics-exporter-prometheus 0.18. fail 0.5 test-only. proptest 1.12. tantivy 0.27 behind a feature, Phase C only.

JCS is first-party in `infra-contract::canonical`.

## IDs (`docs/11` §2)

| ID | External | Internal |
|---|---|---|
| namespace | `ns_` + 32 hex | 16 random bytes |
| tenant / project | `tn_` / `pj_` + 32 hex | 16 bytes |
| trace / case | 32 hex | 16 bytes, equal in 0.2 |
| span | 16 hex | 8 bytes |
| span record | 32 hex | SHA-256 domain `aelio.span.v1\0` then 16 bytes |
| content short | `c_` + 32 hex | 16 bytes, producer, verified |
| content full | not exposed | 32-byte SHA-256 |
| content id | 32 hex | SHA-256 domain `aelio.content.v1\0` then 16 bytes |
| chain | `h_` + 32 hex | 16 bytes |
| segment, job, request | UUID string | UUIDv7 |
| accepted seq | decimal string | u64, monotonic, unique; reserved gaps allowed |
| API keys | `aik_` `ark_` `ack_` `adk_` + 32 hex, dot, base64url secret | key id 16 bytes; store SHA-256(secret) |

## redb and files

- Key rules and every `catalog.redb` table: `docs/11` §3–§4.
- Segment grouping, seal, metadata, `SegmentRec`: §5.
- Publication steps and snapshot visibility predicate: §6.
- Arrow columns for the three analytical tables: §7. Mapping test fails if a registry field is neither a column nor `extra_attributes`.
- `index.redb` tables and case-detail flow: §8.
- Inbox codecs: §9.
- Rebuild sources and exact overlap reconciliation: §10.
- Bucket layout and committed recovery protocol: §11–11.1.
- HTTP DTOs, cursors, error codes, OTLP partial-success codes: §12.
- Console path, CSP, screens: §13.
- `aelioinfra.toml` keys: §14.
- Metric names: §15.

## Arrow details that are easy to get wrong

- `environment` is non-null; missing environment is `""`.
- `output_hashes` null means absent; empty list means observed empty output.
- `start_time` timestamp is null when `start_ns` is outside the Arrow nanosecond range. `start_ns` is always kept as UInt64.
- `parent_span_id` is validated empty, omitted physically and reconstructed on export. Typed accepted OTLP metadata is retained in the bounded `source_metadata` codec.
- `extra_attributes` is a list of structs `{loc, key, kind, s, i, d, b, bytes, json}`. `loc` 0 resource, 1 scope, 2 span. Arrays and kvlists go in `json`. Ordered.
- `usage_raw` is a safe JSON string, not an open map.
- Dictionary widths in §7 are `Dict8` for bounded enums and `Dict32` for extensible strings. Dictionary IDs are never stable external identity.
- `contents_v1.body` is nullable `LargeUtf8`: exact canonical bytes while retained, null for an expired/suppressed metadata marker.
- Null, zero, false and empty array stay distinct in storage and in JSON.

## Config keys to implement in T00 validation

`server`: listen, base_path, tls_cert, tls_key, trusted_proxies, cors_allowed_origins, shutdown_drain_s.
`storage`: data_dir, mode `object_store|local`, shard_id, quick_repair, disk reserve percents, cache_max_bytes.
`object_store`: url, region; credentials from the environment only.
`ingest`: wire/expanded caps, max_records, admission windows, identity_window_days, accept_unknown_aelio_attributes, supported_schema_versions, writer group limits.
`segments`: seal age/bytes/rows, l1 file count and age.
`query`: timeouts, memory, concurrency, scan, result rows.
`retention`: facts_days, content_days.
`backup`: catalog_interval, keep.

Reject unknown keys rather than ignoring them, so a typo cannot silently disable TLS or backups. Record that choice in the T00 handoff if doc 11 does not already say it.

## Fixture roots

- Producer goldens: `contracts/aelioscope-0.2/` (schema, canonical JCS, seed vectors, envelopes, usage, streams, redaction, config, provider echo). Do not edit expected values.
- Digests: `docs/evidence/source-manifest.json`.
- New server cases: `fixtures/infra/` with explicit expected outcomes.
- Protobuf fixtures must be real serialized bytes from the producer or a pinned protobuf implementation, not only in-memory Rust structs.

## Decisions already made (do not relitigate during T00–T07)

ADRs 001–023 in `docs/10-decisions.md`. The ones that most often get “simplified” away:

- 004 / 016: bounded redb, window-checked identity-day tables, not 30 days of span identities.
- 006: conflicts preserve the original span; no Fable-style replacement.
- 007: content is a separate table; no cross-tenant dedup.
- 012: object storage is the segment durability tier from the pilot.
- 017: references are list columns.
- 018: cross-namespace segments, 30 s seal.
- 019: socket activation and ≤ 5 s ready.
- 020: accept unknown additive `aelio.*` inside bounds.

## Resolved review details

The final [readiness review](../docs/12-implementation-readiness.md) resolves parent export, full content identity, expiry/provenance, snapshot registration, stale-index fallback, recovery commit proof, pilot backup ownership and export ownership. Implement these contracts rather than reopening them silently. T00 can revise the design with measured evidence.

Remaining qualification decisions are measurements, customer hosting/volume/retention and separately authorized producer work. The 400 GiB cache is an upper config example, not retained local storage. T10 owns full repricing/admin/export behavior. Graph UI is T08. Unrestricted public launch requires the SDK changes; a restricted tenant qualification must be labeled explicitly.
