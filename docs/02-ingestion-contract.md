# Ingestion and producer compatibility

Authority order: pinned schema-0.2 registry and fixtures, this explicit receiver contract, then explanatory producer documentation. If these disagree, record the discrepancy and add a regression fixture before changing behavior. Do not silently broaden the contract based on an older Fable/OpenWit adapter.

## HTTP surface

`POST {base}/v1/traces` and `POST {base}/v1/logs` accept `application/x-protobuf`, identity encoding and bounded gzip. `Authorization: Bearer <ingest-key>` is mandatory. A configured base prefix must work without redirecting either route. Production requires HTTPS. Generic metrics and arbitrary application logs are outside this version.

Decode standard `ExportTraceServiceRequest`/`ExportLogsServiceRequest`. Traverse **all** resource groups, scopes and records. Preserve typed attributes, scope metadata and ordered arrays; reject duplicate attribute keys at each scope instead of collecting them into a last-wins map. Compile protobuf definitions that include `LogRecord.event_name`; the old OpenWit OTel dependency must not silently drop this field.

| Condition | Response | Storage rule |
|---|---|---|
| Valid records, including identical duplicates | 200 + matching serialized OTLP Export response, no partial_success | Only after durable commit for all accepted records |
| Empty valid export | 200 empty matching protobuf message | No data mutation necessary |
| Some permanent record errors | 200 + matching OTLP partial_success with rejected record count | Valid subset durably committed before response |
| Every record permanently invalid in an otherwise decodable envelope | 200 partial_success, count = all records | No invalid body persistence; safe diagnostic code |
| Malformed protobuf/gzip or invalid envelope | 400 + protobuf google.rpc.Status | No acceptance |
| Unsupported media type/encoding | 415 | No acceptance |
| Missing/bad key, forbidden scope | 401/403 | No acceptance; SDK latches auth failure |
| Byte/record/depth cap exceeded | 413 | Reject entire request before commit |
| Tenant quota / admission pressure | 429 + numeric Retry-After | Reject before commit |
| Durable store unavailable, disk reserve exhausted, transient commit error | 503 + numeric Retry-After | Never claim acceptance; a timed-out commit may have succeeded, so retry must be safe |

Error responses on OTLP routes use protobuf Status, not the JSON format of the dashboard API. Keep safe error text bounded to 1 KiB. Do not return a 202/custom JSON “queued” response. Partial success is not retried by these SDKs; reject only permanent record faults with partial_success, never transient overload. For retry responses use the statuses both exporters support: 429/502/503/504 (they also retry 408/network failures). Do not depend on retries of 500 or 413. The standard requires signal-specific protobuf responses and partial-success handling. [OTLP specification](https://opentelemetry.io/docs/specs/otlp/)

Initial limits: 16 MiB transmitted body, 32 MiB expanded body, 8,192 records/request, 128 attributes/scope, 8 MiB/content body, 256 KiB/noncontent attribute value, JSON depth 64, 4,096 hashes/span list, 4 MiB expanded typed span. Check bytes while streaming and reserve a global decode budget before allocation. Check actual decoded expansion as well as wire size. A request below the wire cap can still exceed memory caps. Roll out limits only after real SDK batch-size compatibility tests.

**Producer integration blocker:** the existing SDKs batch by envelope count, not encoded request bytes. Either prove the agreed client configuration always fits these limits or add byte-aware, record-boundary request splitting to both SDKs in a separately authorized producer change. A single too-large record must generate a visible client drop diagnostic, not endless retry. Never count a server 413 as successfully ingested. This documentation task does not modify the SDKs.

**SDK retry budget and server restarts.** Both exporters (`exporter.py:324-348`, `exporter.ts:237-267`) make 3 attempts with 100–400 ms jittered backoff inside a `3 × export_timeout` deadline (15 s by default), then drop the batch from a volatile queue. When connections are **refused**, all three attempts finish in well under a second. A server restart that closes the listening socket therefore loses customer data even if it lasts one second. When the server answers 503 with `Retry-After`, the SDK waits up to the deadline. Hence REL-02: keep the socket accepting across restarts (systemd socket activation) or front the service with a proxy that answers 503 + `Retry-After`, and reach readiness within 5 s.

**Producer change request (one combined, separately authorized SDK change; required for unrestricted public Gate L):**
1. Byte-aware, record-boundary request splitting below the receiver's wire limit.
2. A longer bounded retry window (for example 60 s total, exponential backoff, honoring `Retry-After`) for 408/429/502/503/504 and connection errors.
3. Visible client diagnostics for oversized single records and for partial-success rejections by code.

A restricted named-tenant release may instead pin a documented SDK configuration and pass ING-04 plus REL-02 for its full workload; label that qualification restricted, not general SDK compatibility. Longer retry tolerance and oversize diagnostics must be tested, not assumed from socket activation.

## Authentication and namespace

An ingest key resolves to server-owned `(tenant_id, project_id, permissions, allowed_namespaces, policy)`. SDK attributes cannot select tenants or projects. Namespace is the collision-free tuple `(tenant_id, project_id, service.name, deployment.environment.name-or-empty)`, encoded with lengths, never delimiter concatenation. Validate/bound service and environment strings and admit only allowed/new namespaces within project quota. `service.instance.id` identifies a runtime; it is not tenant identity and must not split an explicit case across restarts.

Keep ingestion keys separate from read/content/admin credentials. Enforce namespace on lookups, caches, catalogs, indexes, exports and backups, not just HTTP handlers.

## Observed fields and semantics

Every resource requires service name, instance ID, schema version `0.2`, SDK name/version/language, content-capture boolean and redaction-policy identity. Every span requires `aelio.span.kind`, capture layer, timing source, case identity/source/confidence, capture-partial flag and timing. The pinned registry enumerates exact types and optional fields.

Required cross-field checks:

- Nonzero 16-byte trace ID and 8-byte span ID; empty parent; `aelio.case.id` equals trace hex. Reserved span kinds are not accepted as implemented kinds. Lowercase hex is the presentation form.
- `end_ns >= start_ns`; integer nanoseconds preserved exactly. Live admission requires timestamps representable in the configured event-time window; reject out-of-window records before partitioning. Preserve UInt64 values and use checked timestamp promotion in storage readers. JSON APIs return 64-bit timestamps/counts as decimal strings where precision would otherwise be lost.
- LLM measured timing, wire capture, provider/API/model and stream flag. Output references required on valid nonpartial success; empty output array can be legitimate. Partial reason present exactly when partial is true. Do not confuse generation `length`/`incomplete` with incomplete capture.
- Tool reconstructed timing, name, call ID, requesting LLM span and call-message hash. Observed result requires result-message hash; not-observed requires one of TTL/shutdown/capacity and omits result/error flag. Not-observed is not a failed tool execution.
- Successful captured LLM attempts use UNSET, failures ERROR with safe error.type. OTel UNSET is not a business-success label. Error status on a complete streamed provider failure is independent of partial capture.
- Retry index/source are paired; do not manufacture retry index zero or a retry predecessor.
- Usage reported/absent rules, nonnegative integers (not booleans), finite numeric values and TTFT only on streams. Absent usage carries no normalized counts/raw usage. Unknown remains null.
- Reject forbidden `aelio.cost`, `aelio.outcome`, `aelio.variant`, `aelio.intent`, `aelio.terminal` prefixes at resource, scope, span, event/link and log scopes. Do not accept a forbidden field by nesting it inside another OTLP attribute map.

## Schema compatibility policy

A rejected record is dropped by the SDK, not retried. A strict "reject anything unknown" rule would therefore turn every additive SDK release that reaches customers before the server into silent data loss. The receiver applies this policy instead (CON-07):

| Situation | Behavior |
|---|---|
| `aelio.schema_version` not in `ingest.supported_schema_versions` | Reject records (`schema_version_unsupported`); release process requires server support **before** any SDK emits a new version |
| Known field with wrong type, enum value or cross-field violation | Reject record (permanent) |
| Unknown `aelio.*` attribute, not under a forbidden prefix, within a supported version | Accept; preserve typed in `extra_attributes`; count per `(sdk_name, sdk_version, key)` on the data-health view. Bounded to 32 unknown attributes/span and 4 KiB per value; beyond that, reject (`limit_exceeded`) |
| Reserved field (e.g. `aelio.user.hash`) | Accept only when the registry/project policy permits; otherwise drop the attribute and count it, without rejecting the span |
| Unknown non-`aelio` attributes | Accept within the same bounds into `extra_attributes` |
| Reserved span kinds (`agent`, `handoff`, …) | Reject until a contract version implements them |

Promoting a new attribute to a typed column is an additive storage migration plus a registry update; previously stored `extra_attributes` values remain readable. Do not dump arbitrary unknown payloads onto disk "for debugging"; the bounds above apply.

## Content validation and identity

`event_name = aelio.content`. Body is an OTLP string containing already-redacted canonical JSON, not a protobuf object/map. Require content kind `message` or `tool_defs`, redacted flag, UTF-8 byte count and schema version. Parse with duplicate-key detection and JCS-compatible number handling; reject invalid Unicode/nonfinite values. Compare exact UTF-8 bytes with canonical re-encoding and validate the message/part shape. SHA-256 of those bytes, first 32 lowercase hex digits prefixed `c_`, must equal the producer hash. Arrays and code points keep their order/identity. Plain `serde_json` key sorting is not sufficient JCS conformance. [RFC 8785](https://www.rfc-editor.org/info/rfc8785/)

Internally retain the full SHA-256 and byte length, then compare bytes on a short-hash collision. Key content by `(namespace, schema_version, redaction_policy, c_hash)`. Equal hash/body in different tenants remains separate storage/access identity; no cross-tenant existence oracle. Store per-emission provenance separately when the same body is observed under different resources/redacted flags. Those metadata differences are not body-hash collisions.

Never re-redact a canonical body in place while retaining its hash. A server policy may reject/withhold the body or create a separately identified display projection. The validated body remains identical to its hash while retained. Do not export provider credentials, URLs/media bytes, hidden reasoning or raw error messages. Public/provider-visible redacted reasoning is content, not evidence of tool execution.

## Record deduplication and conflicts

Span identity: `(namespace, trace_id, span_id)`. Content identity as above. Each accepted span gets a deterministic semantic digest over all stored source fields/resource/scope metadata; ignore protobuf field ordering and transport-only fields, preserve list order. Server receive timestamps and batch IDs are excluded. Store the digest with a stable record ID in the same transaction as the row.

Identical repeated span: count duplicate receipt, do not add tokens, rows or analytics jobs. Changed source data under the same span identity: preserve the original observation, reject the conflicting new span and record a bounded digest-only conflict diagnostic. Schema 0.2 defines no span correction protocol. Fable's revised-event behavior must not be imported blindly. Future explicit corrections require a new contract and audit trail.

Content duplicate: compare canonical bytes/full digest, preserve one logical body plus distinct provenance. Use the stable provenance ID and separate inbox table in [11 §7](11-specifications.md); retries are not reliable emission counts. Hash conflict: reject incoming record and expose conflict health. Never overwrite. Concurrent duplicates and retries after lost responses must resolve under the writer transaction; an in-memory cache is not the authority.

Dedup identity is kept in a bounded window, not for the life of the data. Live admission accepts span start times within `[now − 24 h, now + 10 min]` (configurable); identity entries live in three acceptance-day tables by default. Enforce the retention/window inequality in [11 §4](11-specifications.md), including clock rollback and wider admission settings. This detects retries retaining their original event time exactly while admissible ([03](03-storage-architecture.md), [11 §4](11-specifications.md)). Older spans are rejected with `event_time_out_of_window`; administrative backfills use a separate importer that deduplicates against segments (Phase C). Content identity-window misses consult retained content metadata before acceptance; a retry never resets first acceptance/expiry or resurrects an expired body. Bodyless expiry markers and distinct provenance rows follow [11 §7](11-specifications.md); analytics never count physical content rows. Permanent erasure tombstones override all replay and imports.

## Asynchronous joins and availability

Accept a valid span even when referenced content/requesting spans are missing. Enforce local shape synchronously; perform cross-record checks as idempotent jobs. SDKs export signals separately; network order is not a transaction boundary.

Reference states are `available`, `pending`, `missing`, `suppressed`, `expired`, `deleted`, `conflict`, `forbidden`. `suppressed` means SDK capture disabled or server storage policy withheld; `forbidden` means the current reader lacks content permission, without revealing existence. `pending` becomes `missing` after an initial 15-minute observation window, but later content can resolve it. `deleted` cannot be resurrected by a retry. Keep reasons and timestamps.

Seven-day content retention is based on original content acceptance, not a promise that all recent spans have content. A running SDK can suppress retransmission indefinitely after acknowledgment, so a new span may reference an expired body. Display `expired`, not a receiver bug or an invented reconstruction. Retention/rehydration guarantees would require a producer protocol change. Referential retention policies may instead extend retention from observed references, but must be opt-in and explicitly bounded; they are not the default.

Case chain hashes/previous response IDs are evidence for later reconciliation, not global identifiers. Scope chain candidates by namespace/provider/API/redaction/schema compatibility; retain ambiguity and bounded candidate sets. Do not merge cases merely because users share a prompt. Initial launch provides local cases and candidate links; automatic cross-runtime merging is deferred. Session ID alone never merges cases.
