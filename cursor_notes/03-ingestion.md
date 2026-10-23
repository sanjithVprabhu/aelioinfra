# Ingestion contract

Authority: pinned registry and fixtures, then `docs/02-ingestion-contract.md`, then producer prose. Disagreements get a written discrepancy and a regression fixture before behavior changes.

## HTTP

`POST {base}/v1/traces` and `POST {base}/v1/logs`.

- Body: `application/x-protobuf`, identity encoding, bounded gzip (`flate2` rust backend).
- `Authorization: Bearer <ingest-key>` required.
- Decode `ExportTraceServiceRequest` / `ExportLogsServiceRequest`. Walk every resource, scope and record. Preserve typed attributes, scope metadata and array order.
- Responses on these routes are protobuf, including `google.rpc.Status` for errors. Safe error text ≤ 1 KiB.
- Empty valid export: 200, empty matching protobuf, no mutation.
- Valid records: 200 and the matching OTLP export response with no `partial_success`, only after the durable commit of every accepted record.
- Some records permanently invalid: 200 + `partial_success` with the rejected count, after the valid subset is committed. SDKs do not retry partial success.
- Every record permanently invalid: 200 partial_success, count = all, no invalid body stored.
- Malformed protobuf/gzip or invalid envelope: 400, nothing stored.
- Bad media type or encoding: 415.
- Missing/bad key: 401. Forbidden scope: 403. SDKs latch auth failure until the process restarts, so key rotation must overlap and must not flap.
- Over caps: 413 for the whole request, before commit. Do not expect the SDK to retry 413 or 500. A single oversized record must be a visible client drop, not an endless retry. Never count a 413 as ingested.
- Quota or admission pressure: 429 + numeric `Retry-After`, before commit.
- Store down, disk reserve exhausted, transient commit error: 503 + numeric `Retry-After`. A timed-out commit may have succeeded; retry must be safe.
- Retryable statuses the exporters actually retry: 408, 429, 502, 503, 504, plus network failures.

`partial_success.error_message` is a bounded `;`-joined `code=count` list:

`schema_version_unsupported`, `required_field_missing`, `type_mismatch`, `enum_invalid`, `cross_field_invalid`, `forbidden_attribute`, `hash_mismatch`, `canonical_mismatch`, `span_conflict`, `content_conflict`, `event_time_out_of_window`, `limit_exceeded`.

## Limits (enforce while streaming; also check decoded size)

| Cap | Value |
|---|---|
| Wire body | 16 MiB |
| Expanded body | 32 MiB |
| Records / request | 8,192 |
| Attributes / scope | 128 |
| Content body | 8 MiB |
| Non-content attribute value | 256 KiB |
| JSON depth | 64 |
| Hashes per span list | 4,096 |
| Expanded typed span | 4 MiB |
| Unknown attributes / span | 32, each ≤ 4 KiB |
| Global in-flight requests | 32, and 4 per tenant, with byte reservation before decode |
| Decode reservation | 1 GiB global |
| Writer queue | 128 MiB, tenant-weighted fairness |

Roll these out only after SDK batch compatibility tests. The current SDKs batch by envelope count. Unrestricted public Gate L needs the producer changes in doc 02. A proven named-tenant client configuration is a restricted release. That producer change is separately authorized and is not part of this repo’s first tasks.

## Auth and namespace

An ingest key maps to `(tenant_id, project_id, permissions, allowed_namespaces, policy)`. Namespace is `(tenant_id, project_id, service.name, deployment.environment.name or empty)`, encoded with length prefixes. `service.instance.id` is a runtime, not a tenant, and must not split an explicit case across restarts.

Keys: ingest `aik_`, metadata read `ark_`, content read `ack_`, admin `adk_`. Wire form `<prefix><key_id_hex>.<secret_base64url>`. Store SHA-256 of the 32-byte secret. Compare with `subtle`. Show the secret once.

Enforce namespace on lookups, caches, catalogs, indexes, exports and backups, not only on the HTTP handler.

## Required fields and cross-checks

Every resource: service name, instance id, schema version `0.2`, SDK name/version/language, content-capture bool, redaction-policy id.

Every span: kind, capture layer, timing source, case id/source/confidence, capture-partial, start and end.

- Nonzero 16-byte trace id and 8-byte span id. Empty parent. `aelio.case.id` equals trace hex. Reserved kinds (`agent`, `handoff`, `retrieval`, `embedding`, `guardrail`, `chain`) are rejected until a contract version implements them.
- `end_ns >= start_ns`. Keep integer nanoseconds. Only promote to Arrow `Timestamp(Nanosecond, UTC)` when the value is in range; otherwise keep the integer and null the timestamp column. JSON APIs emit 64-bit counts and timestamps as decimal strings.
- LLM: measured timing, provider/api/model, stream flag. Output references required on valid non-partial success; an empty output array is legitimate. Partial reason present exactly when partial is true. `length` / `incomplete` finish reasons are not incomplete capture.
- Tool: reconstructed timing, name, call id, requesting LLM span, call-message hash. `observed` requires result-message hash. `not_observed` requires one of TTL/shutdown/capacity and omits result and error flag. Not-observed is not a failed tool execution.
- Successful captured LLM attempts use OTel UNSET. Failures use ERROR with a safe `error.type`. UNSET is not business success. A complete streamed provider failure can be ERROR and still not be partial capture.
- Retry index and source are paired. Do not invent retry index 0 or a predecessor.
- Usage: `reported` or `absent`. Counts are nonnegative integers, not booleans. Finite numbers. TTFT only on streams. Absent usage has no normalized counts and no raw usage. Unknown stays null.
- Reject forbidden prefixes at resource, scope, span, event, link and log, including when nested inside another attribute map.

## Compatibility (CON-07)

| Situation | Behavior |
|---|---|
| `aelio.schema_version` not in `ingest.supported_schema_versions` | Reject `schema_version_unsupported`. Ship server support before any SDK emits a new version. |
| Known field, wrong type, enum, or cross-field rule | Permanent reject |
| Unknown `aelio.*` not under a forbidden prefix, within a supported version | Keep typed in `extra_attributes`. Count per `(sdk_name, sdk_version, key)`. Over 32 attrs or 4 KiB → `limit_exceeded`. |
| Reserved field such as `aelio.user.hash` | Accept only if registry/project policy allows; otherwise drop the attribute, count it, do not reject the span. |
| Unknown non-`aelio` attributes | Same bounds, into `extra_attributes`. |

Promoting a field to a typed column is an additive migration. Old `extra_attributes` values stay readable. Do not dump unbounded debug payloads.

## Content

`event_name = aelio.content`. Body is an OTLP string of already-redacted canonical JSON.

Require kind `message` or `tool_defs`, redacted flag, UTF-8 byte count, schema version. Parse with duplicate-key detection and JCS number rules. Reject invalid Unicode and nonfinite numbers. Re-encode and compare exact UTF-8 bytes. SHA-256 of those bytes, first 16 bytes as 32 lowercase hex with prefix `c_`, must equal the producer hash. Retain the full SHA-256 and compare bytes on a short-hash collision.

Content key: `(namespace, schema_version, redaction_policy, c_hash)`. Same bytes in another tenant are a different object. No cross-tenant existence oracle. Same body under a different resource or redacted flag keeps one body and separate provenance in `content_observations`.

Never re-redact a stored body in place while keeping its hash. A policy may reject or withhold the body, or build a separately identified display projection. Do not store provider credentials, media bytes, hidden reasoning, or raw error messages. Public redacted reasoning is content, not proof of tool execution.

## Dedup and conflicts

Span identity: `(namespace, trace_id, span_id)`.
Each accepted span gets a semantic digest over stored source fields, resource and scope. Ignore protobuf field order and transport-only fields. Preserve list order. Exclude server receive time and batch id. Store digest and stable `span_record_id` in the same transaction.

`span_record_id = SHA-256("aelio.span.v1\0" ‖ ns ‖ trace ‖ span)[..16]`.
`content_id` hashes the domain, namespace, length-prefixed schema/policy UTF-8 strings and short hash per doc 11 §2. Never derive it from catalog-local dictionary IDs.

Identical span: count a duplicate, do not add tokens, rows, or analytics jobs.
Changed payload under the same identity: keep the original, reject the new span, store a bounded digest-only conflict diagnostic. No span-correction protocol in 0.2.
Content duplicate: one body plus provenance.
Hash conflict (same short hash, different full digest or bytes): reject the incoming record, expose conflict health, never overwrite.

The writer transaction is the authority. An in-memory cache is not.

Span identity tables default to three acceptance days; enforce `(days − 1) × 24 h > past + future` and clock rollback handling before rotation. Content-window misses consult retained metadata; retries do not renew first acceptance/expiry. Bodyless expiry markers and separate provenance inbox rows follow doc 11 §7. Analytics never count physical content rows.

## Joins that happen later

Accept a valid span when referenced content or the requesting span is missing. Local shape is synchronous. Cross-record checks are idempotent jobs.

Reference states: `available`, `pending`, `missing`, `suppressed`, `expired`, `deleted`, `conflict`, `forbidden`.

- `suppressed`: capture disabled or server policy withheld the body.
- `forbidden`: this reader lacks content permission. Do not reveal existence.
- `pending` becomes `missing` after 15 minutes from the span receive time, but later content can still resolve it. There is no stored per-reference row to update.
- `deleted` is final.
- `expired`: content TTL is from first acceptance (default 7 days), not from the newest span that cites it. Show expired. Do not reconstruct the body.

Case chain hashes and previous response ids are evidence for candidate links, scoped by namespace, provider, API, redaction and schema. Keep ambiguity and a bounded candidate set. Do not merge cases because users share a prompt. Session id never merges cases. Automatic cross-runtime merge is deferred.

## Receipts

Separate request-level and record-level counts: received, accepted new, identical duplicate, permanently rejected, temporarily refused. Conflict diagnostics store code, namespace, signal, identity digest, existing and incoming full digests, times and a coalesced count. Never store rejected bodies or auth headers.
