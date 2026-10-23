# Queries, analytics, API, console

## Query ownership

DataFusion executes relational plans. AelioInfra owns authentication, catalogs, snapshots, budgets, semantics and serialization.

Phase A accepts structured filters and parameterized templates. Analyst SQL is T14 and stays off. When it arrives it must validate one read-only SELECT/CTE through the AST and the logical plan: allowlisted tables and functions, no DDL/DML/COPY/ATTACH, no URL or file scans, no extensions, no external UDFs, no cross-namespace catalogs. Checking that the text starts with `SELECT` or appending `WHERE tenant_id` is not authorization.

Budgets (starting values): 15 s interactive, 5 min export, 10 global query workers and 2 per tenant, 8 GiB global and ≤ 1 GiB per query including application buffers, 2 GiB scan, 10,000 rows or 16 MiB interactive results, case pages default 50 and max 500, spill 20 GiB global and 2 GiB per query. Cancellation must stop background work and delete spill. Client disconnect counts.

Providers must be tested against an unoptimized reference scan (QRY-02). Pruning must be proven with explain/stats and must not drop boundary rows (QRY-03). Missing files are `integrity_error`, never an empty 200.

## Case read path

1. `case_segments` in `index.redb` for the namespace and case.
2. Read those segments with the `trace_id` bloom filter, plus inbox rows for the case.
3. If the index is behind the snapshot generation, scan the authorized unindexed segment tail plus inbox with bloom filters; never prune by a stale summary time range and set `index_watermark`. Report the lag. Do not return a silently partial exact result. Text search that cannot finish returns `index_not_ready` or an explicit non-exhaustive flag.

Content availability at read time, from locator + inbox identity + tombstones + policy + expiry:

`available | pending | missing | suppressed | expired | deleted | conflict | forbidden`

`pending` versus `missing` uses the span `received_at` and a 15-minute window.

## Metrics (do not invent outcomes)

| Metric | Rule |
|---|---|
| LLM calls | Unique accepted LLM spans. Retries are separate calls. |
| Tool observations | Unique reconstructed tool spans, labeled as observations. |
| Error rate | LLM status ERROR / observed LLM calls, with partial-capture breakdown. Not task failure. OTel UNSET is not success. |
| Model latency | `end_ns - start_ns` for measured LLM spans. Invalid or unavailable timing is out of the denominator. |
| TTFT | Distribution of present streaming `ttft_ms`. Missing is not zero. |
| Tool duration | Detail only. Never charted as measured tool execution time. |
| Token totals | Separate known sums and known/eligible counts per category. All-unknown sum is unknown. |
| Input total | `uncached_input + cache_read + cache_write` only when the provider mapping establishes each piece; otherwise partial. Input tokens are uncached. |
| Output total | Already includes reasoning. Never add reasoning again. |
| Priced subtotal | Exact decimal `tokens × rate_per_million / 1_000_000`. Show coverage. |
| Full estimated spend | Only when required usage and rates are known. Otherwise partial/unknown, not zero. |
| Case elapsed window | max observed end − min observed start. Not task-completion latency. |
| Content coverage | Available refs / eligible captured refs. Unique bodies ≠ reference occurrences. |
| Active / quiescent | Last observation versus a 15-minute inactivity window. Late data can revive quiescent. Not a terminal state. |

Display policy, not a statistics claim: withhold rates below 30 eligible observations but still return counts; withhold p95 below 20 measurements and show the maximum. Operational error counters stay visible at any volume. Zero is a measured zero.

Rate card key: tenant override or zero scope, provider, exact model, currency, `effective_from_ns`. No cross-provider model-name fallback. Unknown cache-write tier means unknown cost for that category unless the rates agree. Store price source and version. Rounding is documented at display and export. Actual billed spend needs a billing integration this service does not have.

## Graphs (T08, Gate L)

Original case ids are immutable. There is no manufactured parent tree.

Relations: `requested_tool` (exact `requested_by`, same namespace and case), `observed_result_in_input` (content reference plus lineage; repeated content alone is not a dependency), `response_chain_candidate`, `prefix_chain_candidate`, `observed_before` (time order, not causation).

Each edge has evidence ids, rule version, provenance (`observed` / `declared` / `inferred`), confidence, and an unresolved reason when needed. Duplicate tool call ids in different cases must not link. Ambiguous chains stay ambiguous.

Graph display caps at 200 nodes with explicit truncation. Calculations use the full bounded evidence or report incomplete. Default graph is layered inline SVG plus an accessible table.

Observation variants (structural identity, brute-force oracle, case-scoped `unresolved`) are T13 / ANA-04. Do not ship one shared “unknown variant” bucket.

## API v1

Generated OpenAPI at `GET /api/v1/openapi.json`. Commit a snapshot. Breaking changes need `/api/v2`. Additive optional fields are allowed.

Common envelope: `data` plus `meta` with `request_id`, `catalog_generation`, `accepted_watermark`, `projection_watermark`, `index_watermark`, `generated_at`, `applied_filters`, `warnings`, `methods`, `next_cursor`. Phase C adds `snapshot_id` when the view is frozen. A live generation is not a promise of replay.

64-bit integers are decimal strings. Timestamps are also RFC 3339. Money is a decimal string.

Errors: `{error:{code,message,request_id,retryable}}`. No SQL text and no sensitive parameter echo. Another tenant’s id is 404. Codes are listed in `docs/11` §12 (`unauthenticated`, `forbidden`, `not_found`, `invalid_request`, `invalid_filter`, `cursor_invalid`, `cursor_expired`, `query_budget_exceeded`, `overloaded`, `index_not_ready`, `integrity_error`, `internal`).

Cursors: opaque base64url, HMAC-SHA-256, payload `{v, filter_digest, sort_key, last_tuple, namespace_set_digest, deletion_epoch, issued_at}`. Reject altered scope or expiry. Tie-break with `(namespace_id, case_id)`; bind principal/policy epoch and expire at 15 minutes.

| Endpoint | Phase | Notes |
|---|---|---|
| `GET /health/live`, `GET /health/ready` | A | Ready fails on corrupt catalog, bad schema, missing owner, bucket unreachable past inbox budget, write reserve exhausted |
| `GET /metrics` | A | Protected. Prefix `aelioinfra_`. No case/span/content ids as labels |
| `GET /api/v1/namespaces` | A | |
| `GET /api/v1/overview` | A | Series and metric objects |
| `GET /api/v1/cases` | A | Keyset cursor after the first page |
| `GET /api/v1/cases/{case_id}` | A | `namespace_id` required |
| `GET /api/v1/cases/{case_id}/spans` | A | Ordered spans and reference availability |
| `GET /api/v1/content/{hash}` | A | Full namespace/schema/policy/hash key; body only with content-read role |
| `POST /api/v1/query` | A | Structured. Arrow IPC when `Accept: application/vnd.apache.arrow.stream` |
| `GET /api/v1/health/data` | A | Receipts, conflicts, unknown attrs, missing/expired refs, lags |
| `GET/POST/DELETE /api/v1/admin/keys` | A | Secret once |
| `GET /api/v1/openapi.json` | A | |
| `GET /api/v1/cases/{case_id}/graph` | B | |
| `POST /api/v1/search` | B | `exhaustive` flag |
| `POST /api/v1/admin/deletions` | B | `Idempotency-Key` required |
| `POST /api/v1/exports`, `GET /api/v1/jobs/{id}` | B (exports may start earlier if needed for BAK) | Owner scoped; API-02 in T10, authenticated download and deletion/ACL rechecks |
| `POST/GET /api/v1/snapshots` | C | |

The frontend’s backend should call the API with a read or content-read key. Browsers do not hold ingest or admin keys.

## Console

Path `/console`. Same facades as the API. No private query path.

CSP: `default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; frame-ancestors 'none'`.

Escape every content string in HTML and SVG. Never mark content as trusted HTML. Never fetch a user-supplied URL. Charts have underlying tables. UTC is explicit; local time is optional enhancement. Empty, error and stale states are required. Freshness metadata is on every screen.

Pilot screens: Overview, Cases, Case detail, Query, Data health, Admin.
Later screens: Search (T09), Observed behavior (T13). Case detail’s graph SVG lands with T08.

UI fixtures must come from the receiver: content disabled, missing content, duplicate export, out-of-order spans, unknown usage, conflict, tenant denial. Demo data is labeled and lives in its own namespace.

## Data health must show

Accepted / duplicate / rejected / conflict trends, unknown attributes by SDK version, missing and expired references, SDK versions, inbox age, publication lag, index lag, job health. Do not claim the server can see events the SDK dropped before export.
