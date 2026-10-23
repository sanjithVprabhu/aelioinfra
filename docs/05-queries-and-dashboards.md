# Queries, analytics and dashboard behavior

## Query boundary

DataFusion provides relational execution; AelioInfra owns authentication, safe catalogs, snapshots, resource budgets, data semantics and result serialization. Implement scoped `TableProvider` instances for span/content/derived tables and a streaming inbox execution path. A provider's projection/filter handling must be tested against an unoptimized reference scan. [DataFusion custom providers](https://datafusion.apache.org/library-user-guide/custom-table-providers.html)

Public query endpoints accept structured filters and parameterized query templates first. An analyst SQL endpoint (Phase C, T14, together with optional Arrow Flight SQL / Postgres-wire access for Grafana, Metabase and psql) may be enabled only after the SQL safety milestone: one read-only SELECT/CTE statement, allowlisted tables/functions and plan nodes; no DDL/DML/COPY/ATTACH, URL/file scans, extensions, external UDFs, cross-namespace catalogs, or functions that bypass content permissions. Parsing text for `SELECT` or injecting a `WHERE tenant_id` suffix is not sufficient. Recursively validate CTEs, joins, subqueries, table functions and logical plans. Never register unrestricted local/object-store URLs in a public session.

Bound query wall time, concurrency, scanned bytes, result bytes/rows, operator memory and temporary spill. Cancellation must stop background work, not merely drop an HTTP reply. DataFusion supports memory pools and spill configuration; the service must also bound operators/paths outside those pools. [DataFusion configuration reference](https://github.com/apache/datafusion/blob/main/docs/source/user-guide/configs.md)

## API contract

API paths below are proposed implementation targets, not running endpoints. OTLP paths use their own protobuf responses.

**`/api/v1` is the product surface.** The separate product frontend consumes only this API; the built-in console uses the same facades. Generate OpenAPI (`GET /api/v1/openapi.json`) from the Rust types, commit a snapshot, and fail CI on breaking changes (API-01). Additive optional fields are allowed; breaking changes need `/api/v2`. Concrete DTOs, cursor format, auth key types, CORS and error codes are in [11 §12](11-specifications.md). Recommended integration: the frontend's backend calls this API with a read (or content-read) key; browsers never hold ingest or admin keys.

| Endpoint | Purpose |
|---|---|
| `GET /health/live`, `GET /health/ready` | Process liveness; ownership/store/migration readiness |
| `GET /metrics` | Protected operational metrics, bounded labels |
| `GET /api/v1/overview` | Scoped time-series and metric objects |
| `GET /api/v1/cases` | Filtered stable case list; cursor required after first page |
| `GET /api/v1/cases/{case_id}` | Case summary and evidence coverage within explicit authorized namespace |
| `GET /api/v1/cases/{case_id}/spans` | Ordered span rows and references |
| `GET /api/v1/cases/{case_id}/graph` | Typed evidence graph, revisions and truncation/pagination metadata |
| `GET /api/v1/content/{hash}` | Full namespace/schema/redaction-policy/hash lookup; body permission required |
| `POST /api/v1/search` | Bounded lexical search, matching content and referencing cases |
| `POST /api/v1/query` | Structured query; optional qualified SQL mode |
| `GET /api/v1/openapi.json` | Generated API contract |
| `GET /api/v1/namespaces` | Authorized namespaces |
| `GET /api/v1/health/data` | Receipts, conflicts, unknown attributes, missing/expired refs, lags |
| `POST /api/v1/snapshots` | (Phase C) Materialize bounded dashboard snapshot |
| `GET /api/v1/snapshots/{id}` | (Phase C) Frozen membership/metrics, expiry and version metadata |
| `POST /api/v1/exports` | Async bounded export pinned to snapshot/scope |
| `GET /api/v1/jobs/{id}` | Export/maintenance job status, owner scoped |
| `POST /api/v1/admin/deletions` | Scoped deletion job, idempotency key required |

A case ID/hash without namespace is ambiguous: request carries an authorized namespace selector, and server scopes it before lookup. Generic 404 for another tenant's IDs. Query API errors use `{error:{code,message,request_id,retryable}}`; no SQL text or sensitive parameter echo. Examples: `invalid_filter` 422, `query_budget_exceeded` 429, `snapshot_expired` 410, `snapshot_scope_mismatch` 403, `integrity_error` 503. Missing files never produce an empty 200.

Every data response includes `snapshot_id` if reproducible (Phase C), `catalog_generation`, `accepted_watermark`, `projection_watermark`, `index_watermark`, `generated_at`, applied filters, units, completeness/warnings, `next_cursor` and method versions. A live generation label does not promise replayability. Case list cursors are HMAC-signed opaque tokens containing namespace/filter/sort digest, last sort tuple, issue time and deletion epoch (plus snapshot ID once frozen snapshots exist). Phase A cursors are keyset cursors over live data, so new arrivals can shift pages; the response's `catalog_generation` tells the client. Tie-break with `(namespace_id, case_id)`; reject altered scope or expired cursors, never silently start over.

Suggested request:

```json
{"namespace_id":"ns_demo","from":"2026-10-20T00:00:00Z","to":"2026-10-21T00:00:00Z","filters":{"provider":["openai"],"capture_partial":false},"group_by":["request_model"],"metrics":["llm_calls","error_rate","output_tokens"],"limit":100}
```

Metric response shape:

```json
{"value":null,"unit":"ratio","status":"unknown","reason":"limited evidence","numerator":"2","measured_n":"12","eligible_n":"12","method":"llm_error_rate/v1"}
```

Values use native numbers where safe; counts/timestamps exceeding JSON integer interoperability use decimal strings consistently per schema. Document each response in generated OpenAPI before UI work.

Query consistency: an exact response combines a projection only over its proven covered input set with a disjoint raw tail, or computes entirely from raw observations. `catalog_generation` alone is insufficient: track `(generation, accepted_seq)` coverage, publish output and coverage atomically in `index.redb`, then complete the catalog job idempotently. If a coherent exact answer exceeds budgets, return an explicit error; a freshness label does not authorize silently incomplete totals. Derive work from inbox acceptance as well as segment publication so the 5 s dashboard target can coexist with a 30 s seal.

Content lookup requires all four identity components. Search time filters select referencing spans, not content acceptance time, and reverse lookups include all five reference columns. [11 §12](11-specifications.md) specifies time ranges, cursor tie-breaks and export DTOs.

## Analytical definitions

| Metric | Definition and restrictions |
|---|---|
| LLM calls | Unique accepted LLM spans, including observed retries as separate calls |
| Tool observations | Unique reconstructed tool spans, labeled as observations |
| Error rate | LLM ERROR count / observed LLM call count, with partial-capture breakdown and sample count; not task failure rate |
| Model latency | `end_ns - start_ns` for measured LLM spans; denominator excludes invalid/unavailable measurement |
| TTFT | Distribution of available streaming `ttft_ms`; missing output delta does not imply zero |
| Tool duration | Reconstructed observation interval shown in detail; never charted as measured tool execution latency |
| Token totals | Separate known sums and known/eligible counts for each category; all-unknown sum displayed unknown |
| Input total | Only `uncached_input + cache_read + cache_write` where each relevant component is established for that provider mapping; otherwise partial |
| Output total | Output already includes reasoning; never add reasoning again |
| Priced subtotal | Sum known token-category cost with exact decimal arithmetic; display priced-span/component coverage |
| Full estimated spend | Only complete when required usage and rates are known; otherwise partial/unknown, not zero |
| Case elapsed observation window | max observed end - min observed start; not a proven task completion latency |
| Content coverage | Available references / eligible captured references at current policy/snapshot; distinguish unique bodies from reference occurrences |
| Active/quiescent cases | Based on last received observation and configured inactivity window; no terminal outcome inferred |

Adapt Fable's support display defaults: rates withheld below 30 eligible observations with counts shown; p95 withheld below 20 measurements with maximum labeled. These are product display policies, not universal statistical confidence claims. API exposes numerator/denominator even when withholding the displayed rate. Operational error counters remain visible at any volume.

Use a rate card keyed by tenant override, provider/deployment, exact model, currency and effective time interval. No model-only cross-provider fallback. Store price source/version and input/cache-read/cache-write/output rates; unknown cache-write TTL/tier means unknown cost for that category unless rates agree. Compute `tokens × rate_per_million / 1,000,000` with checked Decimal128(28, 12)/compatible Rust decimals; retain scale 12, reject unsupported precision/range in rate cards, and use half-even rounding only at display/export. Overflow is an explicit derivation error, never a saturated amount. Zero is a measured zero. Do not ship Fable's dated built-in prices as current pricing. Actual billed spend is unknown without billing integration.

Example internal SQL templates use authorized `spans` views and bound time/filter parameters:

```sql
SELECT llm_provider, request_model,
       COUNT(*) AS calls,
       SUM(CASE WHEN status_code = 2 THEN 1 ELSE 0 END) AS errors,
       SUM(output_tokens) AS known_output_tokens,
       COUNT(output_tokens) AS output_known_n
FROM spans
WHERE span_kind = 'llm' AND start_ns >= $1 AND start_ns < $2
GROUP BY llm_provider, request_model;
```

If COUNT(output_tokens)=0, null output is preserved. Queries should not sum repeated prompt content as new content storage or treat duplicate exports as additional usage.

## Cases, graphs and variants

Original case IDs are immutable evidence. Build a graph of observed LLM/tool nodes from those cases. LLM → tool dispatch uses exact requesting span linkage. Tool result → later LLM input uses content-reference evidence with lineage constraints; repeated content alone does not prove a dependency. No parent tree is manufactured because Aelioscope emits roots.

Preserve typed relations: `requested_tool`, `observed_result_in_input`, `response_chain_candidate`, `prefix_chain_candidate`, `observed_before`, and future explicitly declared relations. Include evidence IDs, version and ambiguity. Reconstructed tool intervals cannot prove actual parallelism, serialization or a critical path. Show unknown concurrency and avoid a “parallelization savings” recommendation.

Port Fable's bounded canonical graph identity and brute-force oracle tests, adapting labels to this evidence model. Publish an `observation_variant`, not a complete execution-DAG claim. Include graph algorithm version/evidence state; exclude opaque IDs, prompt text, token counts and timestamps from structural identity. Distinguish repeated labels and edge multiplicity. Exceeding node/state/time limits yields `unresolved` scoped to the case, never one shared “unknown variant” bucket. No automatic semantic task-family grouping in launch.

## Dashboard screens and acceptance

| Screen | Required behavior | Unsupported inference to avoid |
|---|---|---|
| Overview | Traffic/error/partial-capture trends, latency/TTFT, token coverage, ingestion/projection lag; provider/model/service/environment filters | Business success from HTTP 200 |
| Cases explorer | Stable pagination, date/provider/error/capture/model filters, usage/cost coverage, case source/confidence, session grouping | Treating a session as a case |
| Case detail | Timeline, typed graph, ordered input/output content references, safe body viewer, raw accepted attributes, tool result evidence | Measured tool runtime or an invented terminal step |
| Models and usage | Measured latency distributions, known token categories, rate-card versions, missing price/usage list | Complete spend from partial token data |
| Tools | Requested/observed/not-observed counts, requesting LLM drilldown, observed error flags | Inferring real dispatch timing from wire reconstruction |
| Content search | Literal/token query, matches/snippets, referring cases, policy/retention state, lag or scan-limit error | Leaking other tenant bodies or treating approximate results as exhaustive |
| Observed behavior | Versioned observation variants, sample cases, graph evidence/unknowns | Execution equivalence beyond available evidence |
| Data health | Accepted/duplicate/rejected/conflict trends, missing/expired references, SDK versions, queue/storage/index/job health | Claiming SDK-local dropped events are fully observable server-side |
| Operations/admin | Key lifecycle, quota/retention policy, backup status, deletion jobs and audit receipts | Tenant admins inspecting another shard's credentials/data |

The screens above define what **data and behavior** the API must support. They are rendered twice: minimally by the built-in console, and fully by the separate product frontend.

**Built-in console** ([11 §13](11-specifications.md)): Rust server-side rendering with `maud` (compile-time templates, automatic escaping), one vanilla CSS file, inline SVG charts and graphs generated in Rust, HTML forms for filters and pagination. No JavaScript is required for any function. An optional ≤ 150-line vanilla `console.js` may add progressive enhancement only (auto-refresh toggle, local-time display, copy buttons). No framework, bundler or build step. Pilot screens: Overview, Cases, Case detail, Query, Data health, Admin. Search and Observed behavior follow their Phase B/C tasks.

Never mark content as trusted HTML. Use accessible tables underlying charts, keyboard navigation, empty/error/stale states, responsive layout and explicit UTC/local time display. Default graph display caps at 200 nodes with explicit collapse; calculations use full bounded query evidence or report incomplete results.

UI acceptance must use real receiver-generated fixtures, including content disabled, missing content, duplicate export, out-of-order spans, unknown usage, conflict and tenant denial. Demo data must be labeled and live in a separate namespace. No screenshot/mock-only completion claim.
