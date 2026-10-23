use axum::Json;
use axum::Router;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use infra_analytics::{
    ContentHit, ObservationGraph, StoredRef, build_graph, content_coverage, model_usage,
    observation_variant, reference_counts, tool_activity,
};
use infra_model::{Availability, BodyState};
use infra_query::{
    CaseFilter, ExecBudget, PageRequest, QueryError, SeriesError, SeriesRequest, SpanFilter,
    SpanPageRequest, arrow_ipc_stream, filter_spans, grouped_llm_calls_within, grouped_llm_within,
    load_overview, overview as span_overview, overview_series, page_cases, page_spans,
    run_spans_sql_within_sources,
};
use infra_search::{SearchCursorError, SearchPageRequest, page_search, search_checked};
use maud::{DOCTYPE, Markup, html};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::state::AppState;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/namespaces", get(namespaces))
        .route("/api/v1/overview", get(overview))
        .route("/api/v1/usage", get(usage))
        .route("/api/v1/tools", get(tools))
        .route("/api/v1/cases", get(cases))
        .route("/api/v1/cases/{case_id}", get(case_detail))
        .route("/api/v1/cases/{case_id}/spans", get(case_spans))
        .route("/api/v1/cases/{case_id}/graph", get(case_graph))
        .route("/api/v1/content/{hash}", get(content))
        .route("/api/v1/search", post(search))
        .route("/api/v1/exports", post(create_export))
        .route("/api/v1/exports/{job_id}/download", get(download_export))
        .route("/api/v1/exports/{job_id}/cancel", post(cancel_export))
        .route("/api/v1/jobs/{job_id}", get(job_status))
        .route("/api/v1/query", post(query))
        .route("/api/v1/snapshots", post(create_snapshot))
        .route("/api/v1/snapshots/{id}", get(read_frozen))
        .route("/metrics", get(metrics))
        .route("/api/v1/health/data", get(data_health))
        .route("/api/v1/openapi.json", get(openapi))
        .route(
            "/api/v1/admin/keys",
            get(list_keys).post(create_key).delete(delete_key),
        )
        .route("/api/v1/admin/backup", get(backup_status))
        .route(
            "/api/v1/admin/rate-cards",
            get(list_rate_cards).post(create_rate_card),
        )
        .route("/api/v1/admin/audit", get(list_audit))
        .route("/api/v1/admin/deletions", post(delete_case))
        .route("/api/v1/admin/keys/revoke", post(revoke_key))
        .route("/api/v1/admin/retention", post(set_retention))
        .route("/api/v1/admin/retention/drop", post(drop_span_days))
        .route("/api/v1/admin/purge", post(purge_bodies))
        .route("/api/v1/admin/gc", post(gc_markers))
        .route("/api/v1/console/sessions", post(issue_session))
        .route("/api/v1/admin/oidc-bindings", post(bind_oidc_subject))
        .route("/console", get(console_overview))
        .route(
            "/console/login",
            get(console_login).post(console_login_post),
        )
        .route("/console/oidc/start", get(oidc_start))
        .route("/console/oidc/callback", post(oidc_callback))
        .route("/console/logout", post(console_logout))
        .route("/console/cases", get(console_cases))
        .route("/console/cases/{case_id}", get(console_case))
        .route("/console/content/{hash}", get(console_content))
        .route("/console/query", get(console_query))
        .route("/console/search", get(console_search))
        .route("/console/health", get(console_health))
        .route("/console/usage", get(console_usage))
        .route("/console/tools", get(console_tools))
        .route("/console/admin", get(console_admin))
        .route("/console/admin/backup", post(console_admin_backup))
        .route("/console/admin/rate-cards", post(console_rate_card))
        .route("/console/admin/keys", post(console_create_key))
        .route("/console/admin/keys/revoke", post(console_revoke_key))
        .route("/console/admin/retention", post(console_retention))
        .route("/console/admin/retention/drop", post(console_drop_spans))
        .route("/console/admin/purge", post(console_purge))
        .route("/console/admin/gc", post(console_gc))
        .route("/console.css", get(css))
        .route(css_asset_path(), get(css))
}

#[derive(Deserialize)]
struct NsQuery {
    namespace_id: Option<String>,
    max_nodes: Option<usize>,
    limit: Option<usize>,
    cursor: Option<String>,
}

#[derive(Deserialize)]
struct CaseListQuery {
    #[serde(default)]
    namespace_ids: Vec<String>,
    from: Option<String>,
    to: Option<String>,
    provider: Option<String>,
    model: Option<String>,
    has_error: Option<String>,
    capture_partial: Option<String>,
    session_id: Option<String>,
    sort: Option<String>,
    limit: Option<usize>,
    cursor: Option<String>,
}

fn meta(state: &AppState) -> Value {
    let generation = state
        .catalog
        .read_u64_meta("catalog_generation")
        .unwrap_or(0);
    let seq = state.catalog.read_u64_meta("accepted_seq").unwrap_or(0);
    json!({
        "catalog_generation": generation.to_string(),
        "accepted_watermark": seq.to_string(),
        "projection_watermark": seq.to_string(),
        "index_watermark": seq.to_string(),
        "generated_at": now_rfc3339(),
        "warnings": [],
        "methods": {"llm_error_rate": "v1"},
        "next_cursor": Value::Null,
    })
}

fn now_rfc3339() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format!("{secs}")
}

fn auth_read(state: &AppState, headers: &HeaderMap) -> Result<infra_storage::AuthScope, Response> {
    let value = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    let Some(token) = value else {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthenticated", false));
    };
    match state.catalog.authenticate(token) {
        Ok(scope)
            if token.starts_with("ark_")
                || token.starts_with("ack_")
                || token.starts_with("adk_") =>
        {
            Ok(scope)
        }
        Ok(_) => Err(error(StatusCode::FORBIDDEN, "forbidden", false)),
        Err(_) => Err(error(StatusCode::UNAUTHORIZED, "unauthenticated", false)),
    }
}

fn error(status: StatusCode, code: &str, retryable: bool) -> Response {
    (
        status,
        Json(json!({"error": {"code": code, "message": code, "request_id": "req", "retryable": retryable}})),
    )
        .into_response()
}

fn take_query(
    state: &AppState,
    tenant: &[u8; 16],
) -> Result<crate::admission::QueryHold, Response> {
    state
        .queries
        .try_acquire(*tenant)
        .map_err(|_| error(StatusCode::TOO_MANY_REQUESTS, "overloaded", true))
}

struct ReservedExec {
    _memory: infra_query::MemoryLease,
    _spill: infra_query::SpillLease,
    budget: ExecBudget,
}

fn reserve_exec(state: &AppState) -> Result<ReservedExec, Response> {
    let memory = state
        .query_memory
        .try_reserve(state.config.memory_per_query)
        .map_err(|_| error(StatusCode::TOO_MANY_REQUESTS, "query_budget_exceeded", true))?;
    let spill = match state.query_spill.try_reserve(
        &state.catalog.root().join("spill"),
        infra_query::SPILL_PER_QUERY,
    ) {
        Ok(lease) => lease,
        Err(infra_query::QueryError::BudgetExceeded) => {
            return Err(error(
                StatusCode::TOO_MANY_REQUESTS,
                "query_budget_exceeded",
                true,
            ));
        }
        Err(_) => return Err(error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", true)),
    };
    let budget = ExecBudget {
        memory_bytes: memory.bytes(),
        timeout: state.config.interactive_timeout,
        max_rows: usize::try_from(state.config.max_result_rows).unwrap_or(10_000),
        spill_dir: Some(spill.dir().to_path_buf()),
        spill_bytes: spill.bytes(),
    };
    Ok(ReservedExec {
        _memory: memory,
        _spill: spill,
        budget,
    })
}

fn envelope(state: &AppState, data: Value) -> Value {
    envelope_page(state, data, None)
}

fn envelope_page(state: &AppState, data: Value, next_cursor: Option<String>) -> Value {
    let mut meta_value = meta(state);
    meta_value["next_cursor"] = match next_cursor {
        Some(token) => Value::String(token),
        None => Value::Null,
    };
    json!({"data": data, "meta": meta_value})
}

async fn namespaces(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let rows = state
        .catalog
        .list_namespace_ids(&scope.tenant)
        .unwrap_or_default();
    let ids: Vec<[u8; 16]> = rows.iter().map(|(id, _)| *id).collect();
    let snap = state.catalog.snapshot(&ids).ok();
    let data: Vec<Value> = rows
        .into_iter()
        .map(|(id, rec)| {
            let mut first_seen = None;
            let mut last_seen = None;
            if let Some(snap) = &snap {
                for span in snap.spans.iter().filter(|span| span.namespace_id == id) {
                    first_seen = Some(
                        first_seen
                            .map(|seen: u64| seen.min(span.start_ns))
                            .unwrap_or(span.start_ns),
                    );
                    last_seen = Some(
                        last_seen
                            .map(|seen: u64| seen.max(span.end_ns))
                            .unwrap_or(span.end_ns),
                    );
                }
            }
            json!({
                "namespace_id": format!("ns_{}", hex::encode(id)),
                "service_name": rec.service,
                "environment": rec.environment,
                "project_id": format!("pj_{}", hex::encode(rec.project)),
                "first_seen": first_seen.unwrap_or(rec.created_at).to_string(),
                "last_seen": last_seen.unwrap_or(rec.created_at).to_string(),
            })
        })
        .collect();
    Json(envelope(&state, json!(data))).into_response()
}

#[derive(Deserialize)]
struct OverviewParams {
    #[serde(default)]
    namespace_ids: Vec<String>,
    from: Option<String>,
    to: Option<String>,
    step: Option<String>,
    group_by: Option<String>,
}

async fn overview(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<OverviewParams>,
) -> Response {
    let _timer = crate::state::QueryTimer::start(&state.ops, "overview");
    let scope = match auth_read(&state, &headers) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let _query = match take_query(&state, &scope.tenant) {
        Ok(slot) => slot,
        Err(response) => return response,
    };
    let request = match series_request(&q) {
        Ok(request) => request,
        Err(response) => return response,
    };
    let requested = split_csv(&q.namespace_ids);
    let Some(ids) = owned_namespaces(&state, &scope.tenant, &requested) else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    let snap = match state.catalog.snapshot(&ids) {
        Ok(snap) => snap,
        Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
    };
    let view = if request.from_ns.is_some() || request.to_ns.is_some() {
        let filtered = infra_storage::SnapshotData {
            generation: snap.generation,
            accepted_seq: snap.accepted_seq,
            deletion_epoch: snap.deletion_epoch,
            spans: filter_spans(
                &snap.spans,
                &SpanFilter {
                    from_ns: request.from_ns,
                    to_ns: request.to_ns,
                    ..SpanFilter::default()
                },
            ),
            contents: Vec::new(),
            observations: Vec::new(),
        };
        let mut view = span_overview(&filtered);
        view.series = match overview_series(&filtered.spans, request) {
            Ok(series) => series,
            Err(SeriesError::Budget) => {
                return error(StatusCode::TOO_MANY_REQUESTS, "query_budget_exceeded", true);
            }
            Err(SeriesError::Invalid) => {
                return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_filter", false);
            }
        };
        view
    } else {
        let mut view = match load_overview(&state.catalog, &ids) {
            Ok(view) => view,
            Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
        };
        view.series = match overview_series(&snap.spans, request) {
            Ok(series) => series,
            Err(SeriesError::Budget) => {
                return error(StatusCode::TOO_MANY_REQUESTS, "query_budget_exceeded", true);
            }
            Err(SeriesError::Invalid) => {
                return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_filter", false);
            }
        };
        view
    };
    let mut body = envelope(&state, serde_json::to_value(&view).unwrap_or(json!({})));
    body["meta"]["applied_filters"] = json!({
        "namespace_ids": q.namespace_ids,
        "from": q.from,
        "to": q.to,
        "step": q.step.unwrap_or_else(|| "1h".into()),
        "group_by": q.group_by,
    });
    Json(body).into_response()
}

fn split_csv(values: &[String]) -> Vec<String> {
    values
        .iter()
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect()
}

fn series_request(q: &OverviewParams) -> Result<SeriesRequest, Response> {
    let step_ns = match q.step.as_deref().unwrap_or("1h") {
        "1m" => 60 * 1_000_000_000,
        "5m" => 5 * 60 * 1_000_000_000,
        "1h" => 3_600 * 1_000_000_000,
        "1d" => 86_400 * 1_000_000_000,
        _ => {
            return Err(error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_filter",
                false,
            ));
        }
    };
    let (from_ns, to_ns) = time_window(q.from.as_deref(), q.to.as_deref())?;
    let mut request = SeriesRequest {
        from_ns,
        to_ns,
        step_ns,
        provider: false,
        model: false,
        service: false,
        environment: false,
    };
    for name in q.group_by.as_deref().unwrap_or("").split(',') {
        match name.trim() {
            "" => {}
            "provider" => request.provider = true,
            "model" => request.model = true,
            "service" => request.service = true,
            "environment" => request.environment = true,
            _ => {
                return Err(error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "invalid_filter",
                    false,
                ));
            }
        }
    }
    Ok(request)
}

async fn cases(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<CaseListQuery>,
) -> Response {
    let _timer = crate::state::QueryTimer::start(&state.ops, "cases");
    let scope = match auth_read(&state, &headers) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let _query = match take_query(&state, &scope.tenant) {
        Ok(slot) => slot,
        Err(response) => return response,
    };
    let ids = {
        let requested = split_csv(&q.namespace_ids);
        match owned_namespaces(&state, &scope.tenant, &requested) {
            Some(ids) => ids,
            None => return error(StatusCode::NOT_FOUND, "not_found", false),
        }
    };
    let filter = match case_filter(&q) {
        Ok(filter) => filter,
        Err(response) => return response,
    };
    let snap = match state.catalog.snapshot(&ids) {
        Ok(s) => s,
        Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
    };
    let secret = match state.catalog.cursor_key() {
        Ok(key) => key,
        Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let cursor = q.cursor.as_deref().filter(|token| !token.is_empty());
    let page = match page_cases(&PageRequest {
        snapshot: &snap,
        namespaces: &ids,
        limit: q.limit.unwrap_or(50),
        cursor,
        principal: &scope.key_id,
        deletion_epoch: state.catalog.read_u64_meta("deletion_epoch").unwrap_or(0),
        policy_epoch: state.catalog.read_u64_meta("policy_epoch").unwrap_or(0),
        now_ns: now,
        secret: &secret,
        max_spans: 1_000_000,
        deadline_ns: now.saturating_add(15_000_000_000),
        filter,
    }) {
        Ok(page) => page,
        Err(QueryError::CursorExpired) => {
            return error(StatusCode::GONE, "cursor_expired", false);
        }
        Err(QueryError::BudgetExceeded) => {
            return error(StatusCode::TOO_MANY_REQUESTS, "query_budget_exceeded", true);
        }
        Err(QueryError::CursorInvalid | QueryError::Invalid) => {
            return error(StatusCode::BAD_REQUEST, "cursor_invalid", false);
        }
    };
    let rows: Vec<Value> = page
        .cases
        .iter()
        .filter(|row| {
            !state
                .catalog
                .case_deleted(&row.namespace_id, &row.case_id)
                .unwrap_or(false)
        })
        .map(|row| {
            let summary = state
                .catalog
                .case_summary(&row.namespace_id, &row.case_id)
                .ok()
                .flatten();
            json!({
                "case_id": hex::encode(row.case_id),
                "namespace_id": format!("ns_{}", hex::encode(row.namespace_id)),
                "first_seen": row.first_seen.to_string(),
                "last_seen": row.last_seen.to_string(),
                "activity_state": summary.as_ref().map(|item| item.activity.clone()).unwrap_or_else(|| "active".into()),
                "llm_calls": row.llm_calls,
                "tool_observations": row.tool_observations,
                "errors": row.errors,
                "partial_captures": row.partial_captures,
                "case_source": row.case_source,
                "case_confidence_min": row.case_confidence_min,
                "session_id": row.session_id,
                "tokens": {
                    "input": summary.as_ref().map(|item| item.input_tokens).unwrap_or(0).to_string(),
                    "output": summary.as_ref().map(|item| item.output_tokens).unwrap_or(0).to_string(),
                    "input_known": summary.as_ref().map(|item| item.input_known_n).unwrap_or(0).to_string(),
                    "output_known": summary.as_ref().map(|item| item.output_known_n).unwrap_or(0).to_string(),
                },
                "cost": {
                    "status": summary.as_ref().map(|item| item.price_status.clone()).unwrap_or_else(|| "unknown".into()),
                    "subtotal": summary.as_ref().and_then(|item| item.priced_subtotal.clone()),
                    "currency": summary.as_ref().and_then(|item| item.currency.clone()),
                    "coverage": {
                        "known": summary.as_ref().map(|item| item.coverage_known).unwrap_or(0).to_string(),
                        "eligible": summary.as_ref().map(|item| item.coverage_eligible).unwrap_or(0).to_string(),
                    }
                },
            })
        })
        .collect();
    let mut body = envelope_page(&state, json!(rows), page.next_cursor);
    body["meta"]["applied_filters"] = json!({
        "namespace_ids": q.namespace_ids,
        "from": q.from,
        "to": q.to,
        "provider": q.provider,
        "model": q.model,
        "has_error": q.has_error,
        "capture_partial": q.capture_partial,
        "session_id": q.session_id,
        "sort": q.sort.unwrap_or_else(|| "last_seen_desc".into()),
    });
    Json(body).into_response()
}

fn case_filter(q: &CaseListQuery) -> Result<CaseFilter, Response> {
    if let Some(sort) = q.sort.as_deref() {
        if sort != "last_seen_desc" {
            return Err(error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_filter",
                false,
            ));
        }
    }
    let (from_ns, to_ns) = time_window(q.from.as_deref(), q.to.as_deref())?;
    Ok(CaseFilter {
        from_ns,
        to_ns,
        provider: q.provider.clone().filter(|value| !value.is_empty()),
        model: q.model.clone().filter(|value| !value.is_empty()),
        has_error: match optional_bool(q.has_error.as_deref()) {
            Ok(value) => value,
            Err(response) => return Err(response),
        },
        capture_partial: match optional_bool(q.capture_partial.as_deref()) {
            Ok(value) => value,
            Err(response) => return Err(response),
        },
        session_id: q.session_id.clone().filter(|value| !value.is_empty()),
    })
}

fn optional_bool(value: Option<&str>) -> Result<Option<bool>, Response> {
    match value {
        None | Some("") => Ok(None),
        Some("true") => Ok(Some(true)),
        Some("false") => Ok(Some(false)),
        Some(_) => Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_filter",
            false,
        )),
    }
}

async fn case_detail(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(case_id): Path<String>,
    Query(q): Query<NsQuery>,
) -> Response {
    let Some((ns, spans)) = (match case_rows(&state, &headers, &case_id, q.namespace_id.as_deref())
    {
        Ok(rows) => rows,
        Err(response) => return response,
    }) else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    let mut namespace_id = [0u8; 16];
    if ns.len() == 16 {
        namespace_id.copy_from_slice(&ns);
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let coverage = content_coverage(&spans, now, |hash, schema, policy| {
        content_hit(&state, &namespace_id, hash, schema, policy, now)
    });
    Json(envelope(
        &state,
        json!({
            "case_id": case_id,
            "spans": spans.len(),
            "content_coverage": coverage,
            "revision": "1",
        }),
    ))
    .into_response()
}

async fn case_spans(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(case_id): Path<String>,
    Query(q): Query<NsQuery>,
) -> Response {
    let Some((ns, spans)) = (match case_rows(&state, &headers, &case_id, q.namespace_id.as_deref())
    {
        Ok(rows) => rows,
        Err(response) => return response,
    }) else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    let scope = match auth_read(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let secret = match state.catalog.cursor_key() {
        Ok(key) => key,
        Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
    };
    let case = match hex::decode(&case_id) {
        Ok(bytes) if bytes.len() == 16 => bytes,
        _ => return error(StatusCode::NOT_FOUND, "not_found", false),
    };
    let mut namespace_id = [0u8; 16];
    let mut trace_id = [0u8; 16];
    if ns.len() != 16 {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    }
    namespace_id.copy_from_slice(&ns);
    trace_id.copy_from_slice(&case);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let cursor = q.cursor.as_deref().filter(|token| !token.is_empty());
    let page = match page_spans(&SpanPageRequest {
        spans: &spans,
        namespace_id,
        trace_id,
        limit: q.limit.unwrap_or(50),
        cursor,
        principal: &scope.key_id,
        deletion_epoch: state.catalog.read_u64_meta("deletion_epoch").unwrap_or(0),
        policy_epoch: state.catalog.read_u64_meta("policy_epoch").unwrap_or(0),
        now_ns: now,
        secret: &secret,
    }) {
        Ok(page) => page,
        Err(QueryError::CursorExpired) => return error(StatusCode::GONE, "cursor_expired", false),
        Err(QueryError::BudgetExceeded) => {
            return error(StatusCode::TOO_MANY_REQUESTS, "query_budget_exceeded", true);
        }
        Err(QueryError::CursorInvalid | QueryError::Invalid) => {
            return error(StatusCode::BAD_REQUEST, "cursor_invalid", false);
        }
    };
    let allow_body = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|token| token.starts_with("Bearer ack_") || token.starts_with("Bearer adk_"));
    let data: Vec<Value> = page
        .spans
        .iter()
        .map(|span| span_json(&state, span, now, allow_body))
        .collect();
    Json(envelope_page(&state, json!(data), page.next_cursor)).into_response()
}

async fn case_graph(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(case_id): Path<String>,
    Query(q): Query<NsQuery>,
) -> Response {
    let Some((_, spans)) = (match case_rows(&state, &headers, &case_id, q.namespace_id.as_deref()) {
        Ok(rows) => rows,
        Err(response) => return response,
    }) else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    let limit = q.max_nodes.unwrap_or(200).clamp(1, 200);
    let graph = build_graph(&spans, limit);
    let mut body = serde_json::to_value(graph).unwrap_or(json!({}));
    body["observation_variant"] =
        serde_json::to_value(observation_variant(&spans)).unwrap_or(Value::Null);
    Json(envelope(&state, body)).into_response()
}

fn stored_ref(
    state: &AppState,
    namespace: &[u8; 16],
    hash: &[u8; 16],
    schema: &str,
    policy: &str,
    now: u64,
) -> StoredRef {
    match state.catalog.find_content(namespace, hash, schema, policy) {
        Ok(Some(content))
            if content.body.is_some()
                && content.body_state == BodyState::Retained
                && content.expires_ns > now =>
        {
            StoredRef::Available
        }
        Ok(Some(content))
            if content.body_state == BodyState::Expired || content.expires_ns <= now =>
        {
            StoredRef::Expired
        }
        Ok(Some(_)) => StoredRef::Unavailable,
        _ => StoredRef::Absent,
    }
}

fn content_hit(
    state: &AppState,
    namespace: &[u8; 16],
    hash: &[u8; 16],
    schema: &str,
    policy: &str,
    now: u64,
) -> ContentHit {
    match state.catalog.find_content(namespace, hash, schema, policy) {
        Ok(Some(content))
            if content.body.is_some()
                && content.body_state == BodyState::Retained
                && content.expires_ns > now =>
        {
            ContentHit::Available
        }
        Ok(Some(_)) => ContentHit::Unavailable,
        _ => ContentHit::Absent,
    }
}

fn case_rows(
    state: &AppState,
    headers: &HeaderMap,
    case_id: &str,
    namespace: Option<&str>,
) -> Result<Option<(Vec<u8>, Vec<infra_model::SpanRecord>)>, Response> {
    let scope = auth_read(state, headers)?;
    let _query = take_query(state, &scope.tenant)?;
    let case = hex::decode(case_id).ok();
    let Some(case) = case else {
        return Ok(None);
    };
    if case.len() != 16 {
        return Ok(None);
    }
    let mut case_arr = [0u8; 16];
    case_arr.copy_from_slice(&case);
    let Ok(ids) = state.catalog.list_namespace_ids(&scope.tenant) else {
        return Ok(None);
    };
    let ns = if let Some(namespace) = namespace {
        let raw = namespace.strip_prefix("ns_").unwrap_or(namespace);
        let Ok(bytes) = hex::decode(raw) else {
            return Ok(None);
        };
        if bytes.len() != 16 {
            return Ok(None);
        }
        let mut id = [0u8; 16];
        id.copy_from_slice(&bytes);
        if !ids.iter().any(|(n, _)| n == &id) {
            return Ok(None);
        }
        id
    } else if ids.len() == 1 {
        ids[0].0
    } else {
        return Ok(None);
    };
    if state.catalog.case_deleted(&ns, &case_arr).unwrap_or(false) {
        return Ok(None);
    }
    let Ok(spans) = state.catalog.spans_for_case(&ns, &case_arr) else {
        return Ok(None);
    };
    if spans.is_empty() {
        return Ok(None);
    }
    Ok(Some((ns.to_vec(), spans)))
}

#[derive(Deserialize)]
struct ContentQuery {
    namespace_id: String,
    wire_schema_version: String,
    redaction_policy: String,
}

async fn content(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(hash): Path<String>,
    Query(q): Query<ContentQuery>,
) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let _query = match take_query(&state, &scope.tenant) {
        Ok(slot) => slot,
        Err(response) => return response,
    };
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let allow_body = token.starts_with("Bearer ack_") || token.starts_with("Bearer adk_");
    let raw_ns = q
        .namespace_id
        .strip_prefix("ns_")
        .unwrap_or(&q.namespace_id);
    let Ok(ns_bytes) = hex::decode(raw_ns) else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    if ns_bytes.len() != 16 {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    }
    let mut namespace = [0u8; 16];
    namespace.copy_from_slice(&ns_bytes);
    let ids = state
        .catalog
        .list_namespace_ids(&scope.tenant)
        .unwrap_or_default();
    if !ids.iter().any(|(id, _)| id == &namespace) {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    }
    let raw_hash = hash.strip_prefix("c_").unwrap_or(&hash);
    let Ok(hash_bytes) = hex::decode(raw_hash) else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    if hash_bytes.len() != 16 {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    }
    let mut content_hash = [0u8; 16];
    content_hash.copy_from_slice(&hash_bytes);
    let found = state
        .catalog
        .find_content(
            &namespace,
            &content_hash,
            &q.wire_schema_version,
            &q.redaction_policy,
        )
        .ok()
        .flatten();
    let Some(content) = found else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let availability = stored_availability(Some(&content), now, allow_body);
    let body = if allow_body && availability == Availability::Available {
        content
            .body
            .as_ref()
            .and_then(|b| serde_json::from_str::<Value>(b).ok())
    } else {
        None
    };
    Json(envelope(
        &state,
        json!({
            "hash": hash,
            "kind": content.kind,
            "byte_len": content.byte_len,
            "availability": availability.as_str(),
            "body": body,
            "redaction_policy": content.redaction_policy,
            "first_accepted_at": content.first_accepted_ns.to_string(),
            "expires_at": content.expires_ns.to_string(),
        }),
    ))
    .into_response()
}

#[derive(Deserialize)]
struct SearchBody {
    namespace_ids: Vec<String>,
    query: String,
    mode: String,
    limit: Option<usize>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    from: Option<String>,
    #[serde(default)]
    to: Option<String>,
}

async fn search(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<SearchBody>,
) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let _query = match take_query(&state, &scope.tenant) {
        Ok(slot) => slot,
        Err(response) => return response,
    };
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !(token.starts_with("Bearer ack_") || token.starts_with("Bearer adk_")) {
        return error(StatusCode::FORBIDDEN, "forbidden", false);
    }
    let requested = split_csv(&body.namespace_ids);
    let Some(allow) = owned_namespaces(&state, &scope.tenant, &requested) else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    let window = match time_window(body.from.as_deref(), body.to.as_deref()) {
        Ok((None, None)) => None,
        Ok((Some(from_ns), Some(to_ns))) => Some((from_ns, to_ns)),
        Ok(_) => return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_filter", false),
        Err(response) => return response,
    };
    let snap = match state.catalog.snapshot(&allow) {
        Ok(snap) => snap,
        Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
    };
    let (matched, exhaustive, scanned) = search_checked(
        &snap.contents,
        &snap.spans,
        &body.query,
        &body.mode,
        &allow,
        state.config.max_scan_bytes,
        window,
        unix_now_ns(),
    );
    let secret = match state.catalog.cursor_key() {
        Ok(key) => key,
        Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
    };
    let (from_ns, to_ns) = window.unwrap_or((0, 0));
    let page = match page_search(&SearchPageRequest {
        hits: &matched,
        limit: body.limit.unwrap_or(50),
        cursor: body.cursor.as_deref(),
        query: &body.query,
        mode: &body.mode,
        from_ns: window.map(|_| from_ns),
        to_ns: window.map(|_| to_ns),
        namespaces: &allow,
        principal: &scope.key_id,
        deletion_epoch: state.catalog.read_u64_meta("deletion_epoch").unwrap_or(0),
        policy_epoch: state.catalog.read_u64_meta("policy_epoch").unwrap_or(0),
        now_ns: unix_now_ns(),
        secret: &secret,
    }) {
        Ok(page) => page,
        Err(SearchCursorError::Expired) => return error(StatusCode::GONE, "cursor_expired", false),
        Err(SearchCursorError::Invalid) => {
            return error(StatusCode::BAD_REQUEST, "cursor_invalid", false);
        }
    };
    let next_cursor = page.next_cursor.clone();
    let data: Vec<Value> = page
        .hits
        .into_iter()
        .map(|h| {
            json!({
                "namespace_id": format!("ns_{}", hex::encode(h.namespace_id)),
                "wire_schema_version": h.wire_schema_version,
                "redaction_policy": h.redaction_policy,
                "hash": format!("c_{}", hex::encode(h.hash)),
                "snippet": h.snippet,
                "cases": h.cases.iter().map(|c| hex::encode(c)).collect::<Vec<_>>(),
                "availability": h.availability,
                "expires_at": h.expires_ns.to_string(),
            })
        })
        .collect();
    let mut response = envelope(
        &state,
        json!({"hits": data, "exhaustive": exhaustive, "scanned_bytes": scanned.to_string()}),
    );
    if !exhaustive {
        response["meta"]["warnings"] = json!([{
            "code": "scan_limit",
            "message": "the scan stopped before every retained body was checked",
        }]);
    }
    response["meta"]["applied_filters"] = json!({
        "namespace_ids": body.namespace_ids,
        "from": body.from,
        "to": body.to,
        "mode": body.mode,
    });
    response["meta"]["next_cursor"] = match next_cursor {
        Some(token) => Value::String(token),
        None => Value::Null,
    };
    Json(response).into_response()
}

#[derive(Deserialize)]
struct ExportBody {
    #[serde(default)]
    namespace_ids: Vec<String>,
    format: String,
    #[serde(default)]
    include_content: bool,
    #[serde(default)]
    from: Option<String>,
    #[serde(default)]
    to: Option<String>,
}

fn export_dir(state: &AppState) -> std::path::PathBuf {
    std::path::Path::new(&state.config.data_dir).join("exports")
}

fn owned_namespaces(
    state: &AppState,
    tenant: &[u8; 16],
    requested: &[String],
) -> Option<Vec<[u8; 16]>> {
    let ids = state.catalog.list_namespace_ids(tenant).unwrap_or_default();
    if requested.is_empty() {
        return Some(ids.into_iter().map(|(id, _)| id).collect());
    }
    let mut out = Vec::new();
    for name in requested {
        let raw = name.strip_prefix("ns_").unwrap_or(name);
        let Ok(bytes) = hex::decode(raw) else {
            return None;
        };
        if bytes.len() != 16 {
            return None;
        }
        let mut id = [0u8; 16];
        id.copy_from_slice(&bytes);
        if !ids.iter().any(|(known, _)| known == &id) {
            return None;
        }
        out.push(id);
    }
    Some(out)
}

fn job_json(job: &crate::export::ExportJob) -> Value {
    json!({
        "job_id": job.job_id,
        "state": job.state,
        "kind": "export",
        "format": job.format,
        "rows": job.rows.to_string(),
        "bytes": job.bytes.to_string(),
        "checksum_sha256": job.checksum_sha256,
        "wire_schema_versions": job.wire_schema_versions,
        "normalizer_versions": job.normalizer_versions,
        "expires_at_ns": job.expires_at_ns.to_string(),
        "progress": if job.state == "complete" { "1" } else { "0" },
        "safe_error": job.safe_error,
    })
}

async fn create_export(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ExportBody>,
) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let _query = match take_query(&state, &scope.tenant) {
        Ok(slot) => slot,
        Err(response) => return response,
    };
    let Some(idempotency) = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty() && value.len() <= 128)
    else {
        return error(StatusCode::BAD_REQUEST, "invalid_request", false);
    };
    if body.format != "jsonl" && body.format != "arrow" {
        return error(StatusCode::BAD_REQUEST, "invalid_request", false);
    }
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if body.include_content
        && !(token.starts_with("Bearer ack_") || token.starts_with("Bearer adk_"))
    {
        return error(StatusCode::FORBIDDEN, "forbidden", false);
    }
    let Some(namespaces) = owned_namespaces(&state, &scope.tenant, &body.namespace_ids) else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    let window = match (body.from.as_deref(), body.to.as_deref()) {
        (None, None) => None,
        (Some(from), Some(to)) => match (parse_time_ns(from), parse_time_ns(to)) {
            (Some(from_ns), Some(to_ns)) if from_ns < to_ns => Some((from_ns, to_ns)),
            _ => return error(StatusCode::BAD_REQUEST, "invalid_filter", false),
        },
        _ => return error(StatusCode::BAD_REQUEST, "invalid_filter", false),
    };
    let now_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0);
    let request = crate::export::ExportRequest {
        tenant: scope.tenant,
        format: body.format,
        include_content: body.include_content,
        namespaces: namespaces.clone(),
        window,
        idempotency_key: idempotency.to_string(),
        max_bytes: state.config.max_scan_bytes,
        now_ns,
    };
    let dir = export_dir(&state);
    match crate::export::lookup_idempotency(&dir, &request) {
        crate::export::Existing::Conflict => {
            return error(StatusCode::BAD_REQUEST, "invalid_request", false);
        }
        crate::export::Existing::Same(job) => {
            if job.state == "failed" {
                return error(StatusCode::TOO_MANY_REQUESTS, "query_budget_exceeded", true);
            }
            return Json(envelope(&state, job_json(&job))).into_response();
        }
        crate::export::Existing::Fresh => {}
    }
    let opened = state.catalog.open_export_snapshot(&namespaces);
    let (pin, snapshot) = match opened {
        Ok(pair) => pair,
        Err(_) => return error(StatusCode::INTERNAL_SERVER_ERROR, "internal", true),
    };
    let job = crate::export::finish_export_until(
        &dir,
        &request,
        &snapshot,
        std::time::Instant::now() + state.config.export_timeout,
    );
    state.catalog.close_read_snapshot(pin);
    match job {
        Ok(job) if job.state == "failed" => {
            error(StatusCode::TOO_MANY_REQUESTS, "query_budget_exceeded", true)
        }
        Ok(job) => Json(envelope(&state, job_json(&job))).into_response(),
        Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR, "internal", true),
    }
}

async fn job_status(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(job_id): Path<String>,
) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let Some(job) = crate::export::load_owned(&export_dir(&state), &job_id, &scope.tenant) else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    let now_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0);
    let epoch = state.catalog.read_u64_meta("deletion_epoch").unwrap_or(0);
    let job = crate::export::refresh(&export_dir(&state), job, now_ns, epoch);
    Json(envelope(&state, job_json(&job))).into_response()
}

async fn cancel_export(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(job_id): Path<String>,
) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    match crate::export::cancel(&export_dir(&state), &job_id, &scope.tenant) {
        Some(job) => Json(envelope(&state, job_json(&job))).into_response(),
        None => error(StatusCode::NOT_FOUND, "not_found", false),
    }
}

async fn download_export(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(job_id): Path<String>,
) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let dir = export_dir(&state);
    let Some(job) = crate::export::load_owned(&dir, &job_id, &scope.tenant) else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    let now_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0);
    let epoch = state.catalog.read_u64_meta("deletion_epoch").unwrap_or(0);
    let job = crate::export::refresh(&dir, job, now_ns, epoch);
    let Some(chunks) = crate::export::artifact_chunks(&dir, &job, || {
        state
            .catalog
            .read_u64_meta("deletion_epoch")
            .unwrap_or(u64::MAX)
    }) else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    let content_type = if job.format == "arrow" {
        "application/vnd.apache.arrow.file"
    } else {
        "application/x-ndjson"
    };
    let body = chunks.concat();
    (
        [
            (header::CONTENT_TYPE, content_type),
            (header::CONTENT_DISPOSITION, "attachment"),
        ],
        body,
    )
        .into_response()
}

#[derive(Deserialize, Default)]
struct QueryFilters {
    #[serde(default)]
    provider: Vec<String>,
    #[serde(default)]
    model: Vec<String>,
    capture_partial: Option<bool>,
}

#[derive(Deserialize)]
struct QueryBody {
    #[serde(default)]
    namespace_id: Option<String>,
    #[serde(default)]
    namespace_ids: Vec<String>,
    from: Option<String>,
    to: Option<String>,
    #[serde(default)]
    filters: QueryFilters,
    #[serde(default)]
    metrics: Vec<String>,
    #[serde(default)]
    group_by: Vec<String>,
    #[serde(default)]
    sql: Option<String>,
    limit: Option<usize>,
}

async fn query(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<QueryBody>,
) -> Response {
    let _timer = crate::state::QueryTimer::start(&state.ops, "query");
    let scope = match auth_read(&state, &headers) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let _query = match take_query(&state, &scope.tenant) {
        Ok(slot) => slot,
        Err(response) => return response,
    };
    let mut requested = body.namespace_ids.clone();
    if let Some(namespace) = body.namespace_id.clone() {
        requested.push(namespace);
    }
    let Some(ids) = owned_namespaces(&state, &scope.tenant, &requested) else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    let span_filter = match span_filter_from(&body) {
        Ok(filter) => filter,
        Err(response) => return response,
    };
    if body.sql.as_deref().is_some_and(|sql| !sql.is_empty()) && !span_filter.is_open() {
        return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_filter", false);
    }
    let row_limit = match body.limit {
        None => state.config.max_result_rows as usize,
        Some(0) => return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_filter", false),
        Some(limit) if limit > state.config.max_result_rows as usize => {
            return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_filter", false);
        }
        Some(limit) => limit,
    };
    if let Some(sql) = body.sql.as_deref().filter(|sql| !sql.is_empty()) {
        let mut reserved = match reserve_exec(&state) {
            Ok(reserved) => reserved,
            Err(response) => return response,
        };
        reserved.budget.max_rows = row_limit;
        let (pin, sources) = match state.catalog.open_span_sources(&ids) {
            Ok(opened) => opened,
            Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
        };
        let scanned = run_spans_sql_within_sources(&sources, &ids, sql, reserved.budget).await;
        state.catalog.close_read_snapshot(pin);
        return match scanned {
            Ok(table) => table_response(
                &state,
                &headers,
                table
                    .columns
                    .iter()
                    .map(|name| json!({"name": name, "type": "string", "unit": ""}))
                    .collect(),
                table.rows.into_iter().map(|row| json!(row)).collect(),
                query_applied(&body),
            ),
            Err(QueryError::BudgetExceeded) => {
                error(StatusCode::TOO_MANY_REQUESTS, "query_budget_exceeded", true)
            }
            Err(_) => error(StatusCode::BAD_REQUEST, "invalid_argument", false),
        };
    }
    let applied = query_applied(&body);
    if body.group_by.iter().any(|name| name != "request_model") {
        return error(StatusCode::BAD_REQUEST, "invalid_argument", false);
    }
    if body.group_by.iter().any(|name| name == "request_model") {
        let reserved = match reserve_exec(&state) {
            Ok(reserved) => reserved,
            Err(response) => return response,
        };
        let grouped = if span_filter.is_open() {
            let (pin, sources) = match state.catalog.open_span_sources(&ids) {
                Ok(opened) => opened,
                Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
            };
            let grouped = grouped_llm_within(&sources, &ids, reserved.budget).await;
            state.catalog.close_read_snapshot(pin);
            grouped
        } else {
            let snap = match state.catalog.snapshot(&ids) {
                Ok(snap) => snap,
                Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
            };
            let spans = filter_spans(&snap.spans, &span_filter);
            grouped_llm_calls_within(&spans, reserved.budget).await
        };
        let mut grouped = match grouped {
            Ok(rows) => rows,
            Err(QueryError::BudgetExceeded) => {
                return error(StatusCode::TOO_MANY_REQUESTS, "query_budget_exceeded", true);
            }
            Err(_) => return error(StatusCode::BAD_REQUEST, "invalid_argument", false),
        };
        if grouped.len() > row_limit {
            if body.limit.is_none() {
                return error(StatusCode::TOO_MANY_REQUESTS, "query_budget_exceeded", true);
            }
            grouped.truncate(row_limit);
        }
        let columns = json!([
            {"name": "request_model", "type": "string", "unit": ""},
            {"name": "llm_calls", "type": "metric", "unit": "count"},
            {"name": "errors", "type": "metric", "unit": "count"},
            {"name": "known_output_tokens", "type": "metric", "unit": "tokens"},
            {"name": "output_known_n", "type": "metric", "unit": "count"},
        ]);
        let rows: Vec<Value> = grouped
            .into_iter()
            .map(|row| {
                json!([
                    row.request_model,
                    row.llm_calls.to_string(),
                    row.errors.to_string(),
                    row.known_output_tokens.map(|n| n.to_string()),
                    row.output_known_n.to_string(),
                ])
            })
            .collect();
        return table_response(
            &state,
            &headers,
            columns.as_array().cloned().unwrap_or_default(),
            rows,
            applied,
        );
    }
    let view = if span_filter.is_open() {
        match load_overview(&state.catalog, &ids) {
            Ok(view) => view,
            Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
        }
    } else {
        let mut snap = match state.catalog.snapshot(&ids) {
            Ok(snap) => snap,
            Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
        };
        snap.spans = filter_spans(&snap.spans, &span_filter);
        span_overview(&snap)
    };
    let names = if body.metrics.is_empty() {
        vec!["llm_calls".to_string()]
    } else {
        body.metrics
    };
    let mut columns = Vec::new();
    let mut row = Vec::new();
    for name in &names {
        let Some(metric) = query_metric(&view, name) else {
            return error(StatusCode::BAD_REQUEST, "invalid_argument", false);
        };
        columns.push(json!({"name": name, "type": "metric", "unit": metric.unit}));
        row.push(serde_json::to_value(metric).unwrap_or(Value::Null));
    }
    table_response(&state, &headers, columns, vec![Value::Array(row)], applied)
}

fn span_filter_from(body: &QueryBody) -> Result<SpanFilter, Response> {
    let (from_ns, to_ns) = time_window(body.from.as_deref(), body.to.as_deref())?;
    Ok(SpanFilter {
        from_ns,
        to_ns,
        providers: body.filters.provider.clone(),
        models: body.filters.model.clone(),
        capture_partial: body.filters.capture_partial,
    })
}

fn query_applied(body: &QueryBody) -> Value {
    json!({
        "namespace_id": body.namespace_id,
        "namespace_ids": body.namespace_ids,
        "from": body.from,
        "to": body.to,
        "provider": body.filters.provider,
        "model": body.filters.model,
        "capture_partial": body.filters.capture_partial,
        "group_by": body.group_by,
        "limit": body.limit,
    })
}

fn wants_arrow_stream(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value.split(',').any(|part| {
                part.trim()
                    .starts_with("application/vnd.apache.arrow.stream")
            })
        })
}

fn cell_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn table_response(
    state: &AppState,
    headers: &HeaderMap,
    columns: Vec<Value>,
    rows: Vec<Value>,
    applied: Value,
) -> Response {
    if wants_arrow_stream(headers) {
        let names: Vec<String> = columns
            .iter()
            .map(|column| {
                column
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("column")
                    .to_string()
            })
            .collect();
        let string_rows: Vec<Vec<String>> = rows
            .iter()
            .filter_map(Value::as_array)
            .map(|row| row.iter().map(cell_text).collect())
            .collect();
        return match arrow_ipc_stream(&names, &string_rows) {
            Ok(bytes) => (
                [(header::CONTENT_TYPE, "application/vnd.apache.arrow.stream")],
                bytes,
            )
                .into_response(),
            Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR, "internal", true),
        };
    }
    let mut body = envelope(state, json!({"columns": columns, "rows": rows}));
    body["meta"]["applied_filters"] = applied;
    Json(body).into_response()
}

fn query_metric<'a>(
    view: &'a infra_query::Overview,
    name: &str,
) -> Option<&'a infra_analytics::Metric> {
    match name {
        "llm_calls" => Some(&view.llm_calls),
        "tool_observations" => Some(&view.tool_observations),
        "error_rate" | "llm_error_rate" => Some(&view.error_rate),
        "output_tokens" => Some(&view.output_tokens),
        "latency_p50" => Some(&view.latency_p50),
        "latency_p95" => Some(&view.latency_p95),
        _ => None,
    }
}

async fn metrics(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if auth_read(&state, &headers).is_err() {
        return error(StatusCode::UNAUTHORIZED, "unauthenticated", false);
    }
    let levels = state.catalog.segment_levels().unwrap_or((0, 0, 0));
    let (inbox_spans, inbox_contents, inbox_observations) =
        state.catalog.inbox_rows().unwrap_or((0, 0, 0));
    let sample = state.catalog.sample_ops().ok();
    let now = unix_now_ns();
    let age = |then: Option<u64>| then.map(|ts| now.saturating_sub(ts) / 1_000_000_000);
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        state.ops.render(&crate::state::StoreGauges {
            levels,
            inbox_spans,
            inbox_contents,
            inbox_observations,
            catalog_bytes: state.catalog.catalog_bytes().unwrap_or(0),
            inbox_bytes: sample.as_ref().map(|item| item.inbox_bytes).unwrap_or(0),
            span_oldest_age: age(sample.as_ref().and_then(|item| item.inbox_span_oldest_ns)),
            content_oldest_age: age(sample
                .as_ref()
                .and_then(|item| item.inbox_content_oldest_ns)),
            observation_oldest_age: age(sample
                .as_ref()
                .and_then(|item| item.inbox_observation_oldest_ns)),
            index_lag_generations: sample
                .as_ref()
                .map(|item| item.index_lag_generations)
                .unwrap_or(0),
            oldest_snapshot_age: age(sample.as_ref().and_then(|item| item.oldest_snapshot_ns)),
            disk_free_ratio: sample.as_ref().and_then(|item| item.disk_free_ratio),
            backup_age: age(sample.as_ref().and_then(|item| item.backup_completed_ns)),
            recovery_age: age(sample.as_ref().and_then(|item| item.recovery_committed_ns)),
            startup_to_ready: state.ready_seconds.get().copied(),
        }),
    )
        .into_response()
}

#[derive(Deserialize)]
struct HealthParams {
    #[serde(default)]
    namespace_ids: Vec<String>,
    from: Option<String>,
    to: Option<String>,
}

fn time_window(
    from: Option<&str>,
    to: Option<&str>,
) -> Result<(Option<u64>, Option<u64>), Response> {
    match (from, to) {
        (None, None) => Ok((None, None)),
        (Some(from), Some(to)) => match (parse_time_ns(from), parse_time_ns(to)) {
            (Some(from_ns), Some(to_ns)) if from_ns < to_ns => Ok((Some(from_ns), Some(to_ns))),
            _ => Err(error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_filter",
                false,
            )),
        },
        _ => Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_filter",
            false,
        )),
    }
}

fn usage_json(row: &infra_analytics::UsageReport) -> Value {
    let part = |sum: u64, known: u64, eligible: u64| {
        json!({
            "sum": sum.to_string(),
            "known": known.to_string(),
            "eligible": eligible.to_string(),
        })
    };
    let missing: serde_json::Map<String, Value> = row
        .missing
        .iter()
        .map(|(reason, count)| (reason.clone(), Value::String(count.to_string())))
        .collect();
    json!({
        "provider": row.provider,
        "model": row.model,
        "calls": row.calls.to_string(),
        "errors": row.errors.to_string(),
        "tokens": {
            "input": part(row.input_tokens, row.input_known, row.calls),
            "output": part(row.output_tokens, row.output_known, row.calls),
            "cache_read": part(row.cache_read_tokens, row.cache_read_known, row.calls),
            "cache_write": part(row.cache_write_tokens, row.cache_write_known, row.calls),
        },
        "latency_p50_ms": serde_json::to_value(&row.latency_p50).unwrap_or(Value::Null),
        "latency_p95_ms": serde_json::to_value(&row.latency_p95).unwrap_or(Value::Null),
        "rate_version": row.rate_version,
        "currency": row.currency,
        "spend": {
            "status": row.spend_status,
            "known_subtotal": row.known_subtotal,
            "known": row.spend_known.to_string(),
            "eligible": row.calls.to_string(),
        },
        "missing": missing,
    })
}

fn priced_usage(
    state: &AppState,
    tenant: &[u8; 16],
    spans: &[infra_model::SpanRecord],
) -> Result<Vec<Value>, ()> {
    let now = unix_now_ns();
    let mut seen =
        std::collections::HashMap::<(String, String), Option<infra_analytics::RateCard>>::new();
    let mut failed = false;
    let rows = model_usage(spans, |provider, model| {
        if failed {
            return None;
        }
        let key = (provider.to_string(), model.to_string());
        if let Some(found) = seen.get(&key) {
            return found.clone();
        }
        let card = match state.catalog.find_rate_card(tenant, provider, model, now) {
            Ok(Some(card)) => match card.to_rate_card() {
                Ok(rate) => Some(rate),
                Err(_) => {
                    failed = true;
                    None
                }
            },
            Ok(None) => None,
            Err(_) => {
                failed = true;
                None
            }
        };
        seen.insert(key, card.clone());
        card
    });
    if failed {
        return Err(());
    }
    Ok(rows.iter().map(usage_json).collect())
}

async fn usage(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HealthParams>,
) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let _query = match take_query(&state, &scope.tenant) {
        Ok(slot) => slot,
        Err(response) => return response,
    };
    let (from_ns, to_ns) = match time_window(q.from.as_deref(), q.to.as_deref()) {
        Ok(window) => window,
        Err(response) => return response,
    };
    let requested = split_csv(&q.namespace_ids);
    let Some(ids) = owned_namespaces(&state, &scope.tenant, &requested) else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    let snap = match state.catalog.snapshot(&ids) {
        Ok(snap) => snap,
        Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
    };
    if snap.spans.len() > 100_000 {
        return error(StatusCode::TOO_MANY_REQUESTS, "query_budget_exceeded", true);
    }
    let windowed = if from_ns.is_some() || to_ns.is_some() {
        Some(filter_spans(
            &snap.spans,
            &SpanFilter {
                from_ns,
                to_ns,
                ..SpanFilter::default()
            },
        ))
    } else {
        None
    };
    let spans = windowed.as_deref().unwrap_or(snap.spans.as_slice());
    let Ok(data) = priced_usage(&state, &scope.tenant, spans) else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false);
    };
    let mut body = envelope(&state, json!(data));
    body["meta"]["applied_filters"] = json!({
        "namespace_ids": q.namespace_ids,
        "from": q.from,
        "to": q.to,
    });
    Json(body).into_response()
}

fn tool_json(row: &infra_analytics::ToolReport) -> Value {
    let reasons: serde_json::Map<String, Value> = row
        .not_observed_reasons
        .iter()
        .map(|(reason, count)| (reason.clone(), Value::String(count.to_string())))
        .collect();
    let requesters: Vec<Value> = row
        .requesters
        .iter()
        .map(|item| {
            json!({
                "provider": item.provider,
                "model": item.model,
                "linked": item.linked,
                "requested": item.requested.to_string(),
                "observed": item.observed.to_string(),
                "not_observed": item.not_observed.to_string(),
                "other": item.other.to_string(),
                "observed_errors": item.observed_errors.to_string(),
            })
        })
        .collect();
    json!({
        "name": row.name,
        "requested": row.requested.to_string(),
        "observed": row.observed.to_string(),
        "not_observed": row.not_observed.to_string(),
        "other": row.other.to_string(),
        "observed_errors": row.observed_errors.to_string(),
        "not_observed_reasons": reasons,
        "requesters": requesters,
    })
}

async fn tools(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HealthParams>,
) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let _query = match take_query(&state, &scope.tenant) {
        Ok(slot) => slot,
        Err(response) => return response,
    };
    let (from_ns, to_ns) = match time_window(q.from.as_deref(), q.to.as_deref()) {
        Ok(window) => window,
        Err(response) => return response,
    };
    let requested = split_csv(&q.namespace_ids);
    let Some(ids) = owned_namespaces(&state, &scope.tenant, &requested) else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    let snap = match state.catalog.snapshot(&ids) {
        Ok(snap) => snap,
        Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
    };
    if snap.spans.len() > 100_000 {
        return error(StatusCode::TOO_MANY_REQUESTS, "query_budget_exceeded", true);
    }
    let windowed = if from_ns.is_some() || to_ns.is_some() {
        Some(filter_spans(
            &snap.spans,
            &SpanFilter {
                from_ns,
                to_ns,
                ..SpanFilter::default()
            },
        ))
    } else {
        None
    };
    let spans = windowed.as_deref().unwrap_or(snap.spans.as_slice());
    let data: Vec<Value> = tool_activity(spans).iter().map(tool_json).collect();
    let mut body = envelope(&state, json!(data));
    body["meta"]["applied_filters"] = json!({
        "namespace_ids": q.namespace_ids,
        "from": q.from,
        "to": q.to,
    });
    Json(body).into_response()
}

async fn data_health(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HealthParams>,
) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let _query = match take_query(&state, &scope.tenant) {
        Ok(slot) => slot,
        Err(response) => return response,
    };
    let (from_ns, to_ns) = match time_window(q.from.as_deref(), q.to.as_deref()) {
        Ok(window) => window,
        Err(response) => return response,
    };
    let requested = split_csv(&q.namespace_ids);
    let Some(ids) = owned_namespaces(&state, &scope.tenant, &requested) else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    let snap = match state.catalog.snapshot(&ids) {
        Ok(snap) => snap,
        Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
    };
    if snap.spans.len() > 100_000 {
        return error(StatusCode::TOO_MANY_REQUESTS, "query_budget_exceeded", true);
    }
    let now = unix_now_ns();
    let windowed = if from_ns.is_some() || to_ns.is_some() {
        Some(filter_spans(
            &snap.spans,
            &SpanFilter {
                from_ns,
                to_ns,
                ..SpanFilter::default()
            },
        ))
    } else {
        None
    };
    let spans = windowed.as_deref().unwrap_or(snap.spans.as_slice());
    let mut seen =
        std::collections::HashMap::<([u8; 16], [u8; 16], String, String), StoredRef>::new();
    let refs = reference_counts(spans, now, |namespace, hash, schema, policy| {
        let key = (*namespace, *hash, schema.to_string(), policy.to_string());
        if let Some(found) = seen.get(&key) {
            return *found;
        }
        let stored = stored_ref(&state, namespace, hash, schema, policy, now);
        seen.insert(key, stored);
        stored
    });
    let mut unknown = std::collections::BTreeMap::<String, u64>::new();
    for span in spans {
        let extra = span
            .extra_attributes
            .iter()
            .filter(|attr| attr.key.starts_with("aelio."))
            .count() as u64;
        if extra > 0 {
            *unknown.entry(span.sdk_version.clone()).or_default() += extra;
        }
    }
    let unknown_attributes: serde_json::Map<String, Value> = unknown
        .into_iter()
        .map(|(sdk, count)| (sdk, Value::String(count.to_string())))
        .collect();
    let counts = state.ops.ingest_counts();
    let mut rejections = serde_json::Map::new();
    for (code, n) in &counts.rejections {
        rejections.insert((*code).to_string(), Value::String(n.to_string()));
    }
    let sample = state.catalog.sample_ops().ok();
    let now = unix_now_ns();
    let age = |then: Option<u64>| then.map(|ts| now.saturating_sub(ts) / 1_000_000_000);
    let mut body = envelope(
        &state,
        json!({
            "accepted_watermark": state.catalog.read_u64_meta("accepted_seq").unwrap_or(0).to_string(),
            "deletion_epoch": state.catalog.read_u64_meta("deletion_epoch").unwrap_or(0).to_string(),
            "receipts": {
                "traces_accepted": counts.traces_accepted.to_string(),
                "traces_duplicate": counts.traces_duplicate.to_string(),
                "traces_rejected": counts.traces_rejected.to_string(),
                "traces_refused": counts.traces_refused.to_string(),
                "logs_accepted": counts.logs_accepted.to_string(),
                "logs_duplicate": counts.logs_duplicate.to_string(),
                "logs_rejected": counts.logs_rejected.to_string(),
                "logs_refused": counts.logs_refused.to_string(),
            },
            "rejections": rejections,
            "references": {
                "eligible": refs.eligible.to_string(),
                "available": refs.available.to_string(),
                "missing": refs.missing.to_string(),
                "pending": refs.pending.to_string(),
                "expired": refs.expired.to_string(),
                "unavailable": refs.unavailable.to_string(),
            },
            "unknown_attributes": unknown_attributes,
            "lags": {
                "index_generations": sample.as_ref().map(|item| item.index_lag_generations).unwrap_or(0).to_string(),
                "inbox_span_oldest_s": age(sample.as_ref().and_then(|item| item.inbox_span_oldest_ns)).map(|n| n.to_string()),
                "inbox_content_oldest_s": age(sample.as_ref().and_then(|item| item.inbox_content_oldest_ns)).map(|n| n.to_string()),
                "backup_age_s": age(sample.as_ref().and_then(|item| item.backup_completed_ns)).map(|n| n.to_string()),
                "recovery_age_s": age(sample.as_ref().and_then(|item| item.recovery_committed_ns)).map(|n| n.to_string()),
            },
        }),
    );
    body["meta"]["applied_filters"] = json!({
        "namespace_ids": q.namespace_ids,
        "from": q.from,
        "to": q.to,
    });
    Json(body).into_response()
}

#[derive(Deserialize)]
struct RevokeBody {
    key_id: String,
}

#[derive(Deserialize)]
struct RetentionBody {
    facts_days: u32,
    content_days: u32,
}

async fn set_retention(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<RetentionBody>,
) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !token.starts_with("Bearer adk_") {
        return error(StatusCode::FORBIDDEN, "forbidden", false);
    }
    match state
        .catalog
        .set_retention(body.facts_days, body.content_days)
    {
        Ok(epoch) => {
            note_audit(
                &state,
                scope.tenant,
                scope.key_id,
                "retention",
                &format!("{} {}", body.facts_days, body.content_days),
            );
            Json(envelope(
                &state,
                json!({"policy_epoch": epoch.to_string(), "facts_days": body.facts_days, "content_days": body.content_days}),
            ))
            .into_response()
        }
        Err(_) => error(StatusCode::BAD_REQUEST, "invalid_argument", false),
    }
}

async fn drop_span_days(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let scope = match require_admin(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    match state.catalog.drop_expired_span_days(unix_now_ns()) {
        Ok(removed) => {
            note_audit(
                &state,
                scope.tenant,
                scope.key_id,
                "span_drop",
                &removed.to_string(),
            );
            Json(envelope(
                &state,
                json!({"spans_removed": removed.to_string()}),
            ))
            .into_response()
        }
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", true),
    }
}

async fn purge_bodies(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let scope = match require_admin(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    match state.catalog.purge_expired_bodies(unix_now_ns()) {
        Ok(stripped) => {
            note_audit(
                &state,
                scope.tenant,
                scope.key_id,
                "body_purge",
                &stripped.to_string(),
            );
            Json(envelope(
                &state,
                json!({"bodies_removed": stripped.to_string()}),
            ))
            .into_response()
        }
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", true),
    }
}

async fn gc_markers(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let scope = match require_admin(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    match state.catalog.gc_unreferenced_markers(unix_now_ns()) {
        Ok(removed) => {
            note_audit(
                &state,
                scope.tenant,
                scope.key_id,
                "marker_gc",
                &removed.to_string(),
            );
            Json(envelope(
                &state,
                json!({"markers_removed": removed.to_string()}),
            ))
            .into_response()
        }
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", true),
    }
}

fn note_audit(state: &AppState, tenant: [u8; 16], actor: [u8; 16], kind: &str, target: &str) {
    let _ = state.catalog.append_audit(tenant, actor, kind, target);
}

fn require_admin(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<infra_storage::AuthScope, Response> {
    let scope = auth_read(state, headers)?;
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if token.starts_with("Bearer adk_") {
        Ok(scope)
    } else {
        Err(error(StatusCode::FORBIDDEN, "forbidden", false))
    }
}

fn backup_json(status: Option<infra_storage::BackupStatus>) -> Value {
    let Some(status) = status else {
        return json!({
            "backup_id": null,
            "state": "absent",
            "started_ns": null,
            "completed_ns": null,
            "catalog_generation": null,
            "accepted_seq": null,
            "object_key": null,
        });
    };
    json!({
        "backup_id": hex::encode(status.backup_id),
        "state": status.state,
        "started_ns": status.started_ns.to_string(),
        "completed_ns": status.completed_ns.to_string(),
        "catalog_generation": status.catalog_generation.to_string(),
        "accepted_seq": status.accepted_seq.to_string(),
        "object_key": status.object_key,
    })
}

async fn backup_status(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(response) = require_admin(&state, &headers) {
        return response;
    }
    match state.catalog.latest_backup() {
        Ok(status) => Json(envelope(&state, backup_json(status))).into_response(),
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
    }
}

#[derive(Deserialize)]
struct RateBody {
    provider: String,
    model: String,
    currency: String,
    version: String,
    effective_from_ns: String,
    input_per_million: String,
    output_per_million: String,
    #[serde(default)]
    cache_read_per_million: Option<String>,
    #[serde(default)]
    cache_write_per_million: Option<String>,
}

fn rate_json(card: &infra_storage::StoredRateCard) -> Value {
    json!({
        "scope": hex::encode(card.scope),
        "provider": card.provider,
        "model": card.model,
        "currency": card.currency,
        "version": card.version,
        "effective_from_ns": card.effective_from_ns.to_string(),
        "input_per_million": card.input_per_million,
        "output_per_million": card.output_per_million,
        "cache_read_per_million": card.cache_read_per_million,
        "cache_write_per_million": card.cache_write_per_million,
    })
}

fn stored_rate_card(
    scope: [u8; 16],
    provider: &str,
    model: &str,
    currency: &str,
    version: &str,
    effective_from_ns: &str,
    input_per_million: &str,
    output_per_million: &str,
    cache_read_per_million: Option<&str>,
    cache_write_per_million: Option<&str>,
) -> Option<infra_storage::StoredRateCard> {
    let field = |value: &str, max: usize| {
        let value = value.trim();
        if value.is_empty() || value.len() > max || value.chars().any(char::is_control) {
            None
        } else {
            Some(value.to_string())
        }
    };
    let optional = |value: Option<&str>| match value.map(str::trim).filter(|text| !text.is_empty())
    {
        None => Some(None),
        Some(text) => field(text, 64).map(Some),
    };
    Some(infra_storage::StoredRateCard {
        scope,
        provider: field(provider, 128)?,
        model: field(model, 128)?,
        currency: field(currency, 16)?,
        version: field(version, 64)?,
        effective_from_ns: effective_from_ns.trim().parse().ok()?,
        input_per_million: field(input_per_million, 64)?,
        output_per_million: field(output_per_million, 64)?,
        cache_read_per_million: optional(cache_read_per_million)?,
        cache_write_per_million: optional(cache_write_per_million)?,
    })
}

async fn list_audit(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<AuditQuery>,
) -> Response {
    let scope = match require_admin(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    match state.catalog.list_audit(&scope.tenant, limit) {
        Ok(rows) => {
            let data: Vec<Value> = rows
                .iter()
                .map(|row| {
                    json!({
                        "seq": row.seq.to_string(),
                        "actor_key": hex::encode(row.actor_key),
                        "kind": row.kind,
                        "target": row.target,
                        "created_at": row.created_at.to_string(),
                    })
                })
                .collect();
            Json(envelope(&state, json!(data))).into_response()
        }
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
    }
}

#[derive(Deserialize)]
struct AuditQuery {
    limit: Option<usize>,
}

async fn list_rate_cards(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let scope = match require_admin(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    match state.catalog.list_rate_cards(&scope.tenant) {
        Ok(cards) => {
            let data: Vec<Value> = cards.iter().map(rate_json).collect();
            Json(envelope(&state, json!(data))).into_response()
        }
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "integrity_error", false),
    }
}

async fn create_rate_card(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<RateBody>,
) -> Response {
    let scope = match require_admin(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let Some(card) = stored_rate_card(
        scope.tenant,
        &body.provider,
        &body.model,
        &body.currency,
        &body.version,
        &body.effective_from_ns,
        &body.input_per_million,
        &body.output_per_million,
        body.cache_read_per_million.as_deref(),
        body.cache_write_per_million.as_deref(),
    ) else {
        return error(StatusCode::BAD_REQUEST, "invalid_argument", false);
    };
    if state.catalog.put_rate_card(&card).is_err() {
        return error(StatusCode::BAD_REQUEST, "invalid_argument", false);
    }
    note_audit(
        &state,
        scope.tenant,
        scope.key_id,
        "rate_card",
        &format!("{} {} {}", card.provider, card.model, card.version),
    );
    Json(envelope(&state, rate_json(&card))).into_response()
}

async fn list_keys(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let scope = match require_admin(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let keys = match state.catalog.list_keys(&scope.tenant) {
        Ok(keys) => keys,
        Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", true),
    };
    let data: Vec<Value> = keys
        .into_iter()
        .map(|key| {
            json!({
                "key_id": hex::encode(key.key_id),
                "kind": key_kind(key.kind),
                "status": key.status,
            })
        })
        .collect();
    Json(envelope(&state, json!(data))).into_response()
}

#[derive(Deserialize)]
struct CreateKeyBody {
    kind: String,
}

async fn create_key(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<CreateKeyBody>,
) -> Response {
    let scope = match require_admin(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let Some((kind, roles)) = key_request(&body.kind) else {
        return error(StatusCode::BAD_REQUEST, "invalid_request", false);
    };
    match state
        .catalog
        .provision_key(kind, scope.tenant, scope.project, roles)
    {
        Ok((token, key_id)) => {
            note_audit(
                &state,
                scope.tenant,
                scope.key_id,
                "key_create",
                &format!("{} {}", hex::encode(key_id), body.kind),
            );
            Json(envelope(
                &state,
                json!({
                    "key_id": hex::encode(key_id),
                    "kind": body.kind,
                    "token": token,
                    "secret_shown_once": true,
                }),
            ))
            .into_response()
        }
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", true),
    }
}

async fn delete_key(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<RevokeBody>,
) -> Response {
    revoke_key(State(state), headers, Json(body)).await
}

async fn revoke_key(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<RevokeBody>,
) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !token.starts_with("Bearer adk_") {
        return error(StatusCode::FORBIDDEN, "forbidden", false);
    }
    let Ok(raw) = hex::decode(body.key_id.trim()) else {
        return error(StatusCode::BAD_REQUEST, "invalid_request", false);
    };
    if raw.len() != 16 {
        return error(StatusCode::BAD_REQUEST, "invalid_request", false);
    }
    let mut key_id = [0u8; 16];
    key_id.copy_from_slice(&raw);
    match state.catalog.revoke_key(&scope.tenant, &key_id) {
        Ok(()) => {
            note_audit(
                &state,
                scope.tenant,
                scope.key_id,
                "key_revoke",
                &hex::encode(key_id),
            );
            Json(envelope(&state, json!({"state": "revoked"}))).into_response()
        }
        Err(_) => error(StatusCode::NOT_FOUND, "not_found", false),
    }
}

async fn delete_case(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<DeleteBody>,
) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !token.starts_with("Bearer adk_") {
        return error(StatusCode::FORBIDDEN, "forbidden", false);
    }
    let Some(idem) = headers.get("idempotency-key").and_then(|v| v.to_str().ok()) else {
        return error(StatusCode::BAD_REQUEST, "invalid_request", false);
    };
    let ns_raw = body
        .namespace_id
        .strip_prefix("ns_")
        .unwrap_or(&body.namespace_id);
    let case_raw = hex::decode(&body.case_id).unwrap_or_default();
    let ns_raw_b = hex::decode(ns_raw).unwrap_or_default();
    if ns_raw_b.len() != 16 || case_raw.len() != 16 {
        return error(StatusCode::BAD_REQUEST, "invalid_request", false);
    }
    let mut ns = [0u8; 16];
    let mut case = [0u8; 16];
    ns.copy_from_slice(&ns_raw_b);
    case.copy_from_slice(&case_raw);
    let owned = state
        .catalog
        .list_namespace_ids(&scope.tenant)
        .unwrap_or_default();
    if !owned.iter().any(|(id, _)| id == &ns) {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    }
    match state.catalog.delete_case(ns, case, idem) {
        Ok(epoch) => {
            note_audit(
                &state,
                scope.tenant,
                scope.key_id,
                "deletion",
                &format!("{} {}", hex::encode(ns), hex::encode(case)),
            );
            Json(envelope(
                &state,
                json!({"deletion_epoch": epoch.to_string(), "state": "hidden"}),
            ))
            .into_response()
        }
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", true),
    }
}

#[derive(Deserialize)]
struct DeleteBody {
    namespace_id: String,
    case_id: String,
}

async fn openapi() -> Json<Value> {
    Json(openapi_document().clone())
}

fn openapi_document() -> &'static Value {
    use std::sync::OnceLock;
    static DOC: OnceLock<Value> = OnceLock::new();
    DOC.get_or_init(|| {
        serde_json::from_str(include_str!("../../../docs/openapi/v1.json"))
            .expect("docs/openapi/v1.json is valid JSON")
    })
}

const CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; frame-ancestors 'none'";

async fn issue_session(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    let mut roles = vec!["read".to_string()];
    if token.starts_with("Bearer ack_") {
        roles.push("content".into());
    }
    if token.starts_with("Bearer adk_") {
        roles.push("admin".into());
    }
    match state
        .catalog
        .issue_console_login(&scope, roles, unix_now_ns())
    {
        Ok(login) => Json(envelope(
            &state,
            json!({"token": login, "expires_in": "10m"}),
        ))
        .into_response(),
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", true),
    }
}

async fn console_login() -> Response {
    console_html(page(
        "Sign in",
        html! {
            h1 { "Sign in" }
            p { "Exchange a one-time login token. API keys stay out of the browser." }
            form method="post" action="/console/login" {
                label { "Login token " input name="token" type="password"; }
                button { "Sign in" }
            }
        },
    ))
}

async fn console_login_post(State(state): State<AppState>, body: String) -> Response {
    let Some(token) = form_field(&body, "token") else {
        return error(StatusCode::BAD_REQUEST, "invalid_argument", false);
    };
    match state.catalog.exchange_console_login(&token, unix_now_ns()) {
        Ok((cookie, _)) => session_redirect("/console", &cookie, false),
        Err(_) => (
            StatusCode::UNAUTHORIZED,
            [(header::CONTENT_SECURITY_POLICY, CSP)],
            "token rejected",
        )
            .into_response(),
    }
}

async fn console_logout(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let Some(cookie) = session_cookie(&headers) else {
        return console_login().await;
    };
    let Ok(session) = state.catalog.console_session(&cookie, unix_now_ns()) else {
        return console_login().await;
    };
    let presented = form_field(&body, "csrf").unwrap_or_default();
    if !infra_storage::Catalog::csrf_matches(&session, &presented) {
        return (
            StatusCode::FORBIDDEN,
            [(header::CONTENT_SECURITY_POLICY, CSP)],
            "csrf rejected",
        )
            .into_response();
    }
    let _ = state.catalog.revoke_console_session(&cookie);
    session_redirect("/console/login", &cookie, true)
}

async fn console_overview(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    let generation = state
        .catalog
        .read_u64_meta("catalog_generation")
        .unwrap_or(0);
    let seq = state.catalog.read_u64_meta("accepted_seq").unwrap_or(0);
    let csrf = hex::encode(session.csrf_secret);
    console_html(page(
        "Overview",
        html! {
            h1 { "Overview" }
            p { "Catalog generation " (generation.to_string()) }
            p { "Accepted watermark " (seq.to_string()) }
            p { "Freshness is the accepted watermark. Derived views can lag." }
            form method="post" action="/console/logout" {
                input type="hidden" name="csrf" value=(csrf);
                button { "Sign out" }
            }
            nav {
                a href="/console/cases" { "Cases" }
                " "
                a href="/console/query" { "Query" }
                " "
                a href="/console/search" { "Search" }
                " "
                a href="/console/health" { "Data health" }
                " "
                a href="/console/usage" { "Usage" }
                " "
                a href="/console/tools" { "Tools" }
                " "
                a href="/console/admin" { "Admin" }
            }
        },
    ))
}

async fn console_cases(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    let _query = match take_query(&state, &session.scope.tenant) {
        Ok(slot) => slot,
        Err(response) => return response,
    };
    let seq = state.catalog.read_u64_meta("accepted_seq").unwrap_or(0);
    let ids = state
        .catalog
        .list_namespace_ids(&session.scope.tenant)
        .unwrap_or_default();
    let namespaces: Vec<[u8; 16]> = ids.iter().map(|(id, _)| *id).collect();
    let page_rows = state.catalog.snapshot(&namespaces).ok().and_then(|snap| {
        let secret = state.catalog.cursor_key().ok()?;
        page_cases(&PageRequest {
            snapshot: &snap,
            namespaces: &namespaces,
            limit: 50,
            cursor: None,
            principal: &session.scope.key_id,
            deletion_epoch: state.catalog.read_u64_meta("deletion_epoch").unwrap_or(0),
            policy_epoch: state.catalog.read_u64_meta("policy_epoch").unwrap_or(0),
            now_ns: unix_now_ns(),
            secret: &secret,
            max_spans: 1_000_000,
            deadline_ns: unix_now_ns().saturating_add(15_000_000_000),
            filter: CaseFilter::default(),
        })
        .ok()
    });
    let rows = page_rows
        .as_ref()
        .map(|page| page.cases.as_slice())
        .unwrap_or(&[]);
    console_html(page(
        "Cases",
        html! {
            h1 { "Cases" }
            p { "Accepted records " (seq.to_string()) }
            @if rows.is_empty() {
                p { "No cases in this session." }
            } @else {
                table {
                    thead { tr { th { "Case" } th { "LLM calls" } th { "Last seen" } } }
                    tbody {
                        @for row in rows {
                            tr {
                                td { a href=(format!("/console/cases/{}", hex::encode(row.case_id))) { (hex::encode(row.case_id)) } }
                                td { (row.llm_calls.to_string()) }
                                td { (row.last_seen.to_string()) }
                            }
                        }
                    }
                }
            }
            a href="/console" { "Overview" }
        },
    ))
}

async fn console_case(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(case_id): Path<String>,
) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    let _query = match take_query(&state, &session.scope.tenant) {
        Ok(slot) => slot,
        Err(response) => return response,
    };
    let missing = || {
        console_html(page(
            "Case",
            html! {
                h1 { "Case" }
                p { "This case is not in the session." }
                a href="/console/cases" { "Cases" }
            },
        ))
    };
    let Ok(case) = hex::decode(&case_id) else {
        return missing();
    };
    if case.len() != 16 {
        return missing();
    }
    let mut case_arr = [0u8; 16];
    case_arr.copy_from_slice(&case);
    let ids = state
        .catalog
        .list_namespace_ids(&session.scope.tenant)
        .unwrap_or_default();
    if ids.len() != 1 {
        return missing();
    }
    let spans = state
        .catalog
        .spans_for_case(&ids[0].0, &case_arr)
        .unwrap_or_default();
    if spans.is_empty() {
        return missing();
    }
    let graph = build_graph(&spans, 200);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let namespace_id = ids[0].0;
    let allow_body = session
        .roles
        .iter()
        .any(|role| role == "content" || role == "admin");
    let coverage = content_coverage(&spans, now, |hash, schema, policy| {
        content_hit(&state, &namespace_id, hash, schema, policy, now)
    });
    let mut ordered = spans.clone();
    ordered.sort_by(|left, right| {
        left.start_ns
            .cmp(&right.start_ns)
            .then(left.span_id.cmp(&right.span_id))
    });
    let timeline: Vec<(String, u64, u64)> = ordered
        .iter()
        .map(|span| (span.span_kind.clone(), span.start_ns, span.end_ns))
        .collect();
    let references = ordered
        .iter()
        .flat_map(|span| shown_refs(&state, span, now, allow_body))
        .collect::<Vec<_>>();
    console_html(page(
        "Case",
        html! {
            h1 { "Case " (case_id) }
            p { "Spans " (spans.len().to_string()) }
            p { "Content coverage " (coverage.status) " " (coverage.occurrence_available.to_string()) "/" (coverage.occurrence_eligible.to_string()) " references, " (coverage.unique_available.to_string()) "/" (coverage.unique_eligible.to_string()) " unique" }
            h2 { "Timeline" }
            (timeline_svg(&timeline))
            table {
                thead { tr { th { "Kind" } th { "Start" } th { "Status" } } }
                tbody {
                    @for span in &ordered {
                        tr {
                            td { (span.span_kind) }
                            td { (ns_to_rfc3339(span.start_ns)) }
                            td { (span.status_code.to_string()) }
                        }
                    }
                }
            }
            h2 { "Content" }
            @if references.is_empty() {
                p { "This case has no content references." }
            } @else {
                table {
                    thead { tr { th { "Role" } th { "Ordinal" } th { "Hash" } th { "Availability" } } }
                    tbody {
                        @for item in &references {
                            tr {
                                td { (item.role) }
                                td { (item.ordinal.to_string()) }
                                td { a href=(item.href.clone()) { (hex::encode(item.hash)) } }
                                td { (item.availability.as_str()) }
                            }
                        }
                    }
                }
            }
            h2 { "Evidence graph" }
            (graph_svg(&graph))
            a href="/console/cases" { "Cases" }
        },
    ))
}

struct ShownRef {
    role: &'static str,
    ordinal: usize,
    hash: [u8; 16],
    availability: Availability,
    href: String,
}

fn shown_refs(
    state: &AppState,
    span: &infra_model::SpanRecord,
    now: u64,
    allow_body: bool,
) -> Vec<ShownRef> {
    let mut refs = Vec::new();
    let push = |refs: &mut Vec<ShownRef>, role: &'static str, hashes: &[[u8; 16]]| {
        for (ordinal, hash) in hashes.iter().enumerate() {
            refs.push(ShownRef {
                role,
                ordinal,
                hash: *hash,
                availability: reference_availability(
                    state,
                    &span.namespace_id,
                    hash,
                    &span.wire_schema_version,
                    &span.redaction_policy,
                    now,
                    allow_body,
                ),
                href: content_href(
                    &span.namespace_id,
                    hash,
                    &span.wire_schema_version,
                    &span.redaction_policy,
                ),
            });
        }
    };
    if let Some(llm) = &span.llm {
        push(&mut refs, "input", &llm.input_hashes);
        if let Some(hashes) = &llm.output_hashes {
            push(&mut refs, "output", hashes);
        }
        if let Some(hash) = llm.tool_defs_hash {
            push(&mut refs, "tool_definition", std::slice::from_ref(&hash));
        }
    }
    if let Some(tool) = &span.tool {
        push(
            &mut refs,
            "tool_call",
            std::slice::from_ref(&tool.call_message_hash),
        );
        if let Some(hash) = tool.result_message_hash {
            push(&mut refs, "tool_result", std::slice::from_ref(&hash));
        }
    }
    refs
}

fn content_href(namespace: &[u8; 16], hash: &[u8; 16], schema: &str, policy: &str) -> String {
    format!(
        "/console/content/{}?namespace_id={}&wire_schema_version={}&redaction_policy={}",
        hex::encode(hash),
        query_escape(&format!("ns_{}", hex::encode(namespace))),
        query_escape(schema),
        query_escape(policy)
    )
}

fn query_escape(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn timeline_svg(rows: &[(String, u64, u64)]) -> Markup {
    let min_start = rows.iter().map(|row| row.1).min().unwrap_or(0);
    let max_end = rows
        .iter()
        .map(|row| row.2.max(row.1))
        .max()
        .unwrap_or(min_start.saturating_add(1));
    let width_ns = max_end.saturating_sub(min_start).max(1);
    let height = 24 + rows.len().saturating_mul(28);
    html! {
        svg xmlns="http://www.w3.org/2000/svg" width="640" height=(height) role="img" aria-label="Case timeline" {
            @for (index, row) in rows.iter().enumerate() {
                @let start = row.1.saturating_sub(min_start);
                @let end = row.2.max(row.1).saturating_sub(min_start);
                @let x = 140 + start.saturating_mul(480) / width_ns;
                @let bar = (end.saturating_sub(start).saturating_mul(480) / width_ns).max(2);
                text x="8" y=(22 + index * 28) { (row.0) }
                rect x=(x) y=(8 + index * 28) width=(bar) height="16" fill="#9bb8c4" {}
            }
        }
        p { "From " (ns_to_rfc3339(min_start)) " to " (ns_to_rfc3339(max_end)) }
    }
}

async fn console_content(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(hash): Path<String>,
    Query(q): Query<ContentQuery>,
) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    let _query = match take_query(&state, &session.scope.tenant) {
        Ok(slot) => slot,
        Err(response) => return response,
    };
    let missing = |message: &str| {
        console_html(page(
            "Content",
            html! {
                h1 { "Content" }
                p { (message) }
                a href="/console/cases" { "Cases" }
            },
        ))
    };
    let raw_hash = hash.strip_prefix("c_").unwrap_or(&hash);
    let Ok(hash_bytes) = hex::decode(raw_hash) else {
        return missing("This content is not in the session.");
    };
    if hash_bytes.len() != 16 {
        return missing("This content is not in the session.");
    }
    let mut content_hash = [0u8; 16];
    content_hash.copy_from_slice(&hash_bytes);
    let raw_ns = q
        .namespace_id
        .strip_prefix("ns_")
        .unwrap_or(&q.namespace_id);
    let Ok(ns_bytes) = hex::decode(raw_ns) else {
        return missing("Content lookup needs a namespace, schema, and policy.");
    };
    if ns_bytes.len() != 16 || q.wire_schema_version.is_empty() || q.redaction_policy.is_empty() {
        return missing("Content lookup needs a namespace, schema, and policy.");
    }
    let mut namespace = [0u8; 16];
    namespace.copy_from_slice(&ns_bytes);
    let ids = state
        .catalog
        .list_namespace_ids(&session.scope.tenant)
        .unwrap_or_default();
    if !ids.iter().any(|(id, _)| id == &namespace) {
        return missing("This content is not in the session.");
    }
    let now = unix_now_ns();
    let allow_body = session
        .roles
        .iter()
        .any(|role| role == "content" || role == "admin");
    let found = state
        .catalog
        .find_content(
            &namespace,
            &content_hash,
            &q.wire_schema_version,
            &q.redaction_policy,
        )
        .ok()
        .flatten();
    let Some(content) = found else {
        return missing("This content is not retained.");
    };
    let availability = stored_availability(Some(&content), now, allow_body);
    let body = if availability == Availability::Available {
        content.body.clone()
    } else {
        None
    };
    console_html(page(
        "Content",
        html! {
            h1 { "Content" }
            p { "Hash " (hex::encode(content_hash)) }
            p { "Kind " (content.kind) }
            p { "Bytes " (content.byte_len.to_string()) }
            p { "Availability " (availability.as_str()) }
            p { "Policy " (content.redaction_policy) }
            p { "Schema " (content.wire_schema_version) }
            p { "First accepted " (ns_to_rfc3339(content.first_accepted_ns)) }
            p { "Expires " (ns_to_rfc3339(content.expires_ns)) }
            @if let Some(body) = body {
                h2 { "Body" }
                pre { (body) }
            } @else if availability == Availability::Forbidden {
                p { "The body is retained. This session cannot read content." }
            } @else if availability == Availability::Expired {
                p { "The body has expired." }
            } @else if availability == Availability::Suppressed {
                p { "The body is suppressed." }
            }
            a href="/console/cases" { "Cases" }
        },
    ))
}

fn graph_svg(graph: &ObservationGraph) -> Markup {
    let height = 48 + graph.nodes.len().saturating_mul(36);
    let mut position = std::collections::HashMap::new();
    for (index, node) in graph.nodes.iter().enumerate() {
        position.insert(node.id.clone(), 24 + index * 36);
    }
    html! {
        svg xmlns="http://www.w3.org/2000/svg" width="640" height=(height) {
            @for edge in &graph.edges {
                @if let (Some(from), Some(to)) = (position.get(&edge.source), position.get(&edge.target)) {
                    line x1="210" y1=(from + 12) x2="250" y2=(to + 12) stroke="#5c6b73" {}
                }
            }
            @for (index, node) in graph.nodes.iter().enumerate() {
                rect x="16" y=(8 + index * 36) width="220" height="24" fill="#e7eef2" {}
                text x="24" y=(24 + index * 36) { (node.kind) " " (node.label) }
            }
        }
        p { "Algorithm " (graph.algorithm_version) }
        p { "Roots " (graph.roots.len().to_string()) }
        @if graph.truncated {
            p { "Omitted nodes " (graph.omitted_nodes.to_string()) }
        }
        @if graph.cross_case_candidates > 0 {
            p { "Cross-case candidates " (graph.cross_case_candidates.to_string()) }
        }
        @if !graph.unresolved.is_empty() {
            p { "Unresolved " (graph.unresolved.join(", ")) }
        }
    }
}

#[derive(Deserialize)]
struct ConsoleQueryForm {
    metric: Option<String>,
}

async fn console_query(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(form): Query<ConsoleQueryForm>,
) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    let _query = match take_query(&state, &session.scope.tenant) {
        Ok(slot) => slot,
        Err(response) => return response,
    };
    let ids = state
        .catalog
        .list_namespace_ids(&session.scope.tenant)
        .unwrap_or_default()
        .into_iter()
        .map(|(id, _)| id)
        .collect::<Vec<_>>();
    let metric = form.metric.unwrap_or_else(|| "llm_calls".into());
    let shown = match load_overview(&state.catalog, &ids) {
        Ok(view) => query_metric(&view, &metric).map(|item| {
            format!(
                "{} {} ({})",
                metric,
                item.value
                    .map(|n| n.to_string())
                    .unwrap_or_else(|| "withheld".into()),
                item.status
            )
        }),
        Err(_) => None,
    };
    console_html(page(
        "Query",
        html! {
            h1 { "Query" }
            form method="get" action="/console/query" {
                label { "Metric "
                    select name="metric" {
                        option value="llm_calls" { "llm_calls" }
                        option value="tool_observations" { "tool_observations" }
                        option value="error_rate" { "error_rate" }
                        option value="output_tokens" { "output_tokens" }
                        option value="latency_p50" { "latency_p50" }
                        option value="latency_p95" { "latency_p95" }
                    }
                }
                button { "Run" }
            }
            @if let Some(shown) = shown {
                p { (shown) }
            } @else {
                p { "That metric is not available." }
            }
            a href="/console" { "Overview" }
        },
    ))
}

#[derive(Deserialize)]
struct ConsoleSearchForm {
    q: Option<String>,
    mode: Option<String>,
    from: Option<String>,
    to: Option<String>,
}

async fn console_search(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(form): Query<ConsoleSearchForm>,
) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    let _query = match take_query(&state, &session.scope.tenant) {
        Ok(slot) => slot,
        Err(response) => return response,
    };
    let allowed = session
        .roles
        .iter()
        .any(|role| role == "content" || role == "admin");
    let query = form.q.unwrap_or_default();
    let mode = form.mode.unwrap_or_else(|| "literal".into());
    let window = match (form.from.as_deref(), form.to.as_deref()) {
        (None, None) | (Some(""), Some("")) | (None, Some("")) | (Some(""), None) => None,
        (Some(from), Some(to)) if !from.is_empty() && !to.is_empty() => {
            match (parse_time_ns(from), parse_time_ns(to)) {
                (Some(from_ns), Some(to_ns)) if from_ns < to_ns => Some((from_ns, to_ns)),
                _ => None,
            }
        }
        _ => None,
    };
    let invalid_window = form.from.as_deref().unwrap_or("").is_empty()
        != form.to.as_deref().unwrap_or("").is_empty()
        || (form.from.as_deref().is_some_and(|value| !value.is_empty())
            && form.to.as_deref().is_some_and(|value| !value.is_empty())
            && window.is_none());
    let mut hits = Vec::new();
    let mut note = String::new();
    if !allowed {
        note = "Content search requires a content-read session.".into();
    } else if invalid_window {
        note = "The time window is invalid.".into();
    } else if !query.is_empty() {
        let allow: Vec<[u8; 16]> = state
            .catalog
            .list_namespace_ids(&session.scope.tenant)
            .unwrap_or_default()
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        match state.catalog.snapshot(&allow) {
            Ok(snap) => {
                let (found, exhaustive, _) = search_checked(
                    &snap.contents,
                    &snap.spans,
                    &query,
                    &mode,
                    &allow,
                    state.config.max_scan_bytes,
                    window,
                    unix_now_ns(),
                );
                if let Some(secret) = state.catalog.cursor_key().ok() {
                    let (from_ns, to_ns) = window.unwrap_or((0, 0));
                    match page_search(&SearchPageRequest {
                        hits: &found,
                        limit: 50,
                        cursor: None,
                        query: &query,
                        mode: &mode,
                        from_ns: window.map(|_| from_ns),
                        to_ns: window.map(|_| to_ns),
                        namespaces: &allow,
                        principal: &session.scope.key_id,
                        deletion_epoch: state.catalog.read_u64_meta("deletion_epoch").unwrap_or(0),
                        policy_epoch: state.catalog.read_u64_meta("policy_epoch").unwrap_or(0),
                        now_ns: unix_now_ns(),
                        secret: &secret,
                    }) {
                        Ok(paged) => {
                            if !exhaustive {
                                note = "The scan stopped before every retained body was checked."
                                    .into();
                            } else if paged.next_cursor.is_some() {
                                note = "Showing the first 50 matches.".into();
                            }
                            hits = paged.hits;
                        }
                        Err(_) => note = "Search is unavailable.".into(),
                    }
                } else {
                    note = "Search is unavailable.".into();
                }
            }
            Err(_) => note = "Search is unavailable.".into(),
        }
    }
    console_html(page(
        "Search",
        html! {
            h1 { "Search" }
            form method="get" action="/console/search" {
                label { "Query " input name="q" type="text" value=(query); }
                label { "Mode "
                    select name="mode" {
                        option value="literal" { "literal" }
                        option value="token" { "token" }
                    }
                }
                label { "From " input name="from" type="text" value=(form.from.unwrap_or_default()); }
                label { "To " input name="to" type="text" value=(form.to.unwrap_or_default()); }
                button { "Search" }
            }
            @if !note.is_empty() {
                p { (note) }
            }
            table {
                thead { tr { th { "Hash" } th { "Snippet" } th { "Expires" } th { "Cases" } } }
                tbody {
                    @for hit in &hits {
                        tr {
                            td { (hex::encode(hit.hash)) }
                            td { (hit.snippet) }
                            td { (hit.expires_ns.to_string()) }
                            td { (hit.cases.len().to_string()) }
                        }
                    }
                }
            }
            a href="/console" { "Overview" }
        },
    ))
}

async fn console_admin(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    let deletion = state.catalog.read_u64_meta("deletion_epoch").unwrap_or(0);
    let recovery = state.catalog.read_u64_meta("recovery_seq").unwrap_or(0);
    let sample = state.catalog.sample_ops().ok();
    let admin = session.roles.iter().any(|role| role == "admin");
    let csrf = hex::encode(session.csrf_secret);
    let disk = sample
        .as_ref()
        .and_then(|item| item.disk_free_ratio)
        .map(|ratio| format!("{:.1}% free", ratio * 100.0))
        .unwrap_or_else(|| "unavailable".into());
    let lag = sample
        .as_ref()
        .map(|item| item.index_lag_generations)
        .unwrap_or(0);
    let inbox_bytes = sample.as_ref().map(|item| item.inbox_bytes).unwrap_or(0);
    let policy = state.catalog.retention().ok();
    let facts_days = policy
        .as_ref()
        .map(|item| item.facts_days)
        .unwrap_or(state.config.facts_days);
    let content_days = policy
        .as_ref()
        .map(|item| item.content_days)
        .unwrap_or(state.config.content_days);
    let policy_epoch = policy.as_ref().map(|item| item.policy_epoch).unwrap_or(0);
    let backup = state.catalog.latest_backup().ok().flatten();
    let backup_line = match &backup {
        Some(status) => format!("{} {}", status.state, status.completed_ns),
        None => "absent".into(),
    };
    let rates = if admin {
        state
            .catalog
            .list_rate_cards(&session.scope.tenant)
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    let audits = if admin {
        state
            .catalog
            .list_audit(&session.scope.tenant, 8)
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    let keys = if admin {
        state
            .catalog
            .list_keys(&session.scope.tenant)
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    console_html(page(
        "Admin",
        html! {
            h1 { "Admin" }
            p { "Fact retention days " (facts_days.to_string()) }
            p { "Content retention days " (content_days.to_string()) }
            p { "Policy epoch " (policy_epoch.to_string()) }
            p { "Deletion epoch " (deletion.to_string()) }
            p { "Recovery sequence " (recovery.to_string()) }
            p { "Index lag generations " (lag.to_string()) }
            p { "Inbox bytes " (inbox_bytes.to_string()) }
            p { "Disk " (disk) }
            p { "Last backup " (backup_line) }
            @if admin {
                form method="post" action="/console/admin/retention" {
                    input type="hidden" name="csrf" value=(csrf);
                    label { "Fact days " input name="facts_days" type="text" value=(facts_days.to_string()); }
                    label { "Content days " input name="content_days" type="text" value=(content_days.to_string()); }
                    button { "Save retention" }
                }
                form method="post" action="/console/admin/retention/drop" {
                    input type="hidden" name="csrf" value=(csrf);
                    button { "Drop expired span days" }
                }
                form method="post" action="/console/admin/purge" {
                    input type="hidden" name="csrf" value=(csrf);
                    button { "Purge expired bodies" }
                }
                form method="post" action="/console/admin/gc" {
                    input type="hidden" name="csrf" value=(csrf);
                    button { "Remove unreferenced markers" }
                }
                form method="post" action="/console/admin/backup" {
                    input type="hidden" name="csrf" value=(csrf);
                    button { "Back up catalog" }
                }
                form method="post" action="/console/admin/rate-cards" {
                    input type="hidden" name="csrf" value=(csrf);
                    label { "Provider " input name="provider" type="text"; }
                    label { "Model " input name="model" type="text"; }
                    label { "Currency " input name="currency" type="text"; }
                    label { "Version " input name="version" type="text"; }
                    label { "Effective from ns " input name="effective_from_ns" type="text" value="0"; }
                    label { "Input per million " input name="input_per_million" type="text"; }
                    label { "Output per million " input name="output_per_million" type="text"; }
                    label { "Cache read per million " input name="cache_read_per_million" type="text"; }
                    label { "Cache write per million " input name="cache_write_per_million" type="text"; }
                    button { "Save rate card" }
                }
                h2 { "Rate cards" }
                @if rates.is_empty() {
                    p { "No rate cards" }
                }
                @for card in &rates {
                    p { (card.provider) " " (card.model) " " (card.version) " " (card.currency) " in " (card.input_per_million) " out " (card.output_per_million) }
                }
                h2 { "Audit" }
                @if audits.is_empty() {
                    p { "No audit receipts" }
                }
                @for receipt in &audits {
                    p { (receipt.seq.to_string()) " " (receipt.kind) " " (receipt.target) }
                }
                form method="post" action="/console/admin/keys" {
                    input type="hidden" name="csrf" value=(csrf);
                    label { "Kind "
                        select name="kind" {
                            option value="ingest" { "ingest" }
                            option value="read" { "read" }
                            option value="content" { "content" }
                            option value="admin" { "admin" }
                        }
                    }
                    button { "Create key" }
                }
                form method="post" action="/console/admin/keys/revoke" {
                    input type="hidden" name="csrf" value=(csrf);
                    label { "Key id " input name="key_id" type="text"; }
                    button { "Revoke key" }
                }
                h2 { "Keys" }
                @if keys.is_empty() {
                    p { "No keys for this tenant." }
                } @else {
                    table {
                        thead { tr { th { "Key" } th { "Kind" } th { "Status" } } }
                        tbody {
                            @for key in &keys {
                                tr {
                                    td { (hex::encode(key.key_id)) }
                                    td { (key_kind(key.kind)) }
                                    td { (key.status) }
                                }
                            }
                        }
                    }
                }
                p { "Secrets are not shown." }
            } @else {
                p { "Key administration requires an admin session." }
            }
            a href="/console" { "Overview" }
        },
    ))
}

async fn console_purge(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    if !session.roles.iter().any(|role| role == "admin") {
        return error(StatusCode::FORBIDDEN, "forbidden", false);
    }
    let presented = form_field(&body, "csrf").unwrap_or_default();
    if !infra_storage::Catalog::csrf_matches(&session, &presented) {
        return (
            StatusCode::FORBIDDEN,
            [(header::CONTENT_SECURITY_POLICY, CSP)],
            "csrf rejected",
        )
            .into_response();
    }
    if state.catalog.purge_expired_bodies(unix_now_ns()).is_err() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", true);
    }
    note_audit(
        &state,
        session.scope.tenant,
        [0; 16],
        "body_purge",
        "console",
    );
    see_admin()
}

fn see_admin() -> Response {
    (
        StatusCode::SEE_OTHER,
        [
            (header::LOCATION, "/console/admin".to_string()),
            (header::CONTENT_SECURITY_POLICY, CSP.to_string()),
        ],
        "",
    )
        .into_response()
}

async fn console_gc(State(state): State<AppState>, headers: HeaderMap, body: String) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    if !session.roles.iter().any(|role| role == "admin") {
        return error(StatusCode::FORBIDDEN, "forbidden", false);
    }
    let presented = form_field(&body, "csrf").unwrap_or_default();
    if !infra_storage::Catalog::csrf_matches(&session, &presented) {
        return (
            StatusCode::FORBIDDEN,
            [(header::CONTENT_SECURITY_POLICY, CSP)],
            "csrf rejected",
        )
            .into_response();
    }
    if state
        .catalog
        .gc_unreferenced_markers(unix_now_ns())
        .is_err()
    {
        return error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", true);
    }
    note_audit(
        &state,
        session.scope.tenant,
        [0; 16],
        "marker_gc",
        "console",
    );
    (
        StatusCode::SEE_OTHER,
        [
            (header::LOCATION, "/console/admin".to_string()),
            (header::CONTENT_SECURITY_POLICY, CSP.to_string()),
        ],
        "",
    )
        .into_response()
}

async fn console_retention(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    if !session.roles.iter().any(|role| role == "admin") {
        return error(StatusCode::FORBIDDEN, "forbidden", false);
    }
    let presented = form_field(&body, "csrf").unwrap_or_default();
    if !infra_storage::Catalog::csrf_matches(&session, &presented) {
        return (
            StatusCode::FORBIDDEN,
            [(header::CONTENT_SECURITY_POLICY, CSP)],
            "csrf rejected",
        )
            .into_response();
    }
    let facts = form_field(&body, "facts_days").and_then(|value| value.parse().ok());
    let content = form_field(&body, "content_days").and_then(|value| value.parse().ok());
    let (Some(facts_days), Some(content_days)) = (facts, content) else {
        return error(StatusCode::BAD_REQUEST, "invalid_argument", false);
    };
    if state
        .catalog
        .set_retention(facts_days, content_days)
        .is_err()
    {
        return error(StatusCode::BAD_REQUEST, "invalid_argument", false);
    }
    note_audit(
        &state,
        session.scope.tenant,
        [0; 16],
        "retention",
        &format!("{facts_days} {content_days}"),
    );
    see_admin()
}

async fn console_drop_spans(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    if !session.roles.iter().any(|role| role == "admin") {
        return error(StatusCode::FORBIDDEN, "forbidden", false);
    }
    let presented = form_field(&body, "csrf").unwrap_or_default();
    if !infra_storage::Catalog::csrf_matches(&session, &presented) {
        return (
            StatusCode::FORBIDDEN,
            [(header::CONTENT_SECURITY_POLICY, CSP)],
            "csrf rejected",
        )
            .into_response();
    }
    if state.catalog.drop_expired_span_days(unix_now_ns()).is_err() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", true);
    }
    note_audit(
        &state,
        session.scope.tenant,
        [0; 16],
        "span_drop",
        "console",
    );
    see_admin()
}

async fn console_revoke_key(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    if !session.roles.iter().any(|role| role == "admin") {
        return error(StatusCode::FORBIDDEN, "forbidden", false);
    }
    let presented = form_field(&body, "csrf").unwrap_or_default();
    if !infra_storage::Catalog::csrf_matches(&session, &presented) {
        return (
            StatusCode::FORBIDDEN,
            [(header::CONTENT_SECURITY_POLICY, CSP)],
            "csrf rejected",
        )
            .into_response();
    }
    let Some(raw_id) = form_field(&body, "key_id") else {
        return error(StatusCode::BAD_REQUEST, "invalid_argument", false);
    };
    let Ok(raw) = hex::decode(raw_id.trim()) else {
        return error(StatusCode::BAD_REQUEST, "invalid_argument", false);
    };
    if raw.len() != 16 {
        return error(StatusCode::BAD_REQUEST, "invalid_argument", false);
    }
    let mut key_id = [0u8; 16];
    key_id.copy_from_slice(&raw);
    if state
        .catalog
        .revoke_key(&session.scope.tenant, &key_id)
        .is_err()
    {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    }
    note_audit(
        &state,
        session.scope.tenant,
        [0; 16],
        "key_revoke",
        &hex::encode(key_id),
    );
    (
        StatusCode::SEE_OTHER,
        [
            (header::LOCATION, "/console/admin".to_string()),
            (header::CONTENT_SECURITY_POLICY, CSP.to_string()),
        ],
        "",
    )
        .into_response()
}

async fn console_admin_backup(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    if !session.roles.iter().any(|role| role == "admin") {
        return error(StatusCode::FORBIDDEN, "forbidden", false);
    }
    let presented = form_field(&body, "csrf").unwrap_or_default();
    if !infra_storage::Catalog::csrf_matches(&session, &presented) {
        return (
            StatusCode::FORBIDDEN,
            [(header::CONTENT_SECURITY_POLICY, CSP)],
            "csrf rejected",
        )
            .into_response();
    }
    let dest = std::path::Path::new(&state.config.data_dir)
        .join("backups")
        .join(unix_now_ns().to_string());
    if state.catalog.backup_catalog(&dest).is_err() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", true);
    }
    note_audit(&state, session.scope.tenant, [0; 16], "backup", "catalog");
    (
        StatusCode::SEE_OTHER,
        [
            (header::LOCATION, "/console/admin".to_string()),
            (header::CONTENT_SECURITY_POLICY, CSP.to_string()),
        ],
        "",
    )
        .into_response()
}

async fn console_rate_card(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    if !session.roles.iter().any(|role| role == "admin") {
        return error(StatusCode::FORBIDDEN, "forbidden", false);
    }
    let presented = form_field(&body, "csrf").unwrap_or_default();
    if !infra_storage::Catalog::csrf_matches(&session, &presented) {
        return (
            StatusCode::FORBIDDEN,
            [(header::CONTENT_SECURITY_POLICY, CSP)],
            "csrf rejected",
        )
            .into_response();
    }
    let Some(card) = stored_rate_card(
        session.scope.tenant,
        &form_field(&body, "provider").unwrap_or_default(),
        &form_field(&body, "model").unwrap_or_default(),
        &form_field(&body, "currency").unwrap_or_default(),
        &form_field(&body, "version").unwrap_or_default(),
        &form_field(&body, "effective_from_ns").unwrap_or_default(),
        &form_field(&body, "input_per_million").unwrap_or_default(),
        &form_field(&body, "output_per_million").unwrap_or_default(),
        form_field(&body, "cache_read_per_million").as_deref(),
        form_field(&body, "cache_write_per_million").as_deref(),
    ) else {
        return error(StatusCode::BAD_REQUEST, "invalid_argument", false);
    };
    if state.catalog.put_rate_card(&card).is_err() {
        return error(StatusCode::BAD_REQUEST, "invalid_argument", false);
    }
    note_audit(
        &state,
        session.scope.tenant,
        [0; 16],
        "rate_card",
        &format!("{} {} {}", card.provider, card.model, card.version),
    );
    see_admin()
}

async fn console_create_key(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    if !session.roles.iter().any(|role| role == "admin") {
        return error(StatusCode::FORBIDDEN, "forbidden", false);
    }
    let presented = form_field(&body, "csrf").unwrap_or_default();
    if !infra_storage::Catalog::csrf_matches(&session, &presented) {
        return (
            StatusCode::FORBIDDEN,
            [(header::CONTENT_SECURITY_POLICY, CSP)],
            "csrf rejected",
        )
            .into_response();
    }
    let Some((kind, roles)) = form_field(&body, "kind").as_deref().and_then(key_request) else {
        return error(StatusCode::BAD_REQUEST, "invalid_request", false);
    };
    let Ok((token, key_id)) =
        state
            .catalog
            .provision_key(kind, session.scope.tenant, session.scope.project, roles)
    else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", true);
    };
    note_audit(
        &state,
        session.scope.tenant,
        [0; 16],
        "key_create",
        &format!(
            "{} {}",
            hex::encode(key_id),
            form_field(&body, "kind").unwrap_or_default()
        ),
    );
    console_html(page(
        "New key",
        html! {
            h1 { "New key" }
            p { "Copy this token now. It is not stored and will not be shown again." }
            p { "Key id " (hex::encode(key_id)) }
            pre { (token) }
            a href="/console/admin" { "Admin" }
        },
    ))
}

fn key_request(kind: &str) -> Option<(u8, Vec<String>)> {
    match kind {
        "ingest" => Some((1, vec!["ingest".into()])),
        "read" => Some((2, vec!["read".into()])),
        "content" => Some((3, vec!["read".into(), "content".into()])),
        "admin" => Some((4, vec!["read".into(), "admin".into()])),
        _ => None,
    }
}

fn key_kind(kind: u8) -> &'static str {
    match kind {
        1 => "ingest",
        2 => "read",
        3 => "content",
        _ => "admin",
    }
}

async fn console_usage(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    let ids = state
        .catalog
        .list_namespace_ids(&session.scope.tenant)
        .unwrap_or_default()
        .into_iter()
        .map(|(id, _)| id)
        .collect::<Vec<_>>();
    let snap = state.catalog.snapshot(&ids).ok();
    let rows = match &snap {
        Some(snap) if snap.spans.len() > 100_000 => None,
        Some(snap) => priced_usage(&state, &session.scope.tenant, &snap.spans).ok(),
        None => None,
    };
    console_html(page(
        "Usage",
        html! {
            h1 { "Usage" }
            p { "Known subtotal counts only spans whose usage and rate were both complete. A partial group is not a full spend." }
            @match rows {
                None => { p { "Usage is unavailable for this snapshot." } },
                Some(rows) if rows.is_empty() => { p { "No LLM calls" } },
                Some(rows) => {
                    table {
                        thead {
                            tr {
                                th { "Provider" }
                                th { "Model" }
                                th { "Calls" }
                                th { "Rate version" }
                                th { "Spend" }
                                th { "Known subtotal" }
                            }
                        }
                        tbody {
                            @for row in &rows {
                                tr {
                                    td { (row["provider"].as_str().unwrap_or("")) }
                                    td { (row["model"].as_str().unwrap_or("")) }
                                    td { (row["calls"].as_str().unwrap_or("")) }
                                    td { (row["rate_version"].as_str().unwrap_or("")) }
                                    td { (row["spend"]["status"].as_str().unwrap_or("")) }
                                    td { (row["spend"]["known_subtotal"].as_str().unwrap_or("")) }
                                }
                            }
                        }
                    }
                }
            }
            nav { a href="/console" { "Overview" } }
        },
    ))
}

async fn console_tools(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    let ids = state
        .catalog
        .list_namespace_ids(&session.scope.tenant)
        .unwrap_or_default()
        .into_iter()
        .map(|(id, _)| id)
        .collect::<Vec<_>>();
    let rows = state.catalog.snapshot(&ids).ok().and_then(|snap| {
        if snap.spans.len() > 100_000 {
            None
        } else {
            Some(tool_activity(&snap.spans))
        }
    });
    console_html(page(
        "Tools",
        html! {
            h1 { "Tools" }
            p { "Not observed means the result was not captured. It is not a failed tool execution. Intervals are reconstructed observations, not measured dispatch time." }
            @match rows {
                None => { p { "Tools are unavailable for this snapshot." } },
                Some(rows) if rows.is_empty() => { p { "No tool observations" } },
                Some(rows) => {
                    table {
                        thead {
                            tr {
                                th { "Name" }
                                th { "Requested" }
                                th { "Observed" }
                                th { "Not observed" }
                                th { "Observed errors" }
                            }
                        }
                        tbody {
                            @for row in &rows {
                                tr {
                                    td { (row.name) }
                                    td { (row.requested.to_string()) }
                                    td { (row.observed.to_string()) }
                                    td { (row.not_observed.to_string()) }
                                    td { (row.observed_errors.to_string()) }
                                }
                            }
                        }
                    }
                }
            }
            nav { a href="/console" { "Overview" } }
        },
    ))
}

async fn console_health(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let session = match require_console(&state, &headers) {
        Ok(session) => session,
        Err(response) => return response,
    };
    let _ = session;
    let recovery = state.catalog.read_u64_meta("recovery_seq").unwrap_or(0);
    let counts = state.ops.ingest_counts();
    let conflicts = counts
        .rejections
        .iter()
        .find(|(code, _)| *code == "span_conflict")
        .map(|(_, n)| *n)
        .unwrap_or(0);
    let content_conflicts = counts
        .rejections
        .iter()
        .find(|(code, _)| *code == "content_conflict")
        .map(|(_, n)| *n)
        .unwrap_or(0);
    let lag = state
        .catalog
        .sample_ops()
        .ok()
        .map(|item| item.index_lag_generations)
        .unwrap_or(0);
    console_html(page(
        "Data health",
        html! {
            h1 { "Data health" }
            p { "Recovery sequence " (recovery.to_string()) }
            p { "Traces accepted " (counts.traces_accepted.to_string()) " duplicate " (counts.traces_duplicate.to_string()) " rejected " (counts.traces_rejected.to_string()) }
            p { "Logs accepted " (counts.logs_accepted.to_string()) " duplicate " (counts.logs_duplicate.to_string()) " rejected " (counts.logs_rejected.to_string()) }
            p { "Span conflicts " (conflicts.to_string()) " content conflicts " (content_conflicts.to_string()) }
            p { "Index lag " (lag.to_string()) " generations" }
            a href="/console" { "Overview" }
        },
    ))
}

fn require_console(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<infra_storage::ConsoleSession, Response> {
    let Some(cookie) = session_cookie(headers) else {
        return Err(console_html(page(
            "Sign in",
            html! {
                h1 { "Sign in" }
                p { "This console requires a session." }
                a href="/console/login" { "Sign in" }
            },
        )));
    };
    match state.catalog.console_session(&cookie, unix_now_ns()) {
        Ok(session) => Ok(session),
        Err(_) => Err(console_html(page(
            "Sign in",
            html! {
                h1 { "Sign in" }
                p { "This session is no longer valid." }
                a href="/console/login" { "Sign in" }
            },
        ))),
    }
}

fn session_cookie(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    for part in raw.split(';') {
        let part = part.trim();
        if let Some(value) = part.strip_prefix("aelio_session=") {
            return Some(value.to_string());
        }
    }
    None
}

fn form_field(body: &str, name: &str) -> Option<String> {
    for pair in body.split('&') {
        let (key, value) = pair.split_once('=')?;
        if key == name {
            return Some(value.to_string());
        }
    }
    None
}

fn stored_availability(
    content: Option<&infra_model::ContentRecord>,
    now: u64,
    allow_body: bool,
) -> Availability {
    let Some(content) = content else {
        return Availability::Missing;
    };
    if content.body_state == BodyState::Suppressed {
        Availability::Suppressed
    } else if content.expires_ns <= now || content.body.is_none() {
        Availability::Expired
    } else if allow_body {
        Availability::Available
    } else {
        Availability::Forbidden
    }
}

fn reference_availability(
    state: &AppState,
    namespace: &[u8; 16],
    hash: &[u8; 16],
    schema: &str,
    policy: &str,
    now: u64,
    allow_body: bool,
) -> Availability {
    match state.catalog.find_content(namespace, hash, schema, policy) {
        Ok(content) => stored_availability(content.as_ref(), now, allow_body),
        Err(_) => Availability::Missing,
    }
}

fn refs_json(
    state: &AppState,
    span: &infra_model::SpanRecord,
    hashes: &[[u8; 16]],
    now: u64,
    allow_body: bool,
) -> Vec<Value> {
    hashes
        .iter()
        .enumerate()
        .map(|(ordinal, hash)| {
            json!({
                "hash": format!("c_{}", hex::encode(hash)),
                "ordinal": ordinal,
                "availability": reference_availability(state, &span.namespace_id, hash, &span.wire_schema_version, &span.redaction_policy, now, allow_body).as_str(),
            })
        })
        .collect()
}

fn span_json(
    state: &AppState,
    span: &infra_model::SpanRecord,
    now: u64,
    allow_body: bool,
) -> Value {
    let inputs = span
        .llm
        .as_ref()
        .map(|llm| llm.input_hashes.as_slice())
        .unwrap_or(&[]);
    let outputs = span
        .llm
        .as_ref()
        .and_then(|llm| llm.output_hashes.as_deref())
        .unwrap_or(&[]);
    let tool_defs = span
        .llm
        .as_ref()
        .and_then(|llm| llm.tool_defs_hash)
        .map(|hash| [hash]);
    let call = span.tool.as_ref().map(|tool| [tool.call_message_hash]);
    let result = span
        .tool
        .as_ref()
        .and_then(|tool| tool.result_message_hash)
        .map(|hash| [hash]);
    json!({
        "span_id": hex::encode(span.span_id),
        "span_kind": span.span_kind,
        "start_ns": span.start_ns.to_string(),
        "end_ns": span.end_ns.to_string(),
        "start_time": ns_to_rfc3339(span.start_ns),
        "duration_ms": (span.duration_ns() / 1_000_000).to_string(),
        "timing_source": span.timing_source,
        "status_code": span.status_code,
        "model": span.llm.as_ref().map(|llm| llm.request_model.clone()),
        "usage": span.llm.as_ref().map(|llm| json!({
            "status": llm.usage_status,
            "input_tokens": llm.input_tokens.map(|count| count.to_string()),
            "output_tokens": llm.output_tokens.map(|count| count.to_string()),
        })),
        "tool": span.tool.as_ref().map(|tool| json!({
            "name": tool.name,
            "call_id": tool.call_id,
            "call": refs_json(state, span, call.as_ref().map(|item| item.as_slice()).unwrap_or(&[]), now, allow_body),
            "result": refs_json(state, span, result.as_ref().map(|item| item.as_slice()).unwrap_or(&[]), now, allow_body),
        })),
        "inputs": refs_json(state, span, inputs, now, allow_body),
        "outputs": refs_json(state, span, outputs, now, allow_body),
        "tool_definitions": refs_json(state, span, tool_defs.as_ref().map(|item| item.as_slice()).unwrap_or(&[]), now, allow_body),
        "extra_attributes": extra_json(span),
    })
}

fn extra_json(span: &infra_model::SpanRecord) -> Vec<Value> {
    span.extra_attributes
        .iter()
        .map(|attr| {
            let value = if let Some(text) = &attr.s {
                Value::String(text.clone())
            } else if let Some(number) = attr.i {
                Value::String(number.to_string())
            } else if let Some(number) = attr.d {
                Value::String(number.to_string())
            } else if let Some(flag) = attr.b {
                Value::Bool(flag)
            } else if let Some(bytes) = &attr.bytes {
                Value::String(hex::encode(bytes))
            } else if let Some(text) = &attr.json {
                Value::String(text.clone())
            } else {
                Value::Null
            };
            json!({"key": attr.key, "value": value})
        })
        .collect()
}

fn ns_to_rfc3339(ns: u64) -> String {
    let seconds = ns / 1_000_000_000;
    let nanos = ns % 1_000_000_000;
    let days = (seconds / 86_400) as i64;
    let day_seconds = seconds % 86_400;
    let (year, month, day) = civil_from_days(days);
    let hour = day_seconds / 3_600;
    let minute = (day_seconds % 3_600) / 60;
    let second = day_seconds % 60;
    if nanos == 0 {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
    } else {
        let mut fraction = format!("{nanos:09}");
        while fraction.ends_with('0') {
            fraction.pop();
        }
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{fraction}Z")
    }
}

fn civil_from_days(days: i64) -> (i32, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let day_of_era = (z - era * 146_097) as u64;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = if month_prime < 10 {
        month_prime + 3
    } else {
        month_prime - 9
    };
    let year = year_of_era as i64 + era * 400 + if month <= 2 { 1 } else { 0 };
    (year as i32, month as u32, day as u32)
}

fn parse_time_ns(value: &str) -> Option<u64> {
    if let Ok(ns) = value.parse::<u64>() {
        return Some(ns);
    }
    let bytes = value.as_bytes();
    if bytes.len() < 20
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes[10] != b'T'
        || bytes[13] != b':'
        || bytes[16] != b':'
        || *bytes.last()? != b'Z'
    {
        return None;
    }
    let year: i32 = value[0..4].parse().ok()?;
    let month: u32 = value[5..7].parse().ok()?;
    let day: u32 = value[8..10].parse().ok()?;
    let hour: u32 = value[11..13].parse().ok()?;
    let minute: u32 = value[14..16].parse().ok()?;
    let second: u32 = value[17..19].parse().ok()?;
    if hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    let mut nanos = 0u64;
    if bytes.len() > 20 {
        if bytes[19] != b'.' {
            return None;
        }
        let fraction = &value[20..value.len() - 1];
        if fraction.is_empty()
            || fraction.len() > 9
            || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        {
            return None;
        }
        let mut padded = fraction.to_string();
        while padded.len() < 9 {
            padded.push('0');
        }
        nanos = padded.parse().ok()?;
    }
    let days = days_from_civil(year, month, day)?;
    if days < 0 {
        return None;
    }
    Some(
        (days as u64)
            .saturating_mul(86_400)
            .saturating_mul(1_000_000_000)
            .saturating_add(hour as u64 * 3_600_000_000_000)
            .saturating_add(minute as u64 * 60_000_000_000)
            .saturating_add(second as u64 * 1_000_000_000)
            .saturating_add(nanos),
    )
}

fn days_from_civil(year: i32, month: u32, day: u32) -> Option<i64> {
    if !(1..=12).contains(&month) || day == 0 || day > 31 {
        return None;
    }
    let y = if month <= 2 { year - 1 } else { year } as i64;
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let month_prime = if month > 2 { month - 3 } else { month + 9 } as u64;
    let day_of_year = (153 * month_prime + 2) / 5 + day as u64 - 1;
    let day_of_era = yoe * 365 + yoe / 4 - yoe / 100 + day_of_year;
    Some(era * 146097 + day_of_era as i64 - 719468)
}

fn unix_now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as u64)
        .unwrap_or(0)
}

fn console_html(body: String) -> Response {
    (
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CONTENT_SECURITY_POLICY, CSP),
        ],
        body,
    )
        .into_response()
}

#[derive(Deserialize)]
struct SnapshotBody {
    namespace_ids: Vec<String>,
    ttl_s: u64,
}

async fn create_snapshot(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<SnapshotBody>,
) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    if body.ttl_s == 0 || body.ttl_s > 7 * 86_400 {
        return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_filter", false);
    }
    let mut ids = Vec::new();
    for raw in &body.namespace_ids {
        let Ok(bytes) = hex::decode(raw) else {
            return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_filter", false);
        };
        if bytes.len() != 16 {
            return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_filter", false);
        }
        let mut id = [0u8; 16];
        id.copy_from_slice(&bytes);
        ids.push(id);
    }
    match infra_storage::freeze_snapshot(
        &state.catalog,
        &scope.tenant,
        &ids,
        unix_now_ns(),
        body.ttl_s.saturating_mul(1_000_000_000),
    ) {
        Ok(snapshot) => Json(envelope(
            &state,
            json!({
                "snapshot_id": snapshot.id,
                "span_count": snapshot.spans.len().to_string(),
                "expires_ns": snapshot.expires_ns.to_string(),
                "catalog_generation": snapshot.generation.to_string(),
            }),
        ))
        .into_response(),
        Err(_) => error(StatusCode::NOT_FOUND, "not_found", false),
    }
}

async fn read_frozen(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    match infra_storage::read_snapshot(&state.catalog, &scope.tenant, &id, unix_now_ns()) {
        Ok(view) => {
            let spans: Vec<_> = view.span_record_ids.iter().map(hex::encode).collect();
            Json(envelope(
                &state,
                json!({
                    "snapshot_id": view.snapshot.id,
                    "expires_ns": view.snapshot.expires_ns.to_string(),
                    "span_record_ids": spans,
                }),
            ))
            .into_response()
        }
        Err(err) if err.to_string().contains("expired") => {
            error(StatusCode::GONE, "snapshot_expired", false)
        }
        Err(_) => error(StatusCode::NOT_FOUND, "not_found", false),
    }
}

#[derive(Deserialize)]
struct OidcBindBody {
    subject: String,
    roles: Vec<String>,
}

async fn bind_oidc_subject(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<OidcBindBody>,
) -> Response {
    let scope = match auth_read(&state, &headers) {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if !token.starts_with("Bearer adk_") {
        return error(StatusCode::FORBIDDEN, "forbidden", false);
    }
    if body.roles.is_empty()
        || body
            .roles
            .iter()
            .any(|role| !matches!(role.as_str(), "read" | "content" | "admin"))
    {
        return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_filter", false);
    }
    match infra_storage::bind_oidc(
        &state.catalog,
        &infra_storage::OidcBinding {
            subject: body.subject.clone(),
            tenant: scope.tenant,
            project: scope.project,
            roles: body.roles.clone(),
        },
    ) {
        Ok(()) => Json(envelope(
            &state,
            json!({"subject": body.subject, "roles": body.roles}),
        ))
        .into_response(),
        Err(_) => error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_filter", false),
    }
}

#[derive(Deserialize, Default)]
struct OidcFlow {
    #[serde(default)]
    flow: String,
}

async fn oidc_start(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(flow): Query<OidcFlow>,
) -> Response {
    let Some(oidc) = state.config.oidc.clone() else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    let host = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("127.0.0.1");
    let nonce = hex::encode(uuid::Uuid::now_v7().as_bytes());
    let expires_at = unix_now_ns() / 1_000_000_000 + 600;
    let sealed = crate::oidc::seal_state(&oidc.client_secret, &nonce, expires_at);
    let redirect_uri = query_escape(&format!("http://{host}/console/oidc/callback"));
    let response_type = if flow.flow == "code" {
        "code"
    } else {
        "id_token"
    };
    let location = format!(
        "{}/authorize?client_id={}&redirect_uri={redirect_uri}&response_type={response_type}&response_mode=form_post&scope=openid&state={nonce}&nonce={nonce}",
        oidc.issuer.trim_end_matches('/'),
        query_escape(&oidc.client_id),
    );
    (
        StatusCode::SEE_OTHER,
        [
            (header::LOCATION, location),
            (
                header::SET_COOKIE,
                format!("aelio_oidc={sealed}; HttpOnly; SameSite=Lax; Path=/; Max-Age=600"),
            ),
        ],
        "",
    )
        .into_response()
}

async fn oidc_callback(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let Some(oidc) = state.config.oidc.clone() else {
        return error(StatusCode::NOT_FOUND, "not_found", false);
    };
    let Some(sealed) = oidc_cookie(&headers) else {
        return error(StatusCode::UNAUTHORIZED, "unauthenticated", false);
    };
    let now = unix_now_ns() / 1_000_000_000;
    let Ok(nonce) = crate::oidc::open_state(&oidc.client_secret, &sealed, now) else {
        return error(StatusCode::UNAUTHORIZED, "unauthenticated", false);
    };
    let Some(state_token) = form_field(&body, "state") else {
        return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_filter", false);
    };
    if state_token != nonce {
        return error(StatusCode::UNAUTHORIZED, "unauthenticated", false);
    }
    let token = if let Some(code) = form_field(&body, "code") {
        let host = headers
            .get(header::HOST)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("127.0.0.1");
        let redirect_uri = format!("http://{host}/console/oidc/callback");
        match crate::oidc::exchange_code(&oidc, &redirect_uri, &code).await {
            Ok(token) => token,
            Err(_) => return error(StatusCode::UNAUTHORIZED, "unauthenticated", false),
        }
    } else if let Some(token) = form_field(&body, "id_token") {
        token
    } else {
        return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_filter", false);
    };
    let identity =
        match crate::oidc::verify_id_token(&token, &oidc.jwks, &oidc.issuer, &oidc.audience, now) {
            Ok(identity) => identity,
            Err(_) => return error(StatusCode::UNAUTHORIZED, "unauthenticated", false),
        };
    if identity.nonce != nonce {
        return error(StatusCode::UNAUTHORIZED, "unauthenticated", false);
    }
    let Some(binding) = infra_storage::find_oidc(&state.catalog, &identity.subject)
        .ok()
        .flatten()
    else {
        return error(StatusCode::FORBIDDEN, "forbidden", false);
    };
    let scope = infra_storage::AuthScope {
        tenant: binding.tenant,
        project: binding.project,
        key_id: [0; 16],
        namespaces: Vec::new(),
        allow_create_namespace: false,
        roles: binding.roles.clone(),
    };
    let Ok(login) = state
        .catalog
        .issue_console_login(&scope, binding.roles, unix_now_ns())
    else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", true);
    };
    let Ok((cookie, _)) = state.catalog.exchange_console_login(&login, unix_now_ns()) else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", true);
    };
    session_redirect("/console", &cookie, false)
}

fn oidc_cookie(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    for part in raw.split(';') {
        let part = part.trim();
        if let Some(value) = part.strip_prefix("aelio_oidc=") {
            return Some(value.to_string());
        }
    }
    None
}

fn session_redirect(location: &str, cookie: &str, clear: bool) -> Response {
    let set = if clear {
        "aelio_session=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0".to_string()
    } else {
        format!("aelio_session={cookie}; HttpOnly; SameSite=Lax; Path=/; Max-Age=43200")
    };
    (
        StatusCode::SEE_OTHER,
        [
            (header::LOCATION, location.to_string()),
            (header::SET_COOKIE, set),
            (header::CONTENT_SECURITY_POLICY, CSP.to_string()),
        ],
        "",
    )
        .into_response()
}

const CSS_BODY: &str =
    "body{font-family:sans-serif;margin:2rem;color:#142} a{color:#135} nav{margin-top:1rem}";

fn css_asset_path() -> &'static str {
    static PATH: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    PATH.get_or_init(|| {
        use sha2::{Digest, Sha256};
        let digest = Sha256::digest(CSS_BODY.as_bytes());
        format!("/console.{}.css", hex::encode(&digest[..8]))
    })
    .as_str()
}

async fn css() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "text/css")], CSS_BODY)
}

fn page(title: &str, body: maud::Markup) -> String {
    html! {
        (DOCTYPE)
        html {
            head {
                meta charset="utf-8";
                title { (title) }
                link rel="stylesheet" href=(css_asset_path());
            }
            body { (body) }
        }
    }
    .into_string()
}

#[allow(dead_code)]
#[derive(Serialize)]
struct Unused {
    ok: bool,
}

#[cfg(test)]
mod css_tests {
    use super::{css_asset_path, page};
    use maud::html;

    #[test]
    fn the_console_stylesheet_url_contains_the_body_hash() {
        let path = css_asset_path();
        assert!(path.starts_with("/console."));
        assert!(path.ends_with(".css"));
        assert_ne!(path, "/console.css");
        assert_eq!(path, css_asset_path());
        let html = page("t", html! { p { "x" } });
        assert!(html.contains(&format!("href=\"{path}\"")), "{html}");
    }
}

#[cfg(test)]
mod time_tests {
    use super::parse_time_ns;

    #[test]
    fn epoch_and_a_fraction_parse() {
        assert_eq!(parse_time_ns("0"), Some(0));
        assert_eq!(parse_time_ns("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_time_ns("1970-01-01T00:00:01.5Z"), Some(1_500_000_000));
        assert_eq!(parse_time_ns("not-a-time"), None);
        match super::time_window(Some("10"), Some("20")) {
            Ok((Some(10), Some(20))) => {}
            _ => panic!("ordered bounds"),
        }
        assert!(super::time_window(Some("10"), None).is_err());
        assert!(super::time_window(Some("20"), Some("10")).is_err());
        assert_eq!(super::ns_to_rfc3339(0), "1970-01-01T00:00:00Z");
        assert_eq!(
            super::ns_to_rfc3339(1_500_000_000),
            "1970-01-01T00:00:01.5Z"
        );
    }

    #[test]
    fn a_timeline_places_a_later_span_farther_right() {
        let markup = super::timeline_svg(&[("llm".into(), 0, 10), ("tool".into(), 10, 20)]);
        let text = markup.into_string();
        assert!(text.contains("x=\"140\""));
        assert!(text.contains("x=\"380\""));
        assert!(text.contains("llm"));
        assert!(text.contains("tool"));
    }

    #[test]
    fn a_retained_body_is_forbidden_until_the_session_can_read_it() {
        let content = infra_model::ContentRecord {
            namespace_id: [1; 16],
            content_id: [2; 16],
            hash: [3; 16],
            sha256: [4; 32],
            wire_schema_version: "0.2".into(),
            redaction_policy: "default-v1".into(),
            kind: "message".into(),
            byte_len: 4,
            body: Some("{}".into()),
            body_state: infra_model::BodyState::Retained,
            first_accepted_seq: 1,
            first_accepted_ns: 1,
            expires_ns: 50,
        };
        assert_eq!(
            super::stored_availability(Some(&content), 10, false),
            infra_model::Availability::Forbidden
        );
        assert_eq!(
            super::stored_availability(Some(&content), 10, true),
            infra_model::Availability::Available
        );
        assert_eq!(
            super::stored_availability(Some(&content), 50, true),
            infra_model::Availability::Expired
        );
        assert_eq!(
            super::stored_availability(None, 10, true),
            infra_model::Availability::Missing
        );
    }

    #[test]
    fn key_creation_names_map_onto_one_role_set() {
        assert!(
            super::key_request("ingest")
                .unwrap()
                .1
                .iter()
                .any(|role| role == "ingest")
        );
        assert!(
            super::key_request("content")
                .unwrap()
                .1
                .iter()
                .any(|role| role == "content")
        );
        assert!(super::key_request("admin").is_some());
        assert!(super::key_request("owner").is_none());
    }
}
