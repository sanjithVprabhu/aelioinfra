use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use flate2::read::GzDecoder;
use infra_contract::{
    AdmitWindow, DecodedRecord, RawContent, RejectCode, decode_logs, decode_traces,
    validate_content, validate_span,
};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsPartialSuccess, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTracePartialSuccess, ExportTraceServiceResponse,
};
use prost::Message;
use std::io::Read;

use infra_storage::IngestBatch;

use crate::state::AppState;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/traces", post(traces))
        .route("/v1/logs", post(logs))
        .route("/v1/backfill", post(backfill))
        .route("/health/live", axum::routing::get(live))
        .route("/health/ready", axum::routing::get(ready))
        .layer(DefaultBodyLimit::max(16 * 1024 * 1024))
}

async fn live() -> StatusCode {
    StatusCode::OK
}

async fn ready(State(state): State<AppState>) -> Response {
    if state.draining.load(std::sync::atomic::Ordering::Relaxed)
        || crate::admission::writes_stopped(
            state.catalog.disk_free_ratio(),
            state.config.disk_reserve_stop_pct,
            state.catalog.catalog_file_bytes(),
        )
    {
        return retry_unavailable();
    }
    match state.catalog.format_version() {
        Ok(1) => {
            let _ = state
                .ready_seconds
                .set(state.started.elapsed().as_secs_f64());
            StatusCode::OK.into_response()
        }
        _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn traces(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    ingest(&state, &headers, body, true, false).await
}

async fn backfill(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    ingest(&state, &headers, body, true, true).await
}

async fn logs(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    ingest(&state, &headers, body, false, false).await
}

async fn ingest(
    state: &AppState,
    headers: &HeaderMap,
    body: Bytes,
    traces: bool,
    backfill: bool,
) -> Response {
    if state.draining.load(std::sync::atomic::Ordering::Relaxed) {
        return retry_unavailable();
    }
    let request_started = std::time::Instant::now();
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !content_type.starts_with("application/x-protobuf") {
        return status_proto(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            3,
            "unsupported media type",
        );
    }
    let token = match bearer(headers) {
        Ok(t) => t,
        Err(resp) => return resp,
    };
    let scope = match state.catalog.authenticate(token) {
        Ok(scope) if scope.allow_create_namespace || !scope.namespaces.is_empty() => scope,
        Ok(_) => return status_proto(StatusCode::FORBIDDEN, 7, "forbidden"),
        Err(_) => return status_proto(StatusCode::UNAUTHORIZED, 16, "unauthenticated"),
    };
    if body.len() as u64 > state.config.max_wire_bytes {
        return status_proto(StatusCode::PAYLOAD_TOO_LARGE, 8, "limit_exceeded");
    }
    if crate::admission::writes_stopped(
        state.catalog.disk_free_ratio(),
        state.config.disk_reserve_stop_pct,
        state.catalog.catalog_file_bytes(),
    ) {
        state.ops.note_refused(traces);
        return retry_unavailable();
    }
    let mut reserved = match state.admission.try_acquire(scope.tenant, body.len() as u64) {
        Ok(hold) => hold,
        Err(()) => {
            state.ops.note_refused(traces);
            return retry_limited();
        }
    };
    let bytes = match expand(headers, &body, state.config.max_expanded_bytes) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    if reserved.grow(bytes.len() as u64).is_err() {
        state.ops.note_refused(traces);
        return retry_limited();
    }
    let decoded = if traces {
        decode_traces(&bytes, state.config.max_records as usize)
    } else {
        decode_logs(&bytes, state.config.max_records as usize)
    };
    let decoded = match decoded {
        Ok(b) => b,
        Err(_) => return status_proto(StatusCode::BAD_REQUEST, 3, "malformed protobuf"),
    };
    if decoded.records.is_empty() {
        return ok_response(traces, 0, "");
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    if backfill && !scope.roles.iter().any(|role| role == "backfill") {
        return status_proto(StatusCode::FORBIDDEN, 7, "forbidden");
    }
    let window = AdmitWindow {
        now_ns: now,
        past: if backfill {
            state.config.backfill_past
        } else {
            state.config.admission_past
        },
        future: state.config.admission_future,
        permit_user_hash: false,
        supported_versions: state.config.supported_schema_versions.clone(),
        accept_unknown: state.config.accept_unknown_aelio_attributes,
    };
    let mut spans = Vec::new();
    let mut contents = Vec::new();
    let mut counts: Vec<(RejectCode, u32)> = Vec::new();
    let mut service = String::new();
    let mut environment = String::new();
    let mut rejected = 0i64;
    for record in decoded.records {
        match record {
            DecodedRecord::Reject(code) => {
                bump(&mut counts, code);
                rejected += 1;
            }
            DecodedRecord::Span {
                resource,
                scope,
                span,
            } => {
                if service.is_empty() {
                    service = attr_string(&resource.attributes, "service.name").unwrap_or_default();
                    environment = attr_string(&resource.attributes, "deployment.environment.name")
                        .unwrap_or_default();
                }
                match validate_span([0; 16], &resource, &scope, &span, &window) {
                    Ok(v) => spans.push(v.record),
                    Err(e) => {
                        bump(&mut counts, e.code);
                        rejected += 1;
                    }
                }
            }
            DecodedRecord::Content(raw) => {
                if service.is_empty() {
                    service =
                        attr_string(&raw.resource.attributes, "service.name").unwrap_or_default();
                    environment =
                        attr_string(&raw.resource.attributes, "deployment.environment.name")
                            .unwrap_or_default();
                }
                match validate_content(
                    [0; 16],
                    &RawContent {
                        body: raw.body,
                        attributes: raw.attributes,
                        resource: raw.resource,
                        scope: raw.scope,
                    },
                    std::time::Duration::from_secs(u64::from(state.config.content_days) * 86_400),
                    &state.config.supported_schema_versions,
                ) {
                    Ok(v) => contents.push((v.content, v.observation)),
                    Err(e) => {
                        bump(&mut counts, e.code);
                        rejected += 1;
                    }
                }
            }
        }
    }
    if spans.is_empty() && contents.is_empty() {
        state.ops.note_rejections(&counts);
        state
            .ops
            .observe_request(traces, request_started.elapsed().as_secs_f64());
        return ok_response(traces, rejected, &format_counts(&counts));
    }
    if service.is_empty() {
        return status_proto(StatusCode::BAD_REQUEST, 3, "required_field_missing");
    }
    let commit_started = std::time::Instant::now();
    let submitted = if backfill {
        infra_storage::import_backfill(
            &state.catalog,
            &scope,
            &service,
            &environment,
            spans,
            now,
            u64::from(state.config.backfill_quota),
        )
    } else {
        state
            .writer
            .submit(IngestBatch {
                scope,
                service,
                environment,
                spans,
                contents,
                now,
            })
            .await
    };
    match submitted {
        Ok(receipt) => {
            state
                .ops
                .observe_commit(commit_started.elapsed().as_secs_f64());
            state
                .ops
                .observe_request(traces, request_started.elapsed().as_secs_f64());
            let validation_rejected = rejected.max(0) as u64;
            let outcomes: Vec<_> = receipt.spans.into_iter().chain(receipt.contents).collect();
            for outcome in &outcomes {
                if let infra_storage::RecordOutcome::Rejected(code) = outcome {
                    bump(&mut counts, *code);
                    rejected += 1;
                }
            }
            state.ops.note_ok(traces, &outcomes, validation_rejected);
            state.ops.note_rejections(&counts);
            ok_response(traces, rejected, &format_counts(&counts))
        }
        Err(infra_storage::StoreError::Quota) => {
            status_proto(StatusCode::TOO_MANY_REQUESTS, 8, "overloaded")
        }
        Err(infra_storage::StoreError::Revoked) => {
            status_proto(StatusCode::UNAUTHORIZED, 16, "unauthenticated")
        }
        Err(infra_storage::StoreError::Unavailable(_)) => {
            status_proto(StatusCode::SERVICE_UNAVAILABLE, 14, "unavailable")
        }
        Err(_) => status_proto(StatusCode::SERVICE_UNAVAILABLE, 14, "unavailable"),
    }
}

fn ok_response(traces: bool, rejected: i64, message: &str) -> Response {
    let bytes = if traces {
        let mut msg = ExportTraceServiceResponse::default();
        if rejected > 0 {
            msg.partial_success = Some(ExportTracePartialSuccess {
                rejected_spans: rejected,
                error_message: message.to_string(),
            });
        }
        msg.encode_to_vec()
    } else {
        let mut msg = ExportLogsServiceResponse::default();
        if rejected > 0 {
            msg.partial_success = Some(ExportLogsPartialSuccess {
                rejected_log_records: rejected,
                error_message: message.to_string(),
            });
        }
        msg.encode_to_vec()
    };
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/x-protobuf")],
        bytes,
    )
        .into_response()
}

fn retry_unavailable() -> Response {
    let mut response = status_proto(StatusCode::SERVICE_UNAVAILABLE, 14, "unavailable");
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, "2".parse().expect("retry-after"));
    response
}

fn retry_limited() -> Response {
    let mut response = status_proto(StatusCode::TOO_MANY_REQUESTS, 8, "overloaded");
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, "2".parse().expect("retry-after"));
    response
}

fn status_proto(status: StatusCode, code: i32, message: &str) -> Response {
    #[derive(Clone, PartialEq, prost::Message)]
    struct RpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
    }
    let body = RpcStatus {
        code,
        message: message.chars().take(1024).collect(),
    };
    (
        status,
        [(header::CONTENT_TYPE, "application/x-protobuf")],
        body.encode_to_vec(),
    )
        .into_response()
}

#[cfg(test)]
mod shutdown_tests {
    use std::sync::Arc;

    use axum::body::Body;
    use http::Request;
    use http_body_util::BodyExt;
    use infra_model::Config;
    use infra_storage::Catalog;
    use tower::ServiceExt;

    use crate::{router, state};

    fn config(dir: &std::path::Path) -> Config {
        Config::from_toml(&format!(
            r#"
[server]
listen = "127.0.0.1:0"
base_path = ""
dev_insecure_http = true
trusted_proxies = []
cors_allowed_origins = []
shutdown_drain_s = 3

[storage]
data_dir = "{}"
mode = "local"
shard_id = "shard-test"
quick_repair = true
disk_reserve_stop_pct = 20
disk_reserve_alert_pct = 30
cache_max_bytes = "1GiB"

[ingest]
max_wire_bytes = "16MiB"
max_expanded_bytes = "32MiB"
max_records = 8192
admission_past_window = "24h"
admission_future_skew = "10m"
identity_window_days = 3
accept_unknown_aelio_attributes = true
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
"#,
            dir.display()
        ))
        .unwrap()
    }

    #[tokio::test]
    async fn draining_stops_admission_with_retry_after() {
        let dir = tempfile::tempdir().unwrap();
        let config = config(dir.path());
        let catalog = Catalog::open(
            dir.path(),
            true,
            config.identity_window_days,
            std::time::Duration::from_secs(u64::from(config.content_days) * 86_400),
        )
        .unwrap();
        let app_state = state(config, Arc::new(catalog));
        app_state
            .draining
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let app = router(app_state);
        let traces = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/traces")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(traces.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            traces.headers().get(http::header::RETRY_AFTER).unwrap(),
            "2"
        );
        let ready = app
            .oneshot(
                Request::builder()
                    .uri("/health/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ready.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(ready.headers().get(http::header::RETRY_AFTER).unwrap(), "2");
        let _ = ready.into_body().collect().await;
    }
}

fn bearer(headers: &HeaderMap) -> Result<&str, Response> {
    let Some(value) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return Err(status_proto(
            StatusCode::UNAUTHORIZED,
            16,
            "unauthenticated",
        ));
    };
    value
        .strip_prefix("Bearer ")
        .ok_or_else(|| status_proto(StatusCode::UNAUTHORIZED, 16, "unauthenticated"))
}

fn expand(headers: &HeaderMap, body: &[u8], max_expanded: u64) -> Result<Vec<u8>, Response> {
    let encoding = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("identity");
    if encoding == "identity" || encoding.is_empty() {
        return Ok(body.to_vec());
    }
    if encoding != "gzip" {
        return Err(status_proto(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            3,
            "unsupported encoding",
        ));
    }
    let mut decoder = GzDecoder::new(body);
    let mut out = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        match decoder.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                if (out.len() + n) as u64 > max_expanded {
                    return Err(status_proto(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        8,
                        "limit_exceeded",
                    ));
                }
                out.extend_from_slice(&buf[..n]);
            }
            Err(_) => return Err(status_proto(StatusCode::BAD_REQUEST, 3, "malformed gzip")),
        }
    }
    Ok(out)
}

fn bump(counts: &mut Vec<(RejectCode, u32)>, code: RejectCode) {
    if let Some((_, n)) = counts.iter_mut().find(|(c, _)| *c == code) {
        *n += 1;
    } else {
        counts.push((code, 1));
    }
}

fn format_counts(counts: &[(RejectCode, u32)]) -> String {
    counts
        .iter()
        .map(|(c, n)| format!("{}={n}", c.as_str()))
        .collect::<Vec<_>>()
        .join(";")
}

fn attr_string(attrs: &[(String, infra_contract::AttrVal)], key: &str) -> Option<String> {
    attrs.iter().find_map(|(k, v)| match v {
        infra_contract::AttrVal::String(s) if k == key => Some(s.clone()),
        _ => None,
    })
}
