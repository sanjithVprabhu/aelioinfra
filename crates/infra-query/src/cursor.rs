//! Signed keyset cursors for live case pagination.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit, Mac};
use infra_storage::SnapshotData;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

const CURSOR_TTL_NS: u64 = 15 * 60 * 1_000_000_000;

#[derive(Debug, Error)]
pub enum QueryError {
    #[error("cursor_invalid")]
    CursorInvalid,
    #[error("cursor_expired")]
    CursorExpired,
    #[error("query_budget_exceeded")]
    BudgetExceeded,
    #[error("invalid_argument")]
    Invalid,
}

#[derive(Clone, Debug, Serialize)]
pub struct CaseRow {
    pub namespace_id: [u8; 16],
    pub case_id: [u8; 16],
    pub first_seen: u64,
    pub last_seen: u64,
    pub llm_calls: u64,
    pub tool_observations: u64,
    pub errors: u64,
    pub partial_captures: u64,
    pub session_id: Option<String>,
    pub case_source: String,
    pub case_confidence_min: f64,
}

#[derive(Debug)]
pub struct CasePage {
    pub cases: Vec<CaseRow>,
    pub next_cursor: Option<String>,
    pub scanned_spans: u64,
}

#[derive(Clone, Debug, Default)]
pub struct CaseFilter {
    pub from_ns: Option<u64>,
    pub to_ns: Option<u64>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub has_error: Option<bool>,
    pub capture_partial: Option<bool>,
    pub session_id: Option<String>,
}

pub struct PageRequest<'a> {
    pub snapshot: &'a SnapshotData,
    pub namespaces: &'a [[u8; 16]],
    pub limit: usize,
    pub cursor: Option<&'a str>,
    pub principal: &'a [u8; 16],
    pub deletion_epoch: u64,
    pub policy_epoch: u64,
    pub now_ns: u64,
    pub secret: &'a [u8],
    pub max_spans: u64,
    pub deadline_ns: u64,
    pub filter: CaseFilter,
}

#[derive(Serialize, Deserialize)]
struct CursorBody {
    v: u8,
    filter_digest: String,
    sort_key: String,
    last_seen: u64,
    namespace_id: String,
    case_id: String,
    namespace_set_digest: String,
    deletion_epoch: u64,
    policy_epoch: u64,
    issued_at: u64,
    principal: String,
}

pub fn page_cases(request: &PageRequest<'_>) -> Result<CasePage, QueryError> {
    if request.now_ns > request.deadline_ns
        || request.snapshot.spans.len() as u64 > request.max_spans
    {
        return Err(QueryError::BudgetExceeded);
    }
    let limit = request.limit.clamp(1, 500);
    let namespaces = namespace_digest(request.namespaces);
    let filter = case_filter_digest(&namespaces, &request.filter);
    let position = match request.cursor {
        Some(token) => Some(open_cursor(request, token, &filter, &namespaces)?),
        None => None,
    };
    let mut rows = case_rows(request.snapshot, &request.filter);
    rows.sort_by(|left, right| {
        right
            .last_seen
            .cmp(&left.last_seen)
            .then(left.namespace_id.cmp(&right.namespace_id))
            .then(left.case_id.cmp(&right.case_id))
    });
    if let Some(cursor) = &position {
        rows.retain(|row| after_cursor(row, cursor));
    }
    let more = rows.len() > limit;
    rows.truncate(limit);
    let next_cursor = if more {
        let last = rows.last().ok_or(QueryError::CursorInvalid)?;
        Some(seal_cursor(request, last, &filter, &namespaces)?)
    } else {
        None
    };
    Ok(CasePage {
        cases: rows,
        next_cursor,
        scanned_spans: request.snapshot.spans.len() as u64,
    })
}

struct Built {
    row: CaseRow,
    in_window: bool,
    provider: bool,
    model: bool,
    session: bool,
}

fn case_rows(snapshot: &SnapshotData, filter: &CaseFilter) -> Vec<CaseRow> {
    let mut rows: Vec<Built> = Vec::new();
    for span in &snapshot.spans {
        let window = span_in_window(span.start_ns, filter);
        let provider = filter
            .provider
            .as_ref()
            .is_some_and(|want| span.llm.as_ref().is_some_and(|llm| llm.provider == *want));
        let model = filter.model.as_ref().is_some_and(|want| {
            span.llm
                .as_ref()
                .is_some_and(|llm| llm.request_model == *want)
        });
        let session = filter
            .session_id
            .as_ref()
            .is_some_and(|want| span.session_id.as_ref() == Some(want));
        if let Some(row) = rows.iter_mut().find(|row| {
            row.row.namespace_id == span.namespace_id && row.row.case_id == span.trace_id
        }) {
            row.row.first_seen = row.row.first_seen.min(span.start_ns);
            row.row.last_seen = row.row.last_seen.max(span.end_ns);
            row.row.case_confidence_min = row.row.case_confidence_min.min(span.case_confidence);
            if span.span_kind == "llm" {
                row.row.llm_calls += 1;
                if span.status_code == 2 {
                    row.row.errors += 1;
                }
            } else if span.span_kind == "tool" {
                row.row.tool_observations += 1;
            }
            if span.capture_partial {
                row.row.partial_captures += 1;
            }
            if row.row.session_id.is_none() {
                row.row.session_id = span.session_id.clone();
            }
            row.in_window |= window;
            row.provider |= provider;
            row.model |= model;
            row.session |= session;
        } else {
            rows.push(Built {
                row: CaseRow {
                    namespace_id: span.namespace_id,
                    case_id: span.trace_id,
                    first_seen: span.start_ns,
                    last_seen: span.end_ns,
                    llm_calls: u64::from(span.span_kind == "llm"),
                    tool_observations: u64::from(span.span_kind == "tool"),
                    errors: u64::from(span.span_kind == "llm" && span.status_code == 2),
                    partial_captures: u64::from(span.capture_partial),
                    session_id: span.session_id.clone(),
                    case_source: span.case_source.clone(),
                    case_confidence_min: span.case_confidence,
                },
                in_window: window,
                provider,
                model,
                session,
            });
        }
    }
    rows.retain(|row| case_matches(row, filter));
    rows.into_iter().map(|row| row.row).collect()
}

fn span_in_window(start_ns: u64, filter: &CaseFilter) -> bool {
    if filter.from_ns.is_none() && filter.to_ns.is_none() {
        return false;
    }
    if let Some(from_ns) = filter.from_ns {
        if start_ns < from_ns {
            return false;
        }
    }
    if let Some(to_ns) = filter.to_ns {
        if start_ns >= to_ns {
            return false;
        }
    }
    true
}

fn case_matches(row: &Built, filter: &CaseFilter) -> bool {
    if (filter.from_ns.is_some() || filter.to_ns.is_some()) && !row.in_window {
        return false;
    }
    if filter.provider.is_some() && !row.provider {
        return false;
    }
    if filter.model.is_some() && !row.model {
        return false;
    }
    if let Some(has_error) = filter.has_error {
        if (row.row.errors > 0) != has_error {
            return false;
        }
    }
    if let Some(partial) = filter.capture_partial {
        if (row.row.partial_captures > 0) != partial {
            return false;
        }
    }
    if filter.session_id.is_some() && !row.session {
        return false;
    }
    true
}

fn after_cursor(row: &CaseRow, cursor: &CursorBody) -> bool {
    let namespace = hex::encode(row.namespace_id);
    let case_id = hex::encode(row.case_id);
    if row.last_seen != cursor.last_seen {
        return row.last_seen < cursor.last_seen;
    }
    if namespace != cursor.namespace_id {
        return namespace > cursor.namespace_id;
    }
    case_id > cursor.case_id
}

fn open_cursor(
    request: &PageRequest<'_>,
    token: &str,
    filter: &str,
    namespaces: &str,
) -> Result<CursorBody, QueryError> {
    let (payload, mac) = token.split_once('.').ok_or(QueryError::CursorInvalid)?;
    let payload = URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| QueryError::CursorInvalid)?;
    let mac = URL_SAFE_NO_PAD
        .decode(mac)
        .map_err(|_| QueryError::CursorInvalid)?;
    verify_mac(request.secret, &payload, &mac)?;
    let body: CursorBody =
        serde_json::from_slice(&payload).map_err(|_| QueryError::CursorInvalid)?;
    if body.v != 1
        || body.sort_key != "last_seen_desc"
        || body.filter_digest != filter
        || body.namespace_set_digest != namespaces
        || body.principal != hex::encode(request.principal)
        || body.deletion_epoch != request.deletion_epoch
        || body.policy_epoch != request.policy_epoch
    {
        return Err(QueryError::CursorInvalid);
    }
    if request.now_ns.saturating_sub(body.issued_at) > CURSOR_TTL_NS {
        return Err(QueryError::CursorExpired);
    }
    Ok(body)
}

fn seal_cursor(
    request: &PageRequest<'_>,
    row: &CaseRow,
    filter: &str,
    namespaces: &str,
) -> Result<String, QueryError> {
    let body = CursorBody {
        v: 1,
        filter_digest: filter.to_string(),
        sort_key: "last_seen_desc".into(),
        last_seen: row.last_seen,
        namespace_id: hex::encode(row.namespace_id),
        case_id: hex::encode(row.case_id),
        namespace_set_digest: namespaces.to_string(),
        deletion_epoch: request.deletion_epoch,
        policy_epoch: request.policy_epoch,
        issued_at: request.now_ns,
        principal: hex::encode(request.principal),
    };
    let payload = serde_json::to_vec(&body).map_err(|_| QueryError::CursorInvalid)?;
    let mac = sign(request.secret, &payload)?;
    Ok(format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(payload),
        URL_SAFE_NO_PAD.encode(mac)
    ))
}

#[derive(Debug)]
pub struct SpanPage {
    pub spans: Vec<infra_model::SpanRecord>,
    pub next_cursor: Option<String>,
}

pub struct SpanPageRequest<'a> {
    pub spans: &'a [infra_model::SpanRecord],
    pub namespace_id: [u8; 16],
    pub trace_id: [u8; 16],
    pub limit: usize,
    pub cursor: Option<&'a str>,
    pub principal: &'a [u8; 16],
    pub deletion_epoch: u64,
    pub policy_epoch: u64,
    pub now_ns: u64,
    pub secret: &'a [u8],
}

#[derive(Serialize, Deserialize)]
struct SpanCursorBody {
    v: u8,
    filter_digest: String,
    sort_key: String,
    start_ns: u64,
    namespace_id: String,
    trace_id: String,
    span_id: String,
    deletion_epoch: u64,
    policy_epoch: u64,
    issued_at: u64,
    principal: String,
}

pub fn page_spans(request: &SpanPageRequest<'_>) -> Result<SpanPage, QueryError> {
    let limit = request.limit.clamp(1, 500);
    let filter = case_digest(&request.namespace_id, &request.trace_id);
    let position = match request.cursor {
        Some(token) => Some(open_span_cursor(request, token, &filter)?),
        None => None,
    };
    let mut rows: Vec<_> = request
        .spans
        .iter()
        .filter(|span| {
            span.namespace_id == request.namespace_id && span.trace_id == request.trace_id
        })
        .cloned()
        .collect();
    rows.sort_by(|left, right| {
        left.start_ns
            .cmp(&right.start_ns)
            .then(left.span_id.cmp(&right.span_id))
    });
    if let Some(cursor) = &position {
        rows.retain(|span| after_span(span, cursor));
    }
    let more = rows.len() > limit;
    rows.truncate(limit);
    let next_cursor = if more {
        let last = rows.last().ok_or(QueryError::CursorInvalid)?;
        Some(seal_span_cursor(request, last, &filter)?)
    } else {
        None
    };
    Ok(SpanPage {
        spans: rows,
        next_cursor,
    })
}

fn after_span(span: &infra_model::SpanRecord, cursor: &SpanCursorBody) -> bool {
    if span.start_ns != cursor.start_ns {
        return span.start_ns > cursor.start_ns;
    }
    hex::encode(span.span_id) > cursor.span_id
}

fn case_digest(namespace: &[u8; 16], trace: &[u8; 16]) -> String {
    let body = format!("{},{}", hex::encode(namespace), hex::encode(trace));
    hex::encode(Sha256::digest(body.as_bytes()))
}

fn open_span_cursor(
    request: &SpanPageRequest<'_>,
    token: &str,
    filter: &str,
) -> Result<SpanCursorBody, QueryError> {
    let (payload, mac) = token.split_once('.').ok_or(QueryError::CursorInvalid)?;
    let payload = URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| QueryError::CursorInvalid)?;
    let mac = URL_SAFE_NO_PAD
        .decode(mac)
        .map_err(|_| QueryError::CursorInvalid)?;
    verify_mac(request.secret, &payload, &mac)?;
    let body: SpanCursorBody =
        serde_json::from_slice(&payload).map_err(|_| QueryError::CursorInvalid)?;
    if body.v != 1
        || body.sort_key != "start_ns_asc"
        || body.filter_digest != filter
        || body.namespace_id != hex::encode(request.namespace_id)
        || body.trace_id != hex::encode(request.trace_id)
        || body.principal != hex::encode(request.principal)
        || body.deletion_epoch != request.deletion_epoch
        || body.policy_epoch != request.policy_epoch
    {
        return Err(QueryError::CursorInvalid);
    }
    if request.now_ns.saturating_sub(body.issued_at) > CURSOR_TTL_NS {
        return Err(QueryError::CursorExpired);
    }
    Ok(body)
}

fn seal_span_cursor(
    request: &SpanPageRequest<'_>,
    span: &infra_model::SpanRecord,
    filter: &str,
) -> Result<String, QueryError> {
    let body = SpanCursorBody {
        v: 1,
        filter_digest: filter.to_string(),
        sort_key: "start_ns_asc".into(),
        start_ns: span.start_ns,
        namespace_id: hex::encode(span.namespace_id),
        trace_id: hex::encode(span.trace_id),
        span_id: hex::encode(span.span_id),
        deletion_epoch: request.deletion_epoch,
        policy_epoch: request.policy_epoch,
        issued_at: request.now_ns,
        principal: hex::encode(request.principal),
    };
    let payload = serde_json::to_vec(&body).map_err(|_| QueryError::CursorInvalid)?;
    let mac = sign(request.secret, &payload)?;
    Ok(format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(payload),
        URL_SAFE_NO_PAD.encode(mac)
    ))
}

fn namespace_digest(namespaces: &[[u8; 16]]) -> String {
    let mut ids: Vec<String> = namespaces.iter().map(hex::encode).collect();
    ids.sort();
    hex::encode(Sha256::digest(ids.join(",").as_bytes()))
}

fn case_filter_digest(namespaces: &str, filter: &CaseFilter) -> String {
    let flag = |value: Option<bool>| match value {
        None => "",
        Some(true) => "1",
        Some(false) => "0",
    };
    let raw = format!(
        "{namespaces}|{}|{}|{}|{}|{}|{}|{}",
        filter
            .from_ns
            .map(|value| value.to_string())
            .unwrap_or_default(),
        filter
            .to_ns
            .map(|value| value.to_string())
            .unwrap_or_default(),
        filter.provider.as_deref().unwrap_or(""),
        filter.model.as_deref().unwrap_or(""),
        flag(filter.has_error),
        flag(filter.capture_partial),
        filter.session_id.as_deref().unwrap_or(""),
    );
    hex::encode(Sha256::digest(raw.as_bytes()))
}

fn sign(secret: &[u8], payload: &[u8]) -> Result<[u8; 32], QueryError> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).map_err(|_| QueryError::CursorInvalid)?;
    mac.update(payload);
    let bytes = mac.finalize().into_bytes();
    let mut out = [0u8; 32];
    out.copy_from_slice(&bytes);
    Ok(out)
}

fn verify_mac(secret: &[u8], payload: &[u8], presented: &[u8]) -> Result<(), QueryError> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).map_err(|_| QueryError::CursorInvalid)?;
    mac.update(payload);
    mac.verify_slice(presented)
        .map_err(|_| QueryError::CursorInvalid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use infra_model::SpanRecord;

    fn span(trace: [u8; 16], end_ns: u64) -> SpanRecord {
        SpanRecord {
            namespace_id: [1; 16],
            span_record_id: [2; 16],
            accepted_seq: 1,
            received_ns: end_ns,
            source_digest: [0; 32],
            wire_schema_version: "0.2".into(),
            normalizer_version: 1,
            service_name: "demo".into(),
            service_version: None,
            environment: String::new(),
            service_instance_id: "i1".into(),
            sdk_name: "aelio-python".into(),
            sdk_version: "0.2.0".into(),
            sdk_language: "python".into(),
            content_capture: false,
            redaction_policy: "default-v1".into(),
            scope_name: "aelio".into(),
            scope_version: None,
            trace_id: trace,
            span_id: [4; 8],
            span_name: "chat".into(),
            otel_kind: 1,
            status_code: 0,
            status_message: None,
            start_ns: end_ns.saturating_sub(10),
            end_ns,
            span_kind: "llm".into(),
            capture_layer: "wire".into(),
            timing_source: "measured".into(),
            capture_partial: false,
            capture_reason: None,
            server_address: None,
            http_status: None,
            error_type: None,
            case_source: "new".into(),
            case_confidence: 1.0,
            case_key: None,
            session_id: None,
            user_hash: None,
            llm: None,
            tool: None,
            extra_attributes: Vec::new(),
            source_metadata: Vec::new(),
        }
    }

    fn request<'a>(
        snapshot: &'a SnapshotData,
        cursor: Option<&'a str>,
        now_ns: u64,
        secret: &'a [u8],
        principal: &'a [u8; 16],
    ) -> PageRequest<'a> {
        PageRequest {
            snapshot,
            namespaces: &[[1; 16]],
            limit: 1,
            cursor,
            principal,
            deletion_epoch: 0,
            policy_epoch: 1,
            now_ns,
            secret,
            max_spans: 100,
            deadline_ns: now_ns + 1,
            filter: CaseFilter::default(),
        }
    }

    #[test]
    fn keyset_cursor_returns_the_next_case_and_rejects_tampering() {
        let snapshot = SnapshotData {
            generation: 1,
            accepted_seq: 2,
            deletion_epoch: 0,
            spans: vec![span([9; 16], 50), span([8; 16], 20)],
            contents: Vec::new(),
            observations: Vec::new(),
        };
        let secret = [7u8; 32];
        let principal = [3u8; 16];
        let first = page_cases(&request(&snapshot, None, 1_000, &secret, &principal)).unwrap();
        assert_eq!(first.cases.len(), 1);
        assert_eq!(first.cases[0].case_id, [9; 16]);
        let token = first.next_cursor.expect("second page");
        let second = page_cases(&request(
            &snapshot,
            Some(&token),
            1_000,
            &secret,
            &principal,
        ))
        .unwrap();
        assert_eq!(second.cases.len(), 1);
        assert_eq!(second.cases[0].case_id, [8; 16]);
        assert!(second.next_cursor.is_none());
        let mut tampered = token.clone();
        tampered.pop();
        tampered.push('A');
        let err = page_cases(&request(
            &snapshot,
            Some(&tampered),
            1_000,
            &secret,
            &principal,
        ))
        .unwrap_err();
        assert!(matches!(err, QueryError::CursorInvalid));
        let expired = page_cases(&request(
            &snapshot,
            Some(&token),
            1_000 + CURSOR_TTL_NS + 1,
            &secret,
            &principal,
        ))
        .unwrap_err();
        assert!(matches!(expired, QueryError::CursorExpired));
    }

    #[test]
    fn an_oversized_snapshot_exceeds_the_budget() {
        let snapshot = SnapshotData {
            generation: 1,
            accepted_seq: 1,
            deletion_epoch: 0,
            spans: vec![span([9; 16], 50)],
            contents: Vec::new(),
            observations: Vec::new(),
        };
        let secret = [7u8; 32];
        let principal = [3u8; 16];
        let mut request = request(&snapshot, None, 1_000, &secret, &principal);
        request.max_spans = 0;
        let err = page_cases(&request).unwrap_err();
        assert!(matches!(err, QueryError::BudgetExceeded));
    }

    #[test]
    fn span_pages_follow_start_time_and_reject_another_case() {
        let mut first = span([9; 16], 30);
        first.span_id = [1; 8];
        first.start_ns = 10;
        let mut second = span([9; 16], 40);
        second.span_id = [2; 8];
        second.start_ns = 20;
        let mut third = span([9; 16], 50);
        third.span_id = [3; 8];
        third.start_ns = 20;
        let spans = vec![third.clone(), first.clone(), second.clone()];
        let secret = [7u8; 32];
        let principal = [3u8; 16];
        let mut request = SpanPageRequest {
            spans: &spans,
            namespace_id: [1; 16],
            trace_id: [9; 16],
            limit: 1,
            cursor: None,
            principal: &principal,
            deletion_epoch: 0,
            policy_epoch: 1,
            now_ns: 1_000,
            secret: &secret,
        };
        let page = page_spans(&request).unwrap();
        assert_eq!(page.spans[0].span_id, [1; 8]);
        let first_token = page.next_cursor.expect("next");
        request.cursor = Some(&first_token);
        let page = page_spans(&request).unwrap();
        assert_eq!(page.spans[0].span_id, [2; 8]);
        let second_token = page.next_cursor.expect("last");
        request.cursor = Some(&second_token);
        let page = page_spans(&request).unwrap();
        assert_eq!(page.spans[0].span_id, [3; 8]);
        assert!(page.next_cursor.is_none());
        request.trace_id = [8; 16];
        let err = page_spans(&request).unwrap_err();
        assert!(matches!(err, QueryError::CursorInvalid));
    }

    #[test]
    fn a_window_keeps_whole_case_totals_and_a_changed_filter_rejects_the_cursor() {
        let mut inside = span([9; 16], 100);
        inside.start_ns = 80;
        inside.status_code = 2;
        inside.session_id = Some("s1".into());
        inside.llm = Some(llm_fields("openai", "gpt"));
        let mut earlier = span([9; 16], 30);
        earlier.span_id = [5; 8];
        earlier.start_ns = 10;
        earlier.llm = Some(llm_fields("openai", "gpt"));
        let mut other = span([8; 16], 90);
        other.llm = Some(llm_fields("anthropic", "claude"));
        let snapshot = SnapshotData {
            generation: 1,
            accepted_seq: 3,
            deletion_epoch: 0,
            spans: vec![inside, earlier, other],
            contents: Vec::new(),
            observations: Vec::new(),
        };
        let secret = [7u8; 32];
        let principal = [3u8; 16];
        let mut filtered = request(&snapshot, None, 1_000, &secret, &principal);
        filtered.limit = 10;
        filtered.filter = CaseFilter {
            from_ns: Some(50),
            to_ns: Some(120),
            provider: Some("openai".into()),
            model: Some("gpt".into()),
            has_error: Some(true),
            capture_partial: Some(false),
            session_id: Some("s1".into()),
        };
        let page = page_cases(&filtered).unwrap();
        assert_eq!(page.cases.len(), 1);
        assert_eq!(page.cases[0].case_id, [9; 16]);
        assert_eq!(page.cases[0].llm_calls, 2);
        let open = page_cases(&request(&snapshot, None, 1_000, &secret, &principal)).unwrap();
        let token = open.next_cursor.expect("cursor");
        filtered.cursor = Some(&token);
        let err = page_cases(&filtered).unwrap_err();
        assert!(matches!(err, QueryError::CursorInvalid));
    }

    fn llm_fields(provider: &str, model: &str) -> infra_model::LlmFields {
        infra_model::LlmFields {
            provider: provider.into(),
            api: "openai.chat_completions".into(),
            request_model: model.into(),
            response_model: None,
            response_id: None,
            previous_response_id: None,
            request_stream: false,
            temperature: None,
            top_p: None,
            max_tokens: None,
            tool_choice: None,
            prompt_id: None,
            prompt_version: None,
            finish_reason: None,
            finish_reason_raw: None,
            response_status: None,
            ttft_ms: None,
            tool_calls_count: None,
            input_hashes: vec![],
            output_hashes: None,
            tool_defs_hash: None,
            chain_parent: None,
            chain_self: None,
            chain_alternatives: None,
            retry_attempt: None,
            retry_source: None,
            usage_status: "reported".into(),
            input_tokens: None,
            output_tokens: None,
            cache_read_tokens: None,
            cache_write_tokens: None,
            reasoning_tokens: None,
            usage_raw: None,
        }
    }
}
