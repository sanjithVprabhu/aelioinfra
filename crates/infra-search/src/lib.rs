mod index;
mod tantivy_side;
mod vector;

use std::collections::HashSet;

pub use index::{ContentIndex, build_index, search_indexed};
pub use tantivy_side::search_checked;
pub use vector::{VectorHit, VectorPoint, search_vectors};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit, Mac};
use infra_model::{BodyState, ContentRecord, SpanRecord};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug)]
pub struct SearchHit {
    pub namespace_id: [u8; 16],
    pub wire_schema_version: String,
    pub redaction_policy: String,
    pub hash: [u8; 16],
    pub snippet: String,
    pub cases: Vec<[u8; 16]>,
    pub availability: &'static str,
    pub expires_ns: u64,
}

pub fn search_contents(
    contents: &[ContentRecord],
    spans: &[SpanRecord],
    query: &str,
    mode: &str,
    namespace_allow: &[[u8; 16]],
    max_bytes: u64,
    window: Option<(u64, u64)>,
    now_ns: u64,
) -> (Vec<SearchHit>, bool, u64) {
    let needle = query.to_lowercase();
    let tokens: Vec<&str> = needle
        .split_whitespace()
        .filter(|t| !t.is_empty())
        .collect();
    let referenced =
        window.map(|(from_ns, to_ns)| referenced_keys(spans, namespace_allow, from_ns, to_ns));
    let mut hits = Vec::new();
    let mut scanned = 0u64;
    let mut exhaustive = true;
    for content in contents {
        if !namespace_allow.is_empty() && !namespace_allow.contains(&content.namespace_id) {
            continue;
        }
        if let Some(keys) = &referenced {
            if !keys.iter().any(|key| {
                key.0 == content.namespace_id
                    && key.1 == content.hash
                    && key.2 == content.wire_schema_version
                    && key.3 == content.redaction_policy
            }) {
                continue;
            }
        }
        if content.body_state != BodyState::Retained || content.expires_ns <= now_ns {
            continue;
        }
        let Some(body) = content.body.as_deref() else {
            continue;
        };
        let next_scanned = scanned.saturating_add(body.len() as u64);
        if next_scanned > max_bytes {
            exhaustive = false;
            break;
        }
        scanned = next_scanned;
        let hay = body.to_lowercase();
        let matched = if mode == "token" {
            !tokens.is_empty() && tokens.iter().all(|t| hay.contains(t))
        } else {
            !needle.is_empty() && hay.contains(&needle)
        };
        if !matched {
            continue;
        }
        let mut cases = Vec::new();
        for span in spans {
            if span.namespace_id != content.namespace_id {
                continue;
            }
            if let Some((from_ns, to_ns)) = window {
                if span.start_ns < from_ns || span.start_ns >= to_ns {
                    continue;
                }
                if span.wire_schema_version != content.wire_schema_version
                    || span.redaction_policy != content.redaction_policy
                {
                    continue;
                }
            }
            let refs = span_refs(span);
            if refs.iter().any(|h| h == &content.hash) && !cases.contains(&span.trace_id) {
                cases.push(span.trace_id);
            }
        }
        hits.push(SearchHit {
            namespace_id: content.namespace_id,
            wire_schema_version: content.wire_schema_version.clone(),
            redaction_policy: content.redaction_policy.clone(),
            hash: content.hash,
            snippet: snippet(body, &needle),
            cases,
            availability: "available",
            expires_ns: content.expires_ns,
        });
    }
    (hits, exhaustive, scanned)
}

const SEARCH_CURSOR_TTL_NS: u64 = 15 * 60 * 1_000_000_000;

#[derive(Debug)]
pub enum SearchCursorError {
    Invalid,
    Expired,
}

#[derive(Copy, Clone)]
pub struct SearchPageRequest<'a> {
    pub hits: &'a [SearchHit],
    pub limit: usize,
    pub cursor: Option<&'a str>,
    pub query: &'a str,
    pub mode: &'a str,
    pub from_ns: Option<u64>,
    pub to_ns: Option<u64>,
    pub namespaces: &'a [[u8; 16]],
    pub principal: &'a [u8; 16],
    pub deletion_epoch: u64,
    pub policy_epoch: u64,
    pub now_ns: u64,
    pub secret: &'a [u8],
}

pub struct SearchPage {
    pub hits: Vec<SearchHit>,
    pub next_cursor: Option<String>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct SearchCursorBody {
    v: u8,
    filter_digest: String,
    sort_key: String,
    namespace_id: String,
    wire_schema_version: String,
    redaction_policy: String,
    hash: String,
    namespace_set_digest: String,
    deletion_epoch: u64,
    policy_epoch: u64,
    issued_at: u64,
    principal: String,
}

pub fn page_search(request: &SearchPageRequest<'_>) -> Result<SearchPage, SearchCursorError> {
    let limit = request.limit.clamp(1, 500);
    let filter = search_filter_digest(request.query, request.mode, request.from_ns, request.to_ns);
    let namespaces = namespace_digest(request.namespaces);
    let position = match request.cursor {
        Some(token) if !token.is_empty() => {
            Some(open_search_cursor(request, token, &filter, &namespaces)?)
        }
        _ => None,
    };
    let mut rows = request.hits.to_vec();
    rows.sort_by(|left, right| content_key(left).cmp(&content_key(right)));
    let mut page = Vec::new();
    for hit in rows {
        if let Some(cursor) = &position {
            if !after_search_cursor(&hit, cursor) {
                continue;
            }
        }
        page.push(hit);
        if page.len() == limit + 1 {
            break;
        }
    }
    let more = page.len() > limit;
    page.truncate(limit);
    let next_cursor = if more {
        page.last()
            .map(|hit| seal_search_cursor(request, hit, &filter, &namespaces))
            .transpose()?
    } else {
        None
    };
    Ok(SearchPage {
        hits: page,
        next_cursor,
    })
}

fn content_key(hit: &SearchHit) -> (String, &str, &str, String) {
    (
        hex::encode(hit.namespace_id),
        hit.wire_schema_version.as_str(),
        hit.redaction_policy.as_str(),
        hex::encode(hit.hash),
    )
}

fn after_search_cursor(hit: &SearchHit, cursor: &SearchCursorBody) -> bool {
    let (namespace, schema, policy, hash) = content_key(hit);
    (namespace.as_str(), schema, policy, hash.as_str())
        > (
            cursor.namespace_id.as_str(),
            cursor.wire_schema_version.as_str(),
            cursor.redaction_policy.as_str(),
            cursor.hash.as_str(),
        )
}

fn open_search_cursor(
    request: &SearchPageRequest<'_>,
    token: &str,
    filter: &str,
    namespaces: &str,
) -> Result<SearchCursorBody, SearchCursorError> {
    let (payload, mac) = token.split_once('.').ok_or(SearchCursorError::Invalid)?;
    let payload = URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| SearchCursorError::Invalid)?;
    let mac = URL_SAFE_NO_PAD
        .decode(mac)
        .map_err(|_| SearchCursorError::Invalid)?;
    verify_search_mac(request.secret, &payload, &mac)?;
    let body: SearchCursorBody =
        serde_json::from_slice(&payload).map_err(|_| SearchCursorError::Invalid)?;
    if body.v != 1
        || body.sort_key != "content_key_asc"
        || body.filter_digest != filter
        || body.namespace_set_digest != namespaces
        || body.principal != hex::encode(request.principal)
        || body.deletion_epoch != request.deletion_epoch
        || body.policy_epoch != request.policy_epoch
    {
        return Err(SearchCursorError::Invalid);
    }
    if request.now_ns.saturating_sub(body.issued_at) > SEARCH_CURSOR_TTL_NS {
        return Err(SearchCursorError::Expired);
    }
    Ok(body)
}

fn seal_search_cursor(
    request: &SearchPageRequest<'_>,
    hit: &SearchHit,
    filter: &str,
    namespaces: &str,
) -> Result<String, SearchCursorError> {
    let body = SearchCursorBody {
        v: 1,
        filter_digest: filter.to_string(),
        sort_key: "content_key_asc".into(),
        namespace_id: hex::encode(hit.namespace_id),
        wire_schema_version: hit.wire_schema_version.clone(),
        redaction_policy: hit.redaction_policy.clone(),
        hash: hex::encode(hit.hash),
        namespace_set_digest: namespaces.to_string(),
        deletion_epoch: request.deletion_epoch,
        policy_epoch: request.policy_epoch,
        issued_at: request.now_ns,
        principal: hex::encode(request.principal),
    };
    let payload = serde_json::to_vec(&body).map_err(|_| SearchCursorError::Invalid)?;
    let mac = sign_search(request.secret, &payload)?;
    Ok(format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(payload),
        URL_SAFE_NO_PAD.encode(mac)
    ))
}

fn search_filter_digest(
    query: &str,
    mode: &str,
    from_ns: Option<u64>,
    to_ns: Option<u64>,
) -> String {
    let raw = format!(
        "{query}|{mode}|{}|{}",
        from_ns.map(|value| value.to_string()).unwrap_or_default(),
        to_ns.map(|value| value.to_string()).unwrap_or_default(),
    );
    hex::encode(Sha256::digest(raw.as_bytes()))
}

fn namespace_digest(namespaces: &[[u8; 16]]) -> String {
    let mut ids: Vec<String> = namespaces.iter().map(hex::encode).collect();
    ids.sort();
    hex::encode(Sha256::digest(ids.join(",").as_bytes()))
}

fn sign_search(secret: &[u8], payload: &[u8]) -> Result<[u8; 32], SearchCursorError> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).map_err(|_| SearchCursorError::Invalid)?;
    mac.update(payload);
    let bytes = mac.finalize().into_bytes();
    let mut out = [0u8; 32];
    out.copy_from_slice(&bytes);
    Ok(out)
}

fn verify_search_mac(
    secret: &[u8],
    payload: &[u8],
    presented: &[u8],
) -> Result<(), SearchCursorError> {
    let expected = sign_search(secret, payload)?;
    if expected.as_slice() != presented {
        return Err(SearchCursorError::Invalid);
    }
    Ok(())
}

fn referenced_keys(
    spans: &[SpanRecord],
    namespace_allow: &[[u8; 16]],
    from_ns: u64,
    to_ns: u64,
) -> HashSet<([u8; 16], [u8; 16], String, String)> {
    let mut keys = HashSet::new();
    for span in spans {
        if span.start_ns < from_ns || span.start_ns >= to_ns {
            continue;
        }
        if !namespace_allow.is_empty() && !namespace_allow.contains(&span.namespace_id) {
            continue;
        }
        for hash in span_refs(span) {
            keys.insert((
                span.namespace_id,
                hash,
                span.wire_schema_version.clone(),
                span.redaction_policy.clone(),
            ));
        }
    }
    keys
}

fn span_refs(span: &SpanRecord) -> Vec<[u8; 16]> {
    let mut out = Vec::new();
    if let Some(llm) = &span.llm {
        out.extend(llm.input_hashes.iter().copied());
        if let Some(outputs) = &llm.output_hashes {
            out.extend(outputs.iter().copied());
        }
        if let Some(h) = llm.tool_defs_hash {
            out.push(h);
        }
    }
    if let Some(tool) = &span.tool {
        out.push(tool.call_message_hash);
        if let Some(h) = tool.result_message_hash {
            out.push(h);
        }
    }
    out
}

fn snippet(body: &str, needle: &str) -> String {
    let lower = body.to_lowercase();
    let Some(at) = lower.find(needle) else {
        return body.chars().take(160).collect();
    };
    let start = at.saturating_sub(40);
    let end = (at + needle.len() + 80).min(body.len());
    body.get(start..end)
        .unwrap_or("")
        .chars()
        .take(180)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use infra_model::{BodyState, ContentRecord};

    #[test]
    fn a_byte_budget_stops_the_scan_before_a_later_hit() {
        let content = ContentRecord {
            namespace_id: [1; 16],
            content_id: [2; 16],
            hash: [3; 16],
            sha256: [4; 32],
            wire_schema_version: "0.2".into(),
            redaction_policy: "default-v1".into(),
            kind: "message".into(),
            byte_len: 11,
            body: Some("hello world".into()),
            body_state: BodyState::Retained,
            first_accepted_seq: 1,
            first_accepted_ns: 1,
            expires_ns: u64::MAX,
        };
        let (hits, exhaustive, scanned) = search_contents(
            std::slice::from_ref(&content),
            &[],
            "hello",
            "literal",
            &[[1; 16]],
            4,
            None,
            0,
        );
        assert!(hits.is_empty());
        assert!(!exhaustive);
        assert_eq!(scanned, 0);
    }

    fn body(hash: [u8; 16], policy: &str, text: &str, accepted_ns: u64) -> ContentRecord {
        ContentRecord {
            namespace_id: [1; 16],
            content_id: hash,
            hash,
            sha256: [4; 32],
            wire_schema_version: "0.2".into(),
            redaction_policy: policy.into(),
            kind: "message".into(),
            byte_len: text.len() as u32,
            body: Some(text.into()),
            body_state: BodyState::Retained,
            first_accepted_seq: 1,
            first_accepted_ns: accepted_ns,
            expires_ns: u64::MAX,
        }
    }

    fn span(start_ns: u64, hash: [u8; 16], policy: &str) -> SpanRecord {
        let mut row = SpanRecord {
            namespace_id: [1; 16],
            span_record_id: [2; 16],
            accepted_seq: 1,
            received_ns: start_ns,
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
            content_capture: true,
            redaction_policy: policy.into(),
            scope_name: "aelio".into(),
            scope_version: None,
            trace_id: [9; 16],
            span_id: [4; 8],
            span_name: "chat".into(),
            otel_kind: 1,
            status_code: 0,
            status_message: None,
            start_ns,
            end_ns: start_ns + 10,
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
        };
        row.llm = Some(infra_model::LlmFields {
            provider: "openai".into(),
            api: "openai.chat_completions".into(),
            request_model: "gpt".into(),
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
            input_hashes: vec![hash],
            output_hashes: None,
            tool_defs_hash: None,
            chain_parent: None,
            chain_self: None,
            chain_alternatives: None,
            retry_attempt: None,
            retry_source: None,
            usage_status: "absent".into(),
            input_tokens: None,
            output_tokens: None,
            cache_read_tokens: None,
            cache_write_tokens: None,
            reasoning_tokens: None,
            usage_raw: None,
        });
        row
    }

    #[test]
    fn a_time_window_selects_referenced_content_not_its_acceptance_day() {
        let old = body([3; 16], "default-v1", "hello window", 1);
        let other_policy = body([3; 16], "other", "hello window", 1);
        let outside = body([5; 16], "default-v1", "hello later", 100);
        let spans = vec![
            span(100, [3; 16], "default-v1"),
            span(500, [5; 16], "default-v1"),
        ];
        let contents = vec![old, other_policy, outside];
        let (hits, exhaustive, scanned) = search_contents(
            &contents,
            &spans,
            "hello",
            "literal",
            &[[1; 16]],
            1_000_000,
            Some((50, 200)),
            0,
        );
        assert!(exhaustive);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].hash, [3; 16]);
        assert_eq!(hits[0].redaction_policy, "default-v1");
        assert_eq!(hits[0].cases, vec![[9; 16]]);
        assert!(scanned >= "hello window".len() as u64);
    }

    #[test]
    fn expired_and_suppressed_bodies_are_not_returned() {
        let mut expired = body([3; 16], "default-v1", "hello secret", 1);
        expired.expires_ns = 5;
        let mut suppressed = body([4; 16], "default-v1", "hello secret", 1);
        suppressed.body_state = BodyState::Suppressed;
        suppressed.expires_ns = 100;
        let kept = body([6; 16], "default-v1", "hello public", 1);
        let (hits, exhaustive, scanned) = search_contents(
            &[expired, suppressed, kept],
            &[],
            "hello",
            "literal",
            &[[1; 16]],
            1_000_000,
            None,
            10,
        );
        assert!(exhaustive);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].hash, [6; 16]);
        assert_eq!(hits[0].availability, "available");
        assert_eq!(hits[0].expires_ns, u64::MAX);
        assert_eq!(scanned, "hello public".len() as u64);
    }

    #[test]
    fn a_cursor_returns_the_next_content_key_and_rejects_a_changed_query() {
        let first = body([1; 16], "default-v1", "hello one", 1);
        let second = body([2; 16], "default-v1", "hello two", 1);
        let (hits, exhaustive, _) = search_contents(
            &[first, second],
            &[],
            "hello",
            "literal",
            &[[1; 16]],
            1_000_000,
            None,
            10,
        );
        assert!(exhaustive);
        let secret = [9u8; 32];
        let request = SearchPageRequest {
            hits: &hits,
            limit: 1,
            cursor: None,
            query: "hello",
            mode: "literal",
            from_ns: None,
            to_ns: None,
            namespaces: &[[1; 16]],
            principal: &[4; 16],
            deletion_epoch: 1,
            policy_epoch: 2,
            now_ns: 10,
            secret: &secret,
        };
        let page = page_search(&request).unwrap();
        assert_eq!(page.hits.len(), 1);
        assert_eq!(page.hits[0].hash, [1; 16]);
        let token = page.next_cursor.expect("next page");
        let next = page_search(&SearchPageRequest {
            cursor: Some(&token),
            ..request
        })
        .unwrap();
        assert_eq!(next.hits.len(), 1);
        assert_eq!(next.hits[0].hash, [2; 16]);
        assert!(next.next_cursor.is_none());
        let changed = SearchPageRequest {
            cursor: Some(&token),
            query: "other",
            ..request
        };
        assert!(matches!(
            page_search(&changed),
            Err(SearchCursorError::Invalid)
        ));
        let expired = SearchPageRequest {
            cursor: Some(&token),
            now_ns: 10 + 15 * 60 * 1_000_000_000 + 1,
            ..request
        };
        assert!(matches!(
            page_search(&expired),
            Err(SearchCursorError::Expired)
        ));
    }
}
