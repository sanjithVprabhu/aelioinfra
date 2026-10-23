use std::collections::HashSet;

use infra_model::SpanRecord;
use serde::Serialize;

const PENDING_NS: u64 = 15 * 60 * 1_000_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContentHit {
    Absent,
    Available,
    Unavailable,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ContentCoverage {
    pub status: &'static str,
    pub occurrence_available: u64,
    pub occurrence_eligible: u64,
    pub unique_available: u64,
    pub unique_eligible: u64,
    pub pending: u64,
}

pub fn content_coverage(
    spans: &[SpanRecord],
    now_ns: u64,
    mut lookup: impl FnMut(&[u8; 16], &str, &str) -> ContentHit,
) -> ContentCoverage {
    let mut occurrences_available = 0u64;
    let mut occurrences_eligible = 0u64;
    let mut pending = 0u64;
    let mut unique_eligible = HashSet::new();
    let mut unique_available = HashSet::new();
    for span in spans {
        if !span.content_capture {
            continue;
        }
        for hash in references(span) {
            occurrences_eligible += 1;
            unique_eligible.insert(hash);
            match lookup(&hash, &span.wire_schema_version, &span.redaction_policy) {
                ContentHit::Available => {
                    occurrences_available += 1;
                    unique_available.insert(hash);
                }
                ContentHit::Unavailable => {}
                ContentHit::Absent => {
                    let age = now_ns.saturating_sub(span.received_ns);
                    if age <= PENDING_NS {
                        pending += 1;
                    }
                }
            }
        }
    }
    let status = if occurrences_eligible == 0 {
        "none"
    } else if occurrences_available == occurrences_eligible {
        "complete"
    } else {
        "partial"
    };
    ContentCoverage {
        status,
        occurrence_available: occurrences_available,
        occurrence_eligible: occurrences_eligible,
        unique_available: unique_available.len() as u64,
        unique_eligible: unique_eligible.len() as u64,
        pending,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoredRef {
    Available,
    Expired,
    Absent,
    Unavailable,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReferenceCounts {
    pub eligible: u64,
    pub available: u64,
    pub missing: u64,
    pub pending: u64,
    pub expired: u64,
    pub unavailable: u64,
}

pub fn reference_counts(
    spans: &[SpanRecord],
    now_ns: u64,
    mut lookup: impl FnMut(&[u8; 16], &[u8; 16], &str, &str) -> StoredRef,
) -> ReferenceCounts {
    let mut counts = ReferenceCounts {
        eligible: 0,
        available: 0,
        missing: 0,
        pending: 0,
        expired: 0,
        unavailable: 0,
    };
    for span in spans {
        if !span.content_capture {
            continue;
        }
        for hash in references(span) {
            counts.eligible += 1;
            match lookup(&span.namespace_id, &hash, &span.wire_schema_version, &span.redaction_policy) {
                StoredRef::Available => counts.available += 1,
                StoredRef::Expired => counts.expired += 1,
                StoredRef::Unavailable => counts.unavailable += 1,
                StoredRef::Absent => {
                    if now_ns.saturating_sub(span.received_ns) <= PENDING_NS {
                        counts.pending += 1;
                    } else {
                        counts.missing += 1;
                    }
                }
            }
        }
    }
    counts
}

fn references(span: &SpanRecord) -> Vec<[u8; 16]> {
    let mut hashes = Vec::new();
    if let Some(llm) = &span.llm {
        hashes.extend(llm.input_hashes.iter().copied());
        if let Some(outputs) = &llm.output_hashes {
            hashes.extend(outputs.iter().copied());
        }
        if let Some(hash) = llm.tool_defs_hash {
            hashes.push(hash);
        }
    }
    if let Some(tool) = &span.tool {
        hashes.push(tool.call_message_hash);
        if let Some(hash) = tool.result_message_hash {
            hashes.push(hash);
        }
    }
    hashes
}

#[cfg(test)]
mod tests {
    use super::*;
    use infra_model::{LlmFields, ToolFields};

    fn span(capture: bool, received_ns: u64) -> SpanRecord {
        SpanRecord {
            namespace_id: [1; 16],
            span_record_id: [2; 16],
            accepted_seq: 1,
            received_ns,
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
            content_capture: capture,
            redaction_policy: "default-v1".into(),
            scope_name: "aelio".into(),
            scope_version: None,
            trace_id: [9; 16],
            span_id: [4; 8],
            span_name: "chat".into(),
            otel_kind: 1,
            status_code: 0,
            status_message: None,
            start_ns: 10,
            end_ns: 20,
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

    fn with_inputs(mut row: SpanRecord, hashes: Vec<[u8; 16]>) -> SpanRecord {
        row.llm = Some(LlmFields {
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
            input_hashes: hashes,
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
    fn repeated_hashes_count_once_as_a_unique_body() {
        let row = with_inputs(span(true, 0), vec![[9; 16], [9; 16], [8; 16]]);
        let coverage = content_coverage(&[row], PENDING_NS + 1, |hash, _, _| {
            if hash == &[9; 16] {
                ContentHit::Available
            } else {
                ContentHit::Absent
            }
        });
        assert_eq!(coverage.status, "partial");
        assert_eq!(coverage.occurrence_eligible, 3);
        assert_eq!(coverage.occurrence_available, 2);
        assert_eq!(coverage.unique_eligible, 2);
        assert_eq!(coverage.unique_available, 1);
        assert_eq!(coverage.pending, 0);
    }

    #[test]
    fn a_recent_miss_stays_pending_and_uncaptured_refs_are_ignored() {
        let mut captured = with_inputs(span(true, 1_000), vec![[4; 16]]);
        captured.tool = Some(ToolFields {
            name: "lookup".into(),
            call_id: "c".into(),
            requested_by_span_id: [0; 8],
            call_message_hash: [5; 16],
            result_status: "ok".into(),
            result_message_hash: None,
            result_is_error: None,
            result_reason: None,
        });
        let ignored = with_inputs(span(false, 1_000), vec![[7; 16]]);
        let coverage = content_coverage(&[captured, ignored.clone()], 1_000, |_, _, _| ContentHit::Absent);
        assert_eq!(coverage.status, "partial");
        assert_eq!(coverage.occurrence_eligible, 2);
        assert_eq!(coverage.occurrence_available, 0);
        assert_eq!(coverage.pending, 2);
        let later = content_coverage(&[ignored], 1_000, |_, _, _| ContentHit::Absent);
        assert_eq!(later.status, "none");
        assert_eq!(later.occurrence_eligible, 0);
    }

    #[test]
    fn reference_counts_split_pending_missing_and_expired() {
        let now = PENDING_NS + 1;
        let mut recent = with_inputs(span(true, now), vec![[1; 16]]);
        recent.received_ns = now;
        let mut old = with_inputs(span(true, 0), vec![[2; 16]]);
        old.span_id = [8; 8];
        let expired = with_inputs(span(true, now), vec![[3; 16]]);
        let counts = reference_counts(&[recent, old, expired], now, |_namespace, hash, _, _| {
            if hash == &[3; 16] {
                StoredRef::Expired
            } else {
                StoredRef::Absent
            }
        });
        assert_eq!(counts.eligible, 3);
        assert_eq!(counts.pending, 1);
        assert_eq!(counts.missing, 1);
        assert_eq!(counts.expired, 1);
        assert_eq!(counts.available, 0);
    }
}
