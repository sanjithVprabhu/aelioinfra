use std::collections::{BTreeMap, HashMap};

use infra_model::SpanRecord;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolRequester {
    pub provider: Option<String>,
    pub model: Option<String>,
    pub linked: bool,
    pub requested: u64,
    pub observed: u64,
    pub not_observed: u64,
    pub other: u64,
    pub observed_errors: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolReport {
    pub name: String,
    pub requested: u64,
    pub observed: u64,
    pub not_observed: u64,
    pub other: u64,
    pub observed_errors: u64,
    pub not_observed_reasons: BTreeMap<String, u64>,
    pub requesters: Vec<ToolRequester>,
}

struct Counts {
    requested: u64,
    observed: u64,
    not_observed: u64,
    other: u64,
    observed_errors: u64,
    reasons: BTreeMap<String, u64>,
}

pub fn tool_activity(spans: &[SpanRecord]) -> Vec<ToolReport> {
    let mut requesters = HashMap::<([u8; 16], [u8; 16], [u8; 8]), Vec<(String, String)>>::new();
    for span in spans {
        if span.span_kind != "llm" {
            continue;
        }
        let Some(llm) = &span.llm else {
            continue;
        };
        requesters
            .entry((span.namespace_id, span.trace_id, span.span_id))
            .or_default()
            .push((llm.provider.clone(), llm.request_model.clone()));
    }
    let mut groups = BTreeMap::<String, BTreeMap<(bool, String, String), Counts>>::new();
    for span in spans {
        if span.span_kind != "tool" {
            continue;
        }
        let Some(tool) = &span.tool else {
            continue;
        };
        let linked = requesters
            .get(&(span.namespace_id, span.trace_id, tool.requested_by_span_id))
            .filter(|hits| hits.len() == 1)
            .map(|hits| hits[0].clone());
        let key = match &linked {
            Some((provider, model)) => (true, provider.clone(), model.clone()),
            None => (false, String::new(), String::new()),
        };
        let bucket = groups
            .entry(tool.name.clone())
            .or_default()
            .entry(key)
            .or_insert_with(empty_counts);
        bucket.requested += 1;
        match tool.result_status.as_str() {
            "observed" => {
                bucket.observed += 1;
                if tool.result_is_error == Some(true) {
                    bucket.observed_errors += 1;
                }
            }
            "not_observed" => {
                bucket.not_observed += 1;
                if let Some(reason) = tool.result_reason.as_deref().filter(|reason| !reason.is_empty()) {
                    *bucket.reasons.entry(reason.to_string()).or_default() += 1;
                }
            }
            _ => bucket.other += 1,
        }
    }
    groups
        .into_iter()
        .map(|(name, buckets)| {
            let mut report = ToolReport {
                name,
                requested: 0,
                observed: 0,
                not_observed: 0,
                other: 0,
                observed_errors: 0,
                not_observed_reasons: BTreeMap::new(),
                requesters: Vec::new(),
            };
            for ((linked, provider, model), counts) in buckets {
                report.requested += counts.requested;
                report.observed += counts.observed;
                report.not_observed += counts.not_observed;
                report.other += counts.other;
                report.observed_errors += counts.observed_errors;
                for (reason, count) in counts.reasons {
                    *report.not_observed_reasons.entry(reason).or_default() += count;
                }
                report.requesters.push(ToolRequester {
                    provider: linked.then_some(provider),
                    model: linked.then_some(model),
                    linked,
                    requested: counts.requested,
                    observed: counts.observed,
                    not_observed: counts.not_observed,
                    other: counts.other,
                    observed_errors: counts.observed_errors,
                });
            }
            report
        })
        .collect()
}

fn empty_counts() -> Counts {
    Counts {
        requested: 0,
        observed: 0,
        not_observed: 0,
        other: 0,
        observed_errors: 0,
        reasons: BTreeMap::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use infra_model::{LlmFields, SpanRecord, ToolFields};

    fn span(kind: &str, span_id: [u8; 8]) -> SpanRecord {
        SpanRecord {
            namespace_id: [1; 16],
            span_record_id: [2; 16],
            accepted_seq: 1,
            received_ns: 1,
            source_digest: [0; 32],
            wire_schema_version: "0.2".into(),
            normalizer_version: 1,
            service_name: "api".into(),
            service_version: None,
            environment: "prod".into(),
            service_instance_id: "i".into(),
            sdk_name: "aelioscope".into(),
            sdk_version: "0.2".into(),
            sdk_language: "rust".into(),
            content_capture: false,
            redaction_policy: "none".into(),
            scope_name: "s".into(),
            scope_version: None,
            trace_id: [4; 16],
            span_id,
            span_name: kind.into(),
            otel_kind: 1,
            status_code: 0,
            status_message: None,
            start_ns: 0,
            end_ns: 5_000_000,
            span_kind: kind.into(),
            capture_layer: "wire".into(),
            timing_source: "reconstructed".into(),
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

    fn llm(span_id: [u8; 8]) -> SpanRecord {
        let mut row = span("llm", span_id);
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
            tool_calls_count: Some(1),
            input_hashes: Vec::new(),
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

    fn tool(name: &str, requested_by: [u8; 8], status: &str, error: Option<bool>, reason: Option<&str>) -> SpanRecord {
        let mut row = span("tool", [8; 8]);
        row.tool = Some(ToolFields {
            name: name.into(),
            call_id: "c".into(),
            requested_by_span_id: requested_by,
            call_message_hash: [1; 16],
            result_status: status.into(),
            result_message_hash: (status == "observed").then_some([2; 16]),
            result_is_error: error,
            result_reason: reason.map(str::to_string),
        });
        row
    }

    #[test]
    fn observed_errors_stay_separate_from_not_observed() {
        let rows = tool_activity(&[
            llm([9; 8]),
            tool("search", [9; 8], "observed", Some(true), None),
            tool("search", [0; 8], "not_observed", None, Some("ttl_expired")),
        ]);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].requested, 2);
        assert_eq!(rows[0].observed, 1);
        assert_eq!(rows[0].not_observed, 1);
        assert_eq!(rows[0].observed_errors, 1);
        assert_eq!(rows[0].not_observed_reasons.get("ttl_expired").copied(), Some(1));
        assert_eq!(rows[0].requesters.len(), 2);
        let linked = rows[0].requesters.iter().find(|item| item.linked).unwrap();
        assert_eq!(linked.provider.as_deref(), Some("openai"));
        assert_eq!(linked.model.as_deref(), Some("gpt"));
        assert_eq!(linked.observed_errors, 1);
        let unlinked = rows[0].requesters.iter().find(|item| !item.linked).unwrap();
        assert!(unlinked.provider.is_none());
        assert_eq!(unlinked.not_observed, 1);
        assert_eq!(unlinked.observed_errors, 0);
    }
}
