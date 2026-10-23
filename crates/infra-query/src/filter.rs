//! Structured query selection. Time is a UTC half-open window on `start_ns`.
//! Provider and model match the LLM fields. A tool span does not satisfy those.

use infra_model::SpanRecord;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SpanFilter {
    pub from_ns: Option<u64>,
    pub to_ns: Option<u64>,
    pub providers: Vec<String>,
    pub models: Vec<String>,
    pub capture_partial: Option<bool>,
}

impl SpanFilter {
    pub fn is_open(&self) -> bool {
        self.from_ns.is_none()
            && self.to_ns.is_none()
            && self.providers.is_empty()
            && self.models.is_empty()
            && self.capture_partial.is_none()
    }
}

pub fn filter_spans(spans: &[SpanRecord], filter: &SpanFilter) -> Vec<SpanRecord> {
    spans
        .iter()
        .filter(|span| span_selected(span, filter))
        .cloned()
        .collect()
}

fn span_selected(span: &SpanRecord, filter: &SpanFilter) -> bool {
    if let Some(from_ns) = filter.from_ns {
        if span.start_ns < from_ns {
            return false;
        }
    }
    if let Some(to_ns) = filter.to_ns {
        if span.start_ns >= to_ns {
            return false;
        }
    }
    if let Some(partial) = filter.capture_partial {
        if span.capture_partial != partial {
            return false;
        }
    }
    if filter.providers.is_empty() && filter.models.is_empty() {
        return true;
    }
    let Some(llm) = &span.llm else {
        return false;
    };
    if !filter.providers.is_empty()
        && !filter
            .providers
            .iter()
            .any(|provider| provider == &llm.provider)
    {
        return false;
    }
    if !filter.models.is_empty()
        && !filter
            .models
            .iter()
            .any(|model| model == &llm.request_model)
    {
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use infra_model::LlmFields;

    fn span(start_ns: u64, provider: &str, partial: bool) -> SpanRecord {
        SpanRecord {
            namespace_id: [1; 16],
            span_record_id: [2; 16],
            accepted_seq: 1,
            received_ns: 1,
            source_digest: [3; 32],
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
            trace_id: [9; 16],
            span_id: [4; 8],
            span_name: "chat".into(),
            otel_kind: 1,
            status_code: 0,
            status_message: None,
            start_ns,
            end_ns: start_ns + 1,
            span_kind: "llm".into(),
            capture_layer: "wire".into(),
            timing_source: "measured".into(),
            capture_partial: partial,
            capture_reason: None,
            server_address: None,
            http_status: None,
            error_type: None,
            case_source: "new".into(),
            case_confidence: 1.0,
            case_key: None,
            session_id: None,
            user_hash: None,
            llm: Some(LlmFields {
                provider: provider.into(),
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
                input_hashes: vec![],
                output_hashes: None,
                tool_defs_hash: None,
                chain_parent: None,
                chain_self: None,
                chain_alternatives: None,
                retry_attempt: None,
                retry_source: None,
                usage_status: "reported".into(),
                input_tokens: Some(1),
                output_tokens: Some(2),
                cache_read_tokens: None,
                cache_write_tokens: None,
                reasoning_tokens: None,
                usage_raw: None,
            }),
            tool: None,
            extra_attributes: vec![],
            source_metadata: vec![],
        }
    }

    #[test]
    fn the_window_is_half_open_and_provider_must_match() {
        let spans = vec![
            span(10, "openai", false),
            span(20, "anthropic", true),
            span(30, "openai", false),
        ];
        let filter = SpanFilter {
            from_ns: Some(10),
            to_ns: Some(30),
            providers: vec!["openai".into()],
            models: vec!["gpt".into()],
            capture_partial: Some(false),
        };
        let kept = filter_spans(&spans, &filter);
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].start_ns, 10);
        assert!(SpanFilter::default().is_open());
        let snap = infra_storage::SnapshotData {
            generation: 4,
            accepted_seq: 9,
            deletion_epoch: 0,
            spans: kept,
            contents: Vec::new(),
            observations: Vec::new(),
        };
        let view = crate::overview(&snap);
        assert_eq!(view.llm_calls.numerator, "1");
        assert_eq!(view.catalog_generation, "4");
    }
}
