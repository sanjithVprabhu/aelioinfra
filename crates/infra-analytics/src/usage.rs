use std::collections::BTreeMap;

use infra_model::SpanRecord;
use rust_decimal::Decimal;

use crate::metrics::{latency_p50, latency_summary, Metric};
use crate::pricing::{price_span, RateCard};

#[derive(Clone, Debug)]
pub struct UsageReport {
    pub provider: String,
    pub model: String,
    pub calls: u64,
    pub errors: u64,
    pub input_tokens: u64,
    pub input_known: u64,
    pub output_tokens: u64,
    pub output_known: u64,
    pub cache_read_tokens: u64,
    pub cache_read_known: u64,
    pub cache_write_tokens: u64,
    pub cache_write_known: u64,
    pub latency_p50: Metric,
    pub latency_p95: Metric,
    pub rate_version: Option<String>,
    pub currency: Option<String>,
    pub spend_status: &'static str,
    pub known_subtotal: Option<String>,
    pub spend_known: u64,
    pub missing: BTreeMap<String, u64>,
}

struct Bucket {
    calls: u64,
    errors: u64,
    input_tokens: u64,
    input_known: u64,
    output_tokens: u64,
    output_known: u64,
    cache_read_tokens: u64,
    cache_read_known: u64,
    cache_write_tokens: u64,
    cache_write_known: u64,
    samples: Vec<f64>,
    rate_version: Option<String>,
    currency: Option<String>,
    known_spend: Decimal,
    spend_known: u64,
    spend_error: bool,
    missing: BTreeMap<String, u64>,
}

pub fn model_usage(spans: &[SpanRecord], mut rate: impl FnMut(&str, &str) -> Option<RateCard>) -> Vec<UsageReport> {
    let mut groups = BTreeMap::<(String, String), Bucket>::new();
    let mut cards = BTreeMap::<(String, String), Option<RateCard>>::new();
    for span in spans.iter().filter(|span| span.span_kind == "llm") {
        let Some(llm) = &span.llm else {
            continue;
        };
        let key = (llm.provider.clone(), llm.request_model.clone());
        let card = cards.entry(key.clone()).or_insert_with(|| rate(&key.0, &key.1));
        let bucket = groups.entry(key).or_insert_with(|| Bucket {
            calls: 0,
            errors: 0,
            input_tokens: 0,
            input_known: 0,
            output_tokens: 0,
            output_known: 0,
            cache_read_tokens: 0,
            cache_read_known: 0,
            cache_write_tokens: 0,
            cache_write_known: 0,
            samples: Vec::new(),
            rate_version: card.as_ref().map(|item| item.version.clone()),
            currency: card.as_ref().map(|item| item.currency.clone()),
            known_spend: Decimal::ZERO,
            spend_known: 0,
            spend_error: false,
            missing: BTreeMap::new(),
        });
        bucket.calls += 1;
        if span.status_code == 2 {
            bucket.errors += 1;
        }
        add_tokens(&mut bucket.input_tokens, &mut bucket.input_known, llm.input_tokens);
        add_tokens(&mut bucket.output_tokens, &mut bucket.output_known, llm.output_tokens);
        add_tokens(
            &mut bucket.cache_read_tokens,
            &mut bucket.cache_read_known,
            llm.cache_read_tokens,
        );
        add_tokens(
            &mut bucket.cache_write_tokens,
            &mut bucket.cache_write_known,
            llm.cache_write_tokens,
        );
        if span.timing_source == "measured" && span.end_ns >= span.start_ns {
            bucket.samples.push((span.end_ns - span.start_ns) as f64 / 1_000_000.0);
        }
        let priced = price_span(llm, card.as_ref());
        if priced.status == "known" {
            match priced.subtotal.as_deref().and_then(|text| text.parse::<Decimal>().ok()) {
                Some(amount) => match bucket.known_spend.checked_add(amount) {
                    Some(total) => {
                        bucket.known_spend = total;
                        bucket.spend_known += 1;
                    }
                    None => bucket.spend_error = true,
                },
                None => bucket.spend_error = true,
            }
        }
        for reason in priced.missing {
            *bucket.missing.entry(reason).or_default() += 1;
        }
    }
    groups
        .into_iter()
        .map(|((provider, model), bucket)| {
            let (spend_status, known_subtotal) = if bucket.spend_error {
                ("error", None)
            } else if bucket.calls > 0 && bucket.spend_known == bucket.calls {
                ("known", Some(bucket.known_spend.to_string()))
            } else if bucket.spend_known > 0 {
                ("partial", Some(bucket.known_spend.to_string()))
            } else {
                ("unknown", None)
            };
            UsageReport {
                provider,
                model,
                calls: bucket.calls,
                errors: bucket.errors,
                input_tokens: bucket.input_tokens,
                input_known: bucket.input_known,
                output_tokens: bucket.output_tokens,
                output_known: bucket.output_known,
                cache_read_tokens: bucket.cache_read_tokens,
                cache_read_known: bucket.cache_read_known,
                cache_write_tokens: bucket.cache_write_tokens,
                cache_write_known: bucket.cache_write_known,
                latency_p50: latency_p50(&bucket.samples),
                latency_p95: latency_summary(&bucket.samples),
                rate_version: bucket.rate_version,
                currency: bucket.currency,
                spend_status,
                known_subtotal,
                spend_known: bucket.spend_known,
                missing: bucket.missing,
            }
        })
        .collect()
}

fn add_tokens(sum: &mut u64, known: &mut u64, value: Option<u64>) {
    if let Some(value) = value {
        *sum = sum.saturating_add(value);
        *known += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use infra_model::{LlmFields, SpanRecord};
    use std::str::FromStr;

    fn span(kind: &str, provider: &str, model: &str, usage: &str, input: Option<u64>) -> SpanRecord {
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
            trace_id: [2; 16],
            span_id: [3; 8],
            span_name: "call".into(),
            otel_kind: 1,
            status_code: 0,
            status_message: None,
            start_ns: 0,
            end_ns: 1_000_000,
            span_kind: kind.into(),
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
            llm: Some(LlmFields {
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
                input_hashes: Vec::new(),
                output_hashes: None,
                tool_defs_hash: None,
                chain_parent: None,
                chain_self: None,
                chain_alternatives: None,
                retry_attempt: None,
                retry_source: None,
                usage_status: usage.into(),
                input_tokens: input,
                output_tokens: Some(0),
                cache_read_tokens: None,
                cache_write_tokens: None,
                reasoning_tokens: None,
                usage_raw: None,
            }),
            tool: None,
            extra_attributes: Vec::new(),
            source_metadata: Vec::new(),
        }
    }

    #[test]
    fn known_spend_stays_partial_when_usage_is_missing() {
        let card = RateCard {
            provider: "openai".into(),
            model: "gpt".into(),
            currency: "USD".into(),
            version: "2026-01".into(),
            input_per_million: Decimal::from_str("2").unwrap(),
            output_per_million: Decimal::ZERO,
            cache_read_per_million: None,
            cache_write_per_million: None,
        };
        let rows = model_usage(
            &[
                span("tool", "openai", "gpt", "reported", Some(1)),
                span("llm", "openai", "gpt", "reported", Some(1_000_000)),
                span("llm", "openai", "gpt", "absent", None),
                span("llm", "other", "m", "reported", Some(1)),
            ],
            |provider, model| (provider == "openai" && model == "gpt").then(|| card.clone()),
        );
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].provider, "openai");
        assert_eq!(rows[0].calls, 2);
        assert_eq!(rows[0].input_known, 1);
        assert_eq!(rows[0].input_tokens, 1_000_000);
        assert_eq!(rows[0].rate_version.as_deref(), Some("2026-01"));
        assert_eq!(rows[0].spend_status, "partial");
        assert_eq!(rows[0].known_subtotal.as_deref(), Some("2"));
        assert_eq!(rows[0].spend_known, 1);
        assert_eq!(rows[0].missing.get("usage").copied(), Some(1));
        assert!(rows[0].latency_p50.value.is_none());
        assert_eq!(rows[1].provider, "other");
        assert_eq!(rows[1].spend_status, "unknown");
        assert!(rows[1].known_subtotal.is_none());
        assert_eq!(rows[1].missing.get("rate_card").copied(), Some(1));
    }
}
