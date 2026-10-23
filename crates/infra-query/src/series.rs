//! UTC half-open overview buckets. Counts are decimal strings. Latency stays
//! empty until the display policy has enough measured samples.

use std::collections::BTreeMap;

use infra_analytics::{latency_p50, latency_summary};
use infra_model::SpanRecord;
use serde::Serialize;

const MAX_BUCKETS: u64 = 2_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeriesRequest {
    pub from_ns: Option<u64>,
    pub to_ns: Option<u64>,
    pub step_ns: u64,
    pub provider: bool,
    pub model: bool,
    pub service: bool,
    pub environment: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum SeriesError {
    Invalid,
    Budget,
}

#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct OverviewSeries {
    pub key: SeriesKey,
    pub points: Vec<SeriesPoint>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct SeriesKey {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
}

#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct SeriesPoint {
    pub t: String,
    pub llm_calls: String,
    pub tool_observations: String,
    pub errors: String,
    pub partial: String,
    pub latency_p50_ms: Option<f64>,
    pub latency_p95_ms: Option<f64>,
    pub ttft_p95_ms: Option<f64>,
    pub tokens: TokenParts,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct TokenParts {
    pub input: TokenPart,
    pub output: TokenPart,
    pub cache_read: TokenPart,
    pub cache_write: TokenPart,
    pub reasoning: TokenPart,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct TokenPart {
    pub sum: String,
    pub known_n: String,
    pub eligible_n: String,
}

#[derive(Default)]
struct Bucket {
    llm: u64,
    tools: u64,
    errors: u64,
    partial: u64,
    latency_ms: Vec<f64>,
    ttft_ms: Vec<f64>,
    input: Acc,
    output: Acc,
    cache_read: Acc,
    cache_write: Acc,
    reasoning: Acc,
}

#[derive(Default, Clone, Copy)]
struct Acc {
    sum: u64,
    known: u64,
    eligible: u64,
}

pub fn overview_series(
    spans: &[SpanRecord],
    request: SeriesRequest,
) -> Result<Vec<OverviewSeries>, SeriesError> {
    if request.step_ns == 0 {
        return Err(SeriesError::Invalid);
    }
    let (from_ns, to_ns) = match (request.from_ns, request.to_ns) {
        (None, None) => (None, None),
        (Some(from), Some(to)) if from < to => (Some(from), Some(to)),
        _ => return Err(SeriesError::Invalid),
    };
    let grid = match (from_ns, to_ns) {
        (Some(from), Some(to)) => Some(bucket_starts(from, to, request.step_ns)?),
        _ => None,
    };
    let mut groups: BTreeMap<SeriesKey, BTreeMap<u64, Bucket>> = BTreeMap::new();
    for span in spans {
        if let Some(from) = from_ns {
            if span.start_ns < from {
                continue;
            }
        }
        if let Some(to) = to_ns {
            if span.start_ns >= to {
                continue;
            }
        }
        let key = series_key(span, request);
        let start = span.start_ns / request.step_ns * request.step_ns;
        let bucket = groups.entry(key).or_default().entry(start).or_default();
        if span.capture_partial {
            bucket.partial += 1;
        }
        if span.span_kind == "tool" {
            bucket.tools += 1;
        }
        if span.span_kind != "llm" {
            continue;
        }
        bucket.llm += 1;
        if span.status_code == 2 {
            bucket.errors += 1;
        }
        if span.timing_source == "measured" && span.end_ns >= span.start_ns {
            bucket
                .latency_ms
                .push((span.end_ns - span.start_ns) as f64 / 1_000_000.0);
        }
        if let Some(ttft) = span.llm.as_ref().and_then(|llm| llm.ttft_ms) {
            bucket.ttft_ms.push(ttft);
        }
        let llm = span.llm.as_ref();
        add_token(&mut bucket.input, llm.and_then(|item| item.input_tokens));
        add_token(&mut bucket.output, llm.and_then(|item| item.output_tokens));
        add_token(
            &mut bucket.cache_read,
            llm.and_then(|item| item.cache_read_tokens),
        );
        add_token(
            &mut bucket.cache_write,
            llm.and_then(|item| item.cache_write_tokens),
        );
        add_token(
            &mut bucket.reasoning,
            llm.and_then(|item| item.reasoning_tokens),
        );
    }
    if groups.is_empty() {
        if request.provider || request.model || request.service || request.environment {
            return Ok(Vec::new());
        }
        let Some(starts) = grid else {
            return Ok(Vec::new());
        };
        return Ok(vec![OverviewSeries {
            key: SeriesKey {
                provider: None,
                model: None,
                service: None,
                environment: None,
            },
            points: starts.into_iter().map(empty_point).collect(),
        }]);
    }
    let mut series = Vec::new();
    for (key, mut occupied) in groups {
        let starts = if let Some(starts) = &grid {
            starts.clone()
        } else {
            let starts: Vec<u64> = occupied.keys().copied().collect();
            if starts.len() as u64 > MAX_BUCKETS {
                return Err(SeriesError::Budget);
            }
            starts
        };
        let points = starts
            .into_iter()
            .map(|start| point_at(start, occupied.remove(&start).unwrap_or_default()))
            .collect();
        series.push(OverviewSeries { key, points });
    }
    Ok(series)
}

fn bucket_starts(from: u64, to: u64, step: u64) -> Result<Vec<u64>, SeriesError> {
    let first = from / step * step;
    let last = (to - 1) / step * step;
    if last < first {
        return Ok(Vec::new());
    }
    let count = (last - first) / step + 1;
    if count > MAX_BUCKETS {
        return Err(SeriesError::Budget);
    }
    Ok((0..count).map(|index| first + index * step).collect())
}

fn series_key(span: &SpanRecord, request: SeriesRequest) -> SeriesKey {
    let llm = span.llm.as_ref();
    SeriesKey {
        provider: request
            .provider
            .then(|| llm.map(|item| item.provider.clone()).unwrap_or_default()),
        model: request.model.then(|| {
            llm.map(|item| item.request_model.clone())
                .unwrap_or_default()
        }),
        service: request.service.then(|| span.service_name.clone()),
        environment: request.environment.then(|| span.environment.clone()),
    }
}

fn add_token(acc: &mut Acc, value: Option<u64>) {
    acc.eligible += 1;
    if let Some(value) = value {
        acc.sum = acc.sum.saturating_add(value);
        acc.known += 1;
    }
}

fn empty_point(start: u64) -> SeriesPoint {
    point_at(start, Bucket::default())
}

fn point_at(start: u64, bucket: Bucket) -> SeriesPoint {
    SeriesPoint {
        t: rfc3339(start),
        llm_calls: bucket.llm.to_string(),
        tool_observations: bucket.tools.to_string(),
        errors: bucket.errors.to_string(),
        partial: bucket.partial.to_string(),
        latency_p50_ms: latency_p50(&bucket.latency_ms).value,
        latency_p95_ms: latency_summary(&bucket.latency_ms).value,
        ttft_p95_ms: latency_summary(&bucket.ttft_ms).value,
        tokens: TokenParts {
            input: part(bucket.input),
            output: part(bucket.output),
            cache_read: part(bucket.cache_read),
            cache_write: part(bucket.cache_write),
            reasoning: part(bucket.reasoning),
        },
    }
}

fn part(acc: Acc) -> TokenPart {
    TokenPart {
        sum: acc.sum.to_string(),
        known_n: acc.known.to_string(),
        eligible_n: acc.eligible.to_string(),
    }
}

fn rfc3339(ns: u64) -> String {
    let seconds = ns / 1_000_000_000;
    let days = (seconds / 86_400) as i64;
    let day_seconds = seconds % 86_400;
    let (year, month, day) = civil_from_days(days);
    let hour = day_seconds / 3_600;
    let minute = (day_seconds % 3_600) / 60;
    let second = day_seconds % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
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

#[cfg(test)]
mod tests {
    use super::*;
    use infra_model::LlmFields;

    fn span(kind: &str, start_ns: u64, provider: &str) -> SpanRecord {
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
            environment: "prod".into(),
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
            status_code: 2,
            status_message: None,
            start_ns,
            end_ns: start_ns + 2_000_000,
            span_kind: kind.into(),
            capture_layer: "wire".into(),
            timing_source: "measured".into(),
            capture_partial: kind == "llm",
            capture_reason: None,
            server_address: None,
            http_status: None,
            error_type: None,
            case_source: "new".into(),
            case_confidence: 1.0,
            case_key: None,
            session_id: None,
            user_hash: None,
            llm: if kind == "llm" {
                Some(LlmFields {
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
                    ttft_ms: Some(12.0),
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
                    input_tokens: Some(4),
                    output_tokens: Some(9),
                    cache_read_tokens: None,
                    cache_write_tokens: None,
                    reasoning_tokens: None,
                    usage_raw: None,
                })
            } else {
                None
            },
            tool: None,
            extra_attributes: vec![],
            source_metadata: vec![],
        }
    }

    fn hour() -> SeriesRequest {
        SeriesRequest {
            from_ns: None,
            to_ns: None,
            step_ns: 3_600_000_000_000,
            provider: false,
            model: false,
            service: false,
            environment: false,
        }
    }

    #[test]
    fn an_hour_step_keeps_separate_buckets_and_drops_the_end_bound() {
        let hour_ns = 3_600_000_000_000;
        let spans = vec![
            span("llm", 10, "openai"),
            span("tool", hour_ns + 5, "openai"),
            span("llm", hour_ns * 2, "openai"),
        ];
        let mut request = hour();
        request.from_ns = Some(0);
        request.to_ns = Some(hour_ns * 2);
        let series = overview_series(&spans, request).unwrap();
        assert_eq!(series.len(), 1);
        assert_eq!(series[0].points.len(), 2);
        assert_eq!(series[0].points[0].t, "1970-01-01T00:00:00Z");
        assert_eq!(series[0].points[0].llm_calls, "1");
        assert_eq!(series[0].points[0].errors, "1");
        assert_eq!(series[0].points[0].partial, "1");
        assert_eq!(series[0].points[0].tokens.output.sum, "9");
        assert_eq!(series[0].points[0].tokens.output.known_n, "1");
        assert_eq!(series[0].points[0].tokens.cache_read.known_n, "0");
        assert!(series[0].points[0].latency_p95_ms.is_none());
        assert_eq!(series[0].points[1].t, "1970-01-01T01:00:00Z");
        assert_eq!(series[0].points[1].tool_observations, "1");
        assert_eq!(series[0].points[1].llm_calls, "0");
    }

    #[test]
    fn provider_grouping_splits_series_and_a_fine_step_is_refused() {
        let spans = vec![span("llm", 10, "openai"), span("llm", 20, "anthropic")];
        let mut request = hour();
        request.provider = true;
        let series = overview_series(&spans, request).unwrap();
        assert_eq!(series.len(), 2);
        assert_eq!(series[0].key.provider.as_deref(), Some("anthropic"));
        assert_eq!(series[1].key.provider.as_deref(), Some("openai"));
        let mut fine = hour();
        fine.step_ns = 60_000_000_000;
        fine.from_ns = Some(0);
        fine.to_ns = Some(60_000_000_000 * (MAX_BUCKETS + 1));
        assert_eq!(
            overview_series(&spans, fine).unwrap_err(),
            SeriesError::Budget
        );
    }
}
