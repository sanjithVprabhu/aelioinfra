use std::time::{SystemTime, UNIX_EPOCH};

use infra_contract::{AdmitWindow, AttrVal, RawResource, RawScope, RawSpan, validate_span};
use infra_model::SpanRecord;

pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as u64)
        .unwrap_or(0)
}

pub fn validated_span(trace: [u8; 16], span_id: [u8; 8]) -> SpanRecord {
    let now = now_ns();
    let window = AdmitWindow {
        now_ns: now,
        past: std::time::Duration::from_secs(24 * 3600),
        future: std::time::Duration::from_secs(600),
        permit_user_hash: false,
        supported_versions: vec!["0.2".into()],
        accept_unknown: true,
    };
    let resource = RawResource {
        attributes: vec![
            attr("service.name", s("demo")),
            attr("service.instance.id", s("i1")),
            attr("aelio.schema_version", s("0.2")),
            attr("aelio.sdk.name", s("aelio-python")),
            attr("aelio.sdk.version", s("0.2.0")),
            attr("aelio.sdk.language", s("python")),
            attr("aelio.content.capture", AttrVal::Bool(false)),
            attr("aelio.redaction.policy", s("default-v1")),
        ],
        schema_url: None,
        dropped_attributes_count: 0,
    };
    let scope = RawScope {
        name: "aelio".into(),
        version: Some("0.2.0".into()),
        attributes: vec![],
    };
    let span = RawSpan {
        trace_id: trace,
        span_id,
        parent_span_id: [0; 8],
        name: "chat".into(),
        kind: 1,
        start_ns: now.saturating_sub(1_000_000),
        end_ns: now,
        status_code: 0,
        status_message: None,
        attributes: vec![
            attr("aelio.span.kind", s("llm")),
            attr("aelio.capture.layer", s("wire")),
            attr("aelio.timing.source", s("measured")),
            attr("aelio.case.id", s(&hex::encode(trace))),
            attr("aelio.case.source", s("new")),
            attr("aelio.case.confidence", AttrVal::Double(1.0)),
            attr("aelio.capture.partial", AttrVal::Bool(false)),
            attr("aelio.llm.provider", s("openai")),
            attr("aelio.llm.api", s("openai.chat_completions")),
            attr("aelio.llm.request.model", s("gpt-test")),
            attr("aelio.llm.request.stream", AttrVal::Bool(false)),
            attr("aelio.llm.input.messages", AttrVal::Json("[]".into())),
            attr("aelio.llm.output.messages", AttrVal::Json("[]".into())),
            attr("aelio.usage.status", s("absent")),
        ],
        trace_state: None,
        flags: 0,
        dropped_attributes_count: 0,
    };
    validate_span([0; 16], &resource, &scope, &span, &window)
        .expect("drill span matches schema 0.2")
        .record
}

fn attr(key: &str, value: AttrVal) -> (String, AttrVal) {
    (key.to_string(), value)
}

fn s(value: &str) -> AttrVal {
    AttrVal::String(value.to_string())
}
