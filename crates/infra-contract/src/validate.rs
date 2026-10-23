use sha2::{Digest, Sha256};

use infra_model::{
    content_id, observation_id, span_record_id, ContentRecord, ExtraAttr, LlmFields, ObservationRecord,
    SpanRecord, ToolFields, NORMALIZER_VERSION,
};

use crate::canonical::{canonicalize, CanonicalError};
use crate::content_short_and_full;

const MAX_UNKNOWN: usize = 32;
const MAX_UNKNOWN_VALUE: usize = 4 * 1024;
const MAX_HASHES: usize = 4096;

const FORBIDDEN: &[&str] = &[
    "aelio.cost",
    "aelio.outcome",
    "aelio.variant",
    "aelio.intent",
    "aelio.terminal",
];

const SPAN_KINDS: &[&str] = &["llm", "tool"];
const RESERVED_KINDS: &[&str] = &[
    "agent",
    "handoff",
    "retrieval",
    "embedding",
    "guardrail",
    "chain",
];
const CAPTURE_LAYER: &[&str] = &["wire"];
const TIMING: &[&str] = &["measured", "reconstructed"];
const CASE_SOURCE: &[&str] = &[
    "explicit",
    "prefix_chain",
    "response_chain",
    "retry",
    "new",
    "unmatched_continuation",
    "ambiguous",
];
const CAPTURE_REASON: &[&str] = &[
    "cancelled",
    "transport",
    "missing_terminal",
    "limit",
    "parse_error",
    "unsupported_body",
];
const PROVIDERS: &[&str] = &[
    "openai",
    "anthropic",
    "openai_compatible",
    "anthropic_compatible",
];
const APIS: &[&str] = &[
    "openai.chat_completions",
    "openai.responses",
    "anthropic.messages",
];
const FINISH: &[&str] = &["stop", "tool_calls", "length", "content_filter", "refusal", "other"];
const USAGE: &[&str] = &["reported", "absent"];
const RETRY_SRC: &[&str] = &["sdk_header", "explicit_transport"];
const TOOL_STATUS: &[&str] = &["observed", "not_observed"];
const TOOL_REASON: &[&str] = &["ttl_expired", "shutdown", "capacity"];
const SDK_NAME: &[&str] = &["aelio-python", "aelio-node"];
const SDK_LANG: &[&str] = &["python", "javascript"];
const ROLES: &[&str] = &["system", "user", "assistant", "tool"];
const PARTS: &[&str] = &["text", "tool_call", "tool_result", "image", "reasoning", "other"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectCode {
    SchemaVersionUnsupported,
    RequiredFieldMissing,
    TypeMismatch,
    EnumInvalid,
    CrossFieldInvalid,
    ForbiddenAttribute,
    HashMismatch,
    CanonicalMismatch,
    LimitExceeded,
    EventTimeOutOfWindow,
    SpanConflict,
    ContentConflict,
}

impl RejectCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SchemaVersionUnsupported => "schema_version_unsupported",
            Self::RequiredFieldMissing => "required_field_missing",
            Self::TypeMismatch => "type_mismatch",
            Self::EnumInvalid => "enum_invalid",
            Self::CrossFieldInvalid => "cross_field_invalid",
            Self::ForbiddenAttribute => "forbidden_attribute",
            Self::HashMismatch => "hash_mismatch",
            Self::CanonicalMismatch => "canonical_mismatch",
            Self::LimitExceeded => "limit_exceeded",
            Self::EventTimeOutOfWindow => "event_time_out_of_window",
            Self::SpanConflict => "span_conflict",
            Self::ContentConflict => "content_conflict",
        }
    }
}

#[derive(Debug)]
pub struct ValidationError {
    pub code: RejectCode,
}

#[derive(Clone, Debug)]
pub enum AttrVal {
    String(String),
    Bool(bool),
    Int(i64),
    Double(f64),
    Bytes(Vec<u8>),
    Json(String),
}

#[derive(Clone, Debug)]
pub struct RawScope {
    pub name: String,
    pub version: Option<String>,
    pub attributes: Vec<(String, AttrVal)>,
}

#[derive(Clone, Debug)]
pub struct RawResource {
    pub attributes: Vec<(String, AttrVal)>,
    pub schema_url: Option<String>,
    pub dropped_attributes_count: u32,
}

#[derive(Clone, Debug)]
pub struct RawSpan {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub parent_span_id: [u8; 8],
    pub name: String,
    pub kind: i32,
    pub start_ns: u64,
    pub end_ns: u64,
    pub status_code: i32,
    pub status_message: Option<String>,
    pub attributes: Vec<(String, AttrVal)>,
    pub trace_state: Option<String>,
    pub flags: u32,
    pub dropped_attributes_count: u32,
}

#[derive(Clone, Debug)]
pub struct ValidatedSpan {
    pub record: SpanRecord,
    pub dropped_reserved: u32,
}

#[derive(Clone, Debug)]
pub struct ValidatedContent {
    pub content: ContentRecord,
    pub observation: ObservationRecord,
}

pub struct AdmitWindow {
    pub now_ns: u64,
    pub past: std::time::Duration,
    pub future: std::time::Duration,
    pub permit_user_hash: bool,
    pub supported_versions: Vec<String>,
    pub accept_unknown: bool,
}

struct Bag<'a> {
    pairs: &'a [(String, AttrVal)],
}

impl<'a> Bag<'a> {
    fn get(&self, key: &str) -> Option<&'a AttrVal> {
        self.pairs.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }
}

fn forbidden(key: &str) -> bool {
    FORBIDDEN.iter().any(|p| key == *p || key.starts_with(&format!("{p}.")))
}

fn as_str<'a>(v: &'a AttrVal) -> Result<&'a str, ValidationError> {
    match v {
        AttrVal::String(s) => Ok(s),
        _ => Err(err(RejectCode::TypeMismatch)),
    }
}

fn as_bool(v: &AttrVal) -> Result<bool, ValidationError> {
    match v {
        AttrVal::Bool(b) => Ok(*b),
        _ => Err(err(RejectCode::TypeMismatch)),
    }
}

fn as_int(v: &AttrVal) -> Result<i64, ValidationError> {
    match v {
        AttrVal::Int(i) => Ok(*i),
        AttrVal::Bool(_) => Err(err(RejectCode::TypeMismatch)),
        _ => Err(err(RejectCode::TypeMismatch)),
    }
}

fn as_f64(v: &AttrVal) -> Result<f64, ValidationError> {
    match v {
        AttrVal::Double(d) if d.is_finite() => Ok(*d),
        AttrVal::Int(i) => Ok(*i as f64),
        _ => Err(err(RejectCode::TypeMismatch)),
    }
}

fn err(code: RejectCode) -> ValidationError {
    ValidationError { code }
}

fn need_str<'a>(bag: &Bag<'a>, key: &str) -> Result<&'a str, ValidationError> {
    match bag.get(key) {
        Some(v) => as_str(v),
        None => Err(err(RejectCode::RequiredFieldMissing)),
    }
}

fn enum_in(value: &str, allowed: &[&str]) -> Result<(), ValidationError> {
    if allowed.contains(&value) {
        Ok(())
    } else {
        Err(err(RejectCode::EnumInvalid))
    }
}

fn hash_bytes(text: &str) -> Result<[u8; 16], ValidationError> {
    let rest = text
        .strip_prefix("c_")
        .ok_or_else(|| err(RejectCode::TypeMismatch))?;
    if rest.len() != 32 || !rest.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    {
        return Err(err(RejectCode::TypeMismatch));
    }
    let mut out = [0u8; 16];
    for i in 0..16 {
        out[i] = u8::from_str_radix(&rest[i * 2..i * 2 + 2], 16)
            .map_err(|_| err(RejectCode::TypeMismatch))?;
    }
    Ok(out)
}

fn chain_bytes(text: &str) -> Result<[u8; 16], ValidationError> {
    let rest = text
        .strip_prefix("h_")
        .ok_or_else(|| err(RejectCode::TypeMismatch))?;
    if rest.len() != 32 || !rest.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    {
        return Err(err(RejectCode::TypeMismatch));
    }
    let mut out = [0u8; 16];
    for i in 0..16 {
        out[i] = u8::from_str_radix(&rest[i * 2..i * 2 + 2], 16)
            .map_err(|_| err(RejectCode::TypeMismatch))?;
    }
    Ok(out)
}

fn hash_list(v: &AttrVal) -> Result<Vec<[u8; 16]>, ValidationError> {
    let AttrVal::Json(raw) = v else {
        if let AttrVal::String(s) = v {
            return Ok(vec![hash_bytes(s)?]);
        }
        return Err(err(RejectCode::TypeMismatch));
    };
    let Ok(parsed) = serde_json::from_str::<Vec<String>>(raw) else {
        return Err(err(RejectCode::TypeMismatch));
    };
    if parsed.len() > MAX_HASHES {
        return Err(err(RejectCode::LimitExceeded));
    }
    parsed.iter().map(|s| hash_bytes(s)).collect()
}

fn check_forbidden(pairs: &[(String, AttrVal)]) -> Result<(), ValidationError> {
    for (k, _) in pairs {
        if forbidden(k) {
            return Err(err(RejectCode::ForbiddenAttribute));
        }
    }
    Ok(())
}

fn extra_from(
    pairs: &[(String, AttrVal)],
    loc: i8,
    promoted: &[&str],
    permit_user_hash: bool,
    accept_unknown: bool,
    dropped: &mut u32,
) -> Result<Vec<ExtraAttr>, ValidationError> {
    let mut out = Vec::new();
    let mut unknown = 0usize;
    for (k, v) in pairs {
        if k == "aelio.user.hash" && !permit_user_hash {
            *dropped += 1;
            continue;
        }
        if promoted.contains(&k.as_str()) {
            continue;
        }
        if k.starts_with("aelio.") && !accept_unknown && k != "aelio.user.hash" {
            return Err(err(RejectCode::EnumInvalid));
        }
        if k.starts_with("aelio.") {
            unknown += 1;
            if unknown > MAX_UNKNOWN {
                return Err(err(RejectCode::LimitExceeded));
            }
        }
        let encoded = encode_attr(loc, k, v)?;
        if encoded.s.as_ref().map(|s| s.len()).unwrap_or(0) > MAX_UNKNOWN_VALUE
            || encoded.json.as_ref().map(|s| s.len()).unwrap_or(0) > MAX_UNKNOWN_VALUE
        {
            return Err(err(RejectCode::LimitExceeded));
        }
        out.push(encoded);
    }
    Ok(out)
}

fn encode_attr(loc: i8, key: &str, v: &AttrVal) -> Result<ExtraAttr, ValidationError> {
    let mut attr = ExtraAttr {
        loc,
        key: key.to_string(),
        kind: 0,
        s: None,
        i: None,
        d: None,
        b: None,
        bytes: None,
        json: None,
    };
    match v {
        AttrVal::String(s) => {
            attr.kind = 1;
            attr.s = Some(s.clone());
        }
        AttrVal::Bool(b) => {
            attr.kind = 2;
            attr.b = Some(*b);
        }
        AttrVal::Int(i) => {
            attr.kind = 3;
            attr.i = Some(*i);
        }
        AttrVal::Double(d) => {
            if !d.is_finite() {
                return Err(err(RejectCode::TypeMismatch));
            }
            attr.kind = 4;
            attr.d = Some(*d);
        }
        AttrVal::Bytes(b) => {
            attr.kind = 5;
            attr.bytes = Some(b.clone());
        }
        AttrVal::Json(j) => {
            attr.kind = 6;
            attr.json = Some(j.clone());
        }
    }
    Ok(attr)
}

pub fn validate_span(
    namespace: [u8; 16],
    resource: &RawResource,
    scope: &RawScope,
    span: &RawSpan,
    window: &AdmitWindow,
) -> Result<ValidatedSpan, ValidationError> {
    check_forbidden(&resource.attributes)?;
    check_forbidden(&scope.attributes)?;
    check_forbidden(&span.attributes)?;
    if span.trace_id == [0; 16] || span.span_id == [0; 8] || span.parent_span_id != [0; 8] {
        return Err(err(RejectCode::CrossFieldInvalid));
    }
    if span.end_ns < span.start_ns {
        return Err(err(RejectCode::CrossFieldInvalid));
    }
    let past = window.now_ns.saturating_sub(window.past.as_nanos() as u64);
    let future = window.now_ns.saturating_add(window.future.as_nanos() as u64);
    if span.start_ns < past || span.start_ns > future {
        return Err(err(RejectCode::EventTimeOutOfWindow));
    }
    let res = Bag {
        pairs: &resource.attributes,
    };
    let sp = Bag {
        pairs: &span.attributes,
    };
    let schema = need_str(&res, "aelio.schema_version")?;
    if !window.supported_versions.iter().any(|v| v == schema) {
        return Err(err(RejectCode::SchemaVersionUnsupported));
    }
    let service = need_str(&res, "service.name")?;
    let instance = need_str(&res, "service.instance.id")?;
    let sdk_name = need_str(&res, "aelio.sdk.name")?;
    enum_in(sdk_name, SDK_NAME)?;
    let sdk_version = need_str(&res, "aelio.sdk.version")?;
    let sdk_language = need_str(&res, "aelio.sdk.language")?;
    enum_in(sdk_language, SDK_LANG)?;
    let capture = as_bool(
        res.get("aelio.content.capture")
            .ok_or_else(|| err(RejectCode::RequiredFieldMissing))?,
    )?;
    let policy = need_str(&res, "aelio.redaction.policy")?;
    let environment = match res.get("deployment.environment.name") {
        Some(v) => as_str(v)?.to_string(),
        None => String::new(),
    };
    let service_version = match res.get("service.version") {
        Some(v) => Some(as_str(v)?.to_string()),
        None => None,
    };

    let kind = need_str(&sp, "aelio.span.kind")?;
    if RESERVED_KINDS.contains(&kind) {
        return Err(err(RejectCode::EnumInvalid));
    }
    enum_in(kind, SPAN_KINDS)?;
    let layer = need_str(&sp, "aelio.capture.layer")?;
    enum_in(layer, CAPTURE_LAYER)?;
    let timing = need_str(&sp, "aelio.timing.source")?;
    enum_in(timing, TIMING)?;
    let case_id = need_str(&sp, "aelio.case.id")?;
    if case_id != hex::encode(span.trace_id) {
        return Err(err(RejectCode::CrossFieldInvalid));
    }
    let case_source = need_str(&sp, "aelio.case.source")?;
    enum_in(case_source, CASE_SOURCE)?;
    let confidence = as_f64(
        sp.get("aelio.case.confidence")
            .ok_or_else(|| err(RejectCode::RequiredFieldMissing))?,
    )?;
    if !(0.0..=1.0).contains(&confidence) {
        return Err(err(RejectCode::CrossFieldInvalid));
    }
    let partial = as_bool(
        sp.get("aelio.capture.partial")
            .ok_or_else(|| err(RejectCode::RequiredFieldMissing))?,
    )?;
    let reason = match sp.get("aelio.capture.reason") {
        Some(v) => {
            let r = as_str(v)?;
            enum_in(r, CAPTURE_REASON)?;
            Some(r.to_string())
        }
        None => None,
    };
    if partial != reason.is_some() {
        return Err(err(RejectCode::CrossFieldInvalid));
    }
    if kind == "llm" && timing != "measured" {
        return Err(err(RejectCode::CrossFieldInvalid));
    }
    if kind == "tool" && timing != "reconstructed" {
        return Err(err(RejectCode::CrossFieldInvalid));
    }

    let llm = if kind == "llm" {
        Some(validate_llm(&sp, partial, span.status_code)?)
    } else {
        None
    };
    let tool = if kind == "tool" {
        Some(validate_tool(&sp)?)
    } else {
        None
    };

    let mut dropped = 0u32;
    let resource_promoted = [
        "service.name",
        "service.version",
        "deployment.environment.name",
        "service.instance.id",
        "aelio.schema_version",
        "aelio.sdk.name",
        "aelio.sdk.version",
        "aelio.sdk.language",
        "aelio.content.capture",
        "aelio.redaction.policy",
    ];
    let span_promoted = promoted_span_keys();
    let mut extra = extra_from(
        &resource.attributes,
        0,
        &resource_promoted,
        window.permit_user_hash,
        window.accept_unknown,
        &mut dropped,
    )?;
    extra.extend(extra_from(
        &scope.attributes,
        1,
        &[],
        window.permit_user_hash,
        window.accept_unknown,
        &mut dropped,
    )?);
    extra.extend(extra_from(
        &span.attributes,
        2,
        &span_promoted,
        window.permit_user_hash,
        window.accept_unknown,
        &mut dropped,
    )?);

    let user_hash = if window.permit_user_hash {
        match sp.get("aelio.user.hash") {
            Some(v) => Some(as_str(v)?.to_string()),
            None => None,
        }
    } else {
        None
    };

    let mut record = SpanRecord {
        namespace_id: namespace,
        span_record_id: [0; 16],
        accepted_seq: 0,
        received_ns: 0,
        source_digest: [0; 32],
        wire_schema_version: schema.to_string(),
        normalizer_version: NORMALIZER_VERSION,
        service_name: service.to_string(),
        service_version,
        environment,
        service_instance_id: instance.to_string(),
        sdk_name: sdk_name.to_string(),
        sdk_version: sdk_version.to_string(),
        sdk_language: sdk_language.to_string(),
        content_capture: capture,
        redaction_policy: policy.to_string(),
        scope_name: scope.name.clone(),
        scope_version: scope.version.clone(),
        trace_id: span.trace_id,
        span_id: span.span_id,
        span_name: span.name.clone(),
        otel_kind: i8::try_from(span.kind).unwrap_or(0),
        status_code: i8::try_from(span.status_code).unwrap_or(0),
        status_message: span.status_message.clone(),
        start_ns: span.start_ns,
        end_ns: span.end_ns,
        span_kind: kind.to_string(),
        capture_layer: layer.to_string(),
        timing_source: timing.to_string(),
        capture_partial: partial,
        capture_reason: reason,
        server_address: opt_str(&sp, "server.address")?,
        http_status: match sp.get("http.response.status_code") {
            Some(v) => {
                let n = as_int(v)?;
                if !(100..=599).contains(&n) {
                    return Err(err(RejectCode::CrossFieldInvalid));
                }
                Some(n as u16)
            }
            None => None,
        },
        error_type: opt_str(&sp, "error.type")?,
        case_source: case_source.to_string(),
        case_confidence: confidence,
        case_key: opt_str(&sp, "aelio.case.key")?,
        session_id: opt_str(&sp, "aelio.session.id")?,
        user_hash,
        llm,
        tool,
        extra_attributes: extra,
        source_metadata: metadata_bytes(resource, scope, span),
    };
    record.span_record_id = span_record_id(&namespace, &span.trace_id, &span.span_id);
    record.source_digest = source_digest(&record);
    Ok(ValidatedSpan {
        record,
        dropped_reserved: dropped,
    })
}

fn opt_str(bag: &Bag<'_>, key: &str) -> Result<Option<String>, ValidationError> {
    match bag.get(key) {
        Some(v) => Ok(Some(as_str(v)?.to_string())),
        None => Ok(None),
    }
}

fn validate_llm(sp: &Bag<'_>, partial: bool, status: i32) -> Result<LlmFields, ValidationError> {
    let provider = need_str(sp, "aelio.llm.provider")?;
    enum_in(provider, PROVIDERS)?;
    let api = need_str(sp, "aelio.llm.api")?;
    enum_in(api, APIS)?;
    let model = need_str(sp, "aelio.llm.request.model")?;
    let stream = as_bool(
        sp.get("aelio.llm.request.stream")
            .ok_or_else(|| err(RejectCode::RequiredFieldMissing))?,
    )?;
    let usage = need_str(sp, "aelio.usage.status")?;
    enum_in(usage, USAGE)?;
    let inputs = hash_list(
        sp.get("aelio.llm.input.messages")
            .ok_or_else(|| err(RejectCode::RequiredFieldMissing))?,
    )?;
    let outputs = match sp.get("aelio.llm.output.messages") {
        Some(v) => Some(hash_list(v)?),
        None => None,
    };
    if !partial && status == 0 && outputs.is_none() {
        return Err(err(RejectCode::CrossFieldInvalid));
    }
    let finish = match sp.get("aelio.llm.finish_reason") {
        Some(v) => {
            let f = as_str(v)?;
            enum_in(f, FINISH)?;
            Some(f.to_string())
        }
        None => None,
    };
    let retry_attempt = match sp.get("aelio.llm.retry.attempt") {
        Some(v) => Some(u64::try_from(as_int(v)?).map_err(|_| err(RejectCode::TypeMismatch))?),
        None => None,
    };
    let retry_source = match sp.get("aelio.llm.retry.source") {
        Some(v) => {
            let s = as_str(v)?;
            enum_in(s, RETRY_SRC)?;
            Some(s.to_string())
        }
        None => None,
    };
    if retry_attempt.is_some() != retry_source.is_some() {
        return Err(err(RejectCode::CrossFieldInvalid));
    }
    let ttft = match sp.get("aelio.llm.ttft_ms") {
        Some(v) => {
            if !stream {
                return Err(err(RejectCode::CrossFieldInvalid));
            }
            let n = as_f64(v)?;
            if n < 0.0 {
                return Err(err(RejectCode::CrossFieldInvalid));
            }
            Some(n)
        }
        None => None,
    };
    let token = |key: &str| -> Result<Option<u64>, ValidationError> {
        match sp.get(key) {
            Some(v) => {
                if usage == "absent" {
                    return Err(err(RejectCode::CrossFieldInvalid));
                }
                let n = as_int(v)?;
                if n < 0 {
                    return Err(err(RejectCode::CrossFieldInvalid));
                }
                Ok(Some(n as u64))
            }
            None => Ok(None),
        }
    };
    if usage == "absent" && sp.get("aelio.usage.raw").is_some() {
        return Err(err(RejectCode::CrossFieldInvalid));
    }
    Ok(LlmFields {
        provider: provider.to_string(),
        api: api.to_string(),
        request_model: model.to_string(),
        response_model: opt_str(sp, "aelio.llm.response.model")?,
        response_id: opt_str(sp, "aelio.llm.response.id")?,
        previous_response_id: opt_str(sp, "aelio.llm.request.previous_response_id")?,
        request_stream: stream,
        temperature: opt_f64(sp, "aelio.llm.request.temperature")?,
        top_p: opt_f64(sp, "aelio.llm.request.top_p")?,
        max_tokens: match sp.get("aelio.llm.request.max_tokens") {
            Some(v) => {
                let n = as_int(v)?;
                if n < 0 {
                    return Err(err(RejectCode::CrossFieldInvalid));
                }
                Some(n as u64)
            }
            None => None,
        },
        tool_choice: opt_str(sp, "aelio.llm.request.tool_choice")?,
        prompt_id: opt_str(sp, "aelio.prompt.id")?,
        prompt_version: opt_str(sp, "aelio.prompt.version")?,
        finish_reason: finish,
        finish_reason_raw: opt_str(sp, "aelio.llm.finish_reason.raw")?,
        response_status: opt_str(sp, "aelio.llm.response.status")?,
        ttft_ms: ttft,
        tool_calls_count: match sp.get("aelio.llm.tool_calls.count") {
            Some(v) => {
                let n = as_int(v)?;
                if n < 0 {
                    return Err(err(RejectCode::CrossFieldInvalid));
                }
                Some(n as u64)
            }
            None => None,
        },
        input_hashes: inputs,
        output_hashes: outputs,
        tool_defs_hash: match sp.get("aelio.llm.tool_defs") {
            Some(v) => Some(hash_bytes(as_str(v)?)?),
            None => None,
        },
        chain_parent: opt_chain(sp, "aelio.case.chain.parent")?,
        chain_self: opt_chain(sp, "aelio.case.chain.self")?,
        chain_alternatives: match sp.get("aelio.case.chain.self_alternatives") {
            Some(AttrVal::Json(raw)) => {
                let list: Vec<String> =
                    serde_json::from_str(raw).map_err(|_| err(RejectCode::TypeMismatch))?;
                Some(
                    list.iter()
                        .map(|s| chain_bytes(s))
                        .collect::<Result<Vec<_>, _>>()?,
                )
            }
            Some(_) => return Err(err(RejectCode::TypeMismatch)),
            None => None,
        },
        retry_attempt,
        retry_source,
        usage_status: usage.to_string(),
        input_tokens: token("aelio.usage.input_tokens")?,
        output_tokens: token("aelio.usage.output_tokens")?,
        cache_read_tokens: token("aelio.usage.cache_read_tokens")?,
        cache_write_tokens: token("aelio.usage.cache_write_tokens")?,
        reasoning_tokens: token("aelio.usage.reasoning_tokens")?,
        usage_raw: opt_str(sp, "aelio.usage.raw")?,
    })
}

fn opt_f64(sp: &Bag<'_>, key: &str) -> Result<Option<f64>, ValidationError> {
    match sp.get(key) {
        Some(v) => Ok(Some(as_f64(v)?)),
        None => Ok(None),
    }
}

fn opt_chain(sp: &Bag<'_>, key: &str) -> Result<Option<[u8; 16]>, ValidationError> {
    match sp.get(key) {
        Some(v) => Ok(Some(chain_bytes(as_str(v)?)?)),
        None => Ok(None),
    }
}

fn validate_tool(sp: &Bag<'_>) -> Result<ToolFields, ValidationError> {
    let name = need_str(sp, "aelio.tool.name")?;
    let call_id = need_str(sp, "aelio.tool.call_id")?;
    let call_msg = hash_bytes(need_str(sp, "aelio.tool.call.message")?)?;
    let requested = need_str(sp, "aelio.tool.requested_by")?;
    if requested.len() != 16 || !requested.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(err(RejectCode::TypeMismatch));
    }
    let mut requested_by = [0u8; 8];
    for i in 0..8 {
        requested_by[i] = u8::from_str_radix(&requested[i * 2..i * 2 + 2], 16)
            .map_err(|_| err(RejectCode::TypeMismatch))?;
    }
    let status = need_str(sp, "aelio.tool.result.status")?;
    enum_in(status, TOOL_STATUS)?;
    let result_hash = match sp.get("aelio.tool.result.message") {
        Some(v) => Some(hash_bytes(as_str(v)?)?),
        None => None,
    };
    let is_error = match sp.get("aelio.tool.result.is_error") {
        Some(v) => Some(as_bool(v)?),
        None => None,
    };
    let reason = match sp.get("aelio.tool.result.reason") {
        Some(v) => {
            let r = as_str(v)?;
            enum_in(r, TOOL_REASON)?;
            Some(r.to_string())
        }
        None => None,
    };
    if status == "observed" {
        if result_hash.is_none() || reason.is_some() {
            return Err(err(RejectCode::CrossFieldInvalid));
        }
    } else if result_hash.is_some() || is_error.is_some() || reason.is_none() {
        return Err(err(RejectCode::CrossFieldInvalid));
    }
    Ok(ToolFields {
        name: name.to_string(),
        call_id: call_id.to_string(),
        requested_by_span_id: requested_by,
        call_message_hash: call_msg,
        result_status: status.to_string(),
        result_message_hash: result_hash,
        result_is_error: is_error,
        result_reason: reason,
    })
}

fn promoted_span_keys() -> Vec<&'static str> {
    vec![
        "aelio.span.kind",
        "aelio.capture.layer",
        "aelio.timing.source",
        "aelio.case.id",
        "aelio.case.source",
        "aelio.case.confidence",
        "aelio.case.key",
        "aelio.session.id",
        "aelio.user.hash",
        "aelio.capture.partial",
        "aelio.capture.reason",
        "server.address",
        "http.response.status_code",
        "error.type",
        "aelio.llm.provider",
        "aelio.llm.api",
        "aelio.llm.request.model",
        "aelio.llm.response.model",
        "aelio.llm.response.id",
        "aelio.llm.request.previous_response_id",
        "aelio.llm.request.stream",
        "aelio.llm.request.temperature",
        "aelio.llm.request.top_p",
        "aelio.llm.request.max_tokens",
        "aelio.llm.request.tool_choice",
        "aelio.llm.input.messages",
        "aelio.llm.output.messages",
        "aelio.llm.tool_defs",
        "aelio.llm.tool_calls.count",
        "aelio.llm.finish_reason",
        "aelio.llm.finish_reason.raw",
        "aelio.llm.response.status",
        "aelio.llm.ttft_ms",
        "aelio.llm.retry.attempt",
        "aelio.llm.retry.source",
        "aelio.case.chain.parent",
        "aelio.case.chain.self",
        "aelio.case.chain.self_alternatives",
        "aelio.prompt.id",
        "aelio.prompt.version",
        "aelio.usage.status",
        "aelio.usage.input_tokens",
        "aelio.usage.output_tokens",
        "aelio.usage.cache_read_tokens",
        "aelio.usage.cache_write_tokens",
        "aelio.usage.reasoning_tokens",
        "aelio.usage.raw",
        "aelio.tool.name",
        "aelio.tool.call_id",
        "aelio.tool.call.message",
        "aelio.tool.requested_by",
        "aelio.tool.result.status",
        "aelio.tool.result.message",
        "aelio.tool.result.is_error",
        "aelio.tool.result.reason",
    ]
}

fn metadata_bytes(resource: &RawResource, scope: &RawScope, span: &RawSpan) -> Vec<u8> {
    let payload = serde_json::json!({
        "v": 1,
        "resource_schema_url": resource.schema_url,
        "resource_dropped": resource.dropped_attributes_count,
        "scope_dropped": 0,
        "span_dropped": span.dropped_attributes_count,
        "trace_state": span.trace_state,
        "flags": span.flags,
        "scope_name": scope.name,
        "scope_version": scope.version,
    });
    serde_json::to_vec(&payload).unwrap_or_default()
}

fn source_digest(record: &SpanRecord) -> [u8; 32] {
    let mut clone = record.clone();
    clone.accepted_seq = 0;
    clone.received_ns = 0;
    clone.source_digest = [0; 32];
    let bytes = postcard::to_allocvec(&clone).unwrap_or_default();
    Sha256::digest(&bytes).into()
}

#[derive(Clone, Debug)]
pub struct RawContent {
    pub body: String,
    pub attributes: Vec<(String, AttrVal)>,
    pub resource: RawResource,
    pub scope: RawScope,
}

pub fn validate_content(
    namespace: [u8; 16],
    raw: &RawContent,
    content_ttl: std::time::Duration,
    supported: &[String],
) -> Result<ValidatedContent, ValidationError> {
    check_forbidden(&raw.attributes)?;
    check_forbidden(&raw.resource.attributes)?;
    let bag = Bag {
        pairs: &raw.attributes,
    };
    let schema = need_str(&bag, "aelio.schema_version")?;
    if !supported.iter().any(|v| v == schema) {
        return Err(err(RejectCode::SchemaVersionUnsupported));
    }
    let kind = need_str(&bag, "aelio.content.kind")?;
    if kind != "message" && kind != "tool_defs" {
        return Err(err(RejectCode::EnumInvalid));
    }
    let redacted = as_bool(
        bag.get("aelio.content.redacted")
            .ok_or_else(|| err(RejectCode::RequiredFieldMissing))?,
    )?;
    let declared_len = as_int(
        bag.get("aelio.content.bytes")
            .ok_or_else(|| err(RejectCode::RequiredFieldMissing))?,
    )?;
    if declared_len < 0 {
        return Err(err(RejectCode::CrossFieldInvalid));
    }
    let declared_hash = need_str(&bag, "aelio.content.hash")?;
    let canonical = match canonicalize(&raw.body) {
        Ok(c) => c,
        Err(CanonicalError::DuplicateKey) => return Err(err(RejectCode::CanonicalMismatch)),
        Err(CanonicalError::UnsafeNumber | CanonicalError::NonFinite) => {
            return Err(err(RejectCode::CanonicalMismatch));
        }
        Err(_) => return Err(err(RejectCode::CanonicalMismatch)),
    };
    if canonical.as_bytes() != raw.body.as_bytes() {
        return Err(err(RejectCode::CanonicalMismatch));
    }
    if canonical.len() as i64 != declared_len {
        return Err(err(RejectCode::CrossFieldInvalid));
    }
    validate_shape(kind, &canonical)?;
    let (short, full, presented) = content_short_and_full(canonical.as_bytes());
    if presented != declared_hash {
        return Err(err(RejectCode::HashMismatch));
    }
    let res = Bag {
        pairs: &raw.resource.attributes,
    };
    let policy = need_str(&res, "aelio.redaction.policy")?;
    let cid = content_id(&namespace, schema, policy, &short);
    let prov = provenance_digest(redacted, &raw.resource, &raw.scope);
    let oid = observation_id(&cid, &prov);
    let service = need_str(&res, "service.name")?;
    let instance = need_str(&res, "service.instance.id")?;
    let sdk_name = need_str(&res, "aelio.sdk.name")?;
    let sdk_version = need_str(&res, "aelio.sdk.version")?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let content = ContentRecord {
        namespace_id: namespace,
        content_id: cid,
        hash: short,
        sha256: full,
        wire_schema_version: schema.to_string(),
        redaction_policy: policy.to_string(),
        kind: kind.to_string(),
        byte_len: declared_len as u32,
        body: Some(canonical),
        body_state: infra_model::BodyState::Retained,
        first_accepted_seq: 0,
        first_accepted_ns: now,
        expires_ns: now.saturating_add(content_ttl.as_nanos() as u64),
    };
    let observation = ObservationRecord {
        namespace_id: namespace,
        content_id: cid,
        hash: short,
        wire_schema_version: schema.to_string(),
        redaction_policy: policy.to_string(),
        observation_id: oid,
        accepted_seq: 0,
        received_ns: 0,
        service_name: service.to_string(),
        service_instance_id: instance.to_string(),
        sdk_name: sdk_name.to_string(),
        sdk_version: sdk_version.to_string(),
        redacted,
        source_metadata: prov.to_vec(),
    };
    Ok(ValidatedContent {
        content,
        observation,
    })
}

fn provenance_digest(redacted: bool, resource: &RawResource, scope: &RawScope) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update([u8::from(redacted)]);
    hasher.update(scope.name.as_bytes());
    hasher.update(scope.version.as_deref().unwrap_or("").as_bytes());
    for (k, v) in &resource.attributes {
        hasher.update(k.as_bytes());
        hasher.update([0]);
        match v {
            AttrVal::String(s) => hasher.update(s.as_bytes()),
            AttrVal::Bool(b) => hasher.update([u8::from(*b)]),
            AttrVal::Int(i) => hasher.update(i.to_be_bytes()),
            AttrVal::Double(d) => hasher.update(d.to_bits().to_be_bytes()),
            AttrVal::Bytes(b) => hasher.update(b),
            AttrVal::Json(j) => hasher.update(j.as_bytes()),
        }
    }
    hasher.finalize().into()
}

fn validate_shape(kind: &str, canonical: &str) -> Result<(), ValidationError> {
    let json = crate::parse_json(canonical).map_err(|_| err(RejectCode::CanonicalMismatch))?;
    match kind {
        "message" => check_message(&json),
        "tool_defs" => check_tools(&json),
        _ => Err(err(RejectCode::EnumInvalid)),
    }
}

fn check_message(json: &crate::canonical::Json) -> Result<(), ValidationError> {
    let crate::canonical::Json::Object(entries) = json else {
        return Err(err(RejectCode::CanonicalMismatch));
    };
    let role = obj_str(entries, "role")?;
    if !ROLES.contains(&role) {
        return Err(err(RejectCode::EnumInvalid));
    }
    let parts = obj_get(entries, "parts").ok_or_else(|| err(RejectCode::CanonicalMismatch))?;
    let crate::canonical::Json::Array(parts) = parts else {
        return Err(err(RejectCode::CanonicalMismatch));
    };
    if parts.is_empty() {
        return Err(err(RejectCode::CanonicalMismatch));
    }
    for part in parts {
        let crate::canonical::Json::Object(p) = part else {
            return Err(err(RejectCode::CanonicalMismatch));
        };
        let ty = obj_str(p, "type")?;
        if !PARTS.contains(&ty) {
            return Err(err(RejectCode::EnumInvalid));
        }
    }
    Ok(())
}

fn check_tools(json: &crate::canonical::Json) -> Result<(), ValidationError> {
    let crate::canonical::Json::Object(entries) = json else {
        return Err(err(RejectCode::CanonicalMismatch));
    };
    if entries.len() != 1 || entries[0].0 != "tools" {
        return Err(err(RejectCode::CanonicalMismatch));
    }
    let crate::canonical::Json::Array(tools) = &entries[0].1 else {
        return Err(err(RejectCode::CanonicalMismatch));
    };
    for tool in tools {
        let crate::canonical::Json::Object(t) = tool else {
            return Err(err(RejectCode::CanonicalMismatch));
        };
        let mut name = false;
        let mut params = false;
        for (k, v) in t {
            match k.as_str() {
                "name" => {
                    if !matches!(v, crate::canonical::Json::String(_)) {
                        return Err(err(RejectCode::CanonicalMismatch));
                    }
                    name = true;
                }
                "description" => {
                    if !matches!(v, crate::canonical::Json::String(_)) {
                        return Err(err(RejectCode::CanonicalMismatch));
                    }
                }
                "parameters" => {
                    if !matches!(v, crate::canonical::Json::Object(_)) {
                        return Err(err(RejectCode::CanonicalMismatch));
                    }
                    params = true;
                }
                _ => return Err(err(RejectCode::CanonicalMismatch)),
            }
        }
        if !name || !params {
            return Err(err(RejectCode::CanonicalMismatch));
        }
    }
    Ok(())
}

fn obj_get<'a>(
    entries: &'a [(String, crate::canonical::Json)],
    key: &str,
) -> Option<&'a crate::canonical::Json> {
    entries.iter().find(|(k, _)| k == key).map(|(_, v)| v)
}

fn obj_str<'a>(
    entries: &'a [(String, crate::canonical::Json)],
    key: &str,
) -> Result<&'a str, ValidationError> {
    match obj_get(entries, key) {
        Some(crate::canonical::Json::String(s)) => Ok(s),
        _ => Err(err(RejectCode::CanonicalMismatch)),
    }
}
