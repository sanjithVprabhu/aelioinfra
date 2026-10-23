use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExtraAttr {
    pub loc: i8,
    pub key: String,
    pub kind: i8,
    pub s: Option<String>,
    pub i: Option<i64>,
    pub d: Option<f64>,
    pub b: Option<bool>,
    pub bytes: Option<Vec<u8>>,
    pub json: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LlmFields {
    pub provider: String,
    pub api: String,
    pub request_model: String,
    pub response_model: Option<String>,
    pub response_id: Option<String>,
    pub previous_response_id: Option<String>,
    pub request_stream: bool,
    pub temperature: Option<f64>,
    pub top_p: Option<f64>,
    pub max_tokens: Option<u64>,
    pub tool_choice: Option<String>,
    pub prompt_id: Option<String>,
    pub prompt_version: Option<String>,
    pub finish_reason: Option<String>,
    pub finish_reason_raw: Option<String>,
    pub response_status: Option<String>,
    pub ttft_ms: Option<f64>,
    pub tool_calls_count: Option<u64>,
    pub input_hashes: Vec<[u8; 16]>,
    pub output_hashes: Option<Vec<[u8; 16]>>,
    pub tool_defs_hash: Option<[u8; 16]>,
    pub chain_parent: Option<[u8; 16]>,
    pub chain_self: Option<[u8; 16]>,
    pub chain_alternatives: Option<Vec<[u8; 16]>>,
    pub retry_attempt: Option<u64>,
    pub retry_source: Option<String>,
    pub usage_status: String,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cache_read_tokens: Option<u64>,
    pub cache_write_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub usage_raw: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolFields {
    pub name: String,
    pub call_id: String,
    pub requested_by_span_id: [u8; 8],
    pub call_message_hash: [u8; 16],
    pub result_status: String,
    pub result_message_hash: Option<[u8; 16]>,
    pub result_is_error: Option<bool>,
    pub result_reason: Option<String>,
}

/// Accepted span. Server receipt fields are excluded from the source digest.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SpanRecord {
    pub namespace_id: [u8; 16],
    pub span_record_id: [u8; 16],
    pub accepted_seq: u64,
    pub received_ns: u64,
    pub source_digest: [u8; 32],
    pub wire_schema_version: String,
    pub normalizer_version: u16,
    pub service_name: String,
    pub service_version: Option<String>,
    pub environment: String,
    pub service_instance_id: String,
    pub sdk_name: String,
    pub sdk_version: String,
    pub sdk_language: String,
    pub content_capture: bool,
    pub redaction_policy: String,
    pub scope_name: String,
    pub scope_version: Option<String>,
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub span_name: String,
    pub otel_kind: i8,
    pub status_code: i8,
    pub status_message: Option<String>,
    pub start_ns: u64,
    pub end_ns: u64,
    pub span_kind: String,
    pub capture_layer: String,
    pub timing_source: String,
    pub capture_partial: bool,
    pub capture_reason: Option<String>,
    pub server_address: Option<String>,
    pub http_status: Option<u16>,
    pub error_type: Option<String>,
    pub case_source: String,
    pub case_confidence: f64,
    pub case_key: Option<String>,
    pub session_id: Option<String>,
    pub user_hash: Option<String>,
    pub llm: Option<LlmFields>,
    pub tool: Option<ToolFields>,
    pub extra_attributes: Vec<ExtraAttr>,
    pub source_metadata: Vec<u8>,
}

impl SpanRecord {
    pub fn duration_ns(&self) -> u64 {
        self.end_ns.saturating_sub(self.start_ns)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BodyState {
    Retained,
    Expired,
    Suppressed,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ContentRecord {
    pub namespace_id: [u8; 16],
    pub content_id: [u8; 16],
    pub hash: [u8; 16],
    pub sha256: [u8; 32],
    pub wire_schema_version: String,
    pub redaction_policy: String,
    pub kind: String,
    pub byte_len: u32,
    pub body: Option<String>,
    pub body_state: BodyState,
    pub first_accepted_seq: u64,
    pub first_accepted_ns: u64,
    pub expires_ns: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ObservationRecord {
    pub namespace_id: [u8; 16],
    pub content_id: [u8; 16],
    pub hash: [u8; 16],
    pub wire_schema_version: String,
    pub redaction_policy: String,
    pub observation_id: [u8; 32],
    pub accepted_seq: u64,
    pub received_ns: u64,
    pub service_name: String,
    pub service_instance_id: String,
    pub sdk_name: String,
    pub sdk_version: String,
    pub redacted: bool,
    pub source_metadata: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Availability {
    Available,
    Pending,
    Missing,
    Suppressed,
    Expired,
    Deleted,
    Conflict,
    Forbidden,
}

impl Availability {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Available => "available",
            Self::Pending => "pending",
            Self::Missing => "missing",
            Self::Suppressed => "suppressed",
            Self::Expired => "expired",
            Self::Deleted => "deleted",
            Self::Conflict => "conflict",
            Self::Forbidden => "forbidden",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CaseSummaryV1 {
    pub namespace_id: [u8; 16],
    pub case_id: [u8; 16],
    pub revision: u64,
    pub source_seq: u64,
    pub first_ns: u64,
    pub last_ns: u64,
    pub llm_calls: u64,
    pub tool_observations: u64,
    pub errors: u64,
    pub partial_captures: u64,
    pub session_id: Option<String>,
    pub case_source: String,
    pub case_confidence_min: f64,
    pub input_tokens: u64,
    pub input_known_n: u64,
    pub output_tokens: u64,
    pub output_known_n: u64,
    pub activity: String,
    pub priced_subtotal: Option<String>,
    pub price_status: String,
    pub currency: Option<String>,
    pub coverage_known: u64,
    pub coverage_eligible: u64,
}
