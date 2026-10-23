use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, TimeUnit};

pub const NORMALIZER_VERSION: u16 = 1;

fn fsb(name: &str, n: i32, nullable: bool) -> Field {
    Field::new(name, DataType::FixedSizeBinary(n), nullable)
}

fn dict8(name: &str, nullable: bool) -> Field {
    Field::new(
        name,
        DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
        nullable,
    )
}

fn dict32(name: &str, nullable: bool) -> Field {
    Field::new(
        name,
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        nullable,
    )
}

fn u64f(name: &str, nullable: bool) -> Field {
    Field::new(name, DataType::UInt64, nullable)
}

fn ts(name: &str, nullable: bool) -> Field {
    Field::new(
        name,
        DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        nullable,
    )
}

fn list_fsb(name: &str, n: i32, nullable: bool) -> Field {
    Field::new(
        name,
        DataType::List(Arc::new(Field::new(
            "item",
            DataType::FixedSizeBinary(n),
            true,
        ))),
        nullable,
    )
}

pub fn spans_schema() -> Schema {
    let extra = DataType::List(Arc::new(Field::new(
        "item",
        DataType::Struct(
            vec![
                Field::new("loc", DataType::Int8, false),
                Field::new("key", DataType::Utf8, false),
                Field::new("kind", DataType::Int8, false),
                Field::new("s", DataType::Utf8, true),
                Field::new("i", DataType::Int64, true),
                Field::new("d", DataType::Float64, true),
                Field::new("b", DataType::Boolean, true),
                Field::new("bytes", DataType::Binary, true),
                Field::new("json", DataType::Utf8, true),
            ]
            .into(),
        ),
        true,
    )));
    Schema::new(vec![
        fsb("namespace_id", 16, false),
        fsb("span_record_id", 16, false),
        u64f("accepted_seq", false),
        ts("received_at", false),
        fsb("source_digest", 32, false),
        dict8("wire_schema_version", false),
        Field::new("normalizer_version", DataType::UInt16, false),
        dict32("service_name", false),
        dict32("service_version", true),
        dict32("environment", false),
        Field::new("service_instance_id", DataType::Utf8, false),
        dict8("sdk_name", false),
        dict32("sdk_version", false),
        dict8("sdk_language", false),
        Field::new("content_capture", DataType::Boolean, false),
        dict32("redaction_policy", false),
        dict32("scope_name", false),
        dict32("scope_version", true),
        fsb("trace_id", 16, false),
        fsb("span_id", 8, false),
        dict32("span_name", false),
        Field::new("otel_kind", DataType::Int8, false),
        Field::new("status_code", DataType::Int8, false),
        Field::new("status_message", DataType::Utf8, true),
        u64f("start_ns", false),
        u64f("end_ns", false),
        u64f("duration_ns", false),
        ts("start_time", true),
        dict8("span_kind", false),
        dict8("capture_layer", false),
        dict8("timing_source", false),
        Field::new("capture_partial", DataType::Boolean, false),
        dict8("capture_reason", true),
        dict32("server_address", true),
        Field::new("http_status", DataType::UInt16, true),
        dict32("error_type", true),
        dict8("case_source", false),
        Field::new("case_confidence", DataType::Float64, false),
        Field::new("case_key", DataType::Utf8, true),
        Field::new("session_id", DataType::Utf8, true),
        Field::new("user_hash", DataType::Utf8, true),
        dict8("llm_provider", true),
        dict8("llm_api", true),
        dict32("request_model", true),
        dict32("response_model", true),
        Field::new("response_id", DataType::Utf8, true),
        Field::new("previous_response_id", DataType::Utf8, true),
        Field::new("request_stream", DataType::Boolean, true),
        Field::new("temperature", DataType::Float64, true),
        Field::new("top_p", DataType::Float64, true),
        u64f("max_tokens", true),
        dict32("tool_choice", true),
        dict32("prompt_id", true),
        dict32("prompt_version", true),
        dict8("finish_reason", true),
        dict32("finish_reason_raw", true),
        dict32("response_status", true),
        Field::new("ttft_ms", DataType::Float64, true),
        u64f("tool_calls_count", true),
        list_fsb("input_hashes", 16, true),
        list_fsb("output_hashes", 16, true),
        fsb("tool_defs_hash", 16, true),
        fsb("chain_parent", 16, true),
        fsb("chain_self", 16, true),
        list_fsb("chain_alternatives", 16, true),
        u64f("retry_attempt", true),
        dict8("retry_source", true),
        dict8("usage_status", true),
        u64f("input_tokens", true),
        u64f("output_tokens", true),
        u64f("cache_read_tokens", true),
        u64f("cache_write_tokens", true),
        u64f("reasoning_tokens", true),
        Field::new("usage_raw", DataType::Utf8, true),
        dict32("tool_name", true),
        Field::new("tool_call_id", DataType::Utf8, true),
        fsb("requested_by_span_id", 8, true),
        fsb("call_message_hash", 16, true),
        dict8("result_status", true),
        fsb("result_message_hash", 16, true),
        Field::new("result_is_error", DataType::Boolean, true),
        dict8("result_reason", true),
        Field::new("source_metadata", DataType::Binary, false),
        Field::new("extra_attributes", extra, true),
    ])
}

pub fn contents_schema() -> Schema {
    Schema::new(vec![
        fsb("namespace_id", 16, false),
        fsb("content_id", 16, false),
        fsb("hash", 16, false),
        fsb("sha256", 32, false),
        dict8("wire_schema_version", false),
        dict32("redaction_policy", false),
        dict8("kind", false),
        Field::new("byte_len", DataType::UInt32, false),
        Field::new("body", DataType::LargeUtf8, true),
        dict8("body_state", false),
        u64f("first_accepted_seq", false),
        ts("first_accepted_at", false),
        ts("expires_at", false),
        Field::new("storage_schema", DataType::UInt16, false),
    ])
}

pub fn content_observations_schema() -> Schema {
    Schema::new(vec![
        fsb("namespace_id", 16, false),
        fsb("content_id", 16, false),
        fsb("hash", 16, false),
        dict8("wire_schema_version", false),
        dict32("redaction_policy", false),
        fsb("observation_id", 32, false),
        u64f("accepted_seq", false),
        ts("received_at", false),
        Field::new("service_name", DataType::Utf8, false),
        Field::new("service_instance_id", DataType::Utf8, false),
        Field::new("sdk_name", DataType::Utf8, false),
        Field::new("sdk_version", DataType::Utf8, false),
        Field::new("redacted", DataType::Boolean, false),
        Field::new("source_metadata", DataType::Binary, false),
    ])
}
