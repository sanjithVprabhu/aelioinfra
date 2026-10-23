use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryBuilder, BooleanArray, BooleanBuilder, DictionaryArray,
    FixedSizeBinaryArray, FixedSizeBinaryBuilder, Float64Array, Float64Builder, Int8Array,
    Int8Builder, Int64Builder, LargeStringArray, LargeStringBuilder, ListArray, ListBuilder,
    RecordBatch, StringArray, StringBuilder, StringDictionaryBuilder, StructArray,
    TimestampNanosecondArray, TimestampNanosecondBuilder, UInt16Array, UInt16Builder, UInt32Array,
    UInt32Builder, UInt64Array, UInt64Builder,
};
use arrow::datatypes::{Int32Type, Int8Type};
use infra_model::{
    content_observations_schema, contents_schema, spans_schema, BodyState, ContentRecord, ExtraAttr,
    LlmFields, ObservationRecord, SpanRecord, ToolFields, STORAGE_SCHEMA,
};

use crate::error::StoreError;

pub fn spans_batch(spans: &[SpanRecord]) -> Result<RecordBatch, StoreError> {
    let n = spans.len();
    let mut namespace_id = FixedSizeBinaryBuilder::with_capacity(n, 16);
    let mut span_record_id = FixedSizeBinaryBuilder::with_capacity(n, 16);
    let mut accepted_seq = UInt64Builder::with_capacity(n);
    let mut received_at = TimestampNanosecondBuilder::with_capacity(n).with_timezone("UTC");
    let mut source_digest = FixedSizeBinaryBuilder::with_capacity(n, 32);
    let mut wire_schema_version = StringDictionaryBuilder::<Int8Type>::new();
    let mut normalizer_version = UInt16Builder::with_capacity(n);
    let mut service_name = StringDictionaryBuilder::<Int32Type>::new();
    let mut service_version = StringDictionaryBuilder::<Int32Type>::new();
    let mut environment = StringDictionaryBuilder::<Int32Type>::new();
    let mut service_instance_id = StringBuilder::with_capacity(n, 16);
    let mut sdk_name = StringDictionaryBuilder::<Int8Type>::new();
    let mut sdk_version = StringDictionaryBuilder::<Int32Type>::new();
    let mut sdk_language = StringDictionaryBuilder::<Int8Type>::new();
    let mut content_capture = BooleanBuilder::with_capacity(n);
    let mut redaction_policy = StringDictionaryBuilder::<Int32Type>::new();
    let mut scope_name = StringDictionaryBuilder::<Int32Type>::new();
    let mut scope_version = StringDictionaryBuilder::<Int32Type>::new();
    let mut trace_id = FixedSizeBinaryBuilder::with_capacity(n, 16);
    let mut span_id = FixedSizeBinaryBuilder::with_capacity(n, 8);
    let mut span_name = StringDictionaryBuilder::<Int32Type>::new();
    let mut otel_kind = Int8Builder::with_capacity(n);
    let mut status_code = Int8Builder::with_capacity(n);
    let mut status_message = StringBuilder::new();
    let mut start_ns = UInt64Builder::with_capacity(n);
    let mut end_ns = UInt64Builder::with_capacity(n);
    let mut duration_ns = UInt64Builder::with_capacity(n);
    let mut start_time = TimestampNanosecondBuilder::with_capacity(n).with_timezone("UTC");
    let mut span_kind = StringDictionaryBuilder::<Int8Type>::new();
    let mut capture_layer = StringDictionaryBuilder::<Int8Type>::new();
    let mut timing_source = StringDictionaryBuilder::<Int8Type>::new();
    let mut capture_partial = BooleanBuilder::with_capacity(n);
    let mut capture_reason = StringDictionaryBuilder::<Int8Type>::new();
    let mut server_address = StringDictionaryBuilder::<Int32Type>::new();
    let mut http_status = UInt16Builder::with_capacity(n);
    let mut error_type = StringDictionaryBuilder::<Int32Type>::new();
    let mut case_source = StringDictionaryBuilder::<Int8Type>::new();
    let mut case_confidence = Float64Builder::with_capacity(n);
    let mut case_key = StringBuilder::new();
    let mut session_id = StringBuilder::new();
    let mut user_hash = StringBuilder::new();
    let mut llm_provider = StringDictionaryBuilder::<Int8Type>::new();
    let mut llm_api = StringDictionaryBuilder::<Int8Type>::new();
    let mut request_model = StringDictionaryBuilder::<Int32Type>::new();
    let mut response_model = StringDictionaryBuilder::<Int32Type>::new();
    let mut response_id = StringBuilder::new();
    let mut previous_response_id = StringBuilder::new();
    let mut request_stream = BooleanBuilder::with_capacity(n);
    let mut temperature = Float64Builder::with_capacity(n);
    let mut top_p = Float64Builder::with_capacity(n);
    let mut max_tokens = UInt64Builder::with_capacity(n);
    let mut tool_choice = StringDictionaryBuilder::<Int32Type>::new();
    let mut prompt_id = StringDictionaryBuilder::<Int32Type>::new();
    let mut prompt_version = StringDictionaryBuilder::<Int32Type>::new();
    let mut finish_reason = StringDictionaryBuilder::<Int8Type>::new();
    let mut finish_reason_raw = StringDictionaryBuilder::<Int32Type>::new();
    let mut response_status = StringDictionaryBuilder::<Int32Type>::new();
    let mut ttft_ms = Float64Builder::with_capacity(n);
    let mut tool_calls_count = UInt64Builder::with_capacity(n);
    let mut input_hashes = ListBuilder::new(FixedSizeBinaryBuilder::new(16));
    let mut output_hashes = ListBuilder::new(FixedSizeBinaryBuilder::new(16));
    let mut tool_defs_hash = FixedSizeBinaryBuilder::with_capacity(n, 16);
    let mut chain_parent = FixedSizeBinaryBuilder::with_capacity(n, 16);
    let mut chain_self = FixedSizeBinaryBuilder::with_capacity(n, 16);
    let mut chain_alternatives = ListBuilder::new(FixedSizeBinaryBuilder::new(16));
    let mut retry_attempt = UInt64Builder::with_capacity(n);
    let mut retry_source = StringDictionaryBuilder::<Int8Type>::new();
    let mut usage_status = StringDictionaryBuilder::<Int8Type>::new();
    let mut input_tokens = UInt64Builder::with_capacity(n);
    let mut output_tokens = UInt64Builder::with_capacity(n);
    let mut cache_read_tokens = UInt64Builder::with_capacity(n);
    let mut cache_write_tokens = UInt64Builder::with_capacity(n);
    let mut reasoning_tokens = UInt64Builder::with_capacity(n);
    let mut usage_raw = StringBuilder::new();
    let mut tool_name = StringDictionaryBuilder::<Int32Type>::new();
    let mut tool_call_id = StringBuilder::new();
    let mut requested_by_span_id = FixedSizeBinaryBuilder::with_capacity(n, 8);
    let mut call_message_hash = FixedSizeBinaryBuilder::with_capacity(n, 16);
    let mut result_status = StringDictionaryBuilder::<Int8Type>::new();
    let mut result_message_hash = FixedSizeBinaryBuilder::with_capacity(n, 16);
    let mut result_is_error = BooleanBuilder::with_capacity(n);
    let mut result_reason = StringDictionaryBuilder::<Int8Type>::new();
    let mut source_metadata = BinaryBuilder::with_capacity(n, 32);
    let extra_fields = spans_schema()
        .field_with_name("extra_attributes")
        .map_err(|err| StoreError::Corrupt(err.to_string()))?
        .data_type()
        .clone();
    let item_fields = match &extra_fields {
        arrow::datatypes::DataType::List(field) => match field.data_type() {
            arrow::datatypes::DataType::Struct(fields) => fields.clone(),
            other => {
                return Err(StoreError::Corrupt(format!(
                    "extra_attributes item {other:?}"
                )))
            }
        },
        other => return Err(StoreError::Corrupt(format!("extra_attributes {other:?}"))),
    };
    let mut extras = ListBuilder::new(arrow::array::StructBuilder::new(
        item_fields.to_vec(),
        vec![
            Box::new(Int8Builder::new()),
            Box::new(StringBuilder::new()),
            Box::new(Int8Builder::new()),
            Box::new(StringBuilder::new()),
            Box::new(Int64Builder::new()),
            Box::new(Float64Builder::new()),
            Box::new(BooleanBuilder::new()),
            Box::new(BinaryBuilder::new()),
            Box::new(StringBuilder::new()),
        ],
    ));

    for span in spans {
        namespace_id
            .append_value(span.namespace_id)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        span_record_id
            .append_value(span.span_record_id)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        accepted_seq.append_value(span.accepted_seq);
        received_at.append_value(ts(span.received_ns));
        source_digest
            .append_value(span.source_digest)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        wire_schema_version.append_value(&span.wire_schema_version);
        normalizer_version.append_value(span.normalizer_version);
        service_name.append_value(&span.service_name);
        append_dict32(&mut service_version, span.service_version.as_deref());
        environment.append_value(&span.environment);
        service_instance_id.append_value(&span.service_instance_id);
        sdk_name.append_value(&span.sdk_name);
        sdk_version.append_value(&span.sdk_version);
        sdk_language.append_value(&span.sdk_language);
        content_capture.append_value(span.content_capture);
        redaction_policy.append_value(&span.redaction_policy);
        scope_name.append_value(&span.scope_name);
        append_dict32(&mut scope_version, span.scope_version.as_deref());
        trace_id
            .append_value(span.trace_id)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        span_id
            .append_value(span.span_id)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        span_name.append_value(&span.span_name);
        otel_kind.append_value(span.otel_kind);
        status_code.append_value(span.status_code);
        append_string(&mut status_message, span.status_message.as_deref());
        start_ns.append_value(span.start_ns);
        end_ns.append_value(span.end_ns);
        duration_ns.append_value(span.duration_ns());
        match i64::try_from(span.start_ns) {
            Ok(value) => start_time.append_value(value),
            Err(_) => start_time.append_null(),
        }
        span_kind.append_value(&span.span_kind);
        capture_layer.append_value(&span.capture_layer);
        timing_source.append_value(&span.timing_source);
        capture_partial.append_value(span.capture_partial);
        append_dict8(&mut capture_reason, span.capture_reason.as_deref());
        append_dict32(&mut server_address, span.server_address.as_deref());
        http_status.append_option(span.http_status);
        append_dict32(&mut error_type, span.error_type.as_deref());
        case_source.append_value(&span.case_source);
        case_confidence.append_value(span.case_confidence);
        append_string(&mut case_key, span.case_key.as_deref());
        append_string(&mut session_id, span.session_id.as_deref());
        append_string(&mut user_hash, span.user_hash.as_deref());
        match &span.llm {
            Some(llm) => append_llm(
                llm,
                &mut llm_provider,
                &mut llm_api,
                &mut request_model,
                &mut response_model,
                &mut response_id,
                &mut previous_response_id,
                &mut request_stream,
                &mut temperature,
                &mut top_p,
                &mut max_tokens,
                &mut tool_choice,
                &mut prompt_id,
                &mut prompt_version,
                &mut finish_reason,
                &mut finish_reason_raw,
                &mut response_status,
                &mut ttft_ms,
                &mut tool_calls_count,
                &mut input_hashes,
                &mut output_hashes,
                &mut tool_defs_hash,
                &mut chain_parent,
                &mut chain_self,
                &mut chain_alternatives,
                &mut retry_attempt,
                &mut retry_source,
                &mut usage_status,
                &mut input_tokens,
                &mut output_tokens,
                &mut cache_read_tokens,
                &mut cache_write_tokens,
                &mut reasoning_tokens,
                &mut usage_raw,
            )?,
            None => {
                llm_provider.append_null();
                llm_api.append_null();
                request_model.append_null();
                response_model.append_null();
                response_id.append_null();
                previous_response_id.append_null();
                request_stream.append_null();
                temperature.append_null();
                top_p.append_null();
                max_tokens.append_null();
                tool_choice.append_null();
                prompt_id.append_null();
                prompt_version.append_null();
                finish_reason.append_null();
                finish_reason_raw.append_null();
                response_status.append_null();
                ttft_ms.append_null();
                tool_calls_count.append_null();
                input_hashes.append(false);
                output_hashes.append(false);
                tool_defs_hash.append_null();
                chain_parent.append_null();
                chain_self.append_null();
                chain_alternatives.append(false);
                retry_attempt.append_null();
                retry_source.append_null();
                usage_status.append_null();
                input_tokens.append_null();
                output_tokens.append_null();
                cache_read_tokens.append_null();
                cache_write_tokens.append_null();
                reasoning_tokens.append_null();
                usage_raw.append_null();
            }
        }
        match &span.tool {
            Some(tool) => append_tool(
                tool,
                &mut tool_name,
                &mut tool_call_id,
                &mut requested_by_span_id,
                &mut call_message_hash,
                &mut result_status,
                &mut result_message_hash,
                &mut result_is_error,
                &mut result_reason,
            )?,
            None => {
                tool_name.append_null();
                tool_call_id.append_null();
                requested_by_span_id.append_null();
                call_message_hash.append_null();
                result_status.append_null();
                result_message_hash.append_null();
                result_is_error.append_null();
                result_reason.append_null();
            }
        }
        source_metadata.append_value(&span.source_metadata);
        append_extras(&mut extras, &span.extra_attributes)?;
    }

    let schema = Arc::new(spans_schema());
    let columns: Vec<ArrayRef> = vec![
        Arc::new(namespace_id.finish()),
        Arc::new(span_record_id.finish()),
        Arc::new(accepted_seq.finish()),
        Arc::new(received_at.finish()),
        Arc::new(source_digest.finish()),
        Arc::new(wire_schema_version.finish()),
        Arc::new(normalizer_version.finish()),
        Arc::new(service_name.finish()),
        Arc::new(service_version.finish()),
        Arc::new(environment.finish()),
        Arc::new(service_instance_id.finish()),
        Arc::new(sdk_name.finish()),
        Arc::new(sdk_version.finish()),
        Arc::new(sdk_language.finish()),
        Arc::new(content_capture.finish()),
        Arc::new(redaction_policy.finish()),
        Arc::new(scope_name.finish()),
        Arc::new(scope_version.finish()),
        Arc::new(trace_id.finish()),
        Arc::new(span_id.finish()),
        Arc::new(span_name.finish()),
        Arc::new(otel_kind.finish()),
        Arc::new(status_code.finish()),
        Arc::new(status_message.finish()),
        Arc::new(start_ns.finish()),
        Arc::new(end_ns.finish()),
        Arc::new(duration_ns.finish()),
        Arc::new(start_time.finish()),
        Arc::new(span_kind.finish()),
        Arc::new(capture_layer.finish()),
        Arc::new(timing_source.finish()),
        Arc::new(capture_partial.finish()),
        Arc::new(capture_reason.finish()),
        Arc::new(server_address.finish()),
        Arc::new(http_status.finish()),
        Arc::new(error_type.finish()),
        Arc::new(case_source.finish()),
        Arc::new(case_confidence.finish()),
        Arc::new(case_key.finish()),
        Arc::new(session_id.finish()),
        Arc::new(user_hash.finish()),
        Arc::new(llm_provider.finish()),
        Arc::new(llm_api.finish()),
        Arc::new(request_model.finish()),
        Arc::new(response_model.finish()),
        Arc::new(response_id.finish()),
        Arc::new(previous_response_id.finish()),
        Arc::new(request_stream.finish()),
        Arc::new(temperature.finish()),
        Arc::new(top_p.finish()),
        Arc::new(max_tokens.finish()),
        Arc::new(tool_choice.finish()),
        Arc::new(prompt_id.finish()),
        Arc::new(prompt_version.finish()),
        Arc::new(finish_reason.finish()),
        Arc::new(finish_reason_raw.finish()),
        Arc::new(response_status.finish()),
        Arc::new(ttft_ms.finish()),
        Arc::new(tool_calls_count.finish()),
        Arc::new(input_hashes.finish()),
        Arc::new(output_hashes.finish()),
        Arc::new(tool_defs_hash.finish()),
        Arc::new(chain_parent.finish()),
        Arc::new(chain_self.finish()),
        Arc::new(chain_alternatives.finish()),
        Arc::new(retry_attempt.finish()),
        Arc::new(retry_source.finish()),
        Arc::new(usage_status.finish()),
        Arc::new(input_tokens.finish()),
        Arc::new(output_tokens.finish()),
        Arc::new(cache_read_tokens.finish()),
        Arc::new(cache_write_tokens.finish()),
        Arc::new(reasoning_tokens.finish()),
        Arc::new(usage_raw.finish()),
        Arc::new(tool_name.finish()),
        Arc::new(tool_call_id.finish()),
        Arc::new(requested_by_span_id.finish()),
        Arc::new(call_message_hash.finish()),
        Arc::new(result_status.finish()),
        Arc::new(result_message_hash.finish()),
        Arc::new(result_is_error.finish()),
        Arc::new(result_reason.finish()),
        Arc::new(source_metadata.finish()),
        Arc::new(extras.finish()),
    ];
    RecordBatch::try_new(schema, columns).map_err(|err| StoreError::Corrupt(err.to_string()))
}

fn append_llm(
    llm: &LlmFields,
    llm_provider: &mut StringDictionaryBuilder<Int8Type>,
    llm_api: &mut StringDictionaryBuilder<Int8Type>,
    request_model: &mut StringDictionaryBuilder<Int32Type>,
    response_model: &mut StringDictionaryBuilder<Int32Type>,
    response_id: &mut StringBuilder,
    previous_response_id: &mut StringBuilder,
    request_stream: &mut BooleanBuilder,
    temperature: &mut Float64Builder,
    top_p: &mut Float64Builder,
    max_tokens: &mut UInt64Builder,
    tool_choice: &mut StringDictionaryBuilder<Int32Type>,
    prompt_id: &mut StringDictionaryBuilder<Int32Type>,
    prompt_version: &mut StringDictionaryBuilder<Int32Type>,
    finish_reason: &mut StringDictionaryBuilder<Int8Type>,
    finish_reason_raw: &mut StringDictionaryBuilder<Int32Type>,
    response_status: &mut StringDictionaryBuilder<Int32Type>,
    ttft_ms: &mut Float64Builder,
    tool_calls_count: &mut UInt64Builder,
    input_hashes: &mut ListBuilder<FixedSizeBinaryBuilder>,
    output_hashes: &mut ListBuilder<FixedSizeBinaryBuilder>,
    tool_defs_hash: &mut FixedSizeBinaryBuilder,
    chain_parent: &mut FixedSizeBinaryBuilder,
    chain_self: &mut FixedSizeBinaryBuilder,
    chain_alternatives: &mut ListBuilder<FixedSizeBinaryBuilder>,
    retry_attempt: &mut UInt64Builder,
    retry_source: &mut StringDictionaryBuilder<Int8Type>,
    usage_status: &mut StringDictionaryBuilder<Int8Type>,
    input_tokens: &mut UInt64Builder,
    output_tokens: &mut UInt64Builder,
    cache_read_tokens: &mut UInt64Builder,
    cache_write_tokens: &mut UInt64Builder,
    reasoning_tokens: &mut UInt64Builder,
    usage_raw: &mut StringBuilder,
) -> Result<(), StoreError> {
    llm_provider.append_value(&llm.provider);
    llm_api.append_value(&llm.api);
    request_model.append_value(&llm.request_model);
    append_dict32(response_model, llm.response_model.as_deref());
    append_string(response_id, llm.response_id.as_deref());
    append_string(previous_response_id, llm.previous_response_id.as_deref());
    request_stream.append_value(llm.request_stream);
    temperature.append_option(llm.temperature);
    top_p.append_option(llm.top_p);
    max_tokens.append_option(llm.max_tokens);
    append_dict32(tool_choice, llm.tool_choice.as_deref());
    append_dict32(prompt_id, llm.prompt_id.as_deref());
    append_dict32(prompt_version, llm.prompt_version.as_deref());
    append_dict8(finish_reason, llm.finish_reason.as_deref());
    append_dict32(finish_reason_raw, llm.finish_reason_raw.as_deref());
    append_dict32(response_status, llm.response_status.as_deref());
    ttft_ms.append_option(llm.ttft_ms);
    tool_calls_count.append_option(llm.tool_calls_count);
    push_hashes(input_hashes, Some(&llm.input_hashes))?;
    push_hashes(output_hashes, llm.output_hashes.as_deref())?;
    append_fsb(tool_defs_hash, llm.tool_defs_hash.as_ref().map(|v| v.as_slice()))?;
    append_fsb(chain_parent, llm.chain_parent.as_ref().map(|v| v.as_slice()))?;
    append_fsb(chain_self, llm.chain_self.as_ref().map(|v| v.as_slice()))?;
    push_hashes(chain_alternatives, llm.chain_alternatives.as_deref())?;
    retry_attempt.append_option(llm.retry_attempt);
    append_dict8(retry_source, llm.retry_source.as_deref());
    usage_status.append_value(&llm.usage_status);
    input_tokens.append_option(llm.input_tokens);
    output_tokens.append_option(llm.output_tokens);
    cache_read_tokens.append_option(llm.cache_read_tokens);
    cache_write_tokens.append_option(llm.cache_write_tokens);
    reasoning_tokens.append_option(llm.reasoning_tokens);
    append_string(usage_raw, llm.usage_raw.as_deref());
    Ok(())
}

fn append_tool(
    tool: &ToolFields,
    tool_name: &mut StringDictionaryBuilder<Int32Type>,
    tool_call_id: &mut StringBuilder,
    requested_by_span_id: &mut FixedSizeBinaryBuilder,
    call_message_hash: &mut FixedSizeBinaryBuilder,
    result_status: &mut StringDictionaryBuilder<Int8Type>,
    result_message_hash: &mut FixedSizeBinaryBuilder,
    result_is_error: &mut BooleanBuilder,
    result_reason: &mut StringDictionaryBuilder<Int8Type>,
) -> Result<(), StoreError> {
    tool_name.append_value(&tool.name);
    tool_call_id.append_value(&tool.call_id);
    requested_by_span_id
        .append_value(tool.requested_by_span_id)
        .map_err(|err| StoreError::Other(err.to_string()))?;
    call_message_hash
        .append_value(tool.call_message_hash)
        .map_err(|err| StoreError::Other(err.to_string()))?;
    result_status.append_value(&tool.result_status);
    append_fsb(
        result_message_hash,
        tool.result_message_hash.as_ref().map(|v| v.as_slice()),
    )?;
    result_is_error.append_option(tool.result_is_error);
    append_dict8(result_reason, tool.result_reason.as_deref());
    Ok(())
}

fn append_extras(
    list: &mut ListBuilder<arrow::array::StructBuilder>,
    attrs: &[ExtraAttr],
) -> Result<(), StoreError> {
    if attrs.is_empty() {
        list.append(false);
        return Ok(());
    }
    for attr in attrs {
        let values = list.values();
        values
            .field_builder::<Int8Builder>(0)
            .unwrap()
            .append_value(attr.loc);
        values
            .field_builder::<StringBuilder>(1)
            .unwrap()
            .append_value(&attr.key);
        values
            .field_builder::<Int8Builder>(2)
            .unwrap()
            .append_value(attr.kind);
        values
            .field_builder::<StringBuilder>(3)
            .unwrap()
            .append_option(attr.s.as_deref());
        values
            .field_builder::<Int64Builder>(4)
            .unwrap()
            .append_option(attr.i);
        values
            .field_builder::<Float64Builder>(5)
            .unwrap()
            .append_option(attr.d);
        values
            .field_builder::<BooleanBuilder>(6)
            .unwrap()
            .append_option(attr.b);
        match &attr.bytes {
            Some(bytes) => values
                .field_builder::<BinaryBuilder>(7)
                .unwrap()
                .append_value(bytes),
            None => values.field_builder::<BinaryBuilder>(7).unwrap().append_null(),
        }
        values
            .field_builder::<StringBuilder>(8)
            .unwrap()
            .append_option(attr.json.as_deref());
        values.append(true);
    }
    list.append(true);
    Ok(())
}

pub fn contents_batch(rows: &[ContentRecord]) -> Result<RecordBatch, StoreError> {
    let n = rows.len();
    let mut namespace_id = FixedSizeBinaryBuilder::with_capacity(n, 16);
    let mut content_id = FixedSizeBinaryBuilder::with_capacity(n, 16);
    let mut hash = FixedSizeBinaryBuilder::with_capacity(n, 16);
    let mut sha256 = FixedSizeBinaryBuilder::with_capacity(n, 32);
    let mut wire_schema_version = StringDictionaryBuilder::<Int8Type>::new();
    let mut redaction_policy = StringDictionaryBuilder::<Int32Type>::new();
    let mut kind = StringDictionaryBuilder::<Int8Type>::new();
    let mut byte_len = UInt32Builder::with_capacity(n);
    let mut body = LargeStringBuilder::new();
    let mut body_state = StringDictionaryBuilder::<Int8Type>::new();
    let mut first_accepted_seq = UInt64Builder::with_capacity(n);
    let mut first_accepted_at = TimestampNanosecondBuilder::with_capacity(n).with_timezone("UTC");
    let mut expires_at = TimestampNanosecondBuilder::with_capacity(n).with_timezone("UTC");
    let mut storage_schema = UInt16Builder::with_capacity(n);
    for row in rows {
        namespace_id
            .append_value(row.namespace_id)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        content_id
            .append_value(row.content_id)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        hash.append_value(row.hash)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        sha256
            .append_value(row.sha256)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        wire_schema_version.append_value(&row.wire_schema_version);
        redaction_policy.append_value(&row.redaction_policy);
        kind.append_value(&row.kind);
        byte_len.append_value(row.byte_len);
        match &row.body {
            Some(text) if row.body_state == BodyState::Retained => body.append_value(text),
            _ => body.append_null(),
        }
        body_state.append_value(body_state_name(row.body_state));
        first_accepted_seq.append_value(row.first_accepted_seq);
        first_accepted_at.append_value(ts(row.first_accepted_ns));
        expires_at.append_value(ts(row.expires_ns));
        storage_schema.append_value(STORAGE_SCHEMA);
    }
    RecordBatch::try_new(
        Arc::new(contents_schema()),
        vec![
            Arc::new(namespace_id.finish()),
            Arc::new(content_id.finish()),
            Arc::new(hash.finish()),
            Arc::new(sha256.finish()),
            Arc::new(wire_schema_version.finish()),
            Arc::new(redaction_policy.finish()),
            Arc::new(kind.finish()),
            Arc::new(byte_len.finish()),
            Arc::new(body.finish()),
            Arc::new(body_state.finish()),
            Arc::new(first_accepted_seq.finish()),
            Arc::new(first_accepted_at.finish()),
            Arc::new(expires_at.finish()),
            Arc::new(storage_schema.finish()),
        ],
    )
    .map_err(|err| StoreError::Corrupt(err.to_string()))
}

pub fn observations_batch(rows: &[ObservationRecord]) -> Result<RecordBatch, StoreError> {
    let n = rows.len();
    let mut namespace_id = FixedSizeBinaryBuilder::with_capacity(n, 16);
    let mut content_id = FixedSizeBinaryBuilder::with_capacity(n, 16);
    let mut hash = FixedSizeBinaryBuilder::with_capacity(n, 16);
    let mut wire_schema_version = StringDictionaryBuilder::<Int8Type>::new();
    let mut redaction_policy = StringDictionaryBuilder::<Int32Type>::new();
    let mut observation_id = FixedSizeBinaryBuilder::with_capacity(n, 32);
    let mut accepted_seq = UInt64Builder::with_capacity(n);
    let mut received_at = TimestampNanosecondBuilder::with_capacity(n).with_timezone("UTC");
    let mut service_name = StringBuilder::with_capacity(n, 8);
    let mut service_instance_id = StringBuilder::with_capacity(n, 8);
    let mut sdk_name = StringBuilder::with_capacity(n, 8);
    let mut sdk_version = StringBuilder::with_capacity(n, 8);
    let mut redacted = BooleanBuilder::with_capacity(n);
    let mut source_metadata = BinaryBuilder::with_capacity(n, 32);
    for row in rows {
        namespace_id
            .append_value(row.namespace_id)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        content_id
            .append_value(row.content_id)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        hash.append_value(row.hash)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        wire_schema_version.append_value(&row.wire_schema_version);
        redaction_policy.append_value(&row.redaction_policy);
        observation_id
            .append_value(row.observation_id)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        accepted_seq.append_value(row.accepted_seq);
        received_at.append_value(ts(row.received_ns));
        service_name.append_value(&row.service_name);
        service_instance_id.append_value(&row.service_instance_id);
        sdk_name.append_value(&row.sdk_name);
        sdk_version.append_value(&row.sdk_version);
        redacted.append_value(row.redacted);
        source_metadata.append_value(&row.source_metadata);
    }
    RecordBatch::try_new(
        Arc::new(content_observations_schema()),
        vec![
            Arc::new(namespace_id.finish()),
            Arc::new(content_id.finish()),
            Arc::new(hash.finish()),
            Arc::new(wire_schema_version.finish()),
            Arc::new(redaction_policy.finish()),
            Arc::new(observation_id.finish()),
            Arc::new(accepted_seq.finish()),
            Arc::new(received_at.finish()),
            Arc::new(service_name.finish()),
            Arc::new(service_instance_id.finish()),
            Arc::new(sdk_name.finish()),
            Arc::new(sdk_version.finish()),
            Arc::new(redacted.finish()),
            Arc::new(source_metadata.finish()),
        ],
    )
    .map_err(|err| StoreError::Corrupt(err.to_string()))
}

pub fn spans_from_batches(batches: &[RecordBatch]) -> Result<Vec<SpanRecord>, StoreError> {
    let mut out = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            out.push(span_row(batch, row)?);
        }
    }
    Ok(out)
}

pub fn contents_from_batches(batches: &[RecordBatch]) -> Result<Vec<ContentRecord>, StoreError> {
    let mut out = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            out.push(ContentRecord {
                namespace_id: fsb16(col(batch, "namespace_id")?, row)?,
                content_id: fsb16(col(batch, "content_id")?, row)?,
                hash: fsb16(col(batch, "hash")?, row)?,
                sha256: fsb32(col(batch, "sha256")?, row)?,
                wire_schema_version: req_str(col(batch, "wire_schema_version")?, row)?,
                redaction_policy: req_str(col(batch, "redaction_policy")?, row)?,
                kind: req_str(col(batch, "kind")?, row)?,
                byte_len: u32_req(col(batch, "byte_len")?, row)?,
                body: opt_large(col(batch, "body")?, row)?,
                body_state: parse_body_state(&req_str(col(batch, "body_state")?, row)?)?,
                first_accepted_seq: u64_req(col(batch, "first_accepted_seq")?, row)?,
                first_accepted_ns: ts_req(col(batch, "first_accepted_at")?, row)?,
                expires_ns: ts_req(col(batch, "expires_at")?, row)?,
            });
        }
    }
    Ok(out)
}

pub fn observations_from_batches(
    batches: &[RecordBatch],
) -> Result<Vec<ObservationRecord>, StoreError> {
    let mut out = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            out.push(ObservationRecord {
                namespace_id: fsb16(col(batch, "namespace_id")?, row)?,
                content_id: fsb16(col(batch, "content_id")?, row)?,
                hash: fsb16(col(batch, "hash")?, row)?,
                wire_schema_version: req_str(col(batch, "wire_schema_version")?, row)?,
                redaction_policy: req_str(col(batch, "redaction_policy")?, row)?,
                observation_id: fsb_n(col(batch, "observation_id")?, row, 32)?,
                accepted_seq: u64_req(col(batch, "accepted_seq")?, row)?,
                received_ns: ts_req(col(batch, "received_at")?, row)?,
                service_name: req_str(col(batch, "service_name")?, row)?,
                service_instance_id: req_str(col(batch, "service_instance_id")?, row)?,
                sdk_name: req_str(col(batch, "sdk_name")?, row)?,
                sdk_version: req_str(col(batch, "sdk_version")?, row)?,
                redacted: bool_req(col(batch, "redacted")?, row)?,
                source_metadata: bytes_req(col(batch, "source_metadata")?, row)?,
            });
        }
    }
    Ok(out)
}

fn span_row(batch: &RecordBatch, row: usize) -> Result<SpanRecord, StoreError> {
    let llm = if col(batch, "llm_provider")?.is_null(row) {
        None
    } else {
        Some(LlmFields {
            provider: req_str(col(batch, "llm_provider")?, row)?,
            api: req_str(col(batch, "llm_api")?, row)?,
            request_model: req_str(col(batch, "request_model")?, row)?,
            response_model: opt_str(col(batch, "response_model")?, row)?,
            response_id: opt_str(col(batch, "response_id")?, row)?,
            previous_response_id: opt_str(col(batch, "previous_response_id")?, row)?,
            request_stream: bool_req(col(batch, "request_stream")?, row)?,
            temperature: f64_opt(col(batch, "temperature")?, row)?,
            top_p: f64_opt(col(batch, "top_p")?, row)?,
            max_tokens: u64_opt(col(batch, "max_tokens")?, row)?,
            tool_choice: opt_str(col(batch, "tool_choice")?, row)?,
            prompt_id: opt_str(col(batch, "prompt_id")?, row)?,
            prompt_version: opt_str(col(batch, "prompt_version")?, row)?,
            finish_reason: opt_str(col(batch, "finish_reason")?, row)?,
            finish_reason_raw: opt_str(col(batch, "finish_reason_raw")?, row)?,
            response_status: opt_str(col(batch, "response_status")?, row)?,
            ttft_ms: f64_opt(col(batch, "ttft_ms")?, row)?,
            tool_calls_count: u64_opt(col(batch, "tool_calls_count")?, row)?,
            input_hashes: hash_list(col(batch, "input_hashes")?, row)?.unwrap_or_default(),
            output_hashes: hash_list(col(batch, "output_hashes")?, row)?,
            tool_defs_hash: fsb16_opt(col(batch, "tool_defs_hash")?, row)?,
            chain_parent: fsb16_opt(col(batch, "chain_parent")?, row)?,
            chain_self: fsb16_opt(col(batch, "chain_self")?, row)?,
            chain_alternatives: hash_list(col(batch, "chain_alternatives")?, row)?,
            retry_attempt: u64_opt(col(batch, "retry_attempt")?, row)?,
            retry_source: opt_str(col(batch, "retry_source")?, row)?,
            usage_status: req_str(col(batch, "usage_status")?, row)?,
            input_tokens: u64_opt(col(batch, "input_tokens")?, row)?,
            output_tokens: u64_opt(col(batch, "output_tokens")?, row)?,
            cache_read_tokens: u64_opt(col(batch, "cache_read_tokens")?, row)?,
            cache_write_tokens: u64_opt(col(batch, "cache_write_tokens")?, row)?,
            reasoning_tokens: u64_opt(col(batch, "reasoning_tokens")?, row)?,
            usage_raw: opt_str(col(batch, "usage_raw")?, row)?,
        })
    };
    let tool = if col(batch, "tool_name")?.is_null(row) {
        None
    } else {
        Some(ToolFields {
            name: req_str(col(batch, "tool_name")?, row)?,
            call_id: req_str(col(batch, "tool_call_id")?, row)?,
            requested_by_span_id: fsb8(col(batch, "requested_by_span_id")?, row)?,
            call_message_hash: fsb16(col(batch, "call_message_hash")?, row)?,
            result_status: req_str(col(batch, "result_status")?, row)?,
            result_message_hash: fsb16_opt(col(batch, "result_message_hash")?, row)?,
            result_is_error: bool_opt(col(batch, "result_is_error")?, row)?,
            result_reason: opt_str(col(batch, "result_reason")?, row)?,
        })
    };
    Ok(SpanRecord {
        namespace_id: fsb16(col(batch, "namespace_id")?, row)?,
        span_record_id: fsb16(col(batch, "span_record_id")?, row)?,
        accepted_seq: u64_req(col(batch, "accepted_seq")?, row)?,
        received_ns: ts_req(col(batch, "received_at")?, row)?,
        source_digest: fsb32(col(batch, "source_digest")?, row)?,
        wire_schema_version: req_str(col(batch, "wire_schema_version")?, row)?,
        normalizer_version: u16_req(col(batch, "normalizer_version")?, row)?,
        service_name: req_str(col(batch, "service_name")?, row)?,
        service_version: opt_str(col(batch, "service_version")?, row)?,
        environment: req_str(col(batch, "environment")?, row)?,
        service_instance_id: req_str(col(batch, "service_instance_id")?, row)?,
        sdk_name: req_str(col(batch, "sdk_name")?, row)?,
        sdk_version: req_str(col(batch, "sdk_version")?, row)?,
        sdk_language: req_str(col(batch, "sdk_language")?, row)?,
        content_capture: bool_req(col(batch, "content_capture")?, row)?,
        redaction_policy: req_str(col(batch, "redaction_policy")?, row)?,
        scope_name: req_str(col(batch, "scope_name")?, row)?,
        scope_version: opt_str(col(batch, "scope_version")?, row)?,
        trace_id: fsb16(col(batch, "trace_id")?, row)?,
        span_id: fsb8(col(batch, "span_id")?, row)?,
        span_name: req_str(col(batch, "span_name")?, row)?,
        otel_kind: i8_req(col(batch, "otel_kind")?, row)?,
        status_code: i8_req(col(batch, "status_code")?, row)?,
        status_message: opt_str(col(batch, "status_message")?, row)?,
        start_ns: u64_req(col(batch, "start_ns")?, row)?,
        end_ns: u64_req(col(batch, "end_ns")?, row)?,
        span_kind: req_str(col(batch, "span_kind")?, row)?,
        capture_layer: req_str(col(batch, "capture_layer")?, row)?,
        timing_source: req_str(col(batch, "timing_source")?, row)?,
        capture_partial: bool_req(col(batch, "capture_partial")?, row)?,
        capture_reason: opt_str(col(batch, "capture_reason")?, row)?,
        server_address: opt_str(col(batch, "server_address")?, row)?,
        http_status: u16_opt(col(batch, "http_status")?, row)?,
        error_type: opt_str(col(batch, "error_type")?, row)?,
        case_source: req_str(col(batch, "case_source")?, row)?,
        case_confidence: f64_req(col(batch, "case_confidence")?, row)?,
        case_key: opt_str(col(batch, "case_key")?, row)?,
        session_id: opt_str(col(batch, "session_id")?, row)?,
        user_hash: opt_str(col(batch, "user_hash")?, row)?,
        llm,
        tool,
        extra_attributes: read_extras(col(batch, "extra_attributes")?, row)?,
        source_metadata: bytes_req(col(batch, "source_metadata")?, row)?,
    })
}

fn read_extras(col: &ArrayRef, row: usize) -> Result<Vec<ExtraAttr>, StoreError> {
    if col.is_null(row) {
        return Ok(Vec::new());
    }
    let list = as_list(col)?;
    let values = list.value(row);
    let strukt = values
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| StoreError::Corrupt("extra struct".into()))?;
    let mut out = Vec::with_capacity(strukt.len());
    for i in 0..strukt.len() {
        out.push(ExtraAttr {
            loc: i8_req(strukt.column(0), i)?,
            key: req_str(strukt.column(1), i)?,
            kind: i8_req(strukt.column(2), i)?,
            s: opt_str(strukt.column(3), i)?,
            i: i64_opt(strukt.column(4), i)?,
            d: f64_opt(strukt.column(5), i)?,
            b: bool_opt(strukt.column(6), i)?,
            bytes: bytes_opt(strukt.column(7), i)?,
            json: opt_str(strukt.column(8), i)?,
        });
    }
    Ok(out)
}

fn i64_opt(col: &ArrayRef, row: usize) -> Result<Option<i64>, StoreError> {
    if col.is_null(row) {
        return Ok(None);
    }
    let array = col
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .ok_or_else(|| StoreError::Corrupt(format!("i64 {}", col.data_type())))?;
    Ok(Some(array.value(row)))
}

fn ts(ns: u64) -> i64 {
    i64::try_from(ns).unwrap_or(i64::MAX)
}

fn append_dict8(builder: &mut StringDictionaryBuilder<Int8Type>, value: Option<&str>) {
    match value {
        Some(text) => builder.append_value(text),
        None => builder.append_null(),
    }
}

fn append_dict32(builder: &mut StringDictionaryBuilder<Int32Type>, value: Option<&str>) {
    match value {
        Some(text) => builder.append_value(text),
        None => builder.append_null(),
    }
}

fn append_string(builder: &mut StringBuilder, value: Option<&str>) {
    match value {
        Some(text) => builder.append_value(text),
        None => builder.append_null(),
    }
}

fn append_fsb(builder: &mut FixedSizeBinaryBuilder, value: Option<&[u8]>) -> Result<(), StoreError> {
    match value {
        Some(bytes) => builder
            .append_value(bytes)
            .map_err(|err| StoreError::Other(err.to_string())),
        None => {
            builder.append_null();
            Ok(())
        }
    }
}

fn push_hashes(
    list: &mut ListBuilder<FixedSizeBinaryBuilder>,
    hashes: Option<&[[u8; 16]]>,
) -> Result<(), StoreError> {
    match hashes {
        None => list.append(false),
        Some(items) => {
            for hash in items {
                list.values()
                    .append_value(hash)
                    .map_err(|err| StoreError::Other(err.to_string()))?;
            }
            list.append(true);
        }
    }
    Ok(())
}

fn body_state_name(state: BodyState) -> &'static str {
    match state {
        BodyState::Retained => "retained",
        BodyState::Expired => "expired",
        BodyState::Suppressed => "suppressed",
    }
}

fn parse_body_state(name: &str) -> Result<BodyState, StoreError> {
    match name {
        "retained" => Ok(BodyState::Retained),
        "expired" => Ok(BodyState::Expired),
        "suppressed" => Ok(BodyState::Suppressed),
        other => Err(StoreError::Corrupt(format!("body_state {other}"))),
    }
}

fn col<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef, StoreError> {
    let index = batch
        .schema()
        .index_of(name)
        .map_err(|err| StoreError::Corrupt(err.to_string()))?;
    Ok(batch.column(index))
}

fn req_str(col: &ArrayRef, row: usize) -> Result<String, StoreError> {
    opt_str(col, row)?.ok_or_else(|| StoreError::Corrupt(format!("null string {}", col.data_type())))
}

fn opt_str(col: &ArrayRef, row: usize) -> Result<Option<String>, StoreError> {
    if col.is_null(row) {
        return Ok(None);
    }
    if let Some(array) = col.as_any().downcast_ref::<StringArray>() {
        return Ok(Some(array.value(row).to_string()));
    }
    if let Some(array) = col.as_any().downcast_ref::<LargeStringArray>() {
        return Ok(Some(array.value(row).to_string()));
    }
    if let Some(array) = col.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
        return dict_string(i64::from(array.keys().value(row)), array.values());
    }
    if let Some(array) = col.as_any().downcast_ref::<DictionaryArray<Int8Type>>() {
        return dict_string(i64::from(array.keys().value(row)), array.values());
    }
    Err(StoreError::Corrupt(format!("string {}", col.data_type())))
}

fn dict_string(key: i64, values: &ArrayRef) -> Result<Option<String>, StoreError> {
    let index = usize::try_from(key).map_err(|err| StoreError::Corrupt(err.to_string()))?;
    if let Some(array) = values.as_any().downcast_ref::<StringArray>() {
        return Ok(Some(array.value(index).to_string()));
    }
    if let Some(array) = values.as_any().downcast_ref::<LargeStringArray>() {
        return Ok(Some(array.value(index).to_string()));
    }
    Err(StoreError::Corrupt(format!(
        "dictionary values {}",
        values.data_type()
    )))
}

fn opt_large(col: &ArrayRef, row: usize) -> Result<Option<String>, StoreError> {
    opt_str(col, row)
}

fn fsb_raw<'a>(col: &'a ArrayRef, row: usize) -> Result<Option<&'a [u8]>, StoreError> {
    if col.is_null(row) {
        return Ok(None);
    }
    let array = col
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .ok_or_else(|| StoreError::Corrupt(format!("fsb {}", col.data_type())))?;
    Ok(Some(array.value(row)))
}

fn fsb16(col: &ArrayRef, row: usize) -> Result<[u8; 16], StoreError> {
    let bytes = fsb_raw(col, row)?.ok_or_else(|| StoreError::Corrupt("null fsb16".into()))?;
    bytes
        .try_into()
        .map_err(|_| StoreError::Corrupt("fsb16 width".into()))
}

fn fsb16_opt(col: &ArrayRef, row: usize) -> Result<Option<[u8; 16]>, StoreError> {
    Ok(match fsb_raw(col, row)? {
        Some(bytes) => Some(
            bytes
                .try_into()
                .map_err(|_| StoreError::Corrupt("fsb16 width".into()))?,
        ),
        None => None,
    })
}

fn fsb8(col: &ArrayRef, row: usize) -> Result<[u8; 8], StoreError> {
    let bytes = fsb_raw(col, row)?.ok_or_else(|| StoreError::Corrupt("null fsb8".into()))?;
    bytes
        .try_into()
        .map_err(|_| StoreError::Corrupt("fsb8 width".into()))
}

fn fsb32(col: &ArrayRef, row: usize) -> Result<[u8; 32], StoreError> {
    let bytes = fsb_raw(col, row)?.ok_or_else(|| StoreError::Corrupt("null fsb32".into()))?;
    bytes
        .try_into()
        .map_err(|_| StoreError::Corrupt("fsb32 width".into()))
}

fn fsb_n(col: &ArrayRef, row: usize, width: usize) -> Result<[u8; 32], StoreError> {
    let bytes = fsb_raw(col, row)?.ok_or_else(|| StoreError::Corrupt("null fsb".into()))?;
    if bytes.len() != width || width != 32 {
        return Err(StoreError::Corrupt("fsb width".into()));
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(bytes);
    Ok(out)
}

fn u64_req(col: &ArrayRef, row: usize) -> Result<u64, StoreError> {
    u64_opt(col, row)?.ok_or_else(|| StoreError::Corrupt("null u64".into()))
}

fn u64_opt(col: &ArrayRef, row: usize) -> Result<Option<u64>, StoreError> {
    if col.is_null(row) {
        return Ok(None);
    }
    let array = col
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(|| StoreError::Corrupt(format!("u64 {}", col.data_type())))?;
    Ok(Some(array.value(row)))
}

fn u32_req(col: &ArrayRef, row: usize) -> Result<u32, StoreError> {
    let array = col
        .as_any()
        .downcast_ref::<UInt32Array>()
        .ok_or_else(|| StoreError::Corrupt(format!("u32 {}", col.data_type())))?;
    Ok(array.value(row))
}

fn u16_req(col: &ArrayRef, row: usize) -> Result<u16, StoreError> {
    u16_opt(col, row)?.ok_or_else(|| StoreError::Corrupt("null u16".into()))
}

fn u16_opt(col: &ArrayRef, row: usize) -> Result<Option<u16>, StoreError> {
    if col.is_null(row) {
        return Ok(None);
    }
    let array = col
        .as_any()
        .downcast_ref::<UInt16Array>()
        .ok_or_else(|| StoreError::Corrupt(format!("u16 {}", col.data_type())))?;
    Ok(Some(array.value(row)))
}

fn i8_req(col: &ArrayRef, row: usize) -> Result<i8, StoreError> {
    let array = col
        .as_any()
        .downcast_ref::<Int8Array>()
        .ok_or_else(|| StoreError::Corrupt(format!("i8 {}", col.data_type())))?;
    Ok(array.value(row))
}

fn f64_req(col: &ArrayRef, row: usize) -> Result<f64, StoreError> {
    f64_opt(col, row)?.ok_or_else(|| StoreError::Corrupt("null f64".into()))
}

fn f64_opt(col: &ArrayRef, row: usize) -> Result<Option<f64>, StoreError> {
    if col.is_null(row) {
        return Ok(None);
    }
    let array = col
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| StoreError::Corrupt(format!("f64 {}", col.data_type())))?;
    Ok(Some(array.value(row)))
}

fn bool_req(col: &ArrayRef, row: usize) -> Result<bool, StoreError> {
    bool_opt(col, row)?.ok_or_else(|| StoreError::Corrupt("null bool".into()))
}

fn bool_opt(col: &ArrayRef, row: usize) -> Result<Option<bool>, StoreError> {
    if col.is_null(row) {
        return Ok(None);
    }
    let array = col
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| StoreError::Corrupt(format!("bool {}", col.data_type())))?;
    Ok(Some(array.value(row)))
}

fn ts_req(col: &ArrayRef, row: usize) -> Result<u64, StoreError> {
    let array = col
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .ok_or_else(|| StoreError::Corrupt(format!("ts {}", col.data_type())))?;
    let value = array.value(row);
    u64::try_from(value).map_err(|err| StoreError::Corrupt(err.to_string()))
}

fn bytes_req(col: &ArrayRef, row: usize) -> Result<Vec<u8>, StoreError> {
    bytes_opt(col, row)?.ok_or_else(|| StoreError::Corrupt("null bytes".into()))
}

fn bytes_opt(col: &ArrayRef, row: usize) -> Result<Option<Vec<u8>>, StoreError> {
    if col.is_null(row) {
        return Ok(None);
    }
    let array = col
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| StoreError::Corrupt(format!("bytes {}", col.data_type())))?;
    Ok(Some(array.value(row).to_vec()))
}

fn as_list(col: &ArrayRef) -> Result<&ListArray, StoreError> {
    col.as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| StoreError::Corrupt(format!("list {}", col.data_type())))
}

fn hash_list(col: &ArrayRef, row: usize) -> Result<Option<Vec<[u8; 16]>>, StoreError> {
    if col.is_null(row) {
        return Ok(None);
    }
    let list = as_list(col)?;
    let values = list.value(row);
    let bins = values
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .ok_or_else(|| StoreError::Corrupt("hash list values".into()))?;
    let mut out = Vec::with_capacity(bins.len());
    for index in 0..bins.len() {
        let mut hash = [0u8; 16];
        hash.copy_from_slice(bins.value(index));
        out.push(hash);
    }
    Ok(Some(out))
}
