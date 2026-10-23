//! Analyst columns read from sealed span Parquet, plus unpublished inbox rows.
//! A trace bloom that cannot contain the requested trace skips that file.

use std::path::Path;
use std::sync::Arc;

use arrow::array::{
    Array, FixedSizeBinaryArray, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use arrow::datatypes::{DataType, Field, Schema};
use infra_model::SpanRecord;
use infra_storage::{SpanSources, trace_bloom_may_contain};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::budget::ExecBudget;
use crate::spans::{ScopedSpans, grouped_from_table_within};
use crate::sql_guard::run_batch_sql_within;
use crate::{QueryError, SqlTable};

const COLUMNS: [&str; 8] = [
    "namespace_id",
    "trace_id",
    "start_ns",
    "span_kind",
    "status_code",
    "llm_provider",
    "request_model",
    "output_tokens",
];

pub async fn grouped_llm_calls_sealed(
    sources: &SpanSources,
    namespaces: &[[u8; 16]],
) -> Result<Vec<crate::GroupedCalls>, QueryError> {
    grouped_llm_within(sources, namespaces, ExecBudget::standard()).await
}

pub async fn grouped_llm_within(
    sources: &SpanSources,
    namespaces: &[[u8; 16]],
    budget: ExecBudget,
) -> Result<Vec<crate::GroupedCalls>, QueryError> {
    let batch = sealed_batch(sources, namespaces, None)?;
    grouped_from_table_within(ScopedSpans::from_batch(batch)?, budget).await
}

pub async fn run_spans_sql_sealed(
    sources: &SpanSources,
    namespaces: &[[u8; 16]],
    sql: &str,
) -> Result<SqlTable, QueryError> {
    run_spans_sql_within_sources(sources, namespaces, sql, ExecBudget::standard()).await
}

pub async fn run_spans_sql_within_sources(
    sources: &SpanSources,
    namespaces: &[[u8; 16]],
    sql: &str,
    budget: ExecBudget,
) -> Result<SqlTable, QueryError> {
    let batch = sealed_batch(sources, namespaces, None)?;
    run_batch_sql_within(batch, sql, budget).await
}

pub fn sealed_batch(
    sources: &SpanSources,
    namespaces: &[[u8; 16]],
    trace_id: Option<[u8; 16]>,
) -> Result<RecordBatch, QueryError> {
    let mut kinds = Vec::new();
    let mut status = Vec::new();
    let mut starts = Vec::new();
    let mut providers = Vec::new();
    let mut models = Vec::new();
    let mut outputs = Vec::new();
    for path in &sources.paths {
        if let Some(trace) = trace_id {
            if matches!(
                trace_bloom_may_contain(path, &trace).map_err(|_| QueryError::Invalid)?,
                Some(false)
            ) {
                continue;
            }
        }
        append_file(
            &mut kinds,
            &mut status,
            &mut starts,
            &mut providers,
            &mut models,
            &mut outputs,
            path,
            namespaces,
            sources,
            trace_id,
        )?;
    }
    for span in &sources.inbox {
        if !row_visible(
            span.namespace_id.as_slice(),
            span.trace_id.as_slice(),
            span.start_ns,
            namespaces,
            sources,
            trace_id,
        ) {
            continue;
        }
        push_span(
            &mut kinds,
            &mut status,
            &mut starts,
            &mut providers,
            &mut models,
            &mut outputs,
            span,
        )?;
    }
    analyst_batch(&kinds, &status, &starts, &providers, &models, &outputs)
}

fn append_file(
    kinds: &mut Vec<String>,
    status: &mut Vec<i64>,
    starts: &mut Vec<i64>,
    providers: &mut Vec<Option<String>>,
    models: &mut Vec<Option<String>>,
    outputs: &mut Vec<Option<i64>>,
    path: &Path,
    namespaces: &[[u8; 16]],
    sources: &SpanSources,
    trace_id: Option<[u8; 16]>,
) -> Result<(), QueryError> {
    let file = std::fs::File::open(path).map_err(|_| QueryError::Invalid)?;
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(file).map_err(|_| QueryError::Invalid)?;
    let schema = builder.schema().clone();
    let mut indices = Vec::with_capacity(COLUMNS.len());
    for name in COLUMNS {
        indices.push(schema.index_of(name).map_err(|_| QueryError::Invalid)?);
    }
    let mask = ProjectionMask::roots(builder.parquet_schema(), indices);
    let reader = builder
        .with_projection(mask)
        .build()
        .map_err(|_| QueryError::Invalid)?;
    for batch in reader {
        let batch = batch.map_err(|_| QueryError::Invalid)?;
        let namespaces_col = fixed_binary(&batch, "namespace_id")?;
        let traces = fixed_binary(&batch, "trace_id")?;
        let starts_col = u64_column(&batch, "start_ns")?;
        let span_kinds = utf8_column(&batch, "span_kind")?;
        let codes = i64_column(&batch, "status_code")?;
        let llm_providers = utf8_column(&batch, "llm_provider")?;
        let request_models = utf8_column(&batch, "request_model")?;
        let tokens = i64_column(&batch, "output_tokens")?;
        for row in 0..batch.num_rows() {
            let start_ns = starts_col.value(row);
            if !row_visible(
                namespaces_col.value(row),
                traces.value(row),
                start_ns,
                namespaces,
                sources,
                trace_id,
            ) {
                continue;
            }
            kinds.push(span_kinds.value(row).to_string());
            status.push(codes.value(row));
            starts.push(i64::try_from(start_ns).map_err(|_| QueryError::Invalid)?);
            providers.push(optional_text(&llm_providers, row));
            models.push(optional_text(&request_models, row));
            outputs.push(if tokens.is_valid(row) {
                Some(tokens.value(row))
            } else {
                None
            });
        }
    }
    Ok(())
}

fn optional_text(values: &StringArray, row: usize) -> Option<String> {
    if values.is_valid(row) {
        Some(values.value(row).to_string())
    } else {
        None
    }
}

fn row_visible(
    namespace: &[u8],
    trace: &[u8],
    start_ns: u64,
    namespaces: &[[u8; 16]],
    sources: &SpanSources,
    trace_id: Option<[u8; 16]>,
) -> bool {
    if !namespaces.is_empty() && !namespaces.iter().any(|id| id.as_slice() == namespace) {
        return false;
    }
    if sources
        .hidden
        .iter()
        .any(|(ns, case)| ns.as_slice() == namespace && case.as_slice() == trace)
    {
        return false;
    }
    if let Some(trace_id) = trace_id {
        if trace != trace_id.as_slice() {
            return false;
        }
    }
    within_facts(start_ns, sources.facts_days, sources.now_ns)
}

fn within_facts(start_ns: u64, facts_days: u64, now: u64) -> bool {
    if facts_days == 0 {
        return true;
    }
    let window = facts_days
        .saturating_mul(86_400)
        .saturating_mul(1_000_000_000);
    start_ns.saturating_add(window) >= now
}

fn push_span(
    kinds: &mut Vec<String>,
    status: &mut Vec<i64>,
    starts: &mut Vec<i64>,
    providers: &mut Vec<Option<String>>,
    models: &mut Vec<Option<String>>,
    outputs: &mut Vec<Option<i64>>,
    span: &SpanRecord,
) -> Result<(), QueryError> {
    kinds.push(span.span_kind.clone());
    status.push(i64::from(span.status_code));
    starts.push(i64::try_from(span.start_ns).map_err(|_| QueryError::Invalid)?);
    match &span.llm {
        Some(llm) => {
            providers.push(Some(llm.provider.clone()));
            models.push(Some(llm.request_model.clone()));
            outputs.push(
                llm.output_tokens
                    .and_then(|count| i64::try_from(count).ok()),
            );
        }
        None => {
            providers.push(None);
            models.push(None);
            outputs.push(None);
        }
    }
    Ok(())
}

fn analyst_batch(
    kinds: &[String],
    status: &[i64],
    starts: &[i64],
    providers: &[Option<String>],
    models: &[Option<String>],
    outputs: &[Option<i64>],
) -> Result<RecordBatch, QueryError> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("span_kind", DataType::Utf8, false),
        Field::new("status_code", DataType::Int64, false),
        Field::new("start_ns", DataType::Int64, false),
        Field::new("llm_provider", DataType::Utf8, true),
        Field::new("request_model", DataType::Utf8, true),
        Field::new("output_tokens", DataType::Int64, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(kinds.to_vec())),
            Arc::new(Int64Array::from(status.to_vec())),
            Arc::new(Int64Array::from(starts.to_vec())),
            Arc::new(StringArray::from(providers.to_vec())),
            Arc::new(StringArray::from(models.to_vec())),
            Arc::new(Int64Array::from(outputs.to_vec())),
        ],
    )
    .map_err(|_| QueryError::Invalid)
}

fn fixed_binary<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<&'a FixedSizeBinaryArray, QueryError> {
    let column = column(batch, name)?;
    column
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .ok_or(QueryError::Invalid)
}

fn utf8_column(batch: &RecordBatch, name: &str) -> Result<StringArray, QueryError> {
    let casted = arrow::compute::cast(column(batch, name)?, &DataType::Utf8)
        .map_err(|_| QueryError::Invalid)?;
    let Some(values) = casted.as_any().downcast_ref::<StringArray>() else {
        return Err(QueryError::Invalid);
    };
    Ok(values.clone())
}

fn i64_column(batch: &RecordBatch, name: &str) -> Result<Int64Array, QueryError> {
    let casted = arrow::compute::cast(column(batch, name)?, &DataType::Int64)
        .map_err(|_| QueryError::Invalid)?;
    let Some(values) = casted.as_any().downcast_ref::<Int64Array>() else {
        return Err(QueryError::Invalid);
    };
    Ok(values.clone())
}

fn u64_column(batch: &RecordBatch, name: &str) -> Result<UInt64Array, QueryError> {
    let casted = arrow::compute::cast(column(batch, name)?, &DataType::UInt64)
        .map_err(|_| QueryError::Invalid)?;
    let Some(values) = casted.as_any().downcast_ref::<UInt64Array>() else {
        return Err(QueryError::Invalid);
    };
    Ok(values.clone())
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a dyn Array, QueryError> {
    let index = batch
        .schema()
        .index_of(name)
        .map_err(|_| QueryError::Invalid)?;
    Ok(batch.column(index).as_ref())
}

#[cfg(test)]
mod tests {
    use super::*;
    use infra_model::LlmFields;
    use infra_storage::write_sealed;

    fn span(trace: [u8; 16], model: &str) -> SpanRecord {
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
            trace_id: trace,
            span_id: [4; 8],
            span_name: "chat".into(),
            otel_kind: 1,
            status_code: 0,
            status_message: None,
            start_ns: 60_000_000_000,
            end_ns: 60_000_000_010,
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
            llm: Some(LlmFields {
                provider: "openai".into(),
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
                output_tokens: Some(4),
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

    fn sources(root: &Path, paths: Vec<std::path::PathBuf>) -> SpanSources {
        let _ = root;
        SpanSources {
            paths,
            inbox: vec![span([7; 16], "inbox-model")],
            hidden: Vec::new(),
            facts_days: 0,
            now_ns: 1,
        }
    }

    #[tokio::test]
    async fn sealed_parquet_matches_the_memory_scan_and_a_bloom_miss_is_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let kept = span([9; 16], "gpt");
        let other = span([8; 16], "other");
        let first = write_sealed(dir.path(), "shard", &[(1, kept.clone())], &[], &[]).unwrap();
        let second = write_sealed(dir.path(), "shard", &[(2, other.clone())], &[], &[]).unwrap();
        let kept_path = dir.path().join(&first[0].rec.object_key);
        let other_path = dir.path().join(&second[0].rec.object_key);
        assert_eq!(
            trace_bloom_may_contain(&other_path, &[9; 16]).unwrap(),
            Some(false)
        );
        let scanned = sources(dir.path(), vec![kept_path, other_path.clone()]);
        let visible = sealed_batch(&scanned, &[[1; 16]], Some([9; 16])).unwrap();
        let grouped = crate::spans::grouped_from_table(ScopedSpans::from_batch(visible).unwrap())
            .await
            .unwrap();
        assert_eq!(grouped.len(), 1);
        assert_eq!(grouped[0].request_model, "gpt");
        assert_eq!(grouped[0].known_output_tokens, Some(4));
        let reference = crate::grouped_llm_calls(&[kept, scanned.inbox[0].clone()])
            .await
            .unwrap();
        let reference_gpt = reference
            .iter()
            .find(|row| row.request_model == "gpt")
            .unwrap();
        assert_eq!(grouped[0].llm_calls, reference_gpt.llm_calls);
        let pruned = sealed_batch(
            &sources(dir.path(), vec![other_path]),
            &[[1; 16]],
            Some([9; 16]),
        )
        .unwrap();
        assert_eq!(pruned.num_rows(), 0);
    }
}
