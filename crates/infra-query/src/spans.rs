//! Scoped span table. Equality filters on string columns are applied in `scan`
//! and checked against a full in-memory scan.

use std::sync::Arc;

use arrow::array::{Array, BooleanArray, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use async_trait::async_trait;
use datafusion::catalog::TableProvider;
use datafusion::common::{Column, ScalarValue};
use datafusion::datasource::MemTable;
use datafusion::logical_expr::{
    BinaryExpr, Expr, Operator, TableProviderFilterPushDown, TableType,
};
use infra_model::SpanRecord;

use crate::QueryError;
use crate::budget::{ExecBudget, budget_error, limited_context};

#[derive(Clone, Debug)]
pub struct GroupedCalls {
    pub request_model: String,
    pub llm_calls: i64,
    pub errors: i64,
    pub known_output_tokens: Option<i64>,
    pub output_known_n: i64,
}

#[derive(Debug)]
pub struct ScopedSpans {
    batch: RecordBatch,
}

impl ScopedSpans {
    pub fn from_spans(spans: &[SpanRecord]) -> Result<Self, QueryError> {
        Self::from_batch(span_batch(spans)?)
    }

    pub fn from_batch(batch: RecordBatch) -> Result<Self, QueryError> {
        for name in ["span_kind", "status_code", "request_model", "output_tokens"] {
            batch
                .schema()
                .index_of(name)
                .map_err(|_| QueryError::Invalid)?;
        }
        Ok(Self { batch })
    }

    pub fn matching_rows(&self, column: &str, value: &str) -> Result<usize, QueryError> {
        Ok(apply_eq(&self.batch, column, value)?.num_rows())
    }
}

pub async fn grouped_llm_calls(spans: &[SpanRecord]) -> Result<Vec<GroupedCalls>, QueryError> {
    grouped_from_table(ScopedSpans::from_spans(spans)?).await
}

pub async fn grouped_llm_calls_within(
    spans: &[SpanRecord],
    budget: ExecBudget,
) -> Result<Vec<GroupedCalls>, QueryError> {
    grouped_from_table_within(ScopedSpans::from_spans(spans)?, budget).await
}

pub async fn grouped_from_table(table: ScopedSpans) -> Result<Vec<GroupedCalls>, QueryError> {
    grouped_from_table_within(table, ExecBudget::standard()).await
}

pub async fn grouped_from_table_within(
    table: ScopedSpans,
    budget: ExecBudget,
) -> Result<Vec<GroupedCalls>, QueryError> {
    if budget.timeout.is_zero() || budget.memory_bytes == 0 {
        return Err(QueryError::BudgetExceeded);
    }
    let reference = table.matching_rows("span_kind", "llm")?;
    let ctx = limited_context(&budget)?;
    ctx.register_table("spans", Arc::new(table))
        .map_err(|_| QueryError::Invalid)?;
    let df = ctx
        .sql(
            "SELECT request_model, \
                    COUNT(*) AS llm_calls, \
                    SUM(CASE WHEN status_code = 2 THEN 1 ELSE 0 END) AS errors, \
                    SUM(output_tokens) AS known_output_tokens, \
                    COUNT(output_tokens) AS output_known_n \
             FROM spans \
             WHERE span_kind = 'llm' \
             GROUP BY request_model \
             ORDER BY request_model",
        )
        .await
        .map_err(budget_error)?;
    let batches = match tokio::time::timeout(budget.timeout, df.collect()).await {
        Ok(Ok(batches)) => batches,
        Ok(Err(err)) => return Err(budget_error(err)),
        Err(_) => return Err(QueryError::BudgetExceeded),
    };
    let mut rows = Vec::new();
    let mut calls = 0i64;
    for batch in batches {
        let models = utf8_col(&batch, "request_model")?;
        let llm_calls = i64_col(&batch, "llm_calls")?;
        let errors = i64_col(&batch, "errors")?;
        let known = optional_i64_col(&batch, "known_output_tokens")?;
        let known_n = i64_col(&batch, "output_known_n")?;
        for row in 0..batch.num_rows() {
            let llm_calls = llm_calls.value(row);
            calls += llm_calls;
            rows.push(GroupedCalls {
                request_model: if models.is_valid(row) {
                    models.value(row).to_string()
                } else {
                    String::new()
                },
                llm_calls,
                errors: errors.value(row),
                known_output_tokens: if known.is_valid(row) {
                    Some(known.value(row))
                } else {
                    None
                },
                output_known_n: known_n.value(row),
            });
        }
    }
    if calls as usize != reference {
        return Err(QueryError::Invalid);
    }
    Ok(rows)
}

fn span_batch(spans: &[SpanRecord]) -> Result<RecordBatch, QueryError> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("span_kind", DataType::Utf8, false),
        Field::new("status_code", DataType::Int64, false),
        Field::new("start_ns", DataType::Int64, false),
        Field::new("llm_provider", DataType::Utf8, true),
        Field::new("request_model", DataType::Utf8, true),
        Field::new("output_tokens", DataType::Int64, true),
    ]));
    let mut kinds = Vec::with_capacity(spans.len());
    let mut status = Vec::with_capacity(spans.len());
    let mut starts = Vec::with_capacity(spans.len());
    let mut providers = Vec::with_capacity(spans.len());
    let mut models = Vec::with_capacity(spans.len());
    let mut outputs = Vec::with_capacity(spans.len());
    for span in spans {
        kinds.push(span.span_kind.as_str());
        status.push(i64::from(span.status_code));
        starts.push(i64::try_from(span.start_ns).map_err(|_| QueryError::Invalid)?);
        match &span.llm {
            Some(llm) => {
                providers.push(Some(llm.provider.as_str()));
                models.push(Some(llm.request_model.as_str()));
                outputs.push(llm.output_tokens.and_then(|n| i64::try_from(n).ok()));
            }
            None => {
                providers.push(None);
                models.push(None);
                outputs.push(None);
            }
        }
    }
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(kinds)),
            Arc::new(Int64Array::from(status)),
            Arc::new(Int64Array::from(starts)),
            Arc::new(StringArray::from(providers)),
            Arc::new(StringArray::from(models)),
            Arc::new(Int64Array::from(outputs)),
        ],
    )
    .map_err(|_| QueryError::Invalid)
}

fn apply_eq(batch: &RecordBatch, column: &str, value: &str) -> Result<RecordBatch, QueryError> {
    let idx = batch
        .schema()
        .index_of(column)
        .map_err(|_| QueryError::Invalid)?;
    let Some(values) = batch.column(idx).as_any().downcast_ref::<StringArray>() else {
        return Err(QueryError::Invalid);
    };
    let mask: BooleanArray = (0..values.len())
        .map(|row| Some(values.is_valid(row) && values.value(row) == value))
        .collect();
    arrow::compute::filter_record_batch(batch, &mask).map_err(|_| QueryError::Invalid)
}

fn eq_utf8(expr: &Expr) -> Option<(String, String)> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr else {
        return None;
    };
    if *op != Operator::Eq {
        return None;
    }
    let Expr::Column(Column { name, .. }) = left.as_ref() else {
        return None;
    };
    let Expr::Literal(ScalarValue::Utf8(Some(value)), _) = right.as_ref() else {
        return None;
    };
    Some((name.clone(), value.clone()))
}

fn utf8_col<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray, QueryError> {
    let idx = batch
        .schema()
        .index_of(name)
        .map_err(|_| QueryError::Invalid)?;
    batch
        .column(idx)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or(QueryError::Invalid)
}

fn i64_col<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int64Array, QueryError> {
    let idx = batch
        .schema()
        .index_of(name)
        .map_err(|_| QueryError::Invalid)?;
    batch
        .column(idx)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or(QueryError::Invalid)
}

fn optional_i64_col<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int64Array, QueryError> {
    i64_col(batch, name)
}

#[async_trait]
impl TableProvider for ScopedSpans {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.batch.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|expr| match eq_utf8(expr) {
                Some((column, _))
                    if matches!(
                        column.as_str(),
                        "span_kind" | "llm_provider" | "request_model"
                    ) =>
                {
                    TableProviderFilterPushDown::Exact
                }
                _ => TableProviderFilterPushDown::Unsupported,
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let mut batch = self.batch.clone();
        for expr in filters {
            if let Some((column, value)) = eq_utf8(expr) {
                batch = apply_eq(&batch, &column, &value)
                    .map_err(|err| datafusion::error::DataFusionError::Plan(err.to_string()))?;
            }
        }
        if let Some(projection) = projection {
            batch = batch.project(projection).map_err(|err| {
                datafusion::error::DataFusionError::ArrowError(Box::new(err), None)
            })?;
        }
        let table = MemTable::try_new(batch.schema(), vec![vec![batch]])?;
        table.scan(state, None, &[], limit).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use infra_model::LlmFields;

    fn span(kind: &str, model: &str, status: i8, output: Option<u64>) -> SpanRecord {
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
            status_code: status,
            status_message: None,
            start_ns: 10,
            end_ns: 20,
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
            llm: if kind == "llm" {
                Some(LlmFields {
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
                    output_tokens: output,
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

    #[tokio::test]
    async fn pushed_filter_matches_the_reference_scan() {
        let spans = vec![
            span("llm", "gpt", 0, Some(4)),
            span("tool", "other", 0, None),
            span("llm", "gpt", 2, None),
        ];
        let table = ScopedSpans::from_spans(&spans).unwrap();
        let reference = table.matching_rows("span_kind", "llm").unwrap();
        assert_eq!(reference, 2);
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::new_unqualified("span_kind"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(ScalarValue::Utf8(Some("llm".into())), None)),
        });
        let support = table.supports_filters_pushdown(&[&expr]).unwrap();
        assert_eq!(support, vec![TableProviderFilterPushDown::Exact]);
        let grouped = grouped_llm_calls(&spans).await.unwrap();
        assert_eq!(grouped.len(), 1);
        assert_eq!(grouped[0].request_model, "gpt");
        assert_eq!(grouped[0].llm_calls as usize, reference);
        assert_eq!(grouped[0].errors, 1);
        assert_eq!(grouped[0].known_output_tokens, Some(4));
        assert_eq!(grouped[0].output_known_n, 1);
    }
}
