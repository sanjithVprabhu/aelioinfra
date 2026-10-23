//! One read-only statement against the spans table. The parser walks the AST,
//! so a leading SELECT does not make a later DDL or file scan legal.

use std::ops::ControlFlow;
use std::sync::Arc;

use arrow::array::{Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;

use datafusion::sql::parser::{DFParser, Statement as DFStatement};
use infra_model::SpanRecord;
use sqlparser::ast::{
    Expr, ObjectName, ObjectNamePart, Query, Statement, TableFactor, Visit, Visitor,
};

use crate::QueryError;
use crate::budget::{ExecBudget, budget_error, limited_context};
use crate::spans::ScopedSpans;

const RESULT_BYTES: u64 = crate::budget::RESULT_BYTES;
const FUNCTIONS: &[&str] = &[
    "count", "sum", "min", "max", "avg", "coalesce", "nullif", "lower", "upper", "cast",
];

#[derive(Clone, Debug)]
pub struct SqlTable {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
}

pub fn arrow_ipc_stream(columns: &[String], rows: &[Vec<String>]) -> Result<Vec<u8>, QueryError> {
    if rows.iter().any(|row| row.len() != columns.len()) {
        return Err(QueryError::Invalid);
    }
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|name| Field::new(name, DataType::Utf8, false))
            .collect::<Vec<_>>(),
    ));
    let arrays = columns
        .iter()
        .enumerate()
        .map(|(index, _)| {
            let values: Vec<&str> = rows.iter().map(|row| row[index].as_str()).collect();
            Arc::new(StringArray::from(values)) as Arc<dyn Array>
        })
        .collect();
    let batch =
        RecordBatch::try_new(Arc::clone(&schema), arrays).map_err(|_| QueryError::Invalid)?;
    let mut writer = StreamWriter::try_new(Vec::new(), &schema).map_err(|_| QueryError::Invalid)?;
    writer.write(&batch).map_err(|_| QueryError::Invalid)?;
    writer.finish().map_err(|_| QueryError::Invalid)?;
    writer.into_inner().map_err(|_| QueryError::Invalid)
}

pub async fn run_spans_sql(spans: &[SpanRecord], sql: &str) -> Result<SqlTable, QueryError> {
    run_spans_sql_within(spans, sql, ExecBudget::standard()).await
}

pub async fn run_spans_sql_within(
    spans: &[SpanRecord],
    sql: &str,
    budget: ExecBudget,
) -> Result<SqlTable, QueryError> {
    run_table_sql(ScopedSpans::from_spans(spans)?, sql, budget).await
}

pub async fn run_batch_sql_within(
    batch: arrow::record_batch::RecordBatch,
    sql: &str,
    budget: ExecBudget,
) -> Result<SqlTable, QueryError> {
    run_table_sql(ScopedSpans::from_batch(batch)?, sql, budget).await
}

async fn run_table_sql(
    table: ScopedSpans,
    sql: &str,
    budget: ExecBudget,
) -> Result<SqlTable, QueryError> {
    if budget.timeout.is_zero() || budget.memory_bytes == 0 {
        return Err(QueryError::BudgetExceeded);
    }
    accept_spans_sql(sql)?;
    let ctx = limited_context(&budget)?;
    ctx.register_table("spans", Arc::new(table))
        .map_err(|_| QueryError::Invalid)?;
    let frame = ctx.sql(sql).await.map_err(budget_error)?;
    let batches = match tokio::time::timeout(budget.timeout, frame.collect()).await {
        Ok(Ok(batches)) => batches,
        Ok(Err(err)) => return Err(budget_error(err)),
        Err(_) => return Err(QueryError::BudgetExceeded),
    };
    let mut columns = Vec::new();
    let mut rows = Vec::new();
    let mut result_bytes = 0u64;
    for batch in batches {
        if columns.is_empty() {
            columns = batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect();
        }
        for row in 0..batch.num_rows() {
            if rows.len() == budget.max_rows.max(1) {
                return Err(QueryError::BudgetExceeded);
            }
            let mut values = Vec::with_capacity(batch.num_columns());
            for column in 0..batch.num_columns() {
                values.push(
                    arrow::util::display::array_value_to_string(batch.column(column), row)
                        .map_err(|_| QueryError::Invalid)?,
                );
            }
            result_bytes =
                result_bytes.saturating_add(values.iter().map(|value| value.len() as u64).sum());
            if result_bytes > RESULT_BYTES {
                return Err(QueryError::BudgetExceeded);
            }
            rows.push(values);
        }
    }
    Ok(SqlTable { columns, rows })
}

pub fn accept_spans_sql(sql: &str) -> Result<(), QueryError> {
    if sql.len() > 4_000 {
        return Err(QueryError::Invalid);
    }
    let statements = DFParser::parse_sql(sql).map_err(|_| QueryError::Invalid)?;
    let mut statements = statements.into_iter();
    let Some(statement) = statements.next() else {
        return Err(QueryError::Invalid);
    };
    if statements.next().is_some() {
        return Err(QueryError::Invalid);
    }
    let DFStatement::Statement(inner) = statement else {
        return Err(QueryError::Invalid);
    };
    let Statement::Query(query) = *inner else {
        return Err(QueryError::Invalid);
    };
    let mut checker = Checker {
        allowed: vec!["spans".into()],
        failed: false,
    };
    if query.visit(&mut checker).is_break() || checker.failed {
        return Err(QueryError::Invalid);
    }
    Ok(())
}

struct Checker {
    allowed: Vec<String>,
    failed: bool,
}

impl Visitor for Checker {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                self.allowed.push(cte.alias.name.value.to_ascii_lowercase());
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_statement(&mut self, statement: &Statement) -> ControlFlow<()> {
        if !matches!(statement, Statement::Query(_)) {
            self.failed = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<()> {
        let Ok(name) = single_name(relation) else {
            self.failed = true;
            return ControlFlow::Break(());
        };
        if !self.allowed.iter().any(|allowed| allowed == &name) {
            self.failed = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
        if let TableFactor::Table { args, version, .. } = factor {
            if args.is_some() || version.is_some() {
                self.failed = true;
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if let Expr::Function(function) = expr {
            let Ok(name) = single_name(&function.name) else {
                self.failed = true;
                return ControlFlow::Break(());
            };
            if !FUNCTIONS.contains(&name.as_str()) {
                self.failed = true;
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }
}

fn single_name(name: &ObjectName) -> Result<String, ()> {
    let [part] = name.0.as_slice() else {
        return Err(());
    };
    let ObjectNamePart::Identifier(ident) = part else {
        return Err(());
    };
    Ok(ident.value.to_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    use arrow::ipc::reader::StreamReader;
    use infra_model::LlmFields;

    fn span(kind: &str) -> SpanRecord {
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
                })
            } else {
                None
            },
            tool: None,
            extra_attributes: vec![],
            source_metadata: vec![],
        }
    }

    #[test]
    fn ddl_and_foreign_tables_are_rejected() {
        assert!(accept_spans_sql("drop table spans").is_err());
        assert!(accept_spans_sql("select * from other").is_err());
        assert!(accept_spans_sql("select * from spans; select * from spans").is_err());
        assert!(accept_spans_sql("select read_parquet('file.parquet')").is_err());
        assert!(accept_spans_sql("select count(*) from spans").is_ok());
    }

    #[tokio::test]
    async fn a_spans_count_matches_the_rows() {
        let spans = vec![span("llm"), span("tool")];
        let table = run_spans_sql(
            &spans,
            "select count(*) as calls from spans where span_kind = 'llm'",
        )
        .await
        .unwrap();
        assert_eq!(table.columns, vec!["calls".to_string()]);
        assert_eq!(table.rows, vec![vec!["1".to_string()]]);
    }

    #[tokio::test]
    async fn a_zero_deadline_is_refused_before_execution() {
        let err = run_spans_sql_within(
            &[span("llm")],
            "select count(*) as calls from spans",
            ExecBudget {
                timeout: std::time::Duration::ZERO,
                ..ExecBudget::standard()
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err, QueryError::BudgetExceeded));
    }

    #[test]
    fn an_arrow_stream_roundtrips_the_table() {
        let bytes = arrow_ipc_stream(&["calls".into()], &[vec!["1".into()]]).unwrap();
        let mut reader = StreamReader::try_new(Cursor::new(bytes), None).unwrap();
        let batch = reader.next().unwrap().unwrap();
        assert_eq!(batch.schema().field(0).name(), "calls");
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(column.value(0), "1");
        assert!(reader.next().is_none());
    }
}
