//! Scoped reads over a catalog snapshot, plus a DataFusion roundtrip.

mod budget;
mod cursor;
mod filter;
mod sealed;
mod series;
mod spans;
mod sql_guard;

use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionContext;
use infra_analytics::{
    Metric, error_rate, latency_p50, latency_summary, llm_calls, token_sum, tool_observations,
};
use infra_model::SpanRecord;
use infra_storage::{Catalog, SnapshotData, StoreError};
use parquet::arrow::ArrowWriter;
use serde::Serialize;

pub use budget::{
    ExecBudget, MemoryLease, QueryMemory, SPILL_GLOBAL, SPILL_PER_QUERY, SpillLease, SpillPool,
    limited_context,
};
pub use cursor::{
    CaseFilter, CasePage, CaseRow, PageRequest, QueryError, SpanPage, SpanPageRequest, page_cases,
    page_spans,
};
pub use filter::{SpanFilter, filter_spans};
pub use sealed::{
    grouped_llm_calls_sealed, grouped_llm_within, run_spans_sql_sealed,
    run_spans_sql_within_sources,
};
pub use series::{OverviewSeries, SeriesError, SeriesRequest, overview_series};
pub use spans::{GroupedCalls, grouped_llm_calls, grouped_llm_calls_within};
pub use sql_guard::{SqlTable, arrow_ipc_stream, run_spans_sql, run_spans_sql_within};

#[derive(Clone, Debug, Serialize)]
pub struct Overview {
    pub llm_calls: Metric,
    pub tool_observations: Metric,
    pub error_rate: Metric,
    pub output_tokens: Metric,
    pub latency_p50: Metric,
    pub latency_p95: Metric,
    pub catalog_generation: String,
    pub accepted_watermark: String,
    pub series: Vec<OverviewSeries>,
}

pub fn overview(snapshot: &SnapshotData) -> Overview {
    let mut llm = 0u64;
    let mut tools = 0u64;
    let mut errors = 0u64;
    let mut out_sum = 0u64;
    let mut out_known = 0u64;
    for span in &snapshot.spans {
        if span.span_kind == "llm" {
            llm += 1;
            if span.status_code == 2 {
                errors += 1;
            }
            if let Some(n) = span.llm.as_ref().and_then(|l| l.output_tokens) {
                out_sum += n;
                out_known += 1;
            }
        } else if span.span_kind == "tool" {
            tools += 1;
        }
    }
    let samples = measured_llm_ms(&snapshot.spans);
    Overview {
        llm_calls: llm_calls(llm),
        tool_observations: tool_observations(tools),
        error_rate: error_rate(errors, llm),
        output_tokens: token_sum(out_sum, out_known, llm),
        latency_p50: latency_p50(&samples),
        latency_p95: latency_summary(&samples),
        catalog_generation: snapshot.generation.to_string(),
        accepted_watermark: snapshot.accepted_seq.to_string(),
        series: Vec::new(),
    }
}

fn measured_llm_ms(spans: &[SpanRecord]) -> Vec<f64> {
    spans
        .iter()
        .filter(|span| {
            span.span_kind == "llm"
                && span.timing_source == "measured"
                && span.end_ns >= span.start_ns
        })
        .map(|span| (span.end_ns - span.start_ns) as f64 / 1_000_000.0)
        .collect()
}

pub fn spans_for_case(
    snapshot: &SnapshotData,
    namespace: &[u8; 16],
    case_id: &[u8; 16],
) -> Vec<SpanRecord> {
    let mut rows: Vec<_> = snapshot
        .spans
        .iter()
        .filter(|s| &s.namespace_id == namespace && &s.trace_id == case_id)
        .cloned()
        .collect();
    rows.sort_by_key(|s| (s.start_ns, s.span_id));
    rows
}

pub fn load_overview(catalog: &Catalog, namespaces: &[[u8; 16]]) -> Result<Overview, StoreError> {
    let snap = catalog.snapshot(namespaces)?;
    let mut view = overview(&snap);
    if !namespaces.is_empty() {
        let mut llm = 0u64;
        for namespace in namespaces {
            llm += catalog.exact_llm_calls(&snap, namespace)?;
        }
        view.llm_calls = llm_calls(llm);
    }
    Ok(view)
}

pub async fn datafusion_roundtrip(path: &std::path::Path) -> datafusion::error::Result<i64> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("n", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["a", "b"])),
            Arc::new(Int64Array::from(vec![1, 2])),
        ],
    )
    .expect("batch");
    let file = std::fs::File::create(path).expect("create");
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).expect("writer");
    writer.write(&batch).expect("write");
    writer.close().expect("close");
    let ctx = SessionContext::new();
    ctx.register_parquet("t", path.to_str().unwrap(), Default::default())
        .await?;
    let df = ctx.sql("select sum(n) as s from t").await?;
    let batches = df.collect().await?;
    let col = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("sum");
    Ok(col.value(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn arrow_parquet_datafusion_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.parquet");
        let sum = datafusion_roundtrip(&path).await.unwrap();
        assert_eq!(sum, 3);
    }
}
