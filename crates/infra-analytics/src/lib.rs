//! Evidence-aware metrics, pricing, case rollups, and graphs.

mod coverage;
mod graph;
mod histogram;
mod metrics;
mod pricing;
mod tools;
mod usage;
mod variant;

pub use coverage::{content_coverage, reference_counts, ContentCoverage, ContentHit, ReferenceCounts, StoredRef};
pub use graph::{build_graph, GraphEdge, GraphNode, ObservationGraph};
pub use variant::{canonical_form, observation_variant, CanonicalForm, ObservationVariant};
pub use histogram::{empty_buckets, histogram_upper_ms, merge_buckets, observe_ms, HISTOGRAM_BUCKETS};
pub use metrics::{error_rate, latency_p50, latency_summary, llm_calls, Metric, token_sum, tool_observations};
pub use pricing::{price_span, RateCard, PricedSpan};
pub use tools::{tool_activity, ToolReport, ToolRequester};
pub use usage::{model_usage, UsageReport};
