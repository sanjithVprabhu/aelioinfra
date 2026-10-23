use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use infra_contract::RejectCode;
use infra_model::Config;
use infra_storage::{Catalog, RecordOutcome};

use crate::admission::{Admission, QuerySlots};
use crate::writer::Writer;

#[derive(Clone)]
pub struct AppState {
    pub config: Config,
    pub catalog: Arc<Catalog>,
    pub writer: Writer,
    pub ops: Arc<OpsCounters>,
    pub started: Instant,
    pub ready_seconds: Arc<OnceLock<f64>>,
    pub draining: Arc<AtomicBool>,
    pub admission: Arc<Admission>,
    pub queries: Arc<QuerySlots>,
    pub query_memory: Arc<infra_query::QueryMemory>,
    pub query_spill: Arc<infra_query::SpillPool>,
}

#[derive(Default)]
pub struct OpsCounters {
    pub trace_requests_ok: AtomicU64,
    pub trace_accepted: AtomicU64,
    pub trace_duplicate: AtomicU64,
    pub trace_rejected: AtomicU64,
    pub log_requests_ok: AtomicU64,
    pub log_accepted: AtomicU64,
    pub log_duplicate: AtomicU64,
    pub log_rejected: AtomicU64,
    pub trace_refused: AtomicU64,
    pub log_refused: AtomicU64,
    rejections: [AtomicU64; 12],
    request_traces: Histogram,
    request_logs: Histogram,
    commit: Histogram,
    publication: Histogram,
    query_overview: Histogram,
    query_cases: Histogram,
    query_query: Histogram,
    publication_fail_seal: AtomicU64,
    publication_fail_l1: AtomicU64,
    publication_fail_l2: AtomicU64,
    publication_fail_replay: AtomicU64,
    publication_fail_scrub: AtomicU64,
    publication_fail_backup: AtomicU64,
}

impl OpsCounters {
    pub fn note_ok(&self, traces: bool, outcomes: &[RecordOutcome], rejected_before: u64) {
        let requests = if traces {
            &self.trace_requests_ok
        } else {
            &self.log_requests_ok
        };
        requests.fetch_add(1, Ordering::Relaxed);
        let (accepted, duplicate, rejected) = if traces {
            (
                &self.trace_accepted,
                &self.trace_duplicate,
                &self.trace_rejected,
            )
        } else {
            (&self.log_accepted, &self.log_duplicate, &self.log_rejected)
        };
        for outcome in outcomes {
            match outcome {
                RecordOutcome::Accepted => accepted.fetch_add(1, Ordering::Relaxed),
                RecordOutcome::Duplicate => duplicate.fetch_add(1, Ordering::Relaxed),
                RecordOutcome::Rejected(_) => rejected.fetch_add(1, Ordering::Relaxed),
            };
        }
        rejected.fetch_add(rejected_before, Ordering::Relaxed);
    }

    pub fn note_refused(&self, traces: bool) {
        let counter = if traces {
            &self.trace_refused
        } else {
            &self.log_refused
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn ingest_counts(&self) -> IngestCounts {
        IngestCounts {
            traces_accepted: self.trace_accepted.load(Ordering::Relaxed),
            traces_duplicate: self.trace_duplicate.load(Ordering::Relaxed),
            traces_rejected: self.trace_rejected.load(Ordering::Relaxed),
            traces_refused: self.trace_refused.load(Ordering::Relaxed),
            logs_accepted: self.log_accepted.load(Ordering::Relaxed),
            logs_duplicate: self.log_duplicate.load(Ordering::Relaxed),
            logs_rejected: self.log_rejected.load(Ordering::Relaxed),
            logs_refused: self.log_refused.load(Ordering::Relaxed),
            rejections: REJECTION_CODES
                .iter()
                .enumerate()
                .map(|(index, code)| (*code, self.rejections[index].load(Ordering::Relaxed)))
                .collect(),
        }
    }

    pub fn note_rejections(&self, counts: &[(RejectCode, u32)]) {
        for (code, n) in counts {
            self.rejections[rejection_index(*code)].fetch_add(u64::from(*n), Ordering::Relaxed);
        }
    }

    pub fn observe_request(&self, traces: bool, seconds: f64) {
        if traces {
            self.request_traces.observe(seconds);
        } else {
            self.request_logs.observe(seconds);
        }
    }

    pub fn observe_commit(&self, seconds: f64) {
        self.commit.observe(seconds);
    }

    pub fn observe_publication(&self, seconds: f64) {
        self.publication.observe(seconds);
    }

    pub fn note_publication_failure(&self, stage: &str) {
        let counter = match stage {
            "seal" => &self.publication_fail_seal,
            "l1" => &self.publication_fail_l1,
            "l2" => &self.publication_fail_l2,
            "replay" => &self.publication_fail_replay,
            "scrub" => &self.publication_fail_scrub,
            "backup" => &self.publication_fail_backup,
            _ => return,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn observe_query(&self, endpoint: &str, seconds: f64) {
        match endpoint {
            "overview" => self.query_overview.observe(seconds),
            "cases" => self.query_cases.observe(seconds),
            "query" => self.query_query.observe(seconds),
            _ => {}
        }
    }

    pub fn render(&self, gauges: &StoreGauges) -> String {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        format!(
            "# TYPE aelioinfra_ingest_requests_total counter\n\
aelioinfra_ingest_requests_total{{signal=\"traces\",status=\"ok\"}} {traces_ok}\n\
aelioinfra_ingest_requests_total{{signal=\"logs\",status=\"ok\"}} {logs_ok}\n\
# TYPE aelioinfra_ingest_records_total counter\n\
aelioinfra_ingest_records_total{{signal=\"traces\",outcome=\"accepted\"}} {traces_accepted}\n\
aelioinfra_ingest_records_total{{signal=\"traces\",outcome=\"duplicate\"}} {traces_duplicate}\n\
aelioinfra_ingest_records_total{{signal=\"traces\",outcome=\"rejected\"}} {traces_rejected}\n\
aelioinfra_ingest_records_total{{signal=\"logs\",outcome=\"accepted\"}} {logs_accepted}\n\
aelioinfra_ingest_records_total{{signal=\"logs\",outcome=\"duplicate\"}} {logs_duplicate}\n\
aelioinfra_ingest_records_total{{signal=\"logs\",outcome=\"rejected\"}} {logs_rejected}\n\
aelioinfra_ingest_records_total{{signal=\"traces\",outcome=\"refused\"}} {traces_refused}\n\
aelioinfra_ingest_records_total{{signal=\"logs\",outcome=\"refused\"}} {logs_refused}\n\
# TYPE aelioinfra_ingest_rejections_total counter\n\
{rejections}\
{publication_failures}\
# TYPE aelioinfra_segments gauge\n\
aelioinfra_segments{{table=\"all\",level=\"0\"}} {l0}\n\
aelioinfra_segments{{table=\"all\",level=\"1\"}} {l1}\n\
aelioinfra_segments{{table=\"all\",level=\"2\"}} {l2}\n\
# TYPE aelioinfra_inbox_rows gauge\n\
aelioinfra_inbox_rows{{table=\"spans\"}} {inbox_spans}\n\
aelioinfra_inbox_rows{{table=\"contents\"}} {inbox_contents}\n\
aelioinfra_inbox_rows{{table=\"observations\"}} {inbox_observations}\n\
# TYPE aelioinfra_catalog_bytes gauge\n\
aelioinfra_catalog_bytes {catalog_bytes}\n\
# TYPE aelioinfra_inbox_bytes gauge\n\
aelioinfra_inbox_bytes {inbox_bytes}\n\
# TYPE aelioinfra_index_lag_generations gauge\n\
aelioinfra_index_lag_generations {index_lag}\n\
{optional}\
{histograms}",
            traces_ok = load(&self.trace_requests_ok),
            logs_ok = load(&self.log_requests_ok),
            traces_accepted = load(&self.trace_accepted),
            traces_duplicate = load(&self.trace_duplicate),
            traces_rejected = load(&self.trace_rejected),
            logs_accepted = load(&self.log_accepted),
            logs_duplicate = load(&self.log_duplicate),
            logs_rejected = load(&self.log_rejected),
            traces_refused = load(&self.trace_refused),
            logs_refused = load(&self.log_refused),
            rejections = self.render_rejections(),
            publication_failures = self.render_publication_failures(),
            l0 = gauges.levels.0,
            l1 = gauges.levels.1,
            l2 = gauges.levels.2,
            inbox_spans = gauges.inbox_spans,
            inbox_contents = gauges.inbox_contents,
            inbox_observations = gauges.inbox_observations,
            catalog_bytes = gauges.catalog_bytes,
            inbox_bytes = gauges.inbox_bytes,
            index_lag = gauges.index_lag_generations,
            optional = render_optional(gauges),
            histograms = self.render_histograms(),
        )
    }

    fn render_rejections(&self) -> String {
        let mut out = String::new();
        for (index, code) in REJECTION_CODES.iter().enumerate() {
            out.push_str(&format!(
                "aelioinfra_ingest_rejections_total{{code=\"{code}\"}} {}\n",
                self.rejections[index].load(Ordering::Relaxed)
            ));
        }
        out
    }

    fn render_publication_failures(&self) -> String {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        format!(
            "# TYPE aelioinfra_publication_failures_total counter\n\
aelioinfra_publication_failures_total{{stage=\"seal\"}} {seal}\n\
aelioinfra_publication_failures_total{{stage=\"l1\"}} {l1}\n\
aelioinfra_publication_failures_total{{stage=\"l2\"}} {l2}\n\
aelioinfra_publication_failures_total{{stage=\"replay\"}} {replay}\n\
aelioinfra_publication_failures_total{{stage=\"scrub\"}} {scrub}\n\
aelioinfra_publication_failures_total{{stage=\"backup\"}} {backup}\n",
            seal = load(&self.publication_fail_seal),
            l1 = load(&self.publication_fail_l1),
            l2 = load(&self.publication_fail_l2),
            replay = load(&self.publication_fail_replay),
            scrub = load(&self.publication_fail_scrub),
            backup = load(&self.publication_fail_backup),
        )
    }

    fn render_histograms(&self) -> String {
        let mut out = String::new();
        self.request_traces.write(
            &mut out,
            "aelioinfra_ingest_request_seconds",
            "signal=\"traces\"",
            true,
        );
        self.request_logs.write(
            &mut out,
            "aelioinfra_ingest_request_seconds",
            "signal=\"logs\"",
            false,
        );
        self.commit
            .write(&mut out, "aelioinfra_ingest_commit_seconds", "", true);
        self.publication.write(
            &mut out,
            "aelioinfra_publication_seconds",
            "stage=\"seal\"",
            true,
        );
        self.query_overview.write(
            &mut out,
            "aelioinfra_query_seconds",
            "endpoint=\"overview\"",
            true,
        );
        self.query_cases.write(
            &mut out,
            "aelioinfra_query_seconds",
            "endpoint=\"cases\"",
            false,
        );
        self.query_query.write(
            &mut out,
            "aelioinfra_query_seconds",
            "endpoint=\"query\"",
            false,
        );
        out
    }
}

pub struct IngestCounts {
    pub traces_accepted: u64,
    pub traces_duplicate: u64,
    pub traces_rejected: u64,
    pub traces_refused: u64,
    pub logs_accepted: u64,
    pub logs_duplicate: u64,
    pub logs_rejected: u64,
    pub logs_refused: u64,
    pub rejections: Vec<(&'static str, u64)>,
}

pub struct StoreGauges {
    pub levels: (u64, u64, u64),
    pub inbox_spans: u64,
    pub inbox_contents: u64,
    pub inbox_observations: u64,
    pub catalog_bytes: u64,
    pub inbox_bytes: u64,
    pub span_oldest_age: Option<u64>,
    pub content_oldest_age: Option<u64>,
    pub observation_oldest_age: Option<u64>,
    pub index_lag_generations: u64,
    pub oldest_snapshot_age: Option<u64>,
    pub disk_free_ratio: Option<f64>,
    pub backup_age: Option<u64>,
    pub recovery_age: Option<u64>,
    pub startup_to_ready: Option<f64>,
}

const BOUNDS: [f64; 11] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

const REJECTION_CODES: [&str; 12] = [
    "schema_version_unsupported",
    "required_field_missing",
    "type_mismatch",
    "enum_invalid",
    "cross_field_invalid",
    "forbidden_attribute",
    "hash_mismatch",
    "canonical_mismatch",
    "limit_exceeded",
    "event_time_out_of_window",
    "span_conflict",
    "content_conflict",
];

fn render_optional(gauges: &StoreGauges) -> String {
    let mut out = String::new();
    let age = |table: &str, value: Option<u64>| {
        value.map(|seconds| {
            format!("aelioinfra_inbox_oldest_age_seconds{{table=\"{table}\"}} {seconds}\n")
        })
    };
    if gauges.span_oldest_age.is_some()
        || gauges.content_oldest_age.is_some()
        || gauges.observation_oldest_age.is_some()
    {
        out.push_str("# TYPE aelioinfra_inbox_oldest_age_seconds gauge\n");
        if let Some(line) = age("spans", gauges.span_oldest_age) {
            out.push_str(&line);
        }
        if let Some(line) = age("contents", gauges.content_oldest_age) {
            out.push_str(&line);
        }
        if let Some(line) = age("observations", gauges.observation_oldest_age) {
            out.push_str(&line);
        }
    }
    if let Some(seconds) = gauges.oldest_snapshot_age {
        out.push_str("# TYPE aelioinfra_oldest_snapshot_age_seconds gauge\n");
        out.push_str(&format!(
            "aelioinfra_oldest_snapshot_age_seconds {seconds}\n"
        ));
    }
    if let Some(ratio) = gauges.disk_free_ratio {
        out.push_str("# TYPE aelioinfra_disk_free_ratio gauge\n");
        out.push_str(&format!("aelioinfra_disk_free_ratio {ratio:.6}\n"));
    }
    if let Some(seconds) = gauges.backup_age {
        out.push_str("# TYPE aelioinfra_backup_age_seconds gauge\n");
        out.push_str(&format!("aelioinfra_backup_age_seconds {seconds}\n"));
    }
    if let Some(seconds) = gauges.recovery_age {
        out.push_str("# TYPE aelioinfra_remote_recovery_point_age_seconds gauge\n");
        out.push_str(&format!(
            "aelioinfra_remote_recovery_point_age_seconds {seconds}\n"
        ));
    }
    if let Some(seconds) = gauges.startup_to_ready {
        out.push_str("# TYPE aelioinfra_startup_to_ready_seconds gauge\n");
        out.push_str(&format!(
            "aelioinfra_startup_to_ready_seconds {seconds:.6}\n"
        ));
    }
    out
}

fn rejection_index(code: RejectCode) -> usize {
    match code {
        RejectCode::SchemaVersionUnsupported => 0,
        RejectCode::RequiredFieldMissing => 1,
        RejectCode::TypeMismatch => 2,
        RejectCode::EnumInvalid => 3,
        RejectCode::CrossFieldInvalid => 4,
        RejectCode::ForbiddenAttribute => 5,
        RejectCode::HashMismatch => 6,
        RejectCode::CanonicalMismatch => 7,
        RejectCode::LimitExceeded => 8,
        RejectCode::EventTimeOutOfWindow => 9,
        RejectCode::SpanConflict => 10,
        RejectCode::ContentConflict => 11,
    }
}

#[derive(Default)]
struct Histogram {
    buckets: [AtomicU64; 12],
    count: AtomicU64,
    sum_ns: AtomicU64,
}

impl Histogram {
    fn observe(&self, seconds: f64) {
        let seconds = if seconds.is_finite() {
            seconds.max(0.0)
        } else {
            0.0
        };
        let nanos = (seconds * 1_000_000_000.0) as u64;
        self.sum_ns.fetch_add(nanos, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
        let index = BOUNDS
            .iter()
            .position(|bound| seconds <= *bound)
            .unwrap_or(BOUNDS.len());
        self.buckets[index].fetch_add(1, Ordering::Relaxed);
    }

    fn write(&self, out: &mut String, name: &str, labels: &str, header: bool) {
        if header {
            out.push_str(&format!("# TYPE {name} histogram\n"));
        }
        let mut cumulative = 0u64;
        for (index, bound) in BOUNDS.iter().enumerate() {
            cumulative += self.buckets[index].load(Ordering::Relaxed);
            let le = match bound {
                0.005 => "0.005",
                0.01 => "0.01",
                0.025 => "0.025",
                0.05 => "0.05",
                0.1 => "0.1",
                0.25 => "0.25",
                0.5 => "0.5",
                1.0 => "1",
                2.5 => "2.5",
                5.0 => "5",
                _ => "10",
            };
            if labels.is_empty() {
                out.push_str(&format!("{name}_bucket{{le=\"{le}\"}} {cumulative}\n"));
            } else {
                out.push_str(&format!(
                    "{name}_bucket{{{labels},le=\"{le}\"}} {cumulative}\n"
                ));
            }
        }
        cumulative += self.buckets[BOUNDS.len()].load(Ordering::Relaxed);
        if labels.is_empty() {
            out.push_str(&format!("{name}_bucket{{le=\"+Inf\"}} {cumulative}\n"));
            out.push_str(&format!(
                "{name}_sum {}\n{name}_count {}\n",
                self.sum_ns.load(Ordering::Relaxed) as f64 / 1_000_000_000.0,
                self.count.load(Ordering::Relaxed)
            ));
        } else {
            out.push_str(&format!(
                "{name}_bucket{{{labels},le=\"+Inf\"}} {cumulative}\n"
            ));
            out.push_str(&format!(
                "{name}_sum{{{labels}}} {}\n{name}_count{{{labels}}} {}\n",
                self.sum_ns.load(Ordering::Relaxed) as f64 / 1_000_000_000.0,
                self.count.load(Ordering::Relaxed)
            ));
        }
    }
}

pub struct QueryTimer {
    ops: Arc<OpsCounters>,
    endpoint: &'static str,
    started: Instant,
}

impl QueryTimer {
    pub fn start(ops: &Arc<OpsCounters>, endpoint: &'static str) -> Self {
        Self {
            ops: Arc::clone(ops),
            endpoint,
            started: Instant::now(),
        }
    }
}

impl Drop for QueryTimer {
    fn drop(&mut self) {
        self.ops
            .observe_query(self.endpoint, self.started.elapsed().as_secs_f64());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_commit_histogram_counts_the_matching_bucket() {
        let ops = OpsCounters::default();
        ops.observe_commit(0.02);
        ops.note_rejections(&[(RejectCode::RequiredFieldMissing, 2)]);
        ops.note_publication_failure("l1");
        ops.note_publication_failure("unknown");
        let text = ops.render(&StoreGauges {
            levels: (1, 0, 0),
            inbox_spans: 3,
            inbox_contents: 0,
            inbox_observations: 0,
            catalog_bytes: 9,
            inbox_bytes: 40,
            span_oldest_age: Some(4),
            content_oldest_age: None,
            observation_oldest_age: None,
            index_lag_generations: 0,
            oldest_snapshot_age: None,
            disk_free_ratio: Some(0.25),
            backup_age: Some(8),
            recovery_age: Some(2),
            startup_to_ready: Some(0.5),
        });
        assert!(
            text.contains("aelioinfra_ingest_commit_seconds_bucket{le=\"0.01\"} 0"),
            "{text}"
        );
        assert!(
            text.contains("aelioinfra_ingest_commit_seconds_bucket{le=\"0.025\"} 1"),
            "{text}"
        );
        assert!(
            text.contains("aelioinfra_ingest_commit_seconds_count 1"),
            "{text}"
        );
        assert!(
            text.contains("aelioinfra_publication_failures_total{stage=\"l1\"} 1"),
            "{text}"
        );
        assert!(
            text.contains("aelioinfra_publication_failures_total{stage=\"seal\"} 0"),
            "{text}"
        );
        assert!(
            text.contains("aelioinfra_ingest_rejections_total{code=\"required_field_missing\"} 2"),
            "{text}"
        );
        assert!(
            text.contains("aelioinfra_inbox_rows{table=\"spans\"} 3"),
            "{text}"
        );
        assert!(
            text.contains("aelioinfra_segments{table=\"all\",level=\"0\"} 1"),
            "{text}"
        );
        assert!(text.contains("aelioinfra_inbox_bytes 40"), "{text}");
        assert!(
            text.contains("aelioinfra_inbox_oldest_age_seconds{table=\"spans\"} 4"),
            "{text}"
        );
        assert!(
            text.contains("aelioinfra_disk_free_ratio 0.250000"),
            "{text}"
        );
        assert!(text.contains("aelioinfra_backup_age_seconds 8"), "{text}");
        assert!(
            text.contains("aelioinfra_startup_to_ready_seconds 0.500000"),
            "{text}"
        );
        let counts = ops.ingest_counts();
        assert_eq!(
            counts
                .rejections
                .iter()
                .find(|(code, _)| *code == "required_field_missing")
                .map(|(_, n)| *n),
            Some(2)
        );
    }
}
