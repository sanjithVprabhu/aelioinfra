use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use infra_storage::{Catalog, TableBacklog};

use crate::state::OpsCounters;

#[derive(Clone, Copy, Debug)]
pub struct SealPolicy {
    pub max_age: Duration,
    pub max_bytes: u64,
    pub max_rows: u64,
}

pub fn table_due(table: &TableBacklog, now_ns: u64, policy: SealPolicy) -> bool {
    if table.rows == 0 {
        return false;
    }
    if table.rows >= policy.max_rows || table.bytes >= policy.max_bytes {
        return true;
    }
    let max_age_ns = u64::try_from(policy.max_age.as_nanos()).unwrap_or(u64::MAX);
    table
        .oldest_ns
        .is_some_and(|oldest| now_ns.saturating_sub(oldest) >= max_age_ns)
}

pub struct MaintainPolicy {
    pub seal: SealPolicy,
    pub l1_min_files: u32,
    pub l1_max_age: Duration,
    pub l2_past: Duration,
    pub backup_every: Duration,
    pub backup_keep: u32,
}

pub enum Publisher {
    Local,
    Remote(Arc<dyn object_store::ObjectStore>, String),
}

pub struct Sealer {
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Sealer {
    pub fn start(
        catalog: Arc<Catalog>,
        ops: Arc<OpsCounters>,
        policy: MaintainPolicy,
        publisher: Publisher,
        poll: Duration,
    ) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stop_worker = Arc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("aelio-sealer".into())
            .spawn(move || run(catalog, ops, policy, publisher, poll, stop_worker))
            .expect("sealer thread");
        Self {
            stop,
            thread: Some(thread),
        }
    }
}

impl Drop for Sealer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn run(
    catalog: Arc<Catalog>,
    ops: Arc<OpsCounters>,
    policy: MaintainPolicy,
    publisher: Publisher,
    poll: Duration,
    stop: Arc<AtomicBool>,
) {
    let mut last_backup = std::time::Instant::now();
    while !stop.load(Ordering::Relaxed) {
        if let Ok(backlog) = catalog.unpublished_backlog() {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|elapsed| elapsed.as_nanos() as u64)
                .unwrap_or(0);
            let due = table_due(&backlog.spans, now, policy.seal)
                || table_due(&backlog.contents, now, policy.seal)
                || table_due(&backlog.observations, now, policy.seal);
            if due {
                let started = std::time::Instant::now();
                let published = match &publisher {
                    Publisher::Local => catalog.seal_local(),
                    Publisher::Remote(store, shard) => {
                        catalog.publish_remote(store.as_ref(), shard)
                    }
                };
                match published {
                    Ok(files) if files > 0 => {
                        ops.observe_publication(started.elapsed().as_secs_f64());
                    }
                    Ok(_) => {}
                    Err(err) => {
                        ops.note_publication_failure("seal");
                        tracing::warn!("publication failed: {err}");
                    }
                }
            }
            let l1_files = policy.l1_min_files as usize;
            let compacted = match &publisher {
                Publisher::Local => catalog.compact_l1_due(l1_files, policy.l1_max_age, None),
                Publisher::Remote(store, shard) => catalog.compact_l1_due(
                    l1_files,
                    policy.l1_max_age,
                    Some((store.as_ref(), shard)),
                ),
            };
            if let Err(err) = compacted {
                ops.note_publication_failure("l1");
                tracing::warn!("L1 compaction failed: {err}");
            }
            let l2 = match &publisher {
                Publisher::Local => catalog.compact_l2(now, policy.l2_past),
                Publisher::Remote(store, shard) => catalog.compact_l2_bounded(
                    now,
                    policy.l2_past,
                    256 * 1024 * 1024,
                    1024 * 1024 * 1024,
                    Some((store.as_ref(), shard)),
                ),
            };
            if let Err(err) = l2 {
                ops.note_publication_failure("l2");
                tracing::warn!("L2 compaction failed: {err}");
            }
            if let Err(err) = catalog.replay_derived(now) {
                ops.note_publication_failure("replay");
                tracing::warn!("derived job replay failed: {err}");
            }
            if let Err(err) = catalog.scrub_segments(now, 4, 15 * 60 * 1_000_000_000) {
                ops.note_publication_failure("scrub");
                tracing::warn!("segment scrub failed: {err}");
            }
        }
        if !policy.backup_every.is_zero() && last_backup.elapsed() >= policy.backup_every {
            if let Err(err) = catalog.scheduled_backup(policy.backup_keep) {
                ops.note_publication_failure("backup");
                tracing::warn!("catalog backup failed: {err}");
            }
            last_backup = std::time::Instant::now();
        }
        let slice = Duration::from_millis(20);
        let mut waited = Duration::ZERO;
        while waited < poll && !stop.load(Ordering::Relaxed) {
            std::thread::sleep(slice.min(poll.saturating_sub(waited)));
            waited += slice;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use infra_contract::{AdmitWindow, AttrVal, RawResource, RawScope, RawSpan, validate_span};
    use infra_storage::Catalog;

    fn policy(max_age: Duration, max_bytes: u64, max_rows: u64) -> SealPolicy {
        SealPolicy {
            max_age,
            max_bytes,
            max_rows,
        }
    }

    #[test]
    fn a_table_is_due_on_age_bytes_or_rows_and_an_empty_table_is_not() {
        let limits = policy(Duration::from_secs(30), 128 * 1024 * 1024, 500_000);
        let empty = TableBacklog::default();
        assert!(!table_due(&empty, 1_000, limits));
        let fresh = TableBacklog {
            rows: 1,
            bytes: 100,
            oldest_ns: Some(90_000_000_000),
        };
        assert!(!table_due(&fresh, 100_000_000_000, limits));
        assert!(table_due(&fresh, 120_000_000_000, limits));
        let large = TableBacklog {
            rows: 1,
            bytes: 128 * 1024 * 1024,
            oldest_ns: Some(100_000_000_000),
        };
        assert!(table_due(&large, 100_000_000_000, limits));
        let many = TableBacklog {
            rows: 500_000,
            bytes: 10,
            oldest_ns: Some(100_000_000_000),
        };
        assert!(table_due(&many, 100_000_000_000, limits));
    }

    fn now() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64
    }

    fn span(trace: [u8; 16]) -> infra_model::SpanRecord {
        let window = AdmitWindow {
            now_ns: now(),
            past: Duration::from_secs(24 * 3600),
            future: Duration::from_secs(600),
            permit_user_hash: false,
            supported_versions: vec!["0.2".into()],
            accept_unknown: true,
        };
        let resource = RawResource {
            attributes: vec![
                ("service.name".into(), AttrVal::String("demo".into())),
                ("service.instance.id".into(), AttrVal::String("i1".into())),
                ("aelio.schema_version".into(), AttrVal::String("0.2".into())),
                (
                    "aelio.sdk.name".into(),
                    AttrVal::String("aelio-python".into()),
                ),
                ("aelio.sdk.version".into(), AttrVal::String("0.2.0".into())),
                (
                    "aelio.sdk.language".into(),
                    AttrVal::String("python".into()),
                ),
                ("aelio.content.capture".into(), AttrVal::Bool(false)),
                (
                    "aelio.redaction.policy".into(),
                    AttrVal::String("default-v1".into()),
                ),
            ],
            schema_url: None,
            dropped_attributes_count: 0,
        };
        let scope = RawScope {
            name: "aelio".into(),
            version: Some("0.2.0".into()),
            attributes: vec![],
        };
        let raw = RawSpan {
            trace_id: trace,
            span_id: [4; 8],
            parent_span_id: [0; 8],
            name: "chat".into(),
            kind: 1,
            start_ns: now() - 1_000_000,
            end_ns: now(),
            status_code: 0,
            status_message: None,
            attributes: vec![
                ("aelio.span.kind".into(), AttrVal::String("llm".into())),
                ("aelio.capture.layer".into(), AttrVal::String("wire".into())),
                (
                    "aelio.timing.source".into(),
                    AttrVal::String("measured".into()),
                ),
                ("aelio.case.id".into(), AttrVal::String(hex::encode(trace))),
                ("aelio.case.source".into(), AttrVal::String("new".into())),
                ("aelio.case.confidence".into(), AttrVal::Double(1.0)),
                ("aelio.capture.partial".into(), AttrVal::Bool(false)),
                (
                    "aelio.llm.provider".into(),
                    AttrVal::String("openai".into()),
                ),
                (
                    "aelio.llm.api".into(),
                    AttrVal::String("openai.chat_completions".into()),
                ),
                (
                    "aelio.llm.request.model".into(),
                    AttrVal::String("gpt-test".into()),
                ),
                ("aelio.llm.request.stream".into(), AttrVal::Bool(false)),
                (
                    "aelio.llm.input.messages".into(),
                    AttrVal::Json("[]".into()),
                ),
                (
                    "aelio.llm.output.messages".into(),
                    AttrVal::Json("[]".into()),
                ),
                (
                    "aelio.usage.status".into(),
                    AttrVal::String("absent".into()),
                ),
            ],
            trace_state: None,
            flags: 0,
            dropped_attributes_count: 0,
        };
        validate_span([0; 16], &resource, &scope, &raw, &window)
            .unwrap()
            .record
    }

    #[test]
    fn the_server_sealer_publishes_a_due_inbox_and_records_the_duration() {
        let dir = tempfile::tempdir().unwrap();
        let catalog =
            Arc::new(Catalog::open(dir.path(), true, 3, Duration::from_secs(7 * 86400)).unwrap());
        let (token, _) = catalog
            .provision_key(1, [1; 16], [2; 16], vec!["ingest".into()])
            .unwrap();
        let scope = catalog.authenticate(&token).unwrap();
        catalog
            .accept(&scope, "demo", "", vec![span([9; 16])], vec![], now())
            .unwrap();
        assert_eq!(catalog.unpublished_backlog().unwrap().spans.rows, 1);
        let ops = Arc::new(OpsCounters::default());
        let sealer = Sealer::start(
            Arc::clone(&catalog),
            Arc::clone(&ops),
            MaintainPolicy {
                seal: policy(Duration::ZERO, u64::MAX, u64::MAX),
                l1_min_files: 32,
                l1_max_age: Duration::from_secs(15 * 60),
                l2_past: Duration::from_secs(24 * 3600),
                backup_every: Duration::from_secs(24 * 3600),
                backup_keep: 2,
            },
            Publisher::Local,
            Duration::from_millis(20),
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while catalog.unpublished_backlog().unwrap().spans.rows > 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "sealer did not publish"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        drop(sealer);
        assert_eq!(catalog.segment_levels().unwrap().0, 1);
        let text = ops.render(&crate::state::StoreGauges {
            levels: (1, 0, 0),
            inbox_spans: 0,
            inbox_contents: 0,
            inbox_observations: 0,
            catalog_bytes: 0,
            inbox_bytes: 0,
            span_oldest_age: None,
            content_oldest_age: None,
            observation_oldest_age: None,
            index_lag_generations: 0,
            oldest_snapshot_age: None,
            disk_free_ratio: None,
            backup_age: None,
            recovery_age: None,
            startup_to_ready: None,
        });
        assert!(
            text.contains("aelioinfra_publication_seconds_count{stage=\"seal\"} 1"),
            "{text}"
        );
    }
}
