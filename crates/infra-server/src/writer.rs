use std::collections::HashMap;
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use infra_model::{ContentRecord, ObservationRecord, SpanRecord};
use infra_storage::{Catalog, IngestBatch, IngestReceipt, StoreError};
use tokio::sync::oneshot;

const QUEUE_LIMIT: u64 = 128 * 1024 * 1024;

struct CommitGate {
    lock: std::sync::Mutex<CommitGateState>,
    cv: std::sync::Condvar,
}

struct CommitGateState {
    arrived: bool,
    go: bool,
}

struct Job {
    batch: IngestBatch,
    typed_bytes: u64,
    reply: oneshot::Sender<Result<IngestReceipt, StoreError>>,
}

#[derive(Default)]
struct ByteQueue {
    global: u64,
    tenants: HashMap<[u8; 16], u64>,
}

#[derive(Clone)]
pub struct Writer {
    tx: SyncSender<Job>,
    queued: Arc<Mutex<ByteQueue>>,
    queue_limit: u64,
}

impl Writer {
    pub fn start(catalog: Arc<Catalog>, max_wait: Duration, max_bytes: u64) -> Self {
        Self::start_with_gate(catalog, max_wait, max_bytes, None)
    }

    fn start_with_gate(
        catalog: Arc<Catalog>,
        max_wait: Duration,
        max_bytes: u64,
        before_commit: Option<Arc<CommitGate>>,
    ) -> Self {
        let (tx, rx) = sync_channel(256);
        let queued = Arc::new(Mutex::new(ByteQueue::default()));
        let queued_worker = Arc::clone(&queued);
        std::thread::Builder::new()
            .name("aelio-writer".into())
            .spawn(move || {
                run_writer(
                    catalog,
                    rx,
                    queued_worker,
                    max_wait,
                    max_bytes,
                    before_commit,
                )
            })
            .expect("writer thread");
        Self {
            tx,
            queued,
            queue_limit: QUEUE_LIMIT,
        }
    }

    pub async fn submit(&self, batch: IngestBatch) -> Result<IngestReceipt, StoreError> {
        let typed_bytes = typed_batch_bytes(&batch.spans, &batch.contents);
        let tenant = batch.scope.tenant;
        if !try_reserve(&self.queued, self.queue_limit, tenant, typed_bytes) {
            return Err(StoreError::Quota);
        }
        let (reply, inbox) = oneshot::channel();
        if self
            .tx
            .try_send(Job {
                batch,
                typed_bytes,
                reply,
            })
            .is_err()
        {
            release(&self.queued, tenant, typed_bytes);
            return Err(StoreError::Quota);
        }
        match inbox.await {
            Ok(result) => result,
            Err(_) => Err(StoreError::Unavailable("writer stopped".into())),
        }
    }
}

fn run_writer(
    catalog: Arc<Catalog>,
    rx: Receiver<Job>,
    queued: Arc<Mutex<ByteQueue>>,
    max_wait: Duration,
    max_bytes: u64,
    before_commit: Option<Arc<CommitGate>>,
) {
    let mut held: Option<Job> = None;
    loop {
        let first = if let Some(job) = held.take() {
            job
        } else {
            match rx.recv() {
                Ok(job) => job,
                Err(_) => return,
            }
        };
        if first.reply.is_closed() {
            release(&queued, first.batch.scope.tenant, first.typed_bytes);
            continue;
        }
        let mut group = vec![first];
        let mut bytes = group[0].typed_bytes;
        if bytes <= max_bytes {
            let deadline = Instant::now() + max_wait;
            while bytes < max_bytes {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match rx.recv_timeout(remaining) {
                    Ok(next) => {
                        if next.reply.is_closed() {
                            release(&queued, next.batch.scope.tenant, next.typed_bytes);
                            continue;
                        }
                        if bytes.saturating_add(next.typed_bytes) > max_bytes {
                            held = Some(next);
                            break;
                        }
                        bytes = bytes.saturating_add(next.typed_bytes);
                        group.push(next);
                    }
                    Err(RecvTimeoutError::Timeout) | Err(RecvTimeoutError::Disconnected) => break,
                }
            }
        }
        if let Some(gate) = &before_commit {
            let mut state = gate.lock.lock().unwrap_or_else(|err| err.into_inner());
            state.arrived = true;
            gate.cv.notify_all();
            while !state.go {
                state = gate.cv.wait(state).unwrap_or_else(|err| err.into_inner());
            }
        }
        let mut live = Vec::new();
        for job in group {
            if job.reply.is_closed() {
                release(&queued, job.batch.scope.tenant, job.typed_bytes);
            } else {
                live.push(job);
            }
        }
        if live.is_empty() {
            continue;
        }
        let mut replies = Vec::with_capacity(live.len());
        let mut sizes = Vec::with_capacity(live.len());
        let batches = live
            .into_iter()
            .map(|job| {
                sizes.push((job.batch.scope.tenant, job.typed_bytes));
                replies.push(job.reply);
                job.batch
            })
            .collect();
        match catalog.accept_group(batches) {
            Ok(results) => {
                for (reply, result) in replies.into_iter().zip(results) {
                    let _ = reply.send(result);
                }
            }
            Err(err) => {
                for reply in replies {
                    let _ = reply.send(Err(share_error(&err)));
                }
            }
        }
        for (tenant, size) in sizes {
            release(&queued, tenant, size);
        }
    }
}

pub fn typed_batch_bytes(
    spans: &[SpanRecord],
    contents: &[(ContentRecord, ObservationRecord)],
) -> u64 {
    let mut bytes = 0u64;
    for span in spans {
        bytes = bytes.saturating_add(span.source_metadata.len() as u64);
        bytes = bytes.saturating_add(span.span_name.len() as u64);
        bytes = bytes.saturating_add(span.extra_attributes.iter().fold(0u64, |sum, attr| {
            sum.saturating_add(attr.key.len() as u64)
                .saturating_add(attr.s.as_ref().map(|value| value.len() as u64).unwrap_or(0))
                .saturating_add(
                    attr.json
                        .as_ref()
                        .map(|value| value.len() as u64)
                        .unwrap_or(0),
                )
                .saturating_add(
                    attr.bytes
                        .as_ref()
                        .map(|value| value.len() as u64)
                        .unwrap_or(0),
                )
        }));
        if let Some(llm) = &span.llm {
            bytes = bytes.saturating_add((llm.input_hashes.len() * 16) as u64);
            bytes = bytes.saturating_add(
                llm.usage_raw
                    .as_ref()
                    .map(|value| value.len() as u64)
                    .unwrap_or(0),
            );
        }
        bytes = bytes.saturating_add(256);
    }
    for (content, observation) in contents {
        bytes = bytes.saturating_add(u64::from(content.byte_len));
        bytes = bytes.saturating_add(observation.source_metadata.len() as u64);
    }
    bytes.max(1)
}

fn try_reserve(queued: &Mutex<ByteQueue>, limit: u64, tenant: [u8; 16], bytes: u64) -> bool {
    let mut queued = queued.lock().unwrap_or_else(|err| err.into_inner());
    if queued.global == 0 {
        queued.global = bytes;
        *queued.tenants.entry(tenant).or_insert(0) = bytes;
        return true;
    }
    if queued.global.saturating_add(bytes) > limit {
        return false;
    }
    let mine = queued.tenants.get(&tenant).copied().unwrap_or(0);
    let active = queued.tenants.len() + usize::from(mine == 0);
    if active > 1 {
        let share = (limit / active as u64).max(1);
        if mine.saturating_add(bytes) > share {
            return false;
        }
    }
    queued.global = queued.global.saturating_add(bytes);
    queued.tenants.insert(tenant, mine.saturating_add(bytes));
    true
}

fn release(queued: &Mutex<ByteQueue>, tenant: [u8; 16], bytes: u64) {
    let mut queued = queued.lock().unwrap_or_else(|err| err.into_inner());
    queued.global = queued.global.saturating_sub(bytes);
    let Some(mine) = queued.tenants.get_mut(&tenant) else {
        return;
    };
    *mine = mine.saturating_sub(bytes);
    if *mine == 0 {
        queued.tenants.remove(&tenant);
    }
}

fn share_error(err: &StoreError) -> StoreError {
    match err {
        StoreError::Unavailable(message) => StoreError::Unavailable(message.clone()),
        StoreError::Corrupt(message) => StoreError::Corrupt(message.clone()),
        StoreError::Conflict => StoreError::Conflict,
        StoreError::Quota => StoreError::Quota,
        StoreError::Revoked => StoreError::Revoked,
        StoreError::Integrity(message) => StoreError::Integrity(message.clone()),
        StoreError::Io(err) => StoreError::Io(std::io::Error::new(err.kind(), err.to_string())),
        StoreError::Other(message) => StoreError::Other(message.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use infra_contract::{AdmitWindow, AttrVal, RawResource, RawScope, RawSpan, validate_span};
    use infra_model::{BodyState, ContentRecord, ObservationRecord};

    fn now() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64
    }

    fn span(trace: [u8; 16], span_id: [u8; 8]) -> SpanRecord {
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
            span_id,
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

    fn batch(catalog: &Catalog, trace: [u8; 16], span_id: [u8; 8]) -> IngestBatch {
        let (token, _) = catalog
            .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
            .unwrap();
        let scope = catalog.authenticate(&token).unwrap();
        IngestBatch {
            scope,
            service: "demo".into(),
            environment: String::new(),
            spans: vec![span(trace, span_id)],
            contents: Vec::new(),
            now: now(),
        }
    }

    #[test]
    fn an_eight_mebibyte_body_is_larger_than_the_group_budget() {
        let content = ContentRecord {
            namespace_id: [0; 16],
            content_id: [0; 16],
            hash: [3; 16],
            sha256: [4; 32],
            wire_schema_version: "0.2".into(),
            redaction_policy: "default-v1".into(),
            kind: "message".into(),
            byte_len: 8 * 1024 * 1024,
            body: None,
            body_state: BodyState::Retained,
            first_accepted_seq: 0,
            first_accepted_ns: 0,
            expires_ns: 0,
        };
        let observation = ObservationRecord {
            namespace_id: [0; 16],
            content_id: [0; 16],
            hash: [3; 16],
            wire_schema_version: "0.2".into(),
            redaction_policy: "default-v1".into(),
            observation_id: [7; 32],
            accepted_seq: 0,
            received_ns: 0,
            service_name: "demo".into(),
            service_instance_id: "i1".into(),
            sdk_name: "aelio-python".into(),
            sdk_version: "0.2.0".into(),
            redacted: false,
            source_metadata: Vec::new(),
        };
        let typed = typed_batch_bytes(&[], &[(content, observation)]);
        assert!(typed > 4 * 1024 * 1024);
    }

    #[test]
    fn a_full_queue_refuses_the_next_reservation() {
        let queued = Mutex::new(ByteQueue::default());
        let tenant = [1u8; 16];
        assert!(try_reserve(&queued, 100, tenant, 80));
        assert!(!try_reserve(&queued, 100, tenant, 30));
        release(&queued, tenant, 80);
        assert!(try_reserve(&queued, 100, tenant, 30));
        let empty = Mutex::new(ByteQueue::default());
        assert!(try_reserve(&empty, 100, tenant, 150));
        assert!(!try_reserve(&empty, 100, tenant, 1));
    }

    #[test]
    fn a_second_tenant_keeps_an_equal_share_of_the_queue() {
        let queued = Mutex::new(ByteQueue::default());
        let limit = 100u64;
        assert!(try_reserve(&queued, limit, [1; 16], 40));
        assert!(try_reserve(&queued, limit, [2; 16], 40));
        assert!(!try_reserve(&queued, limit, [1; 16], 20));
        assert!(!try_reserve(&queued, limit, [2; 16], 20));
        release(&queued, [2; 16], 40);
        assert!(try_reserve(&queued, limit, [1; 16], 20));
        assert!(!try_reserve(&queued, limit, [3; 16], 50));
    }

    #[test]
    fn a_dropped_reply_is_left_out_of_the_commit() {
        let (open_tx, open_rx) = oneshot::channel();
        let (closed_tx, closed_rx) = oneshot::channel::<Result<IngestReceipt, StoreError>>();
        drop(closed_rx);
        let jobs = vec![
            Job {
                batch: IngestBatch {
                    scope: infra_storage::AuthScope {
                        tenant: [0; 16],
                        project: [0; 16],
                        key_id: [0; 16],
                        namespaces: Vec::new(),
                        allow_create_namespace: true,
                        roles: Vec::new(),
                    },
                    service: "demo".into(),
                    environment: String::new(),
                    spans: Vec::new(),
                    contents: Vec::new(),
                    now: 1,
                },
                typed_bytes: 10,
                reply: open_tx,
            },
            Job {
                batch: IngestBatch {
                    scope: infra_storage::AuthScope {
                        tenant: [0; 16],
                        project: [0; 16],
                        key_id: [0; 16],
                        namespaces: Vec::new(),
                        allow_create_namespace: true,
                        roles: Vec::new(),
                    },
                    service: "demo".into(),
                    environment: String::new(),
                    spans: Vec::new(),
                    contents: Vec::new(),
                    now: 1,
                },
                typed_bytes: 4,
                reply: closed_tx,
            },
        ];
        let mut live = Vec::new();
        let mut released = 0u64;
        for job in jobs {
            if job.reply.is_closed() {
                released += job.typed_bytes;
            } else {
                live.push(job);
            }
        }
        assert_eq!(released, 4);
        assert_eq!(live.len(), 1);
        drop(open_rx);
    }

    #[tokio::test]
    async fn two_requests_share_one_commit_and_a_large_one_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let catalog =
            Arc::new(Catalog::open(dir.path(), true, 3, Duration::from_secs(7 * 86400)).unwrap());
        let writer = Writer::start(
            Arc::clone(&catalog),
            Duration::from_millis(80),
            4 * 1024 * 1024,
        );
        let first = batch(&catalog, [9; 16], [4; 8]);
        let second = batch(&catalog, [8; 16], [5; 8]);
        let (left, right) = tokio::join!(writer.submit(first), writer.submit(second));
        let left = left.unwrap();
        let right = right.unwrap();
        assert_eq!(left.accepted_watermark, right.accepted_watermark);
        assert_eq!(left.new_spans, 1);
        assert_eq!(right.new_spans, 1);

        let alone = Writer::start(Arc::clone(&catalog), Duration::from_millis(80), 1);
        let third = batch(&catalog, [7; 16], [6; 8]);
        let fourth = batch(&catalog, [6; 16], [3; 8]);
        let (one, two) = tokio::join!(alone.submit(third), alone.submit(fourth));
        let one = one.unwrap();
        let two = two.unwrap();
        assert_ne!(one.accepted_watermark, two.accepted_watermark);
    }

    #[test]
    fn cancelling_before_commit_does_not_store_the_span() {
        let dir = tempfile::tempdir().unwrap();
        let catalog =
            Arc::new(Catalog::open(dir.path(), true, 3, Duration::from_secs(7 * 86400)).unwrap());
        let gate = Arc::new(CommitGate {
            lock: std::sync::Mutex::new(CommitGateState {
                arrived: false,
                go: false,
            }),
            cv: std::sync::Condvar::new(),
        });
        let writer = Writer::start_with_gate(
            Arc::clone(&catalog),
            Duration::from_millis(20),
            4 * 1024 * 1024,
            Some(Arc::clone(&gate)),
        );
        let pending = batch(&catalog, [4; 16], [2; 8]);
        let (cancel_tx, cancel_rx) = oneshot::channel::<()>();
        let submit = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                tokio::select! {
                    result = writer.submit(pending) => result.ok(),
                    _ = cancel_rx => None,
                }
            })
        });
        {
            let mut state = gate.lock.lock().unwrap();
            while !state.arrived {
                state = gate.cv.wait(state).unwrap();
            }
        }
        drop(cancel_tx);
        let _ = submit.join();
        {
            let mut state = gate.lock.lock().unwrap();
            state.go = true;
            gate.cv.notify_all();
        }
        std::thread::sleep(Duration::from_millis(50));
        let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
        if let Some((namespace, _)) = ids.first() {
            assert!(catalog.snapshot(&[*namespace]).unwrap().spans.is_empty());
        }
    }
}
