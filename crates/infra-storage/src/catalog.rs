use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use infra_contract::RejectCode;
use infra_model::{
    decode_versioned, encode_versioned, BodyState, CaseSummaryV1, ContentRecord, ObservationRecord,
    SpanRecord,
};
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::error::StoreError;
use crate::owner::OwnerLock;

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
const DICT_STRINGS: TableDefinition<&[u8], u32> = TableDefinition::new("dict_strings");
const DICT_IDS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("dict_ids");
const TENANTS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("tenants");
const PROJECTS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("projects");
const NAMESPACES: TableDefinition<&[u8], &[u8]> = TableDefinition::new("namespaces");
const NS_BY_TUPLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("namespace_by_tuple");
const API_KEYS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("api_keys");
const SESSIONS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("browser_sessions");
const INBOX_SPANS: TableDefinition<u64, &[u8]> = TableDefinition::new("inbox_spans");
const INBOX_CONTENTS: TableDefinition<u64, &[u8]> = TableDefinition::new("inbox_contents");
const INBOX_OBS: TableDefinition<u64, &[u8]> = TableDefinition::new("inbox_content_observations");
const INBOX_PUBLISHED: TableDefinition<u64, &[u8]> = TableDefinition::new("inbox_published");
const SEGMENTS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("segments");
const TOMBSTONES: TableDefinition<&[u8], &[u8]> = TableDefinition::new("tombstones");
const CONFLICTS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("conflicts");
const BACKUPS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("backups");
const AUDIT: TableDefinition<u64, &[u8]> = TableDefinition::new("admin_audit");
const JOBS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("jobs");
const RATE_CARDS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("rate_cards");
const FLUSH_JOBS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("flush_jobs");
const COMPACTION_JOBS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("compaction_jobs");
const SEGMENTS_BY_DAY: TableDefinition<&[u8], &[u8]> = TableDefinition::new("segments_by_day");
const DERIVED_LEASE_NS: u64 = 60_000_000_000;
const DERIVED_ATTEMPT_LIMIT: u32 = 8;
const IDX_CASES: TableDefinition<&[u8], &[u8]> = TableDefinition::new("case_segments");
const IDX_CONTENT: TableDefinition<&[u8], &[u8]> = TableDefinition::new("content_locator");
const IDX_SUMMARY: TableDefinition<&[u8], &[u8]> = TableDefinition::new("case_summary");
const IDX_RECENT: TableDefinition<&[u8], &[u8]> = TableDefinition::new("cases_by_last_seen");
const IDX_ROLLUP: TableDefinition<&[u8], &[u8]> = TableDefinition::new("minute_rollup");
const IDX_WATERMARKS: TableDefinition<&str, &[u8]> = TableDefinition::new("watermarks");
const SEQ_BLOCK: u64 = 1_000_000;
const INTERACTIVE_PIN_NS: u64 = 15 * 1_000_000_000;
const EXPORT_PIN_NS: u64 = 5 * 60 * 1_000_000_000;
const DEFAULT_INBOX_CHUNK: usize = 128;
const ACTIVITY_WINDOW_NS: u64 = 15 * 60 * 1_000_000_000;

const FORMAT_VERSION: u32 = 1;
const MAX_SPAN: usize = 4 * 1024 * 1024;
const MAX_CONTENT: usize = 8 * 1024 * 1024 + 4 * 1024;

fn leaked_name(name: String) -> &'static str {
    use std::sync::OnceLock;
    static NAMES: OnceLock<Mutex<HashMap<String, &'static str>>> = OnceLock::new();
    let map = NAMES.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = map.lock().unwrap_or_else(|err| err.into_inner());
    if let Some(existing) = guard.get(&name) {
        return existing;
    }
    let leaked: &'static str = Box::leak(name.clone().into_boxed_str());
    guard.insert(name, leaked);
    leaked
}

fn span_ident_table(day: u32) -> TableDefinition<'static, &'static [u8], &'static [u8]> {
    TableDefinition::new(leaked_name(format!("span_ident_d{day}")))
}

fn content_ident_table(day: u32) -> TableDefinition<'static, &'static [u8], &'static [u8]> {
    TableDefinition::new(leaked_name(format!("content_ident_d{day}")))
}

fn obs_ident_table(day: u32) -> TableDefinition<'static, &'static [u8], &'static [u8]> {
    TableDefinition::new(leaked_name(format!("observation_ident_d{day}")))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct SpanIdent {
    accepted_seq: u64,
    source_digest: [u8; 32],
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ContentIdent {
    accepted_seq: u64,
    sha256: [u8; 32],
    byte_len: u32,
    expires_ns: u64,
    first_accepted_ns: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Published {
    segment_id: [u8; 16],
    published_generation: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ContentLocator {
    segment_id: [u8; 16],
    sha256: [u8; 32],
    first_accepted_ns: u64,
}

fn content_locator_key(content: &ContentRecord) -> Vec<u8> {
    let mut key = Vec::new();
    key.extend_from_slice(&content.namespace_id);
    key.extend_from_slice(&content.hash);
    let schema = content.wire_schema_version.as_bytes();
    let policy = content.redaction_policy.as_bytes();
    let schema_len = u16::try_from(schema.len()).unwrap_or(u16::MAX);
    let policy_len = u16::try_from(policy.len()).unwrap_or(u16::MAX);
    key.extend_from_slice(&schema_len.to_be_bytes());
    key.extend_from_slice(&schema[..schema_len as usize]);
    key.extend_from_slice(&policy_len.to_be_bytes());
    key.extend_from_slice(&policy[..policy_len as usize]);
    key
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CaseSegmentRow {
    rows: u32,
    start_min: u64,
    end_max: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NamespaceRec {
    pub tenant: [u8; 16],
    pub project: [u8; 16],
    pub service: String,
    pub environment: String,
    pub created_at: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct KeyRec {
    pub secret_sha256: [u8; 32],
    pub kind: u8,
    pub tenant: [u8; 16],
    pub project: [u8; 16],
    pub namespaces: Vec<[u8; 16]>,
    pub roles: Vec<String>,
    pub status: String,
    pub created_at: u64,
    pub expires_at: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionRec {
    pub key_id: [u8; 16],
    pub roles: Vec<String>,
    pub expires_at: u64,
    pub csrf_secret: [u8; 32],
    pub one_time: bool,
    pub tenant: [u8; 16],
    pub project: [u8; 16],
    pub namespaces: Vec<[u8; 16]>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SegmentRec {
    pub table: u8,
    pub day: u32,
    pub level: u8,
    pub object_key: String,
    pub size: u64,
    pub sha256: [u8; 32],
    pub rows: u64,
    pub seq_min: u64,
    pub seq_max: u64,
    pub start_min: u64,
    pub start_max: u64,
    pub generation_added: u64,
    pub generation_removed: Option<u64>,
    pub state: String,
    pub namespaces: Vec<([u8; 16], u64)>,
    pub last_scrub_ns: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct BackupRec {
    started_ns: u64,
    completed_ns: u64,
    catalog_generation: u64,
    accepted_seq: u64,
    object_key: String,
    state: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct FlushJob {
    table: u8,
    seq_lo: u64,
    seq_hi: u64,
    outputs: Vec<[u8; 16]>,
    state: String,
    attempt: u32,
    created_at: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlushStatus {
    pub job_id: [u8; 16],
    pub table: u8,
    pub seq_lo: u64,
    pub seq_hi: u64,
    pub outputs: Vec<[u8; 16]>,
    pub state: String,
    pub attempt: u32,
    pub created_at: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct JobRec {
    target_seq: u64,
    attempt: u32,
    lease_until: u64,
    status: String,
    safe_error: String,
}

impl JobRec {
    fn queued() -> Self {
        Self {
            target_seq: 0,
            attempt: 0,
            lease_until: 0,
            status: "queued".into(),
            safe_error: String::new(),
        }
    }

    fn view(&self) -> DerivedJob {
        DerivedJob {
            target_seq: self.target_seq,
            attempt: self.attempt,
            lease_until: self.lease_until,
            status: self.status.clone(),
            safe_error: self.safe_error.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DerivedJob {
    pub target_seq: u64,
    pub attempt: u32,
    pub lease_until: u64,
    pub status: String,
    pub safe_error: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DerivedClaim {
    pub attempt: u32,
    pub target_seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScrubReport {
    pub checked: u64,
    pub quarantined: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CompactionJob {
    inputs: Vec<[u8; 16]>,
    outputs: Vec<[u8; 16]>,
    state: String,
    attempt: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionStatus {
    pub job_id: [u8; 16],
    pub inputs: Vec<[u8; 16]>,
    pub outputs: Vec<[u8; 16]>,
    pub state: String,
    pub attempt: u32,
}

#[derive(Clone, Debug)]
pub struct BackupStatus {
    pub backup_id: [u8; 16],
    pub started_ns: u64,
    pub completed_ns: u64,
    pub catalog_generation: u64,
    pub accepted_seq: u64,
    pub object_key: String,
    pub state: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct AuditRec {
    tenant: [u8; 16],
    actor_key: [u8; 16],
    kind: String,
    target: String,
    created_at: u64,
}

#[derive(Clone, Debug)]
pub struct AuditReceipt {
    pub seq: u64,
    pub tenant: [u8; 16],
    pub actor_key: [u8; 16],
    pub kind: String,
    pub target: String,
    pub created_at: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Tombstone {
    deletion_epoch: u64,
    created_at: u64,
    reason_code: String,
    purge_state: String,
    remote_journal_state: String,
}

#[derive(Clone, Debug)]
pub struct ConsoleSession {
    pub scope: AuthScope,
    pub roles: Vec<String>,
    pub csrf_secret: [u8; 32],
}

#[derive(Clone, Debug)]
pub struct RetentionPolicy {
    pub facts_days: u32,
    pub content_days: u32,
    pub policy_epoch: u64,
}

#[derive(Clone, Debug)]
pub struct KeyInfo {
    pub key_id: [u8; 16],
    pub kind: u8,
    pub status: String,
}

#[derive(Clone, Debug)]
pub struct HostKey {
    pub token: String,
    pub key_id: [u8; 16],
    pub tenant: [u8; 16],
    pub project: [u8; 16],
    pub roles: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct OpsSample {
    pub inbox_bytes: u64,
    pub inbox_span_oldest_ns: Option<u64>,
    pub inbox_content_oldest_ns: Option<u64>,
    pub inbox_observation_oldest_ns: Option<u64>,
    pub index_lag_generations: u64,
    pub oldest_snapshot_ns: Option<u64>,
    pub disk_free_ratio: Option<f64>,
    pub backup_completed_ns: Option<u64>,
    pub recovery_committed_ns: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct AuthScope {
    pub tenant: [u8; 16],
    pub project: [u8; 16],
    pub key_id: [u8; 16],
    pub namespaces: Vec<[u8; 16]>,
    pub allow_create_namespace: bool,
    pub roles: Vec<String>,
}

#[derive(Clone, Debug)]
pub enum RecordOutcome {
    Accepted,
    Duplicate,
    Rejected(RejectCode),
}

#[derive(Clone, Debug)]
pub struct IngestBatch {
    pub scope: AuthScope,
    pub service: String,
    pub environment: String,
    pub spans: Vec<SpanRecord>,
    pub contents: Vec<(ContentRecord, ObservationRecord)>,
    pub now: u64,
}

#[derive(Clone, Debug)]
pub struct IngestReceipt {
    pub spans: Vec<RecordOutcome>,
    pub contents: Vec<RecordOutcome>,
    pub accepted_watermark: u64,
    pub new_spans: u64,
    pub duplicate_spans: u64,
}

struct StoredSegment {
    id: [u8; 16],
    rec: SegmentRec,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RemotePrepared {
    operation_id: String,
    recovery_seq: u64,
    digest_hex: String,
    check_inbox: bool,
    written: Vec<PreparedFile>,
    retire: Vec<String>,
}

impl RemotePrepared {
    fn written(&self) -> Result<Vec<crate::segment::WrittenSegment>, StoreError> {
        self.written
            .iter()
            .map(|file| {
                Ok(crate::segment::WrittenSegment {
                    id: decode_fixed(&file.id_hex)?,
                    rec: file.rec.clone(),
                    member_seqs: file.member_seqs.clone(),
                })
            })
            .collect()
    }

    fn retire_ids(&self) -> Result<Vec<[u8; 16]>, StoreError> {
        self.retire.iter().map(|id| decode_fixed(id)).collect()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PreparedFile {
    id_hex: String,
    rec: SegmentRec,
    member_seqs: Vec<u64>,
}

fn decode_fixed(hex_id: &str) -> Result<[u8; 16], StoreError> {
    let bytes = hex::decode(hex_id).map_err(|err| StoreError::Corrupt(err.to_string()))?;
    let mut id = [0u8; 16];
    if bytes.len() != 16 {
        return Err(StoreError::Corrupt("segment id width".into()));
    }
    id.copy_from_slice(&bytes);
    Ok(id)
}

#[derive(Default)]
struct Unpublished {
    spans: Vec<(u64, SpanRecord)>,
    contents: Vec<(u64, ContentRecord)>,
    observations: Vec<(u64, ObservationRecord)>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableBacklog {
    pub rows: u64,
    pub bytes: u64,
    pub oldest_ns: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UnpublishedBacklog {
    pub spans: TableBacklog,
    pub contents: TableBacklog,
    pub observations: TableBacklog,
}

fn note_backlog(table: &mut TableBacklog, bytes: u64, oldest: Option<u64>) {
    table.rows = table.rows.saturating_add(1);
    table.bytes = table.bytes.saturating_add(bytes);
    if let Some(oldest) = oldest {
        table.oldest_ns = Some(table.oldest_ns.map_or(oldest, |prior| prior.min(oldest)));
    }
}

#[derive(Clone, Debug)]
pub struct SnapshotData {
    pub generation: u64,
    pub accepted_seq: u64,
    pub deletion_epoch: u64,
    pub spans: Vec<SpanRecord>,
    pub contents: Vec<ContentRecord>,
    pub observations: Vec<ObservationRecord>,
}

#[derive(Clone, Debug)]
pub struct SpanSources {
    pub paths: Vec<PathBuf>,
    pub inbox: Vec<SpanRecord>,
    pub hidden: Vec<([u8; 16], [u8; 16])>,
    pub facts_days: u64,
    pub now_ns: u64,
}

pub struct Catalog {
    db: Database,
    index: Database,
    _lock: OwnerLock,
    root: PathBuf,
    identity_days: u32,
    content_ttl_ns: u64,
    quick_repair: bool,
    write: Mutex<()>,
    flush: Mutex<()>,
    compact: Mutex<()>,
    pins: Mutex<Vec<ReadPin>>,
    next_pin: AtomicU64,
    interactive_pin_ns: AtomicU64,
    export_pin_ns: AtomicU64,
    inbox_chunk: AtomicU64,
    cache_max_bytes: AtomicU64,
    remote_cache: Mutex<Option<RemoteCache>>,
}

struct RemoteCache {
    store: Arc<dyn object_store::ObjectStore>,
    shard: String,
}

struct SealedMarkers {
    id: [u8; 16],
    level: u8,
    keep: Vec<(u64, ContentRecord)>,
    drop_rows: Vec<ContentRecord>,
}

struct ReadPin {
    id: u64,
    generation: u64,
    opened_ns: u64,
    expires_ns: u64,
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

fn day_of(ns: u64) -> u32 {
    (ns / 1_000_000_000 / 86_400) as u32
}

fn put_meta(
    table: &mut redb::Table<&str, &[u8]>,
    key: &str,
    value: &[u8],
) -> Result<(), StoreError> {
    table.insert(key, value)?;
    Ok(())
}

impl Catalog {
    pub fn open(
        root: &Path,
        quick_repair: bool,
        identity_days: u32,
        content_ttl: std::time::Duration,
    ) -> Result<Self, StoreError> {
        let _lock = OwnerLock::acquire(root)?;
        let catalog_path = root.join("catalog.redb");
        let existed = catalog_path.exists();
        let mut builder = Database::builder();
        builder.set_repair_callback(|progress| {
            let _ = progress;
        });
        let db = builder.create(&catalog_path).map_err(|e| {
            if existed {
                StoreError::Corrupt(e.to_string())
            } else {
                StoreError::Unavailable(e.to_string())
            }
        })?;
        let index_path = root.join("index.redb");
        let index = match Database::builder().create(&index_path) {
            Ok(db) => db,
            Err(_) => {
                let _ = std::fs::rename(&index_path, root.join("index.redb.corrupt"));
                Database::builder()
                    .create(&index_path)
                    .map_err(|e| StoreError::Unavailable(e.to_string()))?
            }
        };
        let catalog = Self {
            db,
            index,
            _lock,
            root: root.to_path_buf(),
            identity_days,
            content_ttl_ns: content_ttl.as_nanos() as u64,
            quick_repair,
            write: Mutex::new(()),
            flush: Mutex::new(()),
            compact: Mutex::new(()),
            pins: Mutex::new(Vec::new()),
            next_pin: AtomicU64::new(1),
            interactive_pin_ns: AtomicU64::new(INTERACTIVE_PIN_NS),
            export_pin_ns: AtomicU64::new(EXPORT_PIN_NS),
            inbox_chunk: AtomicU64::new(DEFAULT_INBOX_CHUNK as u64),
            cache_max_bytes: AtomicU64::new(0),
            remote_cache: Mutex::new(None),
        };
        catalog.bootstrap(existed)?;
        catalog.ensure_segment_day_index()?;
        catalog.repair_journal_head()?;
        Ok(catalog)
    }

    fn bootstrap(&self, existed: bool) -> Result<(), StoreError> {
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|e| StoreError::Unavailable(e.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut meta = txn.open_table(META)?;
            let version = meta.get("format_version")?.map(|v| {
                let bytes = v.value();
                if bytes.len() == 4 {
                    u32::from_be_bytes(bytes.try_into().unwrap_or([0; 4]))
                } else {
                    0
                }
            });
            match version {
                None if !existed || true => {
                    if version.is_none() {
                        put_meta(&mut meta, "format_version", &FORMAT_VERSION.to_be_bytes())?;
                        put_meta(&mut meta, "next_seq", &1u64.to_be_bytes())?;
                        put_meta(&mut meta, "catalog_generation", &0u64.to_be_bytes())?;
                        put_meta(&mut meta, "deletion_epoch", &0u64.to_be_bytes())?;
                        put_meta(&mut meta, "policy_epoch", &1u64.to_be_bytes())?;
                        put_meta(&mut meta, "accepted_seq", &0u64.to_be_bytes())?;
                        put_meta(&mut meta, "time_watermark_ns", &now_ns().to_be_bytes())?;
                        put_meta(&mut meta, "seq_reserved_until", &1_000_000u64.to_be_bytes())?;
                    }
                }
                Some(v) if v != FORMAT_VERSION => {
                    return Err(StoreError::Corrupt(format!(
                        "unsupported catalog format {v}"
                    )));
                }
                Some(_) => {}
                None => {}
            }
            drop(meta);
            let _ = txn.open_table(DICT_STRINGS)?;
            let _ = txn.open_table(DICT_IDS)?;
            let _ = txn.open_table(TENANTS)?;
            let _ = txn.open_table(PROJECTS)?;
            let _ = txn.open_table(NAMESPACES)?;
            let _ = txn.open_table(NS_BY_TUPLE)?;
            let _ = txn.open_table(API_KEYS)?;
            let _ = txn.open_table(SESSIONS)?;
            let _ = txn.open_table(INBOX_SPANS)?;
            let _ = txn.open_table(INBOX_CONTENTS)?;
            let _ = txn.open_table(INBOX_OBS)?;
            let _ = txn.open_table(INBOX_PUBLISHED)?;
            let _ = txn.open_table(SEGMENTS)?;
            let _ = txn.open_table(TOMBSTONES)?;
            let _ = txn.open_table(CONFLICTS)?;
            let _ = txn.open_table(BACKUPS)?;
            let _ = txn.open_table(AUDIT)?;
            let _ = txn.open_table(JOBS)?;
            let _ = txn.open_table(RATE_CARDS)?;
            let _ = txn.open_table(FLUSH_JOBS)?;
            let _ = txn.open_table(COMPACTION_JOBS)?;
            let _ = txn.open_table(SEGMENTS_BY_DAY)?;
            let mut meta = txn.open_table(META)?;
            if meta.get("cursor_mac_key")?.is_none() {
                let raw = random_32()?;
                put_meta(&mut meta, "cursor_mac_key", &raw)?;
            }
        }
        txn.commit()?;
        Ok(())
    }

    fn ensure_segment_day_index(&self) -> Result<(), StoreError> {
        {
            let txn = self.db.begin_read()?;
            let meta = txn.open_table(META)?;
            if meta.get("segments_by_day")?.is_some() {
                return Ok(());
            }
        }
        let rows = {
            let txn = self.db.begin_read()?;
            let table = txn.open_table(SEGMENTS)?;
            let mut rows = Vec::new();
            for item in table.range::<&[u8]>(..)? {
                let (key, value) = item?;
                if key.value().len() != 16 {
                    continue;
                }
                let rec: SegmentRec = decode_versioned(value.value(), 1024 * 1024)
                    .map_err(|err| StoreError::Corrupt(err.to_string()))?;
                if rec.state != "published" || rec.generation_removed.is_some() {
                    continue;
                }
                let mut id = [0u8; 16];
                id.copy_from_slice(key.value());
                rows.push((rec.table, rec.day, id));
            }
            rows
        };
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut index = txn.open_table(SEGMENTS_BY_DAY)?;
            for (table, day, id) in &rows {
                index.insert(segment_day_key(*table, *day, id).as_slice(), [].as_slice())?;
            }
            drop(index);
            let mut meta = txn.open_table(META)?;
            put_meta(&mut meta, "segments_by_day", &1u64.to_be_bytes())?;
        }
        txn.commit()?;
        Ok(())
    }

    pub fn segment_day_index(&self, table: u8) -> Result<Vec<(u32, [u8; 16])>, StoreError> {
        let txn = self.db.begin_read()?;
        let stored = match txn.open_table(SEGMENTS_BY_DAY) {
            Ok(stored) => stored,
            Err(_) => return Ok(Vec::new()),
        };
        let start = [table];
        let end = [table.saturating_add(1)];
        let mut rows = Vec::new();
        for item in stored.range(start.as_slice()..end.as_slice())? {
            let (key, _) = item?;
            let bytes = key.value();
            if bytes.len() != 21 || bytes[0] != table {
                continue;
            }
            let mut day_bytes = [0u8; 4];
            day_bytes.copy_from_slice(&bytes[1..5]);
            let mut id = [0u8; 16];
            id.copy_from_slice(&bytes[5..]);
            rows.push((u32::from_be_bytes(day_bytes), id));
        }
        rows.sort();
        Ok(rows)
    }

    pub fn scrub_segments(
        &self,
        now: u64,
        limit: usize,
        min_interval_ns: u64,
    ) -> Result<ScrubReport, StoreError> {
        if limit == 0 {
            return Err(StoreError::Other("scrub limit rejected".into()));
        }
        let mut due = Vec::new();
        {
            let txn = self.db.begin_read()?;
            let table = txn.open_table(SEGMENTS)?;
            for item in table.range::<&[u8]>(..)? {
                let (key, value) = item?;
                if key.value().len() != 16 {
                    continue;
                }
                let rec: SegmentRec = decode_versioned(value.value(), 1024 * 1024)
                    .map_err(|err| StoreError::Corrupt(err.to_string()))?;
                if rec.state != "published" || rec.generation_removed.is_some() {
                    continue;
                }
                let fresh = rec.last_scrub_ns.is_some_and(|scrubbed| {
                    now.saturating_sub(scrubbed) < min_interval_ns
                });
                if fresh {
                    continue;
                }
                let mut id = [0u8; 16];
                id.copy_from_slice(key.value());
                due.push((rec.last_scrub_ns.unwrap_or(0), id, rec));
            }
        }
        due.sort_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(&right.1)));
        let mut report = ScrubReport {
            checked: 0,
            quarantined: 0,
        };
        for (_scrubbed, id, rec) in due.into_iter().take(limit) {
            let path = crate::segment::confined_join(&self.root, &rec.object_key)?;
            let intact = match std::fs::read(&path) {
                Ok(bytes) => {
                    let digest: [u8; 32] = Sha256::digest(&bytes).into();
                    digest == rec.sha256 && bytes.len() as u64 == rec.size
                }
                Err(_) => false,
            };
            if intact {
                self.note_segment_scrub(&id, now, None)?;
            } else {
                let marker = crate::schema_gate::quarantine_name(&rec.object_key);
                let _ = crate::schema_gate::note_quarantine(
                    &self.root,
                    &marker,
                    "segment checksum mismatch",
                );
                self.note_segment_scrub(&id, now, Some("quarantined"))?;
                report.quarantined += 1;
            }
            report.checked += 1;
        }
        Ok(report)
    }

    fn note_segment_scrub(
        &self,
        id: &[u8; 16],
        now: u64,
        state: Option<&str>,
    ) -> Result<(), StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let mut table = txn.open_table(SEGMENTS)?;
        let Some(raw) = table.get(id.as_slice())? else {
            return Ok(());
        };
        let bytes = raw.value().to_vec();
        drop(raw);
        let mut rec: SegmentRec = decode_versioned(&bytes, 1024 * 1024)
            .map_err(|err| StoreError::Corrupt(err.to_string()))?;
        if rec.state != "published" {
            return Ok(());
        }
        if let Some(state) = state {
            rec.state = state.to_string();
        }
        rec.last_scrub_ns = Some(now);
        let stored = encode_versioned(&rec, 1024 * 1024)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        table.insert(id.as_slice(), stored.as_slice())?;
        drop(table);
        txn.commit()?;
        Ok(())
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn fence_tenant(&self, tenant: &[u8; 16], shard: &str) -> Result<(), StoreError> {
        let dir = self.root.join("fence");
        std::fs::create_dir_all(&dir)?;
        let path = dir.join(hex::encode(tenant));
        let temporary = path.with_extension("tmp");
        std::fs::write(&temporary, shard.as_bytes())?;
        std::fs::File::open(&temporary)?.sync_all()?;
        std::fs::rename(temporary, path)?;
        Ok(())
    }

    pub fn tenant_fence(&self, tenant: &[u8; 16]) -> Result<Option<String>, StoreError> {
        let path = self.root.join("fence").join(hex::encode(tenant));
        if !path.exists() {
            return Ok(None);
        }
        Ok(Some(std::fs::read_to_string(path)?))
    }

    pub fn format_version(&self) -> Result<u32, StoreError> {
        let txn = self.db.begin_read()?;
        let meta = txn.open_table(META)?;
        let Some(value) = meta.get("format_version")? else {
            return Ok(0);
        };
        let bytes = value.value();
        if bytes.len() == 4 {
            let mut arr = [0u8; 4];
            arr.copy_from_slice(bytes);
            return Ok(u32::from_be_bytes(arr));
        }
        Ok(u64_from_bytes(bytes) as u32)
    }

    pub fn read_u64_meta(&self, key: &str) -> Result<u64, StoreError> {
        let txn = self.db.begin_read()?;
        let meta = txn.open_table(META)?;
        let Some(v) = meta.get(key)? else {
            return Ok(0);
        };
        let bytes = v.value();
        if bytes.len() != 8 {
            return Ok(0);
        }
        let mut arr = [0u8; 8];
        arr.copy_from_slice(bytes);
        Ok(u64::from_be_bytes(arr))
    }

    pub fn unpublished_backlog(&self) -> Result<UnpublishedBacklog, StoreError> {
        let txn = self.db.begin_read()?;
        let meta = txn.open_table(META)?;
        let accepted = read_meta_ro(&meta, "accepted_seq")?;
        drop(meta);
        let published = txn.open_table(INBOX_PUBLISHED)?;
        let spans = txn.open_table(INBOX_SPANS)?;
        let mut span_backlog = TableBacklog::default();
        for item in spans.range::<u64>(..)? {
            let (seq, value) = item?;
            if seq.value() > accepted || published.get(seq.value())?.is_some() {
                continue;
            }
            note_backlog(
                &mut span_backlog,
                value.value().len() as u64,
                decode_versioned::<SpanRecord>(value.value(), MAX_SPAN)
                    .ok()
                    .map(|row| row.received_ns),
            );
        }
        drop(spans);
        let contents = txn.open_table(INBOX_CONTENTS)?;
        let mut content_backlog = TableBacklog::default();
        for item in contents.range::<u64>(..)? {
            let (seq, value) = item?;
            if seq.value() > accepted || published.get(seq.value())?.is_some() {
                continue;
            }
            note_backlog(
                &mut content_backlog,
                value.value().len() as u64,
                decode_versioned::<ContentRecord>(value.value(), MAX_CONTENT)
                    .ok()
                    .map(|row| row.first_accepted_ns),
            );
        }
        drop(contents);
        let observations = txn.open_table(INBOX_OBS)?;
        let mut observation_backlog = TableBacklog::default();
        for item in observations.range::<u64>(..)? {
            let (seq, value) = item?;
            if seq.value() > accepted || published.get(seq.value())?.is_some() {
                continue;
            }
            note_backlog(
                &mut observation_backlog,
                value.value().len() as u64,
                decode_versioned::<ObservationRecord>(value.value(), 256 * 1024)
                    .ok()
                    .map(|row| row.received_ns),
            );
        }
        Ok(UnpublishedBacklog {
            spans: span_backlog,
            contents: content_backlog,
            observations: observation_backlog,
        })
    }

    pub fn inbox_rows(&self) -> Result<(u64, u64, u64), StoreError> {
        let txn = self.db.begin_read()?;
        Ok((
            count_u64_table(&txn.open_table(INBOX_SPANS)?)?,
            count_u64_table(&txn.open_table(INBOX_CONTENTS)?)?,
            count_u64_table(&txn.open_table(INBOX_OBS)?)?,
        ))
    }

    pub fn catalog_bytes(&self) -> Result<u64, StoreError> {
        Ok(std::fs::metadata(self.root.join("catalog.redb"))?.len())
    }

    pub fn sample_ops(&self) -> Result<OpsSample, StoreError> {
        let txn = self.db.begin_read()?;
        let (span_bytes, span_oldest) = inbox_span_stats(&txn.open_table(INBOX_SPANS)?)?;
        let (content_bytes, content_oldest) = inbox_content_stats(&txn.open_table(INBOX_CONTENTS)?)?;
        let (observation_bytes, observation_oldest) =
            inbox_observation_stats(&txn.open_table(INBOX_OBS)?)?;
        drop(txn);
        let generation = self.read_u64_meta("catalog_generation")?;
        let indexed = self.index_generation()?;
        let oldest_snapshot_ns = self.oldest_live_pin(now_ns());
        Ok(OpsSample {
            inbox_bytes: span_bytes + content_bytes + observation_bytes,
            inbox_span_oldest_ns: span_oldest,
            inbox_content_oldest_ns: content_oldest,
            inbox_observation_oldest_ns: observation_oldest,
            index_lag_generations: generation.saturating_sub(indexed),
            oldest_snapshot_ns,
            disk_free_ratio: volume_free_ratio(&self.root),
            backup_completed_ns: self.meta_u64_opt("backup_completed_ns")?,
            recovery_committed_ns: self.meta_u64_opt("recovery_committed_ns")?,
        })
    }

    fn index_generation(&self) -> Result<u64, StoreError> {
        let txn = self.index.begin_read()?;
        let table = match txn.open_table(IDX_WATERMARKS) {
            Ok(table) => table,
            Err(_) => return Ok(0),
        };
        let Some(raw) = table.get("case_segments")? else {
            return Ok(0);
        };
        let bytes = raw.value();
        if bytes.len() < 8 {
            return Ok(0);
        }
        let mut arr = [0u8; 8];
        arr.copy_from_slice(&bytes[..8]);
        Ok(u64::from_be_bytes(arr))
    }

    fn meta_u64_opt(&self, key: &str) -> Result<Option<u64>, StoreError> {
        let txn = self.db.begin_read()?;
        let meta = txn.open_table(META)?;
        let Some(value) = meta.get(key)? else {
            return Ok(None);
        };
        let bytes = value.value();
        if bytes.len() != 8 {
            return Ok(None);
        }
        let mut arr = [0u8; 8];
        arr.copy_from_slice(bytes);
        Ok(Some(u64::from_be_bytes(arr)))
    }

    pub fn list_keys(&self, tenant: &[u8; 16]) -> Result<Vec<KeyInfo>, StoreError> {
        let txn = self.db.begin_read()?;
        let keys = txn.open_table(API_KEYS)?;
        let mut out = Vec::new();
        for item in keys.range::<&[u8]>(..)? {
            let (key, value) = item?;
            if key.value().len() != 16 {
                continue;
            }
            let rec: KeyRec = decode_versioned(value.value(), 64 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            if rec.tenant != *tenant {
                continue;
            }
            let mut key_id = [0u8; 16];
            key_id.copy_from_slice(key.value());
            out.push(KeyInfo {
                key_id,
                kind: rec.kind,
                status: rec.status,
            });
        }
        Ok(out)
    }

    pub fn retention(&self) -> Result<RetentionPolicy, StoreError> {
        let stored_content = self.read_u64_meta("content_days")? as u32;
        let content_days = if stored_content == 0 {
            u32::try_from(self.content_ttl_ns / 86_400 / 1_000_000_000).unwrap_or(0)
        } else {
            stored_content
        };
        Ok(RetentionPolicy {
            facts_days: self.read_u64_meta("facts_days")? as u32,
            content_days,
            policy_epoch: self.read_u64_meta("policy_epoch")?,
        })
    }

    pub fn set_retention(&self, facts_days: u32, content_days: u32) -> Result<u64, StoreError> {
        if !(1..=3650).contains(&facts_days) || !(1..=3650).contains(&content_days) {
            return Err(StoreError::Other("retention days out of range".into()));
        }
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let epoch = self.read_u64_meta("policy_epoch")?.saturating_add(1);
        let replay = serde_json::json!({
            "facts_days": facts_days,
            "content_days": content_days,
            "policy_epoch": epoch,
        });
        self.commit_control_locked("retention", replay, |txn| {
            let mut meta = txn.open_table(META)?;
            put_meta(&mut meta, "facts_days", &u64::from(facts_days).to_be_bytes())?;
            put_meta(&mut meta, "content_days", &u64::from(content_days).to_be_bytes())?;
            put_meta(&mut meta, "policy_epoch", &epoch.to_be_bytes())?;
            Ok(true)
        })?;
        Ok(epoch)
    }

    pub fn revoke_key(&self, tenant: &[u8; 16], key_id: &[u8; 16]) -> Result<(), StoreError> {
        self.update_key(Some(tenant), key_id, |rec| {
            rec.status = "revoked".into();
        })
    }

    pub fn revoke_key_id(&self, key_id: &[u8; 16]) -> Result<(), StoreError> {
        self.update_key(None, key_id, |rec| {
            rec.status = "revoked".into();
        })
    }

    pub fn set_key_expiry(
        &self,
        tenant: &[u8; 16],
        key_id: &[u8; 16],
        expires_at: u64,
    ) -> Result<(), StoreError> {
        self.update_key(Some(tenant), key_id, |rec| {
            rec.expires_at = Some(expires_at);
        })
    }

    fn update_key(
        &self,
        tenant: Option<&[u8; 16]>,
        key_id: &[u8; 16],
        edit: impl FnOnce(&mut KeyRec),
    ) -> Result<(), StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut keys = txn.open_table(API_KEYS)?;
            let raw = keys
                .get(key_id.as_slice())?
                .ok_or_else(|| StoreError::Other("unknown key".into()))?;
            let mut rec: KeyRec = decode_versioned(raw.value(), 64 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            drop(raw);
            if let Some(tenant) = tenant {
                if rec.tenant != *tenant {
                    return Err(StoreError::Other("unknown key".into()));
                }
            }
            edit(&mut rec);
            let bytes = encode_versioned(&rec, 64 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            keys.insert(key_id.as_slice(), bytes.as_slice())?;
        }
        txn.commit()?;
        Ok(())
    }

    pub fn provision_key(
        &self,
        kind: u8,
        tenant: [u8; 16],
        project: [u8; 16],
        roles: Vec<String>,
    ) -> Result<(String, [u8; 16]), StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|e| e.into_inner());
        let issued = self.insert_key_locked(kind, tenant, project, roles)?;
        Ok((issued.token, issued.key_id))
    }

    pub fn provision_host_key(&self, kind: u8) -> Result<HostKey, StoreError> {
        let Some(roles) = host_roles(kind) else {
            return Err(StoreError::Other("unknown key kind".into()));
        };
        let _guard = self.write.lock().unwrap_or_else(|e| e.into_inner());
        let (tenant, project) = match self.earliest_key_placement()? {
            Some(existing) => existing,
            None => {
                let mut tenant = [0u8; 16];
                let mut project = [0u8; 16];
                tenant.copy_from_slice(&random_32()?[..16]);
                project.copy_from_slice(&random_32()?[..16]);
                (tenant, project)
            }
        };
        self.insert_key_locked(kind, tenant, project, roles)
    }

    fn earliest_key_placement(&self) -> Result<Option<([u8; 16], [u8; 16])>, StoreError> {
        let txn = self.db.begin_read()?;
        let keys = match txn.open_table(API_KEYS) {
            Ok(keys) => keys,
            Err(_) => return Ok(None),
        };
        let mut best: Option<(u64, [u8; 16], [u8; 16], [u8; 16])> = None;
        for item in keys.range::<&[u8]>(..)? {
            let (key, value) = item?;
            if key.value().len() != 16 {
                continue;
            }
            let rec: KeyRec = decode_versioned(value.value(), 64 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            let mut key_id = [0u8; 16];
            key_id.copy_from_slice(key.value());
            let replace = match best {
                None => true,
                Some((created_at, existing_id, _, _)) => {
                    rec.created_at < created_at || (rec.created_at == created_at && key_id < existing_id)
                }
            };
            if replace {
                best = Some((rec.created_at, key_id, rec.tenant, rec.project));
            }
        }
        Ok(best.map(|(_, _, tenant, project)| (tenant, project)))
    }

    fn insert_key_locked(
        &self,
        kind: u8,
        tenant: [u8; 16],
        project: [u8; 16],
        roles: Vec<String>,
    ) -> Result<HostKey, StoreError> {
        let key_id = *Uuid::now_v7().as_bytes();
        let secret = random_32()?;
        let digest: [u8; 32] = Sha256::digest(secret).into();
        let rec = KeyRec {
            secret_sha256: digest,
            kind,
            tenant,
            project,
            namespaces: Vec::new(),
            roles: roles.clone(),
            status: "active".into(),
            created_at: now_ns(),
            expires_at: None,
        };
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|e| StoreError::Unavailable(e.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut keys = txn.open_table(API_KEYS)?;
            let bytes = encode_versioned(&rec, 64 * 1024).map_err(|e| StoreError::Other(e.to_string()))?;
            keys.insert(key_id.as_slice(), bytes.as_slice())?;
            let mut tenants = txn.open_table(TENANTS)?;
            tenants.insert(tenant.as_slice(), tenant.as_slice())?;
            let mut projects = txn.open_table(PROJECTS)?;
            projects.insert(project.as_slice(), project.as_slice())?;
        }
        txn.commit()?;
        let prefix = match kind {
            1 => "aik_",
            2 => "ark_",
            3 => "ack_",
            _ => "adk_",
        };
        let token = format!(
            "{prefix}{}.{}",
            hex::encode(key_id),
            base64_secret(&secret)
        );
        Ok(HostKey {
            token,
            key_id,
            tenant,
            project,
            roles,
        })
    }

    pub fn authenticate(&self, token: &str) -> Result<AuthScope, StoreError> {
        let (prefix, rest) = split_token(token).ok_or_else(|| StoreError::Other("bad key".into()))?;
        let kind = match prefix {
            "aik_" => 1,
            "ark_" => 2,
            "ack_" => 3,
            "adk_" => 4,
            _ => return Err(StoreError::Other("bad key".into())),
        };
        let (id_hex, secret_b64) = rest
            .split_once('.')
            .ok_or_else(|| StoreError::Other("bad key".into()))?;
        let key_id = hex::decode(id_hex).map_err(|e| StoreError::Other(e.to_string()))?;
        if key_id.len() != 16 {
            return Err(StoreError::Other("bad key".into()));
        }
        let secret = decode_secret(secret_b64).ok_or_else(|| StoreError::Other("bad key".into()))?;
        let digest: [u8; 32] = Sha256::digest(secret).into();
        let txn = self.db.begin_read()?;
        let keys = txn.open_table(API_KEYS)?;
        let Some(raw) = keys.get(key_id.as_slice())? else {
            return Err(StoreError::Other("unknown key".into()));
        };
        let rec: KeyRec = decode_versioned(raw.value(), 64 * 1024)
            .map_err(|e| StoreError::Other(e.to_string()))?;
        if rec.kind != kind || rec.status != "active" {
            return Err(StoreError::Other("unknown key".into()));
        }
        if let Some(expires_at) = rec.expires_at {
            if expires_at <= now_ns() {
                return Err(StoreError::Other("unknown key".into()));
            }
        }
        let diff = subtle_eq(&rec.secret_sha256, &digest);
        if !diff {
            return Err(StoreError::Other("unknown key".into()));
        }
        let mut id = [0u8; 16];
        id.copy_from_slice(&key_id);
        Ok(AuthScope {
            tenant: rec.tenant,
            project: rec.project,
            key_id: id,
            namespaces: rec.namespaces,
            allow_create_namespace: rec.roles.iter().any(|role| role == "ingest" || role == "backfill"),
            roles: rec.roles,
        })
    }

    pub fn issue_console_login(
        &self,
        scope: &AuthScope,
        roles: Vec<String>,
        now: u64,
    ) -> Result<String, StoreError> {
        let secret = random_32()?;
        let token = base64_secret(&secret);
        let key: [u8; 32] = Sha256::digest(&secret).into();
        let rec = SessionRec {
            key_id: scope.key_id,
            roles,
            expires_at: now.saturating_add(10 * 60 * 1_000_000_000),
            csrf_secret: random_32()?,
            one_time: true,
            tenant: scope.tenant,
            project: scope.project,
            namespaces: scope.namespaces.clone(),
        };
        self.insert_session(&key, &rec)?;
        Ok(token)
    }

    pub fn exchange_console_login(
        &self,
        token: &str,
        now: u64,
    ) -> Result<(String, String), StoreError> {
        let secret = decode_secret(token).ok_or_else(|| StoreError::Other("bad login".into()))?;
        if secret.len() != 32 {
            return Err(StoreError::Other("bad login".into()));
        }
        let mut presented = [0u8; 32];
        presented.copy_from_slice(&secret);
        let key: [u8; 32] = Sha256::digest(presented).into();
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let prior = {
            let table = txn.open_table(SESSIONS)?;
            let Some(raw) = table.get(key.as_slice())? else {
                return Err(StoreError::Other("bad login".into()));
            };
            decode_versioned::<SessionRec>(raw.value(), 64 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?
        };
        if !prior.one_time || prior.expires_at < now {
            return Err(StoreError::Other("bad login".into()));
        }
        {
            let mut table = txn.open_table(SESSIONS)?;
            table.remove(key.as_slice())?;
        }
        let session_secret = random_32()?;
        let cookie = base64_secret(&session_secret);
        let csrf = hex::encode(prior.csrf_secret);
        let session_key: [u8; 32] = Sha256::digest(session_secret).into();
        let rec = SessionRec {
            one_time: false,
            expires_at: now.saturating_add(12 * 60 * 60 * 1_000_000_000),
            ..prior
        };
        {
            let mut table = txn.open_table(SESSIONS)?;
            let bytes = encode_versioned(&rec, 64 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            table.insert(session_key.as_slice(), bytes.as_slice())?;
        }
        txn.commit()?;
        Ok((cookie, csrf))
    }

    pub fn console_session(&self, cookie: &str, now: u64) -> Result<ConsoleSession, StoreError> {
        let secret = decode_secret(cookie).ok_or_else(|| StoreError::Other("bad session".into()))?;
        if secret.len() != 32 {
            return Err(StoreError::Other("bad session".into()));
        }
        let mut presented = [0u8; 32];
        presented.copy_from_slice(&secret);
        let key: [u8; 32] = Sha256::digest(presented).into();
        let txn = self.db.begin_read()?;
        let table = txn.open_table(SESSIONS)?;
        let Some(raw) = table.get(key.as_slice())? else {
            return Err(StoreError::Other("bad session".into()));
        };
        let rec: SessionRec = decode_versioned(raw.value(), 64 * 1024)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        if rec.one_time || rec.expires_at < now {
            return Err(StoreError::Other("bad session".into()));
        }
        Ok(ConsoleSession {
            scope: AuthScope {
                tenant: rec.tenant,
                project: rec.project,
                key_id: rec.key_id,
                namespaces: rec.namespaces,
                allow_create_namespace: false,
                roles: rec.roles.clone(),
            },
            roles: rec.roles,
            csrf_secret: rec.csrf_secret,
        })
    }

    pub fn csrf_matches(session: &ConsoleSession, presented: &str) -> bool {
        let Ok(bytes) = hex::decode(presented) else {
            return false;
        };
        if bytes.len() != 32 {
            return false;
        }
        let mut raw = [0u8; 32];
        raw.copy_from_slice(&bytes);
        subtle_eq(&session.csrf_secret, &raw)
    }

    pub fn revoke_console_session(&self, cookie: &str) -> Result<(), StoreError> {
        let secret = decode_secret(cookie).ok_or_else(|| StoreError::Other("bad session".into()))?;
        if secret.len() != 32 {
            return Err(StoreError::Other("bad session".into()));
        }
        let mut presented = [0u8; 32];
        presented.copy_from_slice(&secret);
        let key: [u8; 32] = Sha256::digest(presented).into();
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut table = txn.open_table(SESSIONS)?;
            table.remove(key.as_slice())?;
        }
        txn.commit()?;
        Ok(())
    }

    pub fn invalidate_sessions(&self) -> Result<(), StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut table = txn.open_table(SESSIONS)?;
            let keys: Vec<Vec<u8>> = table
                .range::<&[u8]>(..)?
                .map(|item| item.map(|(key, _)| key.value().to_vec()))
                .collect::<Result<_, _>>()?;
            for key in keys {
                table.remove(key.as_slice())?;
            }
        }
        txn.commit()?;
        Ok(())
    }

    fn insert_session(&self, key: &[u8; 32], rec: &SessionRec) -> Result<(), StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut table = txn.open_table(SESSIONS)?;
            let bytes = encode_versioned(rec, 64 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            table.insert(key.as_slice(), bytes.as_slice())?;
        }
        txn.commit()?;
        Ok(())
    }

    pub fn accept(
        &self,
        scope: &AuthScope,
        service: &str,
        environment: &str,
        spans: Vec<SpanRecord>,
        contents: Vec<(ContentRecord, ObservationRecord)>,
        now: u64,
    ) -> Result<IngestReceipt, StoreError> {
        let mut results = self.accept_group(vec![IngestBatch {
            scope: scope.clone(),
            service: service.to_string(),
            environment: environment.to_string(),
            spans,
            contents,
            now,
        }])?;
        match results.pop() {
            Some(result) => result,
            None => Err(StoreError::Other("empty accept".into())),
        }
    }

    pub fn accept_group(
        &self,
        batches: Vec<IngestBatch>,
    ) -> Result<Vec<Result<IngestReceipt, StoreError>>, StoreError> {
        if batches.is_empty() {
            return Ok(Vec::new());
        }
        for batch in &batches {
            if let Some(shard) = self.tenant_fence(&batch.scope.tenant)? {
                return Err(StoreError::Unavailable(format!("tenant moved to {shard}")));
            }
        }
        {
            let _guard = self.write.lock().unwrap_or_else(|e| e.into_inner());
            self.ensure_sequence_reserve_locked()?;
            let watermark = self.read_u64_meta("time_watermark_ns")?;
            for batch in &batches {
                if batch.now.saturating_add(1_000_000_000) < watermark {
                    continue;
                }
                self.journal_namespace_locked(
                    &batch.scope,
                    &batch.service,
                    &batch.environment,
                    batch.now,
                )?;
            }
        }
        for _attempt in 0..3 {
            let (generation, deletion, priors) = self.retained_priors(&batches)?;
            if let Some(results) = self.accept_prepared(&batches, &priors, generation, deletion)? {
                return Ok(results);
            }
        }
        Err(StoreError::Unavailable(
            "content lookup was invalidated".into(),
        ))
    }

    fn retained_priors(
        &self,
        batches: &[IngestBatch],
    ) -> Result<(u64, u64, HashMap<([u8; 16], [u8; 16], String, String), ContentRecord>), StoreError>
    {
        let generation = self.read_u64_meta("catalog_generation")?;
        let deletion = self.read_u64_meta("deletion_epoch")?;
        let mut priors = HashMap::new();
        for batch in batches {
            let Some(namespace) = self.namespace_id(&batch.scope, &batch.service, &batch.environment)?
            else {
                continue;
            };
            for (content, _) in &batch.contents {
                if let Some(prior) = self.find_content(
                    &namespace,
                    &content.hash,
                    &content.wire_schema_version,
                    &content.redaction_policy,
                )? {
                    priors.insert(
                        (
                            namespace,
                            content.hash,
                            content.wire_schema_version.clone(),
                            content.redaction_policy.clone(),
                        ),
                        prior,
                    );
                }
            }
        }
        Ok((generation, deletion, priors))
    }

    fn accept_prepared(
        &self,
        batches: &[IngestBatch],
        priors: &HashMap<([u8; 16], [u8; 16], String, String), ContentRecord>,
        generation: u64,
        deletion_epoch: u64,
    ) -> Result<Option<Vec<Result<IngestReceipt, StoreError>>>, StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|e| e.into_inner());
        if self.read_u64_meta("catalog_generation")? != generation
            || self.read_u64_meta("deletion_epoch")? != deletion_epoch
        {
            return Ok(None);
        }
        if self.inbox_over_quota()? {
            return Err(StoreError::Quota);
        }
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|e| StoreError::Unavailable(e.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let (mut next_seq, reserved, content_ttl) = {
            let meta = txn.open_table(META)?;
            let content_ttl = match read_meta_rw(&meta, "content_days")? {
                0 => self.content_ttl_ns,
                days => days.saturating_mul(86_400).saturating_mul(1_000_000_000),
            };
            let reserved = read_meta_rw(&meta, "seq_reserved_until")?;
            let next_seq = read_meta_rw(&meta, "next_seq")?.max(1);
            if next_seq >= reserved {
                return Err(StoreError::Quota);
            }
            (next_seq, reserved, content_ttl)
        };
        let mut results = Vec::with_capacity(batches.len());
        let mut touched = Vec::new();
        let mut latest_now = 0u64;
        for batch in batches {
            match self.accept_batch(
                &txn,
                &batch,
                &mut next_seq,
                reserved,
                content_ttl,
                priors,
            ) {
                Ok((receipt, cases)) => {
                    latest_now = latest_now.max(batch.now);
                    touched.extend(cases);
                    results.push(Ok(receipt));
                }
                Err(StoreError::Unavailable(message)) if message.contains("clock moved backwards") => {
                    results.push(Err(StoreError::Unavailable(message)));
                }
                Err(StoreError::Revoked) => results.push(Err(StoreError::Revoked)),
                Err(err) => return Err(err),
            }
        }
        if results.iter().all(|result| result.is_err()) {
            return Ok(Some(results));
        }
        let watermark = next_seq.saturating_sub(1);
        {
            let mut meta = txn.open_table(META)?;
            put_meta(&mut meta, "next_seq", &next_seq.to_be_bytes())?;
            put_meta(&mut meta, "accepted_seq", &watermark.to_be_bytes())?;
        }
        for result in &mut results {
            if let Ok(receipt) = result {
                receipt.accepted_watermark = watermark;
            }
        }
        txn.commit()?;
        drop(_guard);
        self.project_cases(&touched, latest_now)?;
        Ok(Some(results))
    }

    fn inbox_over_quota(&self) -> Result<bool, StoreError> {
        let txn = self.db.begin_read()?;
        let (spans, _) = inbox_span_stats(&txn.open_table(INBOX_SPANS)?)?;
        let (contents, _) = inbox_content_stats(&txn.open_table(INBOX_CONTENTS)?)?;
        let (observations, _) = inbox_observation_stats(&txn.open_table(INBOX_OBS)?)?;
        Ok(spans
            .saturating_add(contents)
            .saturating_add(observations)
            >= INBOX_QUOTA_BYTES)
    }

    fn accept_batch(
        &self,
        txn: &redb::WriteTransaction,
        batch: &IngestBatch,
        next_seq: &mut u64,
        reserved: u64,
        content_ttl: u64,
        priors: &HashMap<([u8; 16], [u8; 16], String, String), ContentRecord>,
    ) -> Result<(IngestReceipt, Vec<([u8; 16], [u8; 16])>), StoreError> {
        let IngestBatch {
            scope,
            service,
            environment,
            spans,
            contents,
            now,
        } = batch;
        let mut spans = spans.clone();
        let mut contents = contents.clone();
        let now = *now;
        if !key_is_active(txn, &scope.key_id, now)? {
            return Err(StoreError::Revoked);
        }
        {
            let mut meta = txn.open_table(META)?;
            let watermark_time = read_meta_rw(&meta, "time_watermark_ns")?;
            if now + 1_000_000_000 < watermark_time {
                return Err(StoreError::Unavailable(
                    "clock moved backwards; admission paused".into(),
                ));
            }
            put_meta(&mut meta, "time_watermark_ns", &now.to_be_bytes())?;
            drop(meta);
            let day = day_of(now);
            self.rotate_identity(&txn, day)?;
            let ns = self.ensure_namespace(&txn, scope, service, environment, now)?;
            for span in &mut spans {
                span.namespace_id = ns;
                span.span_record_id =
                    infra_model::span_record_id(&ns, &span.trace_id, &span.span_id);
            }
            for (content, obs) in &mut contents {
                content.namespace_id = ns;
                obs.namespace_id = ns;
                content.content_id = infra_model::content_id(
                    &ns,
                    &content.wire_schema_version,
                    &content.redaction_policy,
                    &content.hash,
                );
                obs.content_id = content.content_id;
            }
            let mut span_out = Vec::new();
            let mut new_spans = 0u64;
            let mut dup_spans = 0u64;
            let mut touched: Vec<([u8; 16], [u8; 16])> = Vec::new();
            let mut inbox = txn.open_table(INBOX_SPANS)?;
            for span in spans {
                let key = span_key(&span.namespace_id, &span.trace_id, &span.span_id);
                if let Some(existing) = self.lookup_span(&txn, day, &key)? {
                    if existing.source_digest == span.source_digest {
                        dup_spans += 1;
                        span_out.push(RecordOutcome::Duplicate);
                    } else {
                        self.note_conflict(&txn, &ns, b"span", &existing.source_digest, &span.source_digest)?;
                        span_out.push(RecordOutcome::Rejected(RejectCode::SpanConflict));
                    }
                    continue;
                }
                if case_tombstone_write(&txn, &ns, &span.trace_id)? {
                    span_out.push(RecordOutcome::Rejected(RejectCode::SpanConflict));
                    continue;
                }
                let seq = *next_seq;
                *next_seq += 1;
                if *next_seq >= reserved {
                    return Err(StoreError::Quota);
                }
                let mut stored = span;
                stored.accepted_seq = seq;
                stored.received_ns = now;
                let bytes = encode_versioned(&stored, MAX_SPAN)
                    .map_err(|e| StoreError::Other(e.to_string()))?;
                inbox.insert(seq, bytes.as_slice())?;
                let ident = encode_versioned(
                    &SpanIdent {
                        accepted_seq: seq,
                        source_digest: stored.source_digest,
                    },
                    128,
                )
                .map_err(|e| StoreError::Other(e.to_string()))?;
                let mut day_table = txn.open_table(span_ident_table(day))?;
                day_table.insert(key.as_slice(), ident.as_slice())?;
                self.touch_job(&txn, &ns, &stored.trace_id, seq)?;
                touched.push((stored.namespace_id, stored.trace_id));
                new_spans += 1;
                span_out.push(RecordOutcome::Accepted);
            }
            drop(inbox);
            let mut content_out = Vec::new();
            let mut inbox_c = txn.open_table(INBOX_CONTENTS)?;
            let mut inbox_o = txn.open_table(INBOX_OBS)?;
            for (mut content, mut obs) in contents {
                let schema_id = intern(&txn, 1, &content.wire_schema_version)?;
                let policy_id = intern(&txn, 2, &content.redaction_policy)?;
                let key = content_key(&content.namespace_id, schema_id, policy_id, &content.hash);
                if let Some(existing) = self.lookup_content(&txn, day, &key)? {
                    if existing.sha256 != content.sha256 {
                        content_out.push(RecordOutcome::Rejected(RejectCode::ContentConflict));
                        continue;
                    }
                    content.expires_ns = existing.expires_ns;
                    content.first_accepted_ns = existing.first_accepted_ns;
                    content.first_accepted_seq = existing.accepted_seq;
                } else if let Some(prior) = priors.get(&(
                    content.namespace_id,
                    content.hash,
                    content.wire_schema_version.clone(),
                    content.redaction_policy.clone(),
                )) {
                    if prior.sha256 != content.sha256 {
                        content_out.push(RecordOutcome::Rejected(RejectCode::ContentConflict));
                        continue;
                    }
                    content.expires_ns = prior.expires_ns;
                    content.first_accepted_ns = prior.first_accepted_ns;
                    content.first_accepted_seq = prior.first_accepted_seq;
                    content.body_state = prior.body_state;
                    if prior.body_state != BodyState::Retained {
                        content.body = None;
                    }
                } else {
                    let seq = *next_seq;
                    *next_seq += 1;
                    if *next_seq >= reserved {
                        return Err(StoreError::Quota);
                    }
                    content.accepted_placeholder(seq, now, content_ttl);
                    let bytes = encode_versioned(&content, MAX_CONTENT)
                        .map_err(|e| StoreError::Other(e.to_string()))?;
                    inbox_c.insert(seq, bytes.as_slice())?;
                    let ident = encode_versioned(
                        &ContentIdent {
                            accepted_seq: seq,
                            sha256: content.sha256,
                            byte_len: content.byte_len,
                            expires_ns: content.expires_ns,
                            first_accepted_ns: content.first_accepted_ns,
                        },
                        256,
                    )
                    .map_err(|e| StoreError::Other(e.to_string()))?;
                    let mut day_table = txn.open_table(content_ident_table(day))?;
                    day_table.insert(key.as_slice(), ident.as_slice())?;
                }
                let obs_key = obs.observation_id.to_vec();
                if self.lookup_obs(&txn, day, &obs_key)? {
                    content_out.push(RecordOutcome::Duplicate);
                    continue;
                }
                let seq = *next_seq;
                *next_seq += 1;
                if *next_seq >= reserved {
                    return Err(StoreError::Quota);
                }
                obs.accepted_seq = seq;
                obs.received_ns = now;
                let bytes = encode_versioned(&obs, 256 * 1024)
                    .map_err(|e| StoreError::Other(e.to_string()))?;
                inbox_o.insert(seq, bytes.as_slice())?;
                let mut day_table = txn.open_table(obs_ident_table(day))?;
                let seq_bytes = seq.to_be_bytes();
                day_table.insert(obs_key.as_slice(), seq_bytes.as_slice())?;
                content_out.push(RecordOutcome::Accepted);
            }
            Ok((
                IngestReceipt {
                    spans: span_out,
                    contents: content_out,
                    accepted_watermark: next_seq.saturating_sub(1),
                    new_spans,
                    duplicate_spans: dup_spans,
                },
                touched,
            ))
        }
    }

    fn ensure_sequence_reserve_locked(&self) -> Result<(), StoreError> {
        let next = self.read_u64_meta("next_seq")?.max(1);
        let reserved = self.read_u64_meta("seq_reserved_until")?;
        if reserved.saturating_sub(next) >= SEQ_BLOCK {
            return Ok(());
        }
        let until = reserved.max(next).saturating_add(SEQ_BLOCK);
        let head = crate::journal::read_head(&self.root)?;
        let prepared = crate::journal::prepare_control(
            &self.root,
            "reserve",
            &head,
            serde_json::json!({ "seq_reserved_until": until }),
        )?;
        if let Some((store, shard)) = self.remote_pair() {
            if let Err(err) = crate::remote::upload_commit(store.as_ref(), &shard, &self.root, &prepared) {
                if next >= reserved {
                    return Err(err);
                }
                return Ok(());
            }
        }
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut meta = txn.open_table(META)?;
            let current = read_meta_rw(&meta, "seq_reserved_until")?;
            if until > current {
                put_meta(&mut meta, "seq_reserved_until", &until.to_be_bytes())?;
            }
            put_meta(&mut meta, "recovery_seq", &prepared.recovery_seq.to_be_bytes())?;
            put_meta(&mut meta, "recovery_digest", &prepared.digest)?;
            put_meta(&mut meta, "recovery_op", prepared.operation_id.as_bytes())?;
            put_meta(&mut meta, "recovery_committed_ns", &now_ns().to_be_bytes())?;
        }
        txn.commit()?;
        crate::journal::write_head(&self.root, &prepared)?;
        Ok(())
    }

    fn remote_pair(&self) -> Option<(Arc<dyn object_store::ObjectStore>, String)> {
        self.remote_cache
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .as_ref()
            .map(|remote| (Arc::clone(&remote.store), remote.shard.clone()))
    }

    fn replay_reserve(&self, replay: &serde_json::Value) -> Result<bool, StoreError> {
        let until = replay
            .get("seq_reserved_until")
            .and_then(|value| value.as_u64())
            .filter(|until| *until > 0)
            .ok_or_else(|| StoreError::Corrupt("replayed sequence reserve is out of range".into()))?;
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let changed = {
            let mut meta = txn.open_table(META)?;
            let reserved = read_meta_rw(&meta, "seq_reserved_until")?;
            let next = read_meta_rw(&meta, "next_seq")?.max(1);
            let mut changed = false;
            if until > reserved {
                put_meta(&mut meta, "seq_reserved_until", &until.to_be_bytes())?;
                changed = true;
            }
            if until > next {
                put_meta(&mut meta, "next_seq", &until.to_be_bytes())?;
                changed = true;
            }
            changed
        };
        if changed {
            txn.commit()?;
        }
        Ok(changed)
    }

    fn project_cases(&self, touched: &[([u8; 16], [u8; 16])], now: u64) -> Result<(), StoreError> {
        let mut by_namespace: HashMap<[u8; 16], Vec<[u8; 16]>> = HashMap::new();
        for (namespace, case_id) in touched {
            let cases = by_namespace.entry(*namespace).or_default();
            if !cases.contains(case_id) {
                cases.push(*case_id);
            }
        }
        for (namespace, cases) in by_namespace {
            for case_id in cases {
                let mut scope = namespace.to_vec();
                scope.extend_from_slice(&case_id);
                let Some(claim) = self.claim_derived(
                    1,
                    &scope,
                    now,
                    DERIVED_LEASE_NS,
                    DERIVED_ATTEMPT_LIMIT,
                )?
                else {
                    continue;
                };
                self.project_case(&namespace, &case_id, now)?;
                self.finish_derived(1, &scope, claim.attempt, claim.target_seq)?;
            }
        }
        Ok(())
    }

    fn project_case(
        &self,
        namespace: &[u8; 16],
        case_id: &[u8; 16],
        now: u64,
    ) -> Result<(), StoreError> {
        let snap = self.snapshot(&[*namespace])?;
        let spans: Vec<&SpanRecord> = snap
            .spans
            .iter()
            .filter(|span| span.trace_id == *case_id)
            .collect();
        if spans.is_empty() {
            return Ok(());
        }
        let mut summary = summarize_case(&spans, now);
        self.price_summary(namespace, &mut summary, &spans, now)?;
        self.write_case_summary(&summary)?;
        self.write_rollups(namespace, &snap)?;
        Ok(())
    }

    pub fn put_rate_card(&self, card: &StoredRateCard) -> Result<(), StoreError> {
        let _ = card.to_rate_card()?;
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let replay = serde_json::to_value(card).map_err(|err| StoreError::Other(err.to_string()))?;
        self.commit_control_locked("rate_card", replay, |txn| {
            let mut table = txn.open_table(RATE_CARDS)?;
            let bytes = encode_versioned(card, 64 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            table.insert(rate_key(card).as_slice(), bytes.as_slice())?;
            Ok(true)
        })?;
        Ok(())
    }

    pub fn find_rate_card(
        &self,
        scope: &[u8; 16],
        provider: &str,
        model: &str,
        now: u64,
    ) -> Result<Option<StoredRateCard>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(RATE_CARDS) {
            Ok(table) => table,
            Err(_) => return Ok(None),
        };
        let mut best: Option<StoredRateCard> = None;
        for item in table.range::<&[u8]>(..)? {
            let (_key, value) = item?;
            let card: StoredRateCard = decode_versioned(value.value(), 64 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            if card.provider != provider || card.model != model || card.effective_from_ns > now {
                continue;
            }
            if &card.scope != scope && card.scope != [0; 16] {
                continue;
            }
            let replace = match &best {
                None => true,
                Some(current) => {
                    let specific = card.scope == *scope && current.scope != *scope;
                    specific || card.effective_from_ns > current.effective_from_ns
                }
            };
            if replace {
                best = Some(card);
            }
        }
        Ok(best)
    }

    pub fn list_rate_cards(&self, scope: &[u8; 16]) -> Result<Vec<StoredRateCard>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(RATE_CARDS) {
            Ok(table) => table,
            Err(_) => return Ok(Vec::new()),
        };
        let mut out = Vec::new();
        for item in table.range::<&[u8]>(..)? {
            let (_key, value) = item?;
            let card: StoredRateCard = decode_versioned(value.value(), 64 * 1024)
                .map_err(|err| StoreError::Corrupt(err.to_string()))?;
            if &card.scope == scope {
                out.push(card);
            }
        }
        out.sort_by(|left, right| {
            (&left.provider, &left.model, left.effective_from_ns).cmp(&(
                &right.provider,
                &right.model,
                right.effective_from_ns,
            ))
        });
        Ok(out)
    }

    pub fn minute_rollup(
        &self,
        namespace: &[u8; 16],
        minute: u32,
        provider: &str,
        model: &str,
        environment: &str,
    ) -> Result<Option<MinuteRollup>, StoreError> {
        let txn = self.index.begin_read()?;
        let table = match txn.open_table(IDX_ROLLUP) {
            Ok(table) => table,
            Err(_) => return Ok(None),
        };
        let Some(provider_id) = lookup_dict(&self.db, 5, provider)? else {
            return Ok(None);
        };
        let Some(model_id) = lookup_dict(&self.db, 6, model)? else {
            return Ok(None);
        };
        let Some(environment_id) = lookup_dict(&self.db, 4, environment)? else {
            return Ok(None);
        };
        let key = rollup_key(namespace, minute, provider_id, model_id, environment_id);
        let Some(raw) = table.get(key.as_slice())? else {
            return Ok(None);
        };
        let rollup: MinuteRollup = decode_versioned(raw.value(), 64 * 1024)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        Ok(Some(rollup))
    }

    pub fn segments_matching_trace(&self, trace_id: &[u8; 16]) -> Result<Vec<[u8; 16]>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(SEGMENTS)?;
        let mut ids = Vec::new();
        for item in table.range::<&[u8]>(..)? {
            let (key, value) = item?;
            if key.value().len() != 16 {
                continue;
            }
            let rec: SegmentRec = decode_versioned(value.value(), 1024 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            if rec.table != crate::segment::TABLE_SPANS
                || rec.state != "published"
                || rec.generation_removed.is_some()
            {
                continue;
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(key.value());
            match crate::segment::trace_bloom_may_contain(
                &crate::segment::confined_join(&self.root, &rec.object_key)?,
                trace_id,
            )?
            {
                Some(false) => continue,
                _ => ids.push(id),
            }
        }
        Ok(ids)
    }

    pub fn case_summary(
        &self,
        namespace: &[u8; 16],
        case_id: &[u8; 16],
    ) -> Result<Option<CaseSummaryV1>, StoreError> {
        let txn = self.index.begin_read()?;
        let table = match txn.open_table(IDX_SUMMARY) {
            Ok(table) => table,
            Err(_) => return Ok(None),
        };
        let Some(raw) = table.get(summary_key(namespace, case_id).as_slice())? else {
            return Ok(None);
        };
        let summary: CaseSummaryV1 = decode_versioned(raw.value(), 64 * 1024)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        Ok(Some(summary))
    }

    pub fn refresh_case_activity(&self, now: u64) -> Result<u64, StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let txn = self.index.begin_read()?;
        let table = match txn.open_table(IDX_SUMMARY) {
            Ok(table) => table,
            Err(_) => return Ok(0),
        };
        let mut rows = Vec::new();
        for item in table.range::<&[u8]>(..)? {
            let (_key, value) = item?;
            let summary: CaseSummaryV1 = decode_versioned(value.value(), 64 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            rows.push(summary);
        }
        drop(table);
        drop(txn);
        let mut updated = 0u64;
        for mut summary in rows {
            let activity = activity_state(summary.last_ns, now);
            if summary.activity == activity {
                continue;
            }
            summary.activity = activity;
            self.write_case_summary(&summary)?;
            updated += 1;
        }
        Ok(updated)
    }

    fn write_case_summary(&self, summary: &CaseSummaryV1) -> Result<(), StoreError> {
        let accepted = self.read_u64_meta("accepted_seq")?;
        let generation = self.read_u64_meta("catalog_generation")?;
        let mut txn = self.index.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut summaries = txn.open_table(IDX_SUMMARY)?;
            let key = summary_key(&summary.namespace_id, &summary.case_id);
            if let Some(raw) = summaries.get(key.as_slice())? {
                let previous: CaseSummaryV1 = decode_versioned(raw.value(), 64 * 1024)
                    .map_err(|err| StoreError::Other(err.to_string()))?;
                drop(raw);
                if previous.last_ns != summary.last_ns {
                    let mut recent = txn.open_table(IDX_RECENT)?;
                    recent.remove(
                        recent_key(&previous.namespace_id, previous.last_ns, &previous.case_id)
                            .as_slice(),
                    )?;
                }
            }
            let bytes = encode_versioned(summary, 64 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            summaries.insert(key.as_slice(), bytes.as_slice())?;
            drop(summaries);
            let mut recent = txn.open_table(IDX_RECENT)?;
            recent.insert(
                recent_key(&summary.namespace_id, summary.last_ns, &summary.case_id).as_slice(),
                [].as_slice(),
            )?;
            drop(recent);
            let mut marks = txn.open_table(IDX_WATERMARKS)?;
            let mut body = generation.to_be_bytes().to_vec();
            body.extend_from_slice(&accepted.to_be_bytes());
            marks.insert("case_summary", body.as_slice())?;
        }
        txn.commit()?;
        Ok(())
    }

    fn rotate_identity(&self, txn: &redb::WriteTransaction, today: u32) -> Result<(), StoreError> {
        if self.identity_days == 0 {
            return Ok(());
        }
        let oldest = today.saturating_sub(self.identity_days);
        if oldest == 0 {
            return Ok(());
        }
        for day in oldest.saturating_sub(3)..oldest {
            let _ = txn.delete_table(span_ident_table(day));
            let _ = txn.delete_table(content_ident_table(day));
            let _ = txn.delete_table(obs_ident_table(day));
        }
        Ok(())
    }

    fn journal_namespace_locked(
        &self,
        scope: &AuthScope,
        service: &str,
        environment: &str,
        now: u64,
    ) -> Result<(), StoreError> {
        if self.namespace_id(scope, service, environment)?.is_some() {
            return Ok(());
        }
        if !scope.allow_create_namespace && scope.namespaces.is_empty() {
            return Ok(());
        }
        let id = *Uuid::now_v7().as_bytes();
        let replay = serde_json::json!({
            "namespace_id": id,
            "tenant": scope.tenant,
            "project": scope.project,
            "service": service,
            "environment": environment,
            "created_at": now,
        });
        self.commit_control_locked("namespace", replay, |txn| {
            let service_id = intern(txn, 3, service)?;
            let env_id = intern(txn, 4, environment)?;
            let mut tuple = Vec::with_capacity(40);
            tuple.extend_from_slice(&scope.tenant);
            tuple.extend_from_slice(&scope.project);
            tuple.extend_from_slice(&service_id.to_be_bytes());
            tuple.extend_from_slice(&env_id.to_be_bytes());
            let existing = txn.open_table(NS_BY_TUPLE)?;
            if existing.get(tuple.as_slice())?.is_some() {
                return Ok(false);
            }
            drop(existing);
            let rec = NamespaceRec {
                tenant: scope.tenant,
                project: scope.project,
                service: service.to_string(),
                environment: environment.to_string(),
                created_at: now,
            };
            let bytes = encode_versioned(&rec, 64 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            let mut namespaces = txn.open_table(NAMESPACES)?;
            namespaces.insert(id.as_slice(), bytes.as_slice())?;
            drop(namespaces);
            let mut by_tuple = txn.open_table(NS_BY_TUPLE)?;
            by_tuple.insert(tuple.as_slice(), id.as_slice())?;
            Ok(true)
        })?;
        Ok(())
    }

    fn namespace_id(
        &self,
        scope: &AuthScope,
        service: &str,
        environment: &str,
    ) -> Result<Option<[u8; 16]>, StoreError> {
        let Some(service_id) = lookup_dict(&self.db, 3, service)? else {
            return Ok(None);
        };
        let Some(env_id) = lookup_dict(&self.db, 4, environment)? else {
            return Ok(None);
        };
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(NS_BY_TUPLE) {
            Ok(table) => table,
            Err(_) => return Ok(None),
        };
        let mut tuple = Vec::with_capacity(40);
        tuple.extend_from_slice(&scope.tenant);
        tuple.extend_from_slice(&scope.project);
        tuple.extend_from_slice(&service_id.to_be_bytes());
        tuple.extend_from_slice(&env_id.to_be_bytes());
        let Some(value) = table.get(tuple.as_slice())? else {
            return Ok(None);
        };
        if value.value().len() != 16 {
            return Err(StoreError::Corrupt("namespace id width".into()));
        }
        let mut id = [0u8; 16];
        id.copy_from_slice(value.value());
        Ok(Some(id))
    }

    fn commit_control_locked(
        &self,
        kind: &str,
        replay: serde_json::Value,
        apply: impl FnOnce(&redb::WriteTransaction) -> Result<bool, StoreError>,
    ) -> Result<bool, StoreError> {
        let head = crate::journal::read_head(&self.root)?;
        let prepared = crate::journal::prepare_control(&self.root, kind, &head, replay)?;
        if let Some((store, shard)) = self.remote_pair() {
            crate::remote::upload_commit(store.as_ref(), &shard, &self.root, &prepared)?;
        }
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        if !apply(&txn)? {
            return Ok(false);
        }
        {
            let mut meta = txn.open_table(META)?;
            put_meta(&mut meta, "recovery_seq", &prepared.recovery_seq.to_be_bytes())?;
            put_meta(&mut meta, "recovery_digest", &prepared.digest)?;
            put_meta(&mut meta, "recovery_op", prepared.operation_id.as_bytes())?;
            put_meta(&mut meta, "recovery_committed_ns", &now_ns().to_be_bytes())?;
        }
        txn.commit()?;
        crate::journal::write_head(&self.root, &prepared)?;
        Ok(true)
    }

    pub fn replay_control_journal(&self, journal_root: &Path) -> Result<u64, StoreError> {
        let chain = crate::journal::committed_chain(journal_root)?;
        let mut applied = 0u64;
        for op in chain {
            let Some(replay) = op.replay else {
                continue;
            };
            let changed = match op.kind.as_str() {
                "namespace" => self.replay_namespace(&replay)?,
                "rate_card" => self.replay_rate_card(&replay)?,
                "retention" => self.replay_retention(&replay)?,
                "admin_audit" => self.replay_audit(&replay)?,
                "deletion" => self.replay_deletion(&replay)?,
                "reserve" => self.replay_reserve(&replay)?,
                _ => false,
            };
            if changed {
                applied += 1;
            }
        }
        Ok(applied)
    }

    fn replay_namespace(&self, replay: &serde_json::Value) -> Result<bool, StoreError> {
        let parsed: NamespaceReplay = serde_json::from_value(replay.clone())
            .map_err(|err| StoreError::Corrupt(err.to_string()))?;
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let table = txn.open_table(NAMESPACES)?;
            if let Some(raw) = table.get(parsed.namespace_id.as_slice())? {
                let existing: NamespaceRec = decode_versioned(raw.value(), 64 * 1024)
                    .map_err(|err| StoreError::Corrupt(err.to_string()))?;
                if existing.tenant != parsed.tenant
                    || existing.project != parsed.project
                    || existing.service != parsed.service
                    || existing.environment != parsed.environment
                {
                    return Err(StoreError::Integrity(
                        "replayed namespace does not match the stored mapping".into(),
                    ));
                }
                return Ok(false);
            }
        }
        let service_id = intern(&txn, 3, &parsed.service)?;
        let env_id = intern(&txn, 4, &parsed.environment)?;
        let mut tuple = Vec::with_capacity(40);
        tuple.extend_from_slice(&parsed.tenant);
        tuple.extend_from_slice(&parsed.project);
        tuple.extend_from_slice(&service_id.to_be_bytes());
        tuple.extend_from_slice(&env_id.to_be_bytes());
        {
            let table = txn.open_table(NS_BY_TUPLE)?;
            if table.get(tuple.as_slice())?.is_some() {
                return Err(StoreError::Integrity(
                    "replayed namespace tuple already has another id".into(),
                ));
            }
        }
        let rec = NamespaceRec {
            tenant: parsed.tenant,
            project: parsed.project,
            service: parsed.service.clone(),
            environment: parsed.environment.clone(),
            created_at: parsed.created_at,
        };
        let bytes = encode_versioned(&rec, 64 * 1024)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        {
            let mut namespaces = txn.open_table(NAMESPACES)?;
            namespaces.insert(parsed.namespace_id.as_slice(), bytes.as_slice())?;
        }
        {
            let mut by_tuple = txn.open_table(NS_BY_TUPLE)?;
            by_tuple.insert(tuple.as_slice(), parsed.namespace_id.as_slice())?;
        }
        txn.commit()?;
        Ok(true)
    }

    fn replay_rate_card(&self, replay: &serde_json::Value) -> Result<bool, StoreError> {
        let card: StoredRateCard = serde_json::from_value(replay.clone())
            .map_err(|err| StoreError::Corrupt(err.to_string()))?;
        let _ = card.to_rate_card()?;
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut table = txn.open_table(RATE_CARDS)?;
            let key = rate_key(&card);
            if let Some(raw) = table.get(key.as_slice())? {
                let existing: StoredRateCard = decode_versioned(raw.value(), 64 * 1024)
                    .map_err(|err| StoreError::Corrupt(err.to_string()))?;
                if existing != card {
                    return Err(StoreError::Integrity(
                        "replayed rate card does not match the stored card".into(),
                    ));
                }
                return Ok(false);
            }
            let bytes = encode_versioned(&card, 64 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            table.insert(key.as_slice(), bytes.as_slice())?;
        }
        txn.commit()?;
        Ok(true)
    }

    fn replay_retention(&self, replay: &serde_json::Value) -> Result<bool, StoreError> {
        let parsed: RetentionReplay = serde_json::from_value(replay.clone())
            .map_err(|err| StoreError::Corrupt(err.to_string()))?;
        if !(1..=3650).contains(&parsed.facts_days) || !(1..=3650).contains(&parsed.content_days) {
            return Err(StoreError::Corrupt("replayed retention is out of range".into()));
        }
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let current = self.read_u64_meta("policy_epoch")?;
        if current >= parsed.policy_epoch {
            return Ok(false);
        }
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut meta = txn.open_table(META)?;
            put_meta(&mut meta, "facts_days", &u64::from(parsed.facts_days).to_be_bytes())?;
            put_meta(
                &mut meta,
                "content_days",
                &u64::from(parsed.content_days).to_be_bytes(),
            )?;
            put_meta(&mut meta, "policy_epoch", &parsed.policy_epoch.to_be_bytes())?;
        }
        txn.commit()?;
        Ok(true)
    }

    pub fn append_audit(
        &self,
        tenant: [u8; 16],
        actor: [u8; 16],
        kind: &str,
        target: &str,
    ) -> Result<AuditReceipt, StoreError> {
        let kind = kind.trim();
        let target = target.trim();
        if kind.is_empty()
            || kind.len() > 64
            || target.len() > 256
            || kind.chars().any(char::is_control)
            || target.chars().any(char::is_control)
        {
            return Err(StoreError::Other("audit record rejected".into()));
        }
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let seq = self.read_u64_meta("audit_seq")?.saturating_add(1);
        let created_at = now_ns();
        let stored = AuditRec {
            tenant,
            actor_key: actor,
            kind: kind.to_string(),
            target: target.to_string(),
            created_at,
        };
        let bytes = encode_versioned(&stored, 4096).map_err(|err| StoreError::Other(err.to_string()))?;
        let replay = serde_json::json!({
            "seq": seq,
            "tenant": tenant,
            "actor_key": actor,
            "kind": stored.kind.clone(),
            "target": stored.target.clone(),
            "created_at": created_at,
        });
        let inserted = self.commit_control_locked("admin_audit", replay, |txn| {
            let mut table = txn.open_table(AUDIT)?;
            if table.get(seq)?.is_some() {
                return Ok(false);
            }
            table.insert(seq, bytes.as_slice())?;
            drop(table);
            let mut meta = txn.open_table(META)?;
            let current = read_meta_rw(&meta, "audit_seq")?;
            if seq > current {
                put_meta(&mut meta, "audit_seq", &seq.to_be_bytes())?;
            }
            drop(meta);
            Ok(true)
        })?;
        if !inserted {
            return Err(StoreError::Integrity("audit sequence was already recorded".into()));
        }
        Ok(AuditReceipt {
            seq,
            tenant,
            actor_key: actor,
            kind: stored.kind,
            target: stored.target,
            created_at,
        })
    }

    pub fn list_audit(&self, tenant: &[u8; 16], limit: usize) -> Result<Vec<AuditReceipt>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(AUDIT) {
            Ok(table) => table,
            Err(_) => return Ok(Vec::new()),
        };
        let mut out = Vec::new();
        for item in table.range::<u64>(..)?.rev() {
            let (key, value) = item?;
            let rec: AuditRec = decode_versioned(value.value(), 4096)
                .map_err(|err| StoreError::Corrupt(err.to_string()))?;
            if &rec.tenant != tenant {
                continue;
            }
            out.push(AuditReceipt {
                seq: key.value(),
                tenant: rec.tenant,
                actor_key: rec.actor_key,
                kind: rec.kind,
                target: rec.target,
                created_at: rec.created_at,
            });
            if out.len() == limit {
                break;
            }
        }
        Ok(out)
    }

    fn replay_audit(&self, replay: &serde_json::Value) -> Result<bool, StoreError> {
        let parsed: AuditReplay = serde_json::from_value(replay.clone())
            .map_err(|err| StoreError::Corrupt(err.to_string()))?;
        if parsed.kind.is_empty() || parsed.kind.len() > 64 || parsed.target.len() > 256 {
            return Err(StoreError::Corrupt("replayed audit record is out of range".into()));
        }
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut table = txn.open_table(AUDIT)?;
            if table.get(parsed.seq)?.is_some() {
                return Ok(false);
            }
            let stored = AuditRec {
                tenant: parsed.tenant,
                actor_key: parsed.actor_key,
                kind: parsed.kind,
                target: parsed.target,
                created_at: parsed.created_at,
            };
            let bytes = encode_versioned(&stored, 4096).map_err(|err| StoreError::Other(err.to_string()))?;
            table.insert(parsed.seq, bytes.as_slice())?;
            drop(table);
            let mut meta = txn.open_table(META)?;
            let current = read_meta_rw(&meta, "audit_seq")?;
            if parsed.seq > current {
                put_meta(&mut meta, "audit_seq", &parsed.seq.to_be_bytes())?;
            }
        }
        txn.commit()?;
        Ok(true)
    }

    fn ensure_namespace(
        &self,
        txn: &redb::WriteTransaction,
        scope: &AuthScope,
        service: &str,
        environment: &str,
        now: u64,
    ) -> Result<[u8; 16], StoreError> {
        let service_id = intern(txn, 3, service)?;
        let env_id = intern(txn, 4, environment)?;
        let mut tuple = Vec::with_capacity(16 + 16 + 8);
        tuple.extend_from_slice(&scope.tenant);
        tuple.extend_from_slice(&scope.project);
        tuple.extend_from_slice(&service_id.to_be_bytes());
        tuple.extend_from_slice(&env_id.to_be_bytes());
        let table = txn.open_table(NS_BY_TUPLE)?;
        if let Some(existing) = table.get(tuple.as_slice())? {
            let mut id = [0u8; 16];
            id.copy_from_slice(existing.value());
            if !scope.namespaces.is_empty() && !scope.namespaces.contains(&id) {
                return Err(StoreError::Other("namespace forbidden".into()));
            }
            return Ok(id);
        }
        drop(table);
        if !scope.allow_create_namespace && scope.namespaces.is_empty() {
            return Err(StoreError::Other("namespace forbidden".into()));
        }
        let id = *Uuid::now_v7().as_bytes();
        let rec = NamespaceRec {
            tenant: scope.tenant,
            project: scope.project,
            service: service.to_string(),
            environment: environment.to_string(),
            created_at: now,
        };
        let bytes = encode_versioned(&rec, 64 * 1024).map_err(|e| StoreError::Other(e.to_string()))?;
        let mut namespaces = txn.open_table(NAMESPACES)?;
        namespaces.insert(id.as_slice(), bytes.as_slice())?;
        drop(namespaces);
        let mut by_tuple = txn.open_table(NS_BY_TUPLE)?;
        by_tuple.insert(tuple.as_slice(), id.as_slice())?;
        Ok(id)
    }

    fn lookup_span(
        &self,
        txn: &redb::WriteTransaction,
        today: u32,
        key: &[u8],
    ) -> Result<Option<SpanIdent>, StoreError> {
        for offset in 0..self.identity_days {
            let day = today.saturating_sub(offset);
            let table = match txn.open_table(span_ident_table(day)) {
                Ok(t) => t,
                Err(_) => continue,
            };
            if let Some(v) = table.get(key)? {
                let ident: SpanIdent = decode_versioned(v.value(), 128)
                    .map_err(|e| StoreError::Other(e.to_string()))?;
                return Ok(Some(ident));
            }
        }
        Ok(None)
    }

    fn lookup_content(
        &self,
        txn: &redb::WriteTransaction,
        today: u32,
        key: &[u8],
    ) -> Result<Option<ContentIdent>, StoreError> {
        for offset in 0..self.identity_days {
            let day = today.saturating_sub(offset);
            let table = match txn.open_table(content_ident_table(day)) {
                Ok(t) => t,
                Err(_) => continue,
            };
            if let Some(v) = table.get(key)? {
                let ident: ContentIdent = decode_versioned(v.value(), 256)
                    .map_err(|e| StoreError::Other(e.to_string()))?;
                return Ok(Some(ident));
            }
        }
        Ok(None)
    }

    fn lookup_obs(
        &self,
        txn: &redb::WriteTransaction,
        today: u32,
        key: &[u8],
    ) -> Result<bool, StoreError> {
        for offset in 0..self.identity_days {
            let day = today.saturating_sub(offset);
            let table = match txn.open_table(obs_ident_table(day)) {
                Ok(t) => t,
                Err(_) => continue,
            };
            if table.get(key)?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn note_conflict(
        &self,
        txn: &redb::WriteTransaction,
        ns: &[u8; 16],
        signal: &[u8],
        existing: &[u8; 32],
        incoming: &[u8; 32],
    ) -> Result<(), StoreError> {
        let mut key = ns.to_vec();
        key.extend_from_slice(signal);
        key.extend_from_slice(existing);
        key.extend_from_slice(incoming);
        let mut table = txn.open_table(CONFLICTS)?;
        let payload = serde_json::json!({
            "at": now_ns(),
            "signal": hex::encode(signal),
        });
        let bytes = serde_json::to_vec(&payload).unwrap_or_default();
        table.insert(key.as_slice(), bytes.as_slice())?;
        Ok(())
    }

    fn touch_job(
        &self,
        txn: &redb::WriteTransaction,
        ns: &[u8; 16],
        case_id: &[u8; 16],
        seq: u64,
    ) -> Result<(), StoreError> {
        let mut scope = ns.to_vec();
        scope.extend_from_slice(case_id);
        self.touch_derived(txn, 1, &scope, seq)
    }

    fn touch_derived(
        &self,
        txn: &redb::WriteTransaction,
        kind: u8,
        scope: &[u8],
        seq: u64,
    ) -> Result<(), StoreError> {
        let key = derived_key(kind, scope);
        let mut jobs = txn.open_table(JOBS)?;
        let mut rec = if let Some(raw) = jobs.get(key.as_slice())? {
            let bytes = raw.value().to_vec();
            drop(raw);
            decode_job(&bytes)?
        } else {
            JobRec::queued()
        };
        if seq > rec.target_seq {
            rec.target_seq = seq;
            if matches!(rec.status.as_str(), "complete" | "cancelled" | "failed") {
                rec.status = "queued".into();
                rec.safe_error.clear();
                rec.lease_until = 0;
                rec.attempt = 0;
            }
        }
        let bytes = encode_versioned(&rec, 1024).map_err(|err| StoreError::Other(err.to_string()))?;
        jobs.insert(key.as_slice(), bytes.as_slice())?;
        Ok(())
    }

    pub fn enqueue_derived(&self, kind: u8, scope: &[u8], seq: u64) -> Result<(), StoreError> {
        if kind == 0 || scope.is_empty() || scope.len() > 256 {
            return Err(StoreError::Other("derived job rejected".into()));
        }
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        self.touch_derived(&txn, kind, scope, seq)?;
        txn.commit()?;
        Ok(())
    }

    pub fn derived_job(&self, kind: u8, scope: &[u8]) -> Result<Option<DerivedJob>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(JOBS) {
            Ok(table) => table,
            Err(_) => return Ok(None),
        };
        let Some(raw) = table.get(derived_key(kind, scope).as_slice())? else {
            return Ok(None);
        };
        Ok(Some(decode_job(raw.value())?.view()))
    }

    pub fn claim_derived(
        &self,
        kind: u8,
        scope: &[u8],
        now: u64,
        lease_ns: u64,
        attempt_limit: u32,
    ) -> Result<Option<DerivedClaim>, StoreError> {
        if attempt_limit == 0 {
            return Err(StoreError::Other("derived attempt limit rejected".into()));
        }
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let key = derived_key(kind, scope);
        let mut jobs = txn.open_table(JOBS)?;
        let Some(raw) = jobs.get(key.as_slice())? else {
            return Ok(None);
        };
        let bytes = raw.value().to_vec();
        drop(raw);
        let mut rec = decode_job(&bytes)?;
        let held = rec.status == "running" && rec.lease_until > now;
        if held || matches!(rec.status.as_str(), "complete" | "cancelled" | "failed") {
            return Ok(None);
        }
        rec.attempt = rec.attempt.saturating_add(1);
        if rec.attempt > attempt_limit {
            rec.status = "failed".into();
            rec.safe_error = "retry saturation".into();
            rec.lease_until = 0;
            let stored = encode_versioned(&rec, 1024).map_err(|err| StoreError::Other(err.to_string()))?;
            jobs.insert(key.as_slice(), stored.as_slice())?;
            drop(jobs);
            txn.commit()?;
            return Ok(None);
        }
        rec.status = "running".into();
        rec.lease_until = now.saturating_add(lease_ns);
        rec.safe_error.clear();
        let claim = DerivedClaim {
            attempt: rec.attempt,
            target_seq: rec.target_seq,
        };
        let stored = encode_versioned(&rec, 1024).map_err(|err| StoreError::Other(err.to_string()))?;
        jobs.insert(key.as_slice(), stored.as_slice())?;
        drop(jobs);
        txn.commit()?;
        Ok(Some(claim))
    }

    pub fn finish_derived(
        &self,
        kind: u8,
        scope: &[u8],
        attempt: u32,
        covered_seq: u64,
    ) -> Result<(), StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let key = derived_key(kind, scope);
        let mut jobs = txn.open_table(JOBS)?;
        let Some(raw) = jobs.get(key.as_slice())? else {
            return Ok(());
        };
        let bytes = raw.value().to_vec();
        drop(raw);
        let mut rec = decode_job(&bytes)?;
        if rec.attempt != attempt || rec.status != "running" {
            return Ok(());
        }
        rec.lease_until = 0;
        if rec.target_seq > covered_seq {
            rec.status = "queued".into();
        } else {
            rec.status = "complete".into();
            rec.safe_error.clear();
        }
        let stored = encode_versioned(&rec, 1024).map_err(|err| StoreError::Other(err.to_string()))?;
        jobs.insert(key.as_slice(), stored.as_slice())?;
        drop(jobs);
        txn.commit()?;
        Ok(())
    }

    pub fn cancel_derived(&self, kind: u8, scope: &[u8]) -> Result<(), StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let key = derived_key(kind, scope);
        let mut jobs = txn.open_table(JOBS)?;
        let Some(raw) = jobs.get(key.as_slice())? else {
            return Ok(());
        };
        let bytes = raw.value().to_vec();
        drop(raw);
        let mut rec = decode_job(&bytes)?;
        if rec.status == "complete" || rec.status == "failed" {
            return Ok(());
        }
        rec.status = "cancelled".into();
        rec.lease_until = 0;
        let stored = encode_versioned(&rec, 1024).map_err(|err| StoreError::Other(err.to_string()))?;
        jobs.insert(key.as_slice(), stored.as_slice())?;
        drop(jobs);
        txn.commit()?;
        Ok(())
    }

    pub fn replay_derived(&self, now: u64) -> Result<u64, StoreError> {
        let due = self.due_derived(now)?;
        let mut finished = 0u64;
        for (scope, _target) in due {
            if finished >= 8 {
                break;
            }
            let Some(claim) = self.claim_derived(
                1,
                &scope,
                now,
                DERIVED_LEASE_NS,
                DERIVED_ATTEMPT_LIMIT,
            )?
            else {
                continue;
            };
            if scope.len() != 32 {
                self.finish_derived(1, &scope, claim.attempt, claim.target_seq)?;
                finished += 1;
                continue;
            }
            let mut namespace = [0u8; 16];
            let mut case_id = [0u8; 16];
            namespace.copy_from_slice(&scope[..16]);
            case_id.copy_from_slice(&scope[16..]);
            self.project_case(&namespace, &case_id, now)?;
            self.finish_derived(1, &scope, claim.attempt, claim.target_seq)?;
            finished += 1;
        }
        Ok(finished)
    }

    fn due_derived(&self, now: u64) -> Result<Vec<(Vec<u8>, u64)>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(JOBS) {
            Ok(table) => table,
            Err(_) => return Ok(Vec::new()),
        };
        let mut due = Vec::new();
        for item in table.range::<&[u8]>(..)? {
            let (key, value) = item?;
            let key = key.value();
            if key.first().copied() != Some(1) || key.len() < 2 {
                continue;
            }
            let rec = decode_job(value.value())?;
            let ready = rec.status == "queued" || (rec.status == "running" && rec.lease_until <= now);
            if ready {
                due.push((key[1..].to_vec(), rec.target_seq));
            }
        }
        Ok(due)
    }

    pub fn cursor_key(&self) -> Result<[u8; 32], StoreError> {
        let bytes = self.meta_raw("cursor_mac_key")?;
        if bytes.len() != 32 {
            return Err(StoreError::Corrupt("cursor mac key width".into()));
        }
        let mut key = [0u8; 32];
        key.copy_from_slice(&bytes);
        Ok(key)
    }

    pub fn set_pin_timeouts(&self, interactive: std::time::Duration, export: std::time::Duration) {
        self.interactive_pin_ns
            .store(interactive.as_nanos() as u64, Ordering::Relaxed);
        self.export_pin_ns
            .store(export.as_nanos() as u64, Ordering::Relaxed);
    }

    pub fn set_inbox_chunk(&self, rows: usize) {
        self.inbox_chunk
            .store(rows.max(1) as u64, Ordering::Relaxed);
    }

    pub fn open_read_snapshot(
        &self,
        namespaces: &[[u8; 16]],
    ) -> Result<(u64, SnapshotData), StoreError> {
        self.load_snapshot(namespaces, false)
    }

    pub fn open_export_snapshot(
        &self,
        namespaces: &[[u8; 16]],
    ) -> Result<(u64, SnapshotData), StoreError> {
        self.load_snapshot(namespaces, true)
    }

    pub fn close_read_snapshot(&self, id: u64) {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        self.pins
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .retain(|pin| pin.id != id);
    }

    pub fn snapshot(&self, namespaces: &[[u8; 16]]) -> Result<SnapshotData, StoreError> {
        let (id, data) = self.load_snapshot(namespaces, false)?;
        self.close_read_snapshot(id);
        Ok(data)
    }

    pub fn open_span_sources(&self, namespaces: &[[u8; 16]]) -> Result<(u64, SpanSources), StoreError> {
        let guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let txn = self.db.begin_read()?;
        let meta = txn.open_table(META)?;
        let generation = read_meta_ro(&meta, "catalog_generation")?;
        let accepted = read_meta_ro(&meta, "accepted_seq")?;
        let facts_days = read_meta_ro(&meta, "facts_days")?;
        let read_now = now_ns();
        drop(meta);
        let published = txn.open_table(INBOX_PUBLISHED)?;
        let mut published_at: HashMap<u64, u64> = HashMap::new();
        for item in published.range::<u64>(..)? {
            let (seq, val) = item?;
            if let Ok(mark) = decode_versioned::<Published>(val.value(), 128) {
                published_at.insert(seq.value(), mark.published_generation);
            }
        }
        let visible = |seq: u64| -> bool {
            if seq > accepted {
                return false;
            }
            match published_at.get(&seq) {
                None => true,
                Some(published_gen) => *published_gen > generation,
            }
        };
        let mut hidden = Vec::new();
        {
            let tombs = txn.open_table(TOMBSTONES)?;
            for item in tombs.range::<&[u8]>(..)? {
                let (key, _) = item?;
                let bytes = key.value();
                if bytes.len() >= 33 && bytes[16] == 2 {
                    let mut ns = [0u8; 16];
                    let mut case_id = [0u8; 16];
                    ns.copy_from_slice(&bytes[..16]);
                    case_id.copy_from_slice(&bytes[17..33]);
                    hidden.push((ns, case_id));
                }
            }
        }
        let segments = txn.open_table(SEGMENTS)?;
        let mut paths = Vec::new();
        for item in segments.range::<&[u8]>(..)? {
            let (_key, value) = item?;
            let rec: SegmentRec = match decode_versioned(value.value(), 1024 * 1024) {
                Ok(rec) => rec,
                Err(_) => continue,
            };
            let removed = rec.generation_removed.map(|end| generation < end).unwrap_or(true);
            if rec.state == "quarantined" && rec.generation_added <= generation && removed {
                return Err(StoreError::Integrity(format!(
                    "quarantined segment {}",
                    rec.object_key
                )));
            }
            if rec.table != crate::segment::TABLE_SPANS
                || rec.state != "published"
                || rec.generation_added > generation
                || !removed
            {
                continue;
            }
            if !namespaces.is_empty()
                && !rec.namespaces.is_empty()
                && !rec.namespaces.iter().any(|(id, _)| namespaces.contains(id))
            {
                continue;
            }
            paths.push(crate::segment::confined_join(&self.root, &rec.object_key)?);
        }
        drop(segments);
        drop(published);
        drop(txn);
        let opened = now_ns();
        let ttl = self.interactive_pin_ns.load(Ordering::Relaxed);
        let id = self.next_pin.fetch_add(1, Ordering::Relaxed);
        self.pins
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .push(ReadPin {
                id,
                generation,
                opened_ns: opened,
                expires_ns: opened.saturating_add(ttl),
            });
        drop(guard);
        if namespaces.is_empty() {
            return Ok((
                id,
                SpanSources {
                    paths: Vec::new(),
                    inbox: Vec::new(),
                    hidden,
                    facts_days,
                    now_ns: read_now,
                },
            ));
        }
        let chunk = self.inbox_chunk.load(Ordering::Relaxed).max(1) as usize;
        let inbox = match self.chunk_spans(chunk, &visible, namespaces, &hidden, facts_days, read_now) {
            Ok(rows) => rows,
            Err(err) => {
                self.close_read_snapshot(id);
                return Err(err);
            }
        };
        Ok((
            id,
            SpanSources {
                paths,
                inbox,
                hidden,
                facts_days,
                now_ns: read_now,
            },
        ))
    }

    fn oldest_live_pin(&self, now: u64) -> Option<u64> {
        let mut pins = self.pins.lock().unwrap_or_else(|err| err.into_inner());
        pins.retain(|pin| pin.expires_ns > now);
        pins.iter().map(|pin| pin.opened_ns).min()
    }

    fn live_generations(&self, now: u64) -> Vec<u64> {
        let mut pins = self.pins.lock().unwrap_or_else(|err| err.into_inner());
        pins.retain(|pin| pin.expires_ns > now);
        pins.iter().map(|pin| pin.generation).collect()
    }

    fn chunk_spans<F>(
        &self,
        chunk: usize,
        visible: &F,
        namespaces: &[[u8; 16]],
        hidden: &[([u8; 16], [u8; 16])],
        facts_days: u64,
        read_now: u64,
    ) -> Result<Vec<SpanRecord>, StoreError>
    where
        F: Fn(u64) -> bool,
    {
        let mut spans = Vec::new();
        let mut after = 0u64;
        loop {
            let txn = self.db.begin_read()?;
            let table = txn.open_table(INBOX_SPANS)?;
            let mut seen = 0usize;
            let mut next = after;
            for item in table.range(after..)? {
                let (seq, value) = item?;
                let seq = seq.value();
                next = seq.saturating_add(1);
                seen += 1;
                if visible(seq) {
                    let rec: SpanRecord = decode_versioned(value.value(), MAX_SPAN)
                        .map_err(|err| StoreError::Other(err.to_string()))?;
                    if span_visible(&rec, namespaces, hidden)
                        && within_facts(rec.start_ns, facts_days, read_now)
                    {
                        spans.push(rec);
                    }
                }
                if seen == chunk {
                    break;
                }
            }
            drop(table);
            drop(txn);
            if seen < chunk {
                break;
            }
            after = next;
        }
        Ok(spans)
    }

    fn chunk_contents<F>(
        &self,
        chunk: usize,
        visible: &F,
        namespaces: &[[u8; 16]],
    ) -> Result<Vec<ContentRecord>, StoreError>
    where
        F: Fn(u64) -> bool,
    {
        let mut contents = Vec::new();
        let mut after = 0u64;
        loop {
            let txn = self.db.begin_read()?;
            let table = txn.open_table(INBOX_CONTENTS)?;
            let mut seen = 0usize;
            let mut next = after;
            for item in table.range(after..)? {
                let (seq, value) = item?;
                let seq = seq.value();
                next = seq.saturating_add(1);
                seen += 1;
                if visible(seq) {
                    let rec: ContentRecord = decode_versioned(value.value(), MAX_CONTENT)
                        .map_err(|err| StoreError::Other(err.to_string()))?;
                    if namespaces.is_empty() || namespaces.contains(&rec.namespace_id) {
                        contents.push(rec);
                    }
                }
                if seen == chunk {
                    break;
                }
            }
            drop(table);
            drop(txn);
            if seen < chunk {
                break;
            }
            after = next;
        }
        Ok(contents)
    }

    fn chunk_observations<F>(
        &self,
        chunk: usize,
        visible: &F,
        namespaces: &[[u8; 16]],
    ) -> Result<Vec<ObservationRecord>, StoreError>
    where
        F: Fn(u64) -> bool,
    {
        let mut observations = Vec::new();
        let mut after = 0u64;
        loop {
            let txn = self.db.begin_read()?;
            let table = txn.open_table(INBOX_OBS)?;
            let mut seen = 0usize;
            let mut next = after;
            for item in table.range(after..)? {
                let (seq, value) = item?;
                let seq = seq.value();
                next = seq.saturating_add(1);
                seen += 1;
                if visible(seq) {
                    let rec: ObservationRecord = decode_versioned(value.value(), 256 * 1024)
                        .map_err(|err| StoreError::Other(err.to_string()))?;
                    if namespaces.is_empty() || namespaces.contains(&rec.namespace_id) {
                        observations.push(rec);
                    }
                }
                if seen == chunk {
                    break;
                }
            }
            drop(table);
            drop(txn);
            if seen < chunk {
                break;
            }
            after = next;
        }
        Ok(observations)
    }

    fn load_snapshot(
        &self,
        namespaces: &[[u8; 16]],
        export: bool,
    ) -> Result<(u64, SnapshotData), StoreError> {
        let guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let txn = self.db.begin_read()?;
        let meta = txn.open_table(META)?;
        let generation = read_meta_ro(&meta, "catalog_generation")?;
        let accepted = read_meta_ro(&meta, "accepted_seq")?;
        let deletion = read_meta_ro(&meta, "deletion_epoch")?;
        let facts_days = read_meta_ro(&meta, "facts_days")?;
        let read_now = now_ns();
        drop(meta);
        let published = txn.open_table(INBOX_PUBLISHED)?;
        let mut published_at: HashMap<u64, u64> = HashMap::new();
        for item in published.range::<u64>(..)? {
            let (seq, val) = item?;
            if let Ok(p) = decode_versioned::<Published>(val.value(), 128) {
                published_at.insert(seq.value(), p.published_generation);
            }
        }
        let visible = |seq: u64| -> bool {
            if seq > accepted {
                return false;
            }
            match published_at.get(&seq) {
                None => true,
                Some(published_gen) => *published_gen > generation,
            }
        };
        let mut hidden = Vec::new();
        {
            let tombs = txn.open_table(TOMBSTONES)?;
            for item in tombs.range::<&[u8]>(..)? {
                let (key, _) = item?;
                let bytes = key.value();
                if bytes.len() >= 33 && bytes[16] == 2 {
                    let mut ns = [0u8; 16];
                    let mut case_id = [0u8; 16];
                    ns.copy_from_slice(&bytes[..16]);
                    case_id.copy_from_slice(&bytes[17..33]);
                    hidden.push((ns, case_id));
                }
            }
        }
        let segments = txn.open_table(SEGMENTS)?;
        let mut live = Vec::new();
        for item in segments.range::<&[u8]>(..)? {
            let (_key, value) = item?;
            let rec: SegmentRec = match decode_versioned(value.value(), 1024 * 1024) {
                Ok(rec) => rec,
                Err(_) => continue,
            };
            let removed = rec.generation_removed.map(|end| generation < end).unwrap_or(true);
            if rec.state == "quarantined" && rec.generation_added <= generation && removed {
                return Err(StoreError::Integrity(format!(
                    "quarantined segment {}",
                    rec.object_key
                )));
            }
            if rec.state == "published" && rec.generation_added <= generation && removed {
                live.push(rec);
            }
        }
        drop(segments);
        drop(published);
        drop(txn);
        let opened = now_ns();
        let ttl = if export {
            self.export_pin_ns.load(Ordering::Relaxed)
        } else {
            self.interactive_pin_ns.load(Ordering::Relaxed)
        };
        let id = self.next_pin.fetch_add(1, Ordering::Relaxed);
        self.pins
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .push(ReadPin {
                id,
                generation,
                opened_ns: opened,
                expires_ns: opened.saturating_add(ttl),
            });
        drop(guard);
        let chunk = self.inbox_chunk.load(Ordering::Relaxed).max(1) as usize;
        let mut spans = match self.chunk_spans(chunk, &visible, namespaces, &hidden, facts_days, read_now) {
            Ok(rows) => rows,
            Err(err) => {
                self.close_read_snapshot(id);
                return Err(err);
            }
        };
        let mut contents = match self.chunk_contents(chunk, &visible, namespaces) {
            Ok(rows) => rows,
            Err(err) => {
                self.close_read_snapshot(id);
                return Err(err);
            }
        };
        let mut observations = match self.chunk_observations(chunk, &visible, namespaces) {
            Ok(rows) => rows,
            Err(err) => {
                self.close_read_snapshot(id);
                return Err(err);
            }
        };
        for rec in live {
            let (span_rows, content_rows, observation_rows) =
                match self.load_segment_rows(&rec) {
                    Ok(rows) => rows,
                    Err(err) => {
                        self.close_read_snapshot(id);
                        return Err(err);
                    }
                };
            for rec in span_rows {
                if span_visible(&rec, namespaces, &hidden)
                    && within_facts(rec.start_ns, facts_days, read_now)
                {
                    spans.push(rec);
                }
            }
            for rec in content_rows {
                if namespaces.is_empty() || namespaces.contains(&rec.namespace_id) {
                    contents.push(rec);
                }
            }
            for rec in observation_rows {
                if namespaces.is_empty() || namespaces.contains(&rec.namespace_id) {
                    observations.push(rec);
                }
            }
        }
        Ok((
            id,
            SnapshotData {
                generation,
                accepted_seq: accepted,
                deletion_epoch: deletion,
                spans,
                contents,
                observations,
            },
        ))
    }

    pub fn list_flush_jobs(&self) -> Result<Vec<FlushStatus>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(FLUSH_JOBS) {
            Ok(table) => table,
            Err(_) => return Ok(Vec::new()),
        };
        let mut jobs = read_flush_jobs(&table)?;
        jobs.sort_by(|left, right| {
            left.created_at
                .cmp(&right.created_at)
                .then(left.job_id.cmp(&right.job_id))
        });
        Ok(jobs)
    }

    pub fn open_flush_job(
        &self,
        table: u8,
        seq_lo: u64,
        seq_hi: u64,
    ) -> Result<FlushStatus, StoreError> {
        if !matches!(table, 1 | 2 | 3) || seq_lo == 0 || seq_lo > seq_hi {
            return Err(StoreError::Other("flush range rejected".into()));
        }
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let mut stored = txn.open_table(FLUSH_JOBS)?;
        let jobs = read_open_flush_jobs(&stored)?;
        if let Some(existing) = jobs
            .into_iter()
            .find(|job| job.state == "active" && job.table == table)
        {
            return Ok(existing);
        }
        let created = new_flush_job(table, seq_lo, seq_hi, now_ns());
        let bytes = encode_versioned(&job_record(&created), 64 * 1024)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        stored.insert(created.job_id.as_slice(), bytes.as_slice())?;
        drop(stored);
        txn.commit()?;
        Ok(created)
    }

    fn prepare_flush(&self) -> Result<Unpublished, StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let pending = self.collect_unpublished()?;
        let existing = {
            let txn = self.db.begin_read()?;
            let table = txn.open_table(FLUSH_JOBS)?;
            read_flush_jobs(&table)?
        };
        let mut finished = Vec::new();
        for job in &existing {
            if job.state == "active" && !flush_has_member(&pending, job) {
                finished.push((
                    job.job_id,
                    self.published_segment_ids(job.table, job.seq_lo, job.seq_hi)?,
                ));
            }
        }
        if pending.spans.is_empty()
            && pending.contents.is_empty()
            && pending.observations.is_empty()
            && finished.is_empty()
        {
            return Ok(pending);
        }
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let mut stored = txn.open_table(FLUSH_JOBS)?;
        let mut jobs = existing;
        for (id, outputs) in finished {
            if let Some(job) = jobs.iter_mut().find(|job| job.job_id == id) {
                job.outputs = outputs;
                job.state = "complete".into();
            }
        }
        for table in [
            crate::segment::TABLE_SPANS,
            crate::segment::TABLE_CONTENTS,
            crate::segment::TABLE_OBSERVATIONS,
        ] {
            let seqs = flush_seqs(&pending, table);
            if seqs.is_empty() {
                continue;
            }
            if let Some(job) = jobs
                .iter_mut()
                .find(|job| job.state == "active" && job.table == table)
            {
                job.attempt = job.attempt.saturating_add(1);
                continue;
            }
            let seq_lo = seqs.iter().copied().min().unwrap_or(0);
            let seq_hi = seqs.iter().copied().max().unwrap_or(0);
            jobs.push(new_flush_job(table, seq_lo, seq_hi, now_ns()));
        }
        for job in &jobs {
            let bytes = encode_versioned(&job_record(job), 64 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            stored.insert(job.job_id.as_slice(), bytes.as_slice())?;
        }
        drop(stored);
        txn.commit()?;
        Ok(filter_flush_members(pending, &jobs))
    }

    fn complete_flush(&self, written: &[crate::segment::WrittenSegment]) -> Result<(), StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let mut stored = txn.open_table(FLUSH_JOBS)?;
        let mut jobs = read_open_flush_jobs(&stored)?;
        for table in [
            crate::segment::TABLE_SPANS,
            crate::segment::TABLE_CONTENTS,
            crate::segment::TABLE_OBSERVATIONS,
        ] {
            let outputs: Vec<[u8; 16]> = written
                .iter()
                .filter(|file| file.rec.table == table)
                .map(|file| file.id)
                .collect();
            if outputs.is_empty() {
                continue;
            }
            let Some(job) = jobs
                .iter_mut()
                .find(|job| job.state == "active" && job.table == table)
            else {
                return Err(StoreError::Integrity(
                    "sealed rows have no active flush job".into(),
                ));
            };
            job.outputs = outputs;
            job.state = "complete".into();
        }
        for job in &jobs {
            let bytes = encode_versioned(&job_record(job), 64 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            stored.insert(job.job_id.as_slice(), bytes.as_slice())?;
        }
        drop(stored);
        txn.commit()?;
        Ok(())
    }

    fn published_segment_ids(
        &self,
        table: u8,
        seq_lo: u64,
        seq_hi: u64,
    ) -> Result<Vec<[u8; 16]>, StoreError> {
        let txn = self.db.begin_read()?;
        let published = txn.open_table(INBOX_PUBLISHED)?;
        let segments = txn.open_table(SEGMENTS)?;
        let mut ids = Vec::new();
        for item in published.range(seq_lo..=seq_hi)? {
            let (_seq, value) = item?;
            let marker: Published = decode_versioned(value.value(), 128)
                .map_err(|err| StoreError::Corrupt(err.to_string()))?;
            if ids.contains(&marker.segment_id) {
                continue;
            }
            let Some(raw) = segments.get(marker.segment_id.as_slice())? else {
                continue;
            };
            let rec: SegmentRec = decode_versioned(raw.value(), 1024 * 1024)
                .map_err(|err| StoreError::Corrupt(err.to_string()))?;
            if rec.table == table {
                ids.push(marker.segment_id);
            }
        }
        Ok(ids)
    }

    pub fn seal_local(&self) -> Result<u64, StoreError> {
        let _flush = self.flush.lock().unwrap_or_else(|err| err.into_inner());
        let pending = self.prepare_flush()?;
        if pending.spans.is_empty() && pending.contents.is_empty() && pending.observations.is_empty()
        {
            return Ok(0);
        }
        let written = crate::segment::write_sealed(
            &self.root,
            "local",
            &pending.spans,
            &pending.contents,
            &pending.observations,
        )?;
        let generation = self.commit_sealed(&written, &[], "publish", true, None, None)?;
        self.complete_flush(&written)?;
        self.write_case_index(&pending.spans, &written, generation, &[])?;
        self.write_content_index(&pending.contents, &written, generation, &[])?;
        Ok(written.len() as u64)
    }

    pub fn publish_remote(
        &self,
        store: &dyn object_store::ObjectStore,
        shard: &str,
    ) -> Result<u64, StoreError> {
        let _flush = self.flush.lock().unwrap_or_else(|err| err.into_inner());
        self.recover_remote(store, shard)?;
        let pending = self.prepare_flush()?;
        if pending.spans.is_empty() && pending.contents.is_empty() && pending.observations.is_empty()
        {
            return Ok(0);
        }
        let written = crate::segment::write_sealed(
            &self.root,
            shard,
            &pending.spans,
            &pending.contents,
            &pending.observations,
        )?;
        for file in &written {
            let bytes = std::fs::read(crate::segment::confined_join(&self.root, &file.rec.object_key)?)?;
            if bytes.len() as u64 != file.rec.size {
                return Err(StoreError::Integrity(
                    "sealed segment length changed before upload".into(),
                ));
            }
            crate::remote::upload_segment(
                store,
                &crate::remote::segment_key(shard, file),
                &bytes,
                &file.rec.sha256,
            )?;
        }
        let generation = self.commit_sealed(&written, &[], "publish", true, Some((store, shard)), None)?;
        self.complete_flush(&written)?;
        self.write_case_index(&pending.spans, &written, generation, &[])?;
        self.write_content_index(&pending.contents, &written, generation, &[])?;
        Ok(written.len() as u64)
    }

    /// Upload sealed objects and advance the remote head, leaving the local catalog unpublished.
    /// The next `publish_remote` replays that head into the catalog.
    pub fn stage_remote_commit(
        &self,
        store: &dyn object_store::ObjectStore,
        shard: &str,
    ) -> Result<u64, StoreError> {
        let _flush = self.flush.lock().unwrap_or_else(|err| err.into_inner());
        let pending = self.prepare_flush()?;
        if pending.spans.is_empty() && pending.contents.is_empty() && pending.observations.is_empty()
        {
            return Ok(0);
        }
        let written = crate::segment::write_sealed(
            &self.root,
            shard,
            &pending.spans,
            &pending.contents,
            &pending.observations,
        )?;
        for file in &written {
            let bytes = std::fs::read(crate::segment::confined_join(&self.root, &file.rec.object_key)?)?;
            if bytes.len() as u64 != file.rec.size {
                return Err(StoreError::Integrity(
                    "sealed segment length changed before upload".into(),
                ));
            }
            crate::remote::upload_segment(
                store,
                &crate::remote::segment_key(shard, file),
                &bytes,
                &file.rec.sha256,
            )?;
        }
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let head = crate::journal::read_head(&self.root)?;
        let prepared = crate::journal::prepare(&self.root, "publish", &head, &written, &[])?;
        self.write_remote_prepared(&prepared, &written, &[], true)?;
        crate::remote::upload_commit(store, shard, &self.root, &prepared)?;
        Ok(written.len() as u64)
    }

    pub fn hydrate_cache(
        &self,
        store: &dyn object_store::ObjectStore,
        shard: &str,
    ) -> Result<u64, StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(SEGMENTS)?;
        let mut restored = 0u64;
        for item in table.range::<&[u8]>(..)? {
            let (key, value) = item?;
            if key.value().len() != 16 {
                continue;
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(key.value());
            let rec: SegmentRec = decode_versioned(value.value(), 1024 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            let path = crate::segment::confined_join(&self.root, &rec.object_key)?;
            if path.is_file() {
                let existing = std::fs::read(&path)?;
                let digest: [u8; 32] = Sha256::digest(&existing).into();
                if digest == rec.sha256 {
                    continue;
                }
            }
            let remote = crate::remote::object_key(shard, rec.table, rec.day, &id);
            let Some(bytes) = crate::remote::drive(crate::remote::get_bytes(store, &remote))? else {
                return Err(StoreError::Integrity(format!(
                    "object store is missing {remote}"
                )));
            };
            let digest: [u8; 32] = Sha256::digest(&bytes).into();
            if digest != rec.sha256 || bytes.len() as u64 != rec.size {
                return Err(StoreError::Integrity(format!(
                    "downloaded segment {remote} failed verification"
                )));
            }
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let tmp = path.with_extension("parquet.tmp");
            std::fs::write(&tmp, &bytes)?;
            std::fs::File::options().write(true).open(&tmp)?.sync_all()?;
            std::fs::rename(&tmp, &path)?;
            restored += 1;
        }
        Ok(restored)
    }

    pub fn purge_expired_bodies(&self, now: u64) -> Result<u64, StoreError> {
        let inbox = self.purge_inbox_bodies(now)?;
        let sealed = self.purge_sealed_bodies(now)?;
        Ok(inbox + sealed)
    }

    fn purge_inbox_bodies(&self, now: u64) -> Result<u64, StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let stripped = {
            let mut table = txn.open_table(INBOX_CONTENTS)?;
            let mut pending = Vec::new();
            for item in table.range::<u64>(..)? {
                let (seq, value) = item?;
                let mut rec: ContentRecord = decode_versioned(value.value(), MAX_CONTENT)
                    .map_err(|err| StoreError::Other(err.to_string()))?;
                if !body_due(&rec, now) {
                    continue;
                }
                rec.body = None;
                rec.body_state = BodyState::Expired;
                pending.push((seq.value(), rec));
            }
            let stripped = pending.len() as u64;
            for (seq, rec) in pending {
                let bytes = encode_versioned(&rec, MAX_CONTENT)
                    .map_err(|err| StoreError::Other(err.to_string()))?;
                table.insert(seq, bytes.as_slice())?;
            }
            stripped
        };
        txn.commit()?;
        Ok(stripped)
    }

    fn purge_sealed_bodies(&self, now: u64) -> Result<u64, StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(SEGMENTS)?;
        let mut live = Vec::new();
        for item in table.range::<&[u8]>(..)? {
            let (key, value) = item?;
            if key.value().len() != 16 {
                continue;
            }
            let rec: SegmentRec = decode_versioned(value.value(), 1024 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            if rec.table != crate::segment::TABLE_CONTENTS
                || rec.state != "published"
                || rec.generation_removed.is_some()
            {
                continue;
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(key.value());
            live.push((id, rec));
        }
        drop(table);
        drop(txn);
        let mut stripped = 0u64;
        for (id, rec) in live {
            let (_, rows, _) = self.load_segment_rows(&rec)?;
            let mut changed = 0u64;
            let keyed: Vec<(u64, ContentRecord)> = rows
                .into_iter()
                .enumerate()
                .map(|(index, mut row)| {
                    if body_due(&row, now) {
                        row.body = None;
                        row.body_state = BodyState::Expired;
                        changed += 1;
                    }
                    (row.first_accepted_seq.max(index as u64 + 1), row)
                })
                .collect();
            if changed == 0 {
                continue;
            }
            let written = crate::segment::write_sealed_with(
                &self.root,
                "local",
                &[],
                &keyed,
                &[],
                rec.level,
                &[hex::encode(id)],
            )?;
            let generation = self.commit_sealed(&written, &[id], "purge", false, None, None)?;
            self.write_content_index(&keyed, &written, generation, &[id])?;
            stripped += changed;
        }
        Ok(stripped)
    }

    pub fn gc_unreferenced_markers(&self, now: u64) -> Result<u64, StoreError> {
        let snap = self.snapshot(&[])?;
        let referenced = referenced_hashes(&snap.spans);
        let inbox = self.expired_inbox_markers(now, &referenced)?;
        let sealed = self.expired_sealed_markers(now, &referenced)?;
        if inbox.is_empty() && sealed.is_empty() {
            return Ok(0);
        }
        if self.read_u64_meta("accepted_seq")? != snap.accepted_seq {
            return Ok(0);
        }
        let mut removed = self.delete_inbox_markers(snap.accepted_seq, &inbox)?;
        removed += self.delete_sealed_markers(snap.accepted_seq, sealed)?;
        Ok(removed)
    }

    fn expired_inbox_markers(
        &self,
        now: u64,
        referenced: &HashSet<([u8; 16], [u8; 16])>,
    ) -> Result<Vec<(u64, ContentRecord)>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(INBOX_CONTENTS)?;
        let mut out = Vec::new();
        for item in table.range::<u64>(..)? {
            let (seq, value) = item?;
            let rec: ContentRecord = decode_versioned(value.value(), MAX_CONTENT)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            if unreferenced_marker(&rec, now, referenced) {
                out.push((seq.value(), rec));
            }
        }
        Ok(out)
    }

    fn delete_inbox_markers(
        &self,
        watermark: u64,
        markers: &[(u64, ContentRecord)],
    ) -> Result<u64, StoreError> {
        if markers.is_empty() {
            return Ok(0);
        }
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        if self.read_u64_meta("accepted_seq")? != watermark {
            return Ok(0);
        }
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut table = txn.open_table(INBOX_CONTENTS)?;
            for (seq, rec) in markers {
                table.remove(seq)?;
                forget_content_ident(&txn, self.identity_days, rec)?;
            }
        }
        txn.commit()?;
        Ok(markers.len() as u64)
    }

    fn expired_sealed_markers(
        &self,
        now: u64,
        referenced: &HashSet<([u8; 16], [u8; 16])>,
    ) -> Result<Vec<SealedMarkers>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(SEGMENTS)?;
        let mut files = Vec::new();
        for item in table.range::<&[u8]>(..)? {
            let (key, value) = item?;
            if key.value().len() != 16 {
                continue;
            }
            let rec: SegmentRec = decode_versioned(value.value(), 1024 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            if rec.table != crate::segment::TABLE_CONTENTS
                || rec.state != "published"
                || rec.generation_removed.is_some()
            {
                continue;
            }
            let (_, rows, _) = self.load_segment_rows(&rec)?;
            let mut keep = Vec::new();
            let mut drop_rows = Vec::new();
            for (index, row) in rows.into_iter().enumerate() {
                if unreferenced_marker(&row, now, referenced) {
                    drop_rows.push(row);
                } else {
                    keep.push((row.first_accepted_seq.max(index as u64 + 1), row));
                }
            }
            if drop_rows.is_empty() {
                continue;
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(key.value());
            files.push(SealedMarkers {
                id,
                level: rec.level,
                keep,
                drop_rows,
            });
        }
        Ok(files)
    }

    fn delete_sealed_markers(&self, watermark: u64, files: Vec<SealedMarkers>) -> Result<u64, StoreError> {
        let mut removed = 0u64;
        for file in files {
            if self.read_u64_meta("accepted_seq")? != watermark {
                break;
            }
            let written = if file.keep.is_empty() {
                Vec::new()
            } else {
                crate::segment::write_sealed_with(
                    &self.root,
                    "local",
                    &[],
                    &file.keep,
                    &[],
                    file.level,
                    &[hex::encode(file.id)],
                )?
            };
            let generation = self.commit_sealed(&written, &[file.id], "gc", false, None, None)?;
            self.write_content_index(&file.keep, &written, generation, &[file.id])?;
            let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
            let mut txn = self.db.begin_write()?;
            txn.set_durability(Durability::Immediate)
                .map_err(|err| StoreError::Unavailable(err.to_string()))?;
            txn.set_quick_repair(self.quick_repair);
            {
                for rec in &file.drop_rows {
                    forget_content_ident(&txn, self.identity_days, rec)?;
                }
            }
            txn.commit()?;
            removed += file.drop_rows.len() as u64;
        }
        Ok(removed)
    }

    pub fn reclaim_published_inbox(&self) -> Result<u64, StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let generation = self.read_u64_meta("catalog_generation")?;
        let held = self.live_generations(now_ns());
        let txn = self.db.begin_read()?;
        let published = txn.open_table(INBOX_PUBLISHED)?;
        let mut seqs = Vec::new();
        for item in published.range::<u64>(..)? {
            let (seq, value) = item?;
            let marker: Published = decode_versioned(value.value(), 128)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            if marker.published_generation > generation {
                continue;
            }
            if held
                .iter()
                .any(|pin_generation| *pin_generation < marker.published_generation)
            {
                continue;
            }
            seqs.push(seq.value());
        }
        drop(published);
        drop(txn);
        if seqs.is_empty() {
            return Ok(0);
        }
        let mut write = self.db.begin_write()?;
        write
            .set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        write.set_quick_repair(self.quick_repair);
        let removed = {
            let mut published = write.open_table(INBOX_PUBLISHED)?;
            let mut spans = write.open_table(INBOX_SPANS)?;
            let mut contents = write.open_table(INBOX_CONTENTS)?;
            let mut observations = write.open_table(INBOX_OBS)?;
            let mut removed = 0u64;
            for seq in seqs {
                let current = {
                    let marker = published.get(seq)?;
                    let Some(raw) = marker else {
                        continue;
                    };
                    decode_versioned::<Published>(raw.value(), 128)
                        .map_err(|err| StoreError::Other(err.to_string()))?
                };
                if current.published_generation > generation {
                    continue;
                }
                spans.remove(seq)?;
                contents.remove(seq)?;
                observations.remove(seq)?;
                published.remove(seq)?;
                removed += 1;
            }
            removed
        };
        write.commit()?;
        Ok(removed)
    }

    pub fn list_compaction_jobs(&self) -> Result<Vec<CompactionStatus>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(COMPACTION_JOBS) {
            Ok(table) => table,
            Err(_) => return Ok(Vec::new()),
        };
        let mut jobs = read_compaction_jobs(&table)?;
        jobs.sort_by(|left, right| left.job_id.cmp(&right.job_id));
        Ok(jobs)
    }

    pub fn open_compaction_job(&self, inputs: &[[u8; 16]]) -> Result<CompactionStatus, StoreError> {
        self.claim_compaction(inputs, false)
    }

    fn claim_compaction(
        &self,
        inputs: &[[u8; 16]],
        bump: bool,
    ) -> Result<CompactionStatus, StoreError> {
        let mut inputs = inputs.to_vec();
        inputs.sort();
        inputs.dedup();
        if inputs.is_empty() {
            return Err(StoreError::Other("compaction inputs rejected".into()));
        }
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let mut stored = txn.open_table(COMPACTION_JOBS)?;
        let mut jobs = read_open_compaction_jobs(&stored)?;
        if let Some(job) = jobs
            .iter_mut()
            .find(|job| job.state == "active" && overlaps(&job.inputs, &inputs))
        {
            if bump {
                job.attempt = job.attempt.saturating_add(1);
                let bytes = encode_versioned(&compaction_record(job), 64 * 1024)
                    .map_err(|err| StoreError::Other(err.to_string()))?;
                stored.insert(job.job_id.as_slice(), bytes.as_slice())?;
                drop(stored);
                txn.commit()?;
            }
            return Ok(job.clone());
        }
        let created = new_compaction_job(inputs);
        let bytes = encode_versioned(&compaction_record(&created), 64 * 1024)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        stored.insert(created.job_id.as_slice(), bytes.as_slice())?;
        drop(stored);
        txn.commit()?;
        Ok(created)
    }

    fn settle_compaction(&self, job_id: [u8; 16]) -> Result<(), StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let job = {
            let txn = self.db.begin_read()?;
            let stored = txn.open_table(COMPACTION_JOBS)?;
            let Some(raw) = stored.get(job_id.as_slice())? else {
                return Ok(());
            };
            let rec: CompactionJob = decode_versioned(raw.value(), 64 * 1024)
                .map_err(|err| StoreError::Corrupt(err.to_string()))?;
            rec
        };
        if job.state != "active" {
            return Ok(());
        }
        let (replaced, live) = {
            let txn = self.db.begin_read()?;
            let segments = txn.open_table(SEGMENTS)?;
            let mut replaced = 0usize;
            let mut live = 0usize;
            for id in &job.inputs {
                let Some(raw) = segments.get(id.as_slice())? else {
                    continue;
                };
                let rec: SegmentRec = decode_versioned(raw.value(), 1024 * 1024)
                    .map_err(|err| StoreError::Corrupt(err.to_string()))?;
                if rec.generation_removed.is_some() {
                    replaced += 1;
                } else if rec.state == "published" {
                    live += 1;
                }
            }
            (replaced, live)
        };
        let next = if replaced == job.inputs.len() {
            "complete"
        } else if live == job.inputs.len() {
            return Ok(());
        } else {
            "cancelled"
        };
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let mut stored = txn.open_table(COMPACTION_JOBS)?;
        let mut updated = job;
        updated.state = next.into();
        let bytes = encode_versioned(&updated, 64 * 1024)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        stored.insert(job_id.as_slice(), bytes.as_slice())?;
        drop(stored);
        txn.commit()?;
        Ok(())
    }

    pub fn compact_l1(&self, min_files: usize) -> Result<u64, StoreError> {
        if min_files < 2 {
            return Err(StoreError::Other(
                "compaction requires at least 2 files".into(),
            ));
        }
        let groups = self.level_groups(0)?;
        let groups = groups
            .into_iter()
            .filter(|(_key, segs)| segs.len() >= min_files)
            .collect();
        self.compact_groups(groups, 1, None, None)
    }

    pub fn compact_l1_due(
        &self,
        min_files: usize,
        max_age: std::time::Duration,
        remote: Option<(&dyn object_store::ObjectStore, &str)>,
    ) -> Result<u64, StoreError> {
        let now = now_ns();
        let max_age_ns = u64::try_from(max_age.as_nanos()).unwrap_or(u64::MAX);
        let groups = self.level_groups(0)?;
        let groups = groups
            .into_iter()
            .filter(|(_key, segs)| {
                let by_count = min_files >= 2 && segs.len() >= min_files;
                let by_age = !segs.is_empty()
                    && oldest_segment_age_ns(&self.root, segs, now)
                        .is_some_and(|age| age >= max_age_ns);
                by_count || by_age
            })
            .collect();
        self.compact_groups(groups, 1, Some((1, 512 * 1024 * 1024)), remote)
    }

    pub fn disk_free_ratio(&self) -> Option<f64> {
        volume_free_ratio(&self.root)
    }

    pub fn catalog_file_bytes(&self) -> u64 {
        std::fs::metadata(self.root.join("catalog.redb"))
            .map(|meta| meta.len())
            .unwrap_or(0)
    }

    pub fn scheduled_backup(&self, keep: u32) -> Result<(), StoreError> {
        let dir = self.root.join("backups");
        std::fs::create_dir_all(&dir)?;
        let dest = dir.join(format!("{:020}", now_ns()));
        self.backup_catalog(&dest)?;
        let mut names = Vec::new();
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            if entry.file_type().map(|kind| kind.is_dir()).unwrap_or(false) {
                names.push(entry.path());
            }
        }
        names.sort();
        let keep = (keep as usize).max(1);
        if names.len() > keep {
            for path in &names[..names.len() - keep] {
                let _ = std::fs::remove_dir_all(path);
            }
        }
        let mut retained = Vec::new();
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            if entry.file_type().map(|kind| kind.is_dir()).unwrap_or(false) {
                retained.push(entry.path());
            }
        }
        crate::journal::prune_retained_journal(&self.root, &retained)?;
        Ok(())
    }

    pub fn compact_l2(
        &self,
        now_ns: u64,
        admission_past: std::time::Duration,
    ) -> Result<u64, StoreError> {
        self.compact_l2_bounded(
            now_ns,
            admission_past,
            256 * 1024 * 1024,
            1024 * 1024 * 1024,
            None,
        )
    }

    pub fn compact_l2_bounded(
        &self,
        now_ns: u64,
        admission_past: std::time::Duration,
        min_bytes: u64,
        max_bytes: u64,
        remote: Option<(&dyn object_store::ObjectStore, &str)>,
    ) -> Result<u64, StoreError> {
        if min_bytes == 0 || max_bytes < min_bytes {
            return Err(StoreError::Other(
                "L2 file bounds must be a positive range".into(),
            ));
        }
        let past = u64::try_from(admission_past.as_nanos()).unwrap_or(u64::MAX);
        let groups = self.level_groups(1)?;
        let groups = groups
            .into_iter()
            .filter(|((_table, day), segs)| {
                let day_end = (*day as u64 + 1)
                    .saturating_mul(86_400)
                    .saturating_mul(1_000_000_000);
                !segs.is_empty() && now_ns >= day_end.saturating_add(past)
            })
            .collect();
        self.compact_groups(groups, 2, Some((min_bytes, max_bytes)), remote)
    }

    fn compact_groups(
        &self,
        groups: BTreeMap<(u8, u32), Vec<StoredSegment>>,
        output_level: u8,
        file_bounds: Option<(u64, u64)>,
        remote: Option<(&dyn object_store::ObjectStore, &str)>,
    ) -> Result<u64, StoreError> {
        let _compact = self.compact.lock().unwrap_or_else(|err| err.into_inner());
        let mut outputs = 0u64;
        for (_key, segs) in groups {
            if segs.is_empty() {
                continue;
            }
            let group_ids: Vec<[u8; 16]> = segs.iter().map(|seg| seg.id).collect();
            let job = self.claim_compaction(&group_ids, true)?;
            let segs: Vec<StoredSegment> = segs
                .into_iter()
                .filter(|seg| job.inputs.contains(&seg.id))
                .collect();
            if segs.len() != job.inputs.len() {
                self.settle_compaction(job.job_id)?;
                continue;
            }
            let mut spans = Vec::new();
            let mut contents = Vec::new();
            let mut observations = Vec::new();
            let mut seen_spans = HashSet::new();
            for seg in &segs {
                let (span_rows, content_rows, observation_rows) =
                    self.load_segment_rows(&seg.rec)?;
                let span_weight = row_weight(seg.rec.size, span_rows.len());
                let content_weight = row_weight(seg.rec.size, content_rows.len());
                let observation_weight = row_weight(seg.rec.size, observation_rows.len());
                for span in span_rows {
                    if !seen_spans.insert(span.span_record_id) {
                        return Err(StoreError::Integrity(
                            "duplicate span record in compaction input".into(),
                        ));
                    }
                    spans.push((span.accepted_seq, span, span_weight));
                }
                for row in content_rows {
                    contents.push((row.first_accepted_seq, row, content_weight));
                }
                for row in observation_rows {
                    observations.push((row.accepted_seq, row, observation_weight));
                }
            }
            spans.sort_by(|left, right| {
                left.1
                    .namespace_id
                    .cmp(&right.1.namespace_id)
                    .then(left.1.start_ns.cmp(&right.1.start_ns))
                    .then(left.1.trace_id.cmp(&right.1.trace_id))
                    .then(left.1.span_id.cmp(&right.1.span_id))
            });
            contents.sort_by(|left, right| {
                left.1
                    .namespace_id
                    .cmp(&right.1.namespace_id)
                    .then(left.1.hash.cmp(&right.1.hash))
            });
            observations.sort_by(|left, right| {
                left.1
                    .namespace_id
                    .cmp(&right.1.namespace_id)
                    .then(left.1.hash.cmp(&right.1.hash))
                    .then(left.1.accepted_seq.cmp(&right.1.accepted_seq))
            });
            let mut content_weights = HashMap::new();
            for (_, row, weight) in &contents {
                *content_weights.entry(content_weight_key(row)).or_insert(0u64) += *weight;
            }
            let mut observation_weights = HashMap::new();
            for (_, row, weight) in &observations {
                *observation_weights.entry(row.observation_id).or_insert(0u64) += *weight;
            }
            let content_rows: Vec<(u64, ContentRecord)> =
                contents.iter().map(|(seq, row, _)| (*seq, row.clone())).collect();
            let mut contents = merge_contents(content_rows)?;
            contents.sort_by(|left, right| {
                left.1
                    .namespace_id
                    .cmp(&right.1.namespace_id)
                    .then(left.1.hash.cmp(&right.1.hash))
            });
            let observation_input: Vec<(u64, ObservationRecord)> = observations
                .iter()
                .map(|(seq, row, _)| (*seq, row.clone()))
                .collect();
            let mut observations = merge_observations(observation_input);
            observations.sort_by(|left, right| {
                left.1
                    .namespace_id
                    .cmp(&right.1.namespace_id)
                    .then(left.1.hash.cmp(&right.1.hash))
                    .then(left.1.accepted_seq.cmp(&right.1.accepted_seq))
            });
            let span_parts = pack_ranges(&spans.iter().map(|row| row.2).collect::<Vec<_>>(), file_bounds);
            let content_parts = pack_ranges(
                &contents
                    .iter()
                    .map(|(_, row)| content_weights.get(&content_weight_key(row)).copied().unwrap_or(1).max(1))
                    .collect::<Vec<_>>(),
                file_bounds,
            );
            let observation_parts = pack_ranges(
                &observations
                    .iter()
                    .map(|(_, row)| observation_weights.get(&row.observation_id).copied().unwrap_or(1).max(1))
                    .collect::<Vec<_>>(),
                file_bounds,
            );
            let replaces: Vec<String> = segs.iter().map(|seg| hex::encode(seg.id)).collect();
            let mut written = Vec::new();
            for (start, end) in span_parts {
                let chunk: Vec<(u64, SpanRecord)> = spans[start..end]
                    .iter()
                    .map(|(seq, row, _)| (*seq, row.clone()))
                    .collect();
                written.extend(crate::segment::write_sealed_with(
                    &self.root,
                    "local",
                    &chunk,
                    &[],
                    &[],
                    output_level,
                    &replaces,
                )?);
            }
            for (start, end) in content_parts {
                written.extend(crate::segment::write_sealed_with(
                    &self.root,
                    "local",
                    &[],
                    &contents[start..end],
                    &[],
                    output_level,
                    &replaces,
                )?);
            }
            for (start, end) in observation_parts {
                written.extend(crate::segment::write_sealed_with(
                    &self.root,
                    "local",
                    &[],
                    &[],
                    &observations[start..end],
                    output_level,
                    &replaces,
                )?);
            }
            let span_rows: Vec<(u64, SpanRecord)> = spans
                .iter()
                .map(|(seq, row, _)| (*seq, row.clone()))
                .collect();
            let retire: Vec<[u8; 16]> = segs.iter().map(|seg| seg.id).collect();
            if let Some((store, shard)) = remote {
                for file in &written {
                    let bytes = std::fs::read(crate::segment::confined_join(&self.root, &file.rec.object_key)?)?;
                    crate::remote::upload_segment(
                        store,
                        &crate::remote::segment_key(shard, file),
                        &bytes,
                        &file.rec.sha256,
                    )?;
                }
            }
            let generation = self.commit_sealed(
                &written,
                &retire,
                "compact",
                false,
                remote,
                Some(job.job_id),
            )?;
            self.write_case_index(&span_rows, &written, generation, &retire)?;
            self.write_content_index(&contents, &written, generation, &retire)?;
            outputs += written.len() as u64;
        }
        Ok(outputs)
    }

    pub fn segment_levels(&self) -> Result<(u64, u64, u64), StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(SEGMENTS)?;
        let mut l0 = 0u64;
        let mut l1 = 0u64;
        let mut l2 = 0u64;
        for item in table.range::<&[u8]>(..)? {
            let (_key, value) = item?;
            let rec: SegmentRec = decode_versioned(value.value(), 1024 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            if rec.state != "published" || rec.generation_removed.is_some() {
                continue;
            }
            if rec.level == 0 {
                l0 += 1;
            } else if rec.level == 1 {
                l1 += 1;
            } else if rec.level == 2 {
                l2 += 1;
            }
        }
        Ok((l0, l1, l2))
    }

    fn collect_unpublished(&self) -> Result<Unpublished, StoreError> {
        let txn = self.db.begin_read()?;
        let meta = txn.open_table(META)?;
        let accepted = read_meta_ro(&meta, "accepted_seq")?;
        drop(meta);
        let published = txn.open_table(INBOX_PUBLISHED)?;
        let mut pending = Unpublished::default();
        let spans = txn.open_table(INBOX_SPANS)?;
        for item in spans.range::<u64>(..)? {
            let (seq, value) = item?;
            if seq.value() > accepted || published.get(seq.value())?.is_some() {
                continue;
            }
            pending.spans.push((
                seq.value(),
                decode_versioned(value.value(), MAX_SPAN)
                    .map_err(|err| StoreError::Other(err.to_string()))?,
            ));
        }
        drop(spans);
        let contents = txn.open_table(INBOX_CONTENTS)?;
        for item in contents.range::<u64>(..)? {
            let (seq, value) = item?;
            if seq.value() > accepted || published.get(seq.value())?.is_some() {
                continue;
            }
            pending.contents.push((
                seq.value(),
                decode_versioned(value.value(), MAX_CONTENT)
                    .map_err(|err| StoreError::Other(err.to_string()))?,
            ));
        }
        drop(contents);
        let observations = txn.open_table(INBOX_OBS)?;
        for item in observations.range::<u64>(..)? {
            let (seq, value) = item?;
            if seq.value() > accepted || published.get(seq.value())?.is_some() {
                continue;
            }
            pending.observations.push((
                seq.value(),
                decode_versioned(value.value(), 256 * 1024)
                    .map_err(|err| StoreError::Other(err.to_string()))?,
            ));
        }
        Ok(pending)
    }

    fn commit_sealed(
        &self,
        written: &[crate::segment::WrittenSegment],
        retire: &[[u8; 16]],
        kind: &str,
        check_inbox: bool,
        remote: Option<(&dyn object_store::ObjectStore, &str)>,
        compaction: Option<[u8; 16]>,
    ) -> Result<u64, StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let head = crate::journal::read_head(&self.root)?;
        let retire_ids: Vec<String> = retire.iter().map(hex::encode).collect();
        let prepared = crate::journal::prepare(&self.root, kind, &head, written, &retire_ids)?;
        if let Some((store, shard)) = remote {
            self.write_remote_prepared(&prepared, written, &retire_ids, check_inbox)?;
            crate::remote::upload_commit(store, shard, &self.root, &prepared)?;
        }
        let generation = self.apply_prepared(&prepared, written, retire, check_inbox, compaction)?;
        crate::journal::write_head(&self.root, &prepared)?;
        let _ = std::fs::remove_file(self.root.join("journal").join("REMOTE_PREPARED.json"));
        Ok(generation)
    }

    fn apply_prepared(
        &self,
        prepared: &crate::journal::PreparedJournal,
        written: &[crate::segment::WrittenSegment],
        retire: &[[u8; 16]],
        check_inbox: bool,
        compaction: Option<[u8; 16]>,
    ) -> Result<u64, StoreError> {
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let generation = {
            let mut meta = txn.open_table(META)?;
            let generation = read_meta_rw(&meta, "catalog_generation")?.saturating_add(1);
            put_meta(&mut meta, "catalog_generation", &generation.to_be_bytes())?;
            put_meta(
                &mut meta,
                "recovery_seq",
                &prepared.recovery_seq.to_be_bytes(),
            )?;
            put_meta(&mut meta, "recovery_digest", &prepared.digest)?;
            put_meta(&mut meta, "recovery_op", prepared.operation_id.as_bytes())?;
            put_meta(&mut meta, "recovery_committed_ns", &now_ns().to_be_bytes())?;
            generation
        };
        let mut published = txn.open_table(INBOX_PUBLISHED)?;
        if check_inbox {
            {
                let spans = txn.open_table(INBOX_SPANS)?;
                for file in written
                    .iter()
                    .filter(|file| file.rec.table == crate::segment::TABLE_SPANS)
                {
                    for seq in &file.member_seqs {
                        if spans.get(seq)?.is_none() || published.get(seq)?.is_some() {
                            return Err(StoreError::Conflict);
                        }
                    }
                }
            }
            {
                let contents = txn.open_table(INBOX_CONTENTS)?;
                for file in written
                    .iter()
                    .filter(|file| file.rec.table == crate::segment::TABLE_CONTENTS)
                {
                    for seq in &file.member_seqs {
                        if contents.get(seq)?.is_none() || published.get(seq)?.is_some() {
                            return Err(StoreError::Conflict);
                        }
                    }
                }
            }
            {
                let observations = txn.open_table(INBOX_OBS)?;
                for file in written
                    .iter()
                    .filter(|file| file.rec.table == crate::segment::TABLE_OBSERVATIONS)
                {
                    for seq in &file.member_seqs {
                        if observations.get(seq)?.is_none() || published.get(seq)?.is_some() {
                            return Err(StoreError::Conflict);
                        }
                    }
                }
            }
        }
        let mut segments = txn.open_table(SEGMENTS)?;
        let mut day_remove = Vec::new();
        let mut day_add = Vec::new();
        for id in retire {
            let bytes = {
                let Some(raw) = segments.get(id.as_slice())? else {
                    return Err(StoreError::Conflict);
                };
                let mut rec: SegmentRec = decode_versioned(raw.value(), 1024 * 1024)
                    .map_err(|err| StoreError::Other(err.to_string()))?;
                if compaction.is_some()
                    && (rec.state != "published" || rec.generation_removed.is_some())
                {
                    return Err(StoreError::Conflict);
                }
                day_remove.push((rec.table, rec.day, *id));
                rec.generation_removed = Some(generation);
                rec.state = "replaced".into();
                encode_versioned(&rec, 1024 * 1024)
                    .map_err(|err| StoreError::Other(err.to_string()))?
            };
            segments.insert(id.as_slice(), bytes.as_slice())?;
        }
        for file in written {
            day_add.push((file.rec.table, file.rec.day, file.id));
            let mut rec = file.rec.clone();
            rec.state = "published".into();
            rec.generation_added = generation;
            let bytes = encode_versioned(&rec, 1024 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            segments.insert(file.id.as_slice(), bytes.as_slice())?;
            let marker = encode_versioned(
                &Published {
                    segment_id: file.id,
                    published_generation: generation,
                },
                128,
            )
            .map_err(|err| StoreError::Other(err.to_string()))?;
            for seq in &file.member_seqs {
                published.insert(*seq, marker.as_slice())?;
            }
        }
        drop(segments);
        drop(published);
        {
            let mut by_day = txn.open_table(SEGMENTS_BY_DAY)?;
            for (table, day, id) in day_remove {
                by_day.remove(segment_day_key(table, day, &id).as_slice())?;
            }
            for (table, day, id) in day_add {
                by_day.insert(segment_day_key(table, day, &id).as_slice(), [].as_slice())?;
            }
        }
        if let Some(job_id) = compaction {
            let mut jobs = txn.open_table(COMPACTION_JOBS)?;
            let mut job = {
                let Some(raw) = jobs.get(job_id.as_slice())? else {
                    return Err(StoreError::Conflict);
                };
                let bytes = raw.value().to_vec();
                drop(raw);
                decode_versioned::<CompactionJob>(&bytes, 64 * 1024)
                    .map_err(|err| StoreError::Corrupt(err.to_string()))?
            };
            if job.state != "active" || !same_ids(&job.inputs, retire) {
                return Err(StoreError::Conflict);
            }
            job.outputs = written.iter().map(|file| file.id).collect();
            job.state = "complete".into();
            let bytes = encode_versioned(&job, 64 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            jobs.insert(job_id.as_slice(), bytes.as_slice())?;
            drop(jobs);
        }
        txn.commit()?;
        Ok(generation)
    }

    fn write_remote_prepared(
        &self,
        prepared: &crate::journal::PreparedJournal,
        written: &[crate::segment::WrittenSegment],
        retire: &[String],
        check_inbox: bool,
    ) -> Result<(), StoreError> {
        let saved = RemotePrepared {
            operation_id: prepared.operation_id.clone(),
            recovery_seq: prepared.recovery_seq,
            digest_hex: hex::encode(prepared.digest),
            check_inbox,
            written: written
                .iter()
                .map(|file| PreparedFile {
                    id_hex: hex::encode(file.id),
                    rec: file.rec.clone(),
                    member_seqs: file.member_seqs.clone(),
                })
                .collect(),
            retire: retire.to_vec(),
        };
        let dir = self.root.join("journal");
        std::fs::create_dir_all(&dir)?;
        let bytes = serde_json::to_vec(&saved).map_err(|err| StoreError::Other(err.to_string()))?;
        let tmp = dir.join("REMOTE_PREPARED.json.tmp");
        let path = dir.join("REMOTE_PREPARED.json");
        std::fs::write(&tmp, bytes)?;
        std::fs::File::options().write(true).open(&tmp)?.sync_all()?;
        std::fs::rename(&tmp, &path)?;
        Ok(())
    }

    fn recover_remote(
        &self,
        store: &dyn object_store::ObjectStore,
        shard: &str,
    ) -> Result<(), StoreError> {
        let path = self.root.join("journal").join("REMOTE_PREPARED.json");
        if !path.is_file() {
            return Ok(());
        }
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let saved: RemotePrepared = serde_json::from_slice(&std::fs::read(&path)?)
            .map_err(|err| StoreError::Corrupt(err.to_string()))?;
        let head_key = format!("shard={shard}/journal/HEAD.json");
        let remote_head = crate::remote::drive(crate::remote::get_bytes(store, &head_key))?;
        let parsed = match &remote_head {
            Some(bytes) => Some(
                serde_json::from_slice::<crate::journal::JournalHead>(bytes)
                    .map_err(|err| StoreError::Corrupt(err.to_string()))?,
            ),
            None => None,
        };
        let committed = parsed.as_ref().is_some_and(|head| {
            head.operation_id == saved.operation_id && head.digest == saved.digest_hex
        });
        if !committed {
            if let Some(head) = parsed {
                if head.recovery_seq >= saved.recovery_seq {
                    return Err(StoreError::Conflict);
                }
            }
            std::fs::remove_file(&path)?;
            return Ok(());
        }
        let mut digest = [0u8; 32];
        let decoded = hex::decode(&saved.digest_hex).map_err(|err| StoreError::Corrupt(err.to_string()))?;
        if decoded.len() != 32 {
            return Err(StoreError::Corrupt("prepared digest width".into()));
        }
        digest.copy_from_slice(&decoded);
        let prepared = crate::journal::PreparedJournal {
            operation_id: saved.operation_id.clone(),
            recovery_seq: saved.recovery_seq,
            digest,
        };
        let written = saved.written()?;
        let retire = saved.retire_ids()?;
        if !self.recovery_op_is(&saved.operation_id)? {
            self.apply_prepared(&prepared, &written, &retire, saved.check_inbox, None)?;
        }
        crate::journal::write_head(&self.root, &prepared)?;
        let mut spans = Vec::new();
        for file in &written {
            if file.rec.table != crate::segment::TABLE_SPANS {
                continue;
            }
            let (rows, _, _) = self.load_segment_rows(&file.rec)?;
            if rows.len() != file.member_seqs.len() {
                return Err(StoreError::Integrity(
                    "replayed span file does not match its member sequences".into(),
                ));
            }
            spans.extend(file.member_seqs.iter().copied().zip(rows));
        }
        let generation = self.read_u64_meta("catalog_generation")?;
        self.write_case_index(&spans, &written, generation, &retire)?;
        std::fs::remove_file(&path)?;
        Ok(())
    }

    fn recovery_op_is(&self, operation_id: &str) -> Result<bool, StoreError> {
        let txn = self.db.begin_read()?;
        let meta = txn.open_table(META)?;
        Ok(meta
            .get("recovery_op")?
            .is_some_and(|value| value.value() == operation_id.as_bytes()))
    }

    fn repair_journal_head(&self) -> Result<(), StoreError> {
        let seq = self.read_u64_meta("recovery_seq")?;
        if seq == 0 {
            return Ok(());
        }
        let txn = self.db.begin_read()?;
        let meta = txn.open_table(META)?;
        let Some(op) = meta.get("recovery_op")? else {
            return Ok(());
        };
        let operation_id = String::from_utf8(op.value().to_vec())
            .map_err(|err| StoreError::Corrupt(err.to_string()))?;
        let Some(stored) = meta.get("recovery_digest")? else {
            return Ok(());
        };
        if stored.value().len() != 32 {
            return Err(StoreError::Corrupt("recovery digest width".into()));
        }
        let mut digest = [0u8; 32];
        digest.copy_from_slice(stored.value());
        drop(meta);
        drop(txn);
        let file_digest = crate::journal::operation_digest(&self.root, &operation_id)?;
        if file_digest != digest {
            return Err(StoreError::Integrity(
                "recovery operation digest does not match the catalog".into(),
            ));
        }
        let head = crate::journal::read_head(&self.root)?;
        if head.recovery_seq > seq {
            return Err(StoreError::Corrupt(
                "journal head is ahead of the catalog".into(),
            ));
        }
        if head.recovery_seq == seq && head.digest == hex::encode(digest) {
            return Ok(());
        }
        crate::journal::write_head(
            &self.root,
            &crate::journal::PreparedJournal {
                operation_id,
                recovery_seq: seq,
                digest,
            },
        )
    }

    fn level_groups(&self, level: u8) -> Result<BTreeMap<(u8, u32), Vec<StoredSegment>>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(SEGMENTS)?;
        let mut groups: BTreeMap<(u8, u32), Vec<StoredSegment>> = BTreeMap::new();
        for item in table.range::<&[u8]>(..)? {
            let (key, value) = item?;
            if key.value().len() != 16 {
                continue;
            }
            let rec: SegmentRec = decode_versioned(value.value(), 1024 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            if rec.state != "published" || rec.level != level || rec.generation_removed.is_some() {
                continue;
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(key.value());
            groups
                .entry((rec.table, rec.day))
                .or_default()
                .push(StoredSegment { id, rec });
        }
        Ok(groups)
    }

    fn write_case_index(
        &self,
        spans: &[(u64, SpanRecord)],
        written: &[crate::segment::WrittenSegment],
        generation: u64,
        retire: &[[u8; 16]],
    ) -> Result<(), StoreError> {
        let mut groups: HashMap<([u8; 16], [u8; 16], [u8; 16]), CaseSegmentRow> = HashMap::new();
        for (seq, span) in spans {
            let Some(file) = written.iter().find(|file| {
                file.rec.table == crate::segment::TABLE_SPANS && file.member_seqs.contains(seq)
            }) else {
                continue;
            };
            let entry = groups
                .entry((span.namespace_id, span.trace_id, file.id))
                .or_insert(CaseSegmentRow {
                    rows: 0,
                    start_min: u64::MAX,
                    end_max: 0,
                });
            entry.rows = entry.rows.saturating_add(1);
            entry.start_min = entry.start_min.min(span.start_ns);
            entry.end_max = entry.end_max.max(span.end_ns);
        }
        let accepted = self.read_u64_meta("accepted_seq")?;
        let mut txn = self.index.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut cases = txn.open_table(IDX_CASES)?;
            let mut stale = Vec::new();
            for item in cases.range::<&[u8]>(..)? {
                let (key, _) = item?;
                let bytes = key.value();
                if bytes.len() == 48 && retire.iter().any(|id| &bytes[32..] == id.as_slice()) {
                    stale.push(bytes.to_vec());
                }
            }
            for key in stale {
                cases.remove(key.as_slice())?;
            }
            for ((ns, case_id, segment_id), row) in &groups {
                let mut key = Vec::with_capacity(48);
                key.extend_from_slice(ns);
                key.extend_from_slice(case_id);
                key.extend_from_slice(segment_id);
                let bytes = encode_versioned(row, 128).map_err(|err| StoreError::Other(err.to_string()))?;
                cases.insert(key.as_slice(), bytes.as_slice())?;
            }
            drop(cases);
            let mut marks = txn.open_table(IDX_WATERMARKS)?;
            let mut body = generation.to_be_bytes().to_vec();
            body.extend_from_slice(&accepted.to_be_bytes());
            marks.insert("case_segments", body.as_slice())?;
        }
        txn.commit()?;
        Ok(())
    }

    fn write_content_index(
        &self,
        contents: &[(u64, ContentRecord)],
        written: &[crate::segment::WrittenSegment],
        generation: u64,
        retire: &[[u8; 16]],
    ) -> Result<(), StoreError> {
        let accepted = self.read_u64_meta("accepted_seq")?;
        let mut txn = self.index.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut table = txn.open_table(IDX_CONTENT)?;
            let stale: Vec<Vec<u8>> = table
                .range::<&[u8]>(..)?
                .filter_map(|item| {
                    let (key, value) = item.ok()?;
                    let rec: ContentLocator = decode_versioned(value.value(), 256).ok()?;
                    if retire.iter().any(|id| id == &rec.segment_id) {
                        Some(key.value().to_vec())
                    } else {
                        None
                    }
                })
                .collect();
            for key in stale {
                table.remove(key.as_slice())?;
            }
            for (seq, content) in contents {
                let Some(file) = written.iter().find(|file| {
                    file.rec.table == crate::segment::TABLE_CONTENTS && file.member_seqs.contains(seq)
                }) else {
                    continue;
                };
                let locator = ContentLocator {
                    segment_id: file.id,
                    sha256: content.sha256,
                    first_accepted_ns: content.first_accepted_ns,
                };
                let bytes = encode_versioned(&locator, 256)
                    .map_err(|err| StoreError::Other(err.to_string()))?;
                table.insert(content_locator_key(content).as_slice(), bytes.as_slice())?;
            }
            drop(table);
            let mut marks = txn.open_table(IDX_WATERMARKS)?;
            let mut body = generation.to_be_bytes().to_vec();
            body.extend_from_slice(&accepted.to_be_bytes());
            marks.insert("content_locator", body.as_slice())?;
        }
        txn.commit()?;
        Ok(())
    }

    pub fn content_segment(
        &self,
        namespace: &[u8; 16],
        hash: &[u8; 16],
        schema: &str,
        policy: &str,
    ) -> Result<Option<[u8; 16]>, StoreError> {
        let key = content_locator_key(&ContentRecord {
            namespace_id: *namespace,
            content_id: [0; 16],
            hash: *hash,
            sha256: [0; 32],
            wire_schema_version: schema.to_string(),
            redaction_policy: policy.to_string(),
            kind: String::new(),
            byte_len: 0,
            body: None,
            body_state: BodyState::Retained,
            first_accepted_seq: 0,
            first_accepted_ns: 0,
            expires_ns: 0,
        });
        let txn = self.index.begin_read()?;
        let table = match txn.open_table(IDX_CONTENT) {
            Ok(table) => table,
            Err(_) => return Ok(None),
        };
        let Some(raw) = table.get(key.as_slice())? else {
            return Ok(None);
        };
        let rec: ContentLocator = decode_versioned(raw.value(), 256)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        Ok(Some(rec.segment_id))
    }

    pub fn spans_for_case(
        &self,
        namespace: &[u8; 16],
        case_id: &[u8; 16],
    ) -> Result<Vec<SpanRecord>, StoreError> {
        let txn = self.db.begin_read()?;
        let meta = txn.open_table(META)?;
        let generation = read_meta_ro(&meta, "catalog_generation")?;
        let accepted = read_meta_ro(&meta, "accepted_seq")?;
        let facts_days = read_meta_ro(&meta, "facts_days")?;
        let read_now = now_ns();
        drop(meta);
        let published = txn.open_table(INBOX_PUBLISHED)?;
        let mut published_at: HashMap<u64, u64> = HashMap::new();
        for item in published.range::<u64>(..)? {
            let (seq, val) = item?;
            if let Ok(marker) = decode_versioned::<Published>(val.value(), 128) {
                published_at.insert(seq.value(), marker.published_generation);
            }
        }
        let visible = |seq: u64| -> bool {
            if seq > accepted {
                return false;
            }
            match published_at.get(&seq) {
                None => true,
                Some(published_gen) => *published_gen > generation,
            }
        };
        let mut hidden = Vec::new();
        {
            let tombs = txn.open_table(TOMBSTONES)?;
            for item in tombs.range::<&[u8]>(..)? {
                let (key, _) = item?;
                let bytes = key.value();
                if bytes.len() >= 33 && bytes[16] == 2 {
                    let mut ns = [0u8; 16];
                    let mut id = [0u8; 16];
                    ns.copy_from_slice(&bytes[..16]);
                    id.copy_from_slice(&bytes[17..33]);
                    hidden.push((ns, id));
                }
            }
        }
        let spans_table = txn.open_table(INBOX_SPANS)?;
        let mut spans = Vec::new();
        for item in spans_table.range::<u64>(..)? {
            let (seq, val) = item?;
            if !visible(seq.value()) {
                continue;
            }
            let rec: SpanRecord = decode_versioned(val.value(), MAX_SPAN)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            if rec.namespace_id == *namespace
                && rec.trace_id == *case_id
                && span_visible(&rec, &[*namespace], &hidden)
                && within_facts(rec.start_ns, facts_days, read_now)
            {
                spans.push(rec);
            }
        }
        drop(spans_table);
        drop(published);
        drop(txn);
        let mut segment_ids = self.case_segment_ids(namespace, case_id)?;
        if segment_ids.is_empty() {
            segment_ids = self.segments_matching_trace(case_id)?;
        }
        for id in segment_ids {
            let Some(rec) = self.segment_by_id(&id)? else {
                continue;
            };
            let removed = rec
                .generation_removed
                .map(|end| generation < end)
                .unwrap_or(true);
            if rec.table != crate::segment::TABLE_SPANS
                || rec.state != "published"
                || rec.generation_added > generation
                || !removed
            {
                continue;
            }
            let (rows, _, _) = self.load_segment_rows(&rec)?;
            for rec in rows {
                if rec.namespace_id == *namespace
                    && rec.trace_id == *case_id
                    && span_visible(&rec, &[*namespace], &hidden)
                    && within_facts(rec.start_ns, facts_days, read_now)
                {
                    spans.push(rec);
                }
            }
        }
        Ok(spans)
    }

    pub fn find_content(
        &self,
        namespace: &[u8; 16],
        hash: &[u8; 16],
        schema: &str,
        policy: &str,
    ) -> Result<Option<ContentRecord>, StoreError> {
        if let Some(id) = self.content_segment(namespace, hash, schema, policy)? {
            if let Some(row) = self.content_in_segment(&id, namespace, hash, schema, policy)? {
                return Ok(Some(row));
            }
        } else {
            for id in self.content_segments_for_hash(hash)? {
                if let Some(row) = self.content_in_segment(&id, namespace, hash, schema, policy)? {
                    return Ok(Some(row));
                }
            }
        }
        let txn = self.db.begin_read()?;
        let meta = txn.open_table(META)?;
        let generation = read_meta_ro(&meta, "catalog_generation")?;
        let accepted = read_meta_ro(&meta, "accepted_seq")?;
        drop(meta);
        let published = txn.open_table(INBOX_PUBLISHED)?;
        let mut published_at: HashMap<u64, u64> = HashMap::new();
        for item in published.range::<u64>(..)? {
            let (seq, val) = item?;
            if let Ok(marker) = decode_versioned::<Published>(val.value(), 128) {
                published_at.insert(seq.value(), marker.published_generation);
            }
        }
        let contents = txn.open_table(INBOX_CONTENTS)?;
        for item in contents.range::<u64>(..)? {
            let (seq, val) = item?;
            if seq.value() > accepted {
                continue;
            }
            if let Some(published_gen) = published_at.get(&seq.value()) {
                if *published_gen <= generation {
                    continue;
                }
            }
            let rec: ContentRecord = decode_versioned(val.value(), MAX_CONTENT)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            if rec.namespace_id == *namespace
                && rec.hash == *hash
                && rec.wire_schema_version == schema
                && rec.redaction_policy == policy
            {
                return Ok(Some(rec));
            }
        }
        Ok(None)
    }

    fn content_in_segment(
        &self,
        id: &[u8; 16],
        namespace: &[u8; 16],
        hash: &[u8; 16],
        schema: &str,
        policy: &str,
    ) -> Result<Option<ContentRecord>, StoreError> {
        let Some(rec) = self.segment_by_id(id)? else {
            return Ok(None);
        };
        let (_, rows, _) = self.load_segment_rows(&rec)?;
        Ok(rows.into_iter().find(|row| {
            row.namespace_id == *namespace
                && row.hash == *hash
                && row.wire_schema_version == schema
                && row.redaction_policy == policy
        }))
    }

    fn content_segments_for_hash(&self, hash: &[u8; 16]) -> Result<Vec<[u8; 16]>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(SEGMENTS)?;
        let mut ids = Vec::new();
        for item in table.range::<&[u8]>(..)? {
            let (key, value) = item?;
            if key.value().len() != 16 {
                continue;
            }
            let rec: SegmentRec = decode_versioned(value.value(), 1024 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            if rec.table != crate::segment::TABLE_CONTENTS
                || rec.state != "published"
                || rec.generation_removed.is_some()
            {
                continue;
            }
            match crate::segment::bloom_may_contain(
                &crate::segment::confined_join(&self.root, &rec.object_key)?,
                &["hash"],
                hash,
            )? {
                Some(false) => continue,
                _ => {
                    let mut id = [0u8; 16];
                    id.copy_from_slice(key.value());
                    ids.push(id);
                }
            }
        }
        Ok(ids)
    }

    fn case_segment_ids(
        &self,
        namespace: &[u8; 16],
        case_id: &[u8; 16],
    ) -> Result<Vec<[u8; 16]>, StoreError> {
        let txn = self.index.begin_read()?;
        let table = match txn.open_table(IDX_CASES) {
            Ok(table) => table,
            Err(_) => return Ok(Vec::new()),
        };
        let mut prefix = Vec::with_capacity(32);
        prefix.extend_from_slice(namespace);
        prefix.extend_from_slice(case_id);
        let mut ids = Vec::new();
        for item in table.range::<&[u8]>(prefix.as_slice()..)? {
            let (key, _) = item?;
            let bytes = key.value();
            if bytes.len() != 48 || !bytes.starts_with(&prefix) {
                break;
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(&bytes[32..]);
            ids.push(id);
        }
        Ok(ids)
    }

    fn segment_by_id(&self, id: &[u8; 16]) -> Result<Option<SegmentRec>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(SEGMENTS)?;
        let Some(raw) = table.get(id.as_slice())? else {
            return Ok(None);
        };
        let rec: SegmentRec = decode_versioned(raw.value(), 1024 * 1024)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        Ok(Some(rec))
    }

    pub fn list_namespaces(&self, tenant: &[u8; 16]) -> Result<Vec<NamespaceRec>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(NAMESPACES)?;
        let mut out = Vec::new();
        for item in table.range::<&[u8]>(..)? {
            let (_k, v) = item?;
            let rec: NamespaceRec = decode_versioned(v.value(), 64 * 1024)
                .map_err(|e| StoreError::Other(e.to_string()))?;
            if &rec.tenant == tenant {
                out.push(rec);
            }
        }
        Ok(out)
    }

    pub fn list_namespace_ids(&self, tenant: &[u8; 16]) -> Result<Vec<([u8; 16], NamespaceRec)>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(NAMESPACES)?;
        let mut out = Vec::new();
        for item in table.range::<&[u8]>(..)? {
            let (k, v) = item?;
            let rec: NamespaceRec = decode_versioned(v.value(), 64 * 1024)
                .map_err(|e| StoreError::Other(e.to_string()))?;
            if &rec.tenant == tenant {
                let mut id = [0u8; 16];
                id.copy_from_slice(k.value());
                out.push((id, rec));
            }
        }
        Ok(out)
    }

    pub fn delete_case(
        &self,
        namespace: [u8; 16],
        case_id: [u8; 16],
        idempotency: &str,
    ) -> Result<u64, StoreError> {
        if idempotency.is_empty() || idempotency.len() > 128 {
            return Err(StoreError::Other("idempotency key rejected".into()));
        }
        let _guard = self.write.lock().unwrap_or_else(|e| e.into_inner());
        let key = case_tombstone_key(&namespace, &case_id, idempotency);
        if let Some(epoch) = self.stored_tombstone_epoch(&key)? {
            return Ok(epoch);
        }
        let epoch = self.read_u64_meta("deletion_epoch")?.saturating_add(1);
        let created_at = now_ns();
        let replay = serde_json::json!({
            "namespace_id": namespace,
            "case_id": case_id,
            "idempotency": idempotency,
            "deletion_epoch": epoch,
            "created_at": created_at,
        });
        let inserted = self.commit_control_locked("deletion", replay, |txn| {
            let mut tombs = txn.open_table(TOMBSTONES)?;
            if tombs.get(key.as_slice())?.is_some() {
                return Ok(false);
            }
            let rec = Tombstone {
                deletion_epoch: epoch,
                created_at,
                reason_code: "case".into(),
                purge_state: "logical".into(),
                remote_journal_state: "local_journaled".into(),
            };
            let bytes = encode_versioned(&rec, 4096).map_err(|err| StoreError::Other(err.to_string()))?;
            tombs.insert(key.as_slice(), bytes.as_slice())?;
            drop(tombs);
            let mut meta = txn.open_table(META)?;
            let current = read_meta_rw(&meta, "deletion_epoch")?;
            if epoch > current {
                put_meta(&mut meta, "deletion_epoch", &epoch.to_be_bytes())?;
            }
            Ok(true)
        })?;
        drop(_guard);
        if !inserted {
            return self
                .stored_tombstone_epoch(&key)?
                .ok_or_else(|| StoreError::Conflict);
        }
        let snap = self.snapshot(&[namespace])?;
        self.write_rollups(&namespace, &snap)?;
        self.purge_deleted_spans()?;
        Ok(epoch)
    }

    fn stored_tombstone_epoch(&self, key: &[u8]) -> Result<Option<u64>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(TOMBSTONES) {
            Ok(table) => table,
            Err(_) => return Ok(None),
        };
        let Some(raw) = table.get(key)? else {
            return Ok(None);
        };
        let rec: Tombstone = decode_versioned(raw.value(), 4096)
            .map_err(|err| StoreError::Corrupt(err.to_string()))?;
        Ok(Some(rec.deletion_epoch))
    }

    fn replay_deletion(&self, replay: &serde_json::Value) -> Result<bool, StoreError> {
        let parsed: DeletionReplay = serde_json::from_value(replay.clone())
            .map_err(|err| StoreError::Corrupt(err.to_string()))?;
        if parsed.idempotency.is_empty() || parsed.idempotency.len() > 128 || parsed.deletion_epoch == 0 {
            return Err(StoreError::Corrupt("replayed deletion is out of range".into()));
        }
        let key = case_tombstone_key(&parsed.namespace_id, &parsed.case_id, &parsed.idempotency);
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let inserted = {
            let mut tombs = txn.open_table(TOMBSTONES)?;
            if tombs.get(key.as_slice())?.is_some() {
                false
            } else {
                let rec = Tombstone {
                    deletion_epoch: parsed.deletion_epoch,
                    created_at: parsed.created_at,
                    reason_code: "case".into(),
                    purge_state: "logical".into(),
                    remote_journal_state: "local_journaled".into(),
                };
                let bytes = encode_versioned(&rec, 4096)
                    .map_err(|err| StoreError::Other(err.to_string()))?;
                tombs.insert(key.as_slice(), bytes.as_slice())?;
                drop(tombs);
                let mut meta = txn.open_table(META)?;
                let current = read_meta_rw(&meta, "deletion_epoch")?;
                if parsed.deletion_epoch > current {
                    put_meta(&mut meta, "deletion_epoch", &parsed.deletion_epoch.to_be_bytes())?;
                }
                true
            }
        };
        if inserted {
            txn.commit()?;
        }
        drop(_guard);
        if inserted {
            self.purge_deleted_spans()?;
        }
        Ok(inserted)
    }

    pub fn purge_deleted_spans(&self) -> Result<u64, StoreError> {
        let hidden = self.case_tombstones()?;
        if hidden.is_empty() {
            return Ok(0);
        }
        let mut removed = self.purge_deleted_inbox(&hidden)?;
        removed += self.purge_deleted_segments(&hidden)?;
        Ok(removed)
    }

    pub fn published_span_traces(&self) -> Result<Vec<[u8; 16]>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(SEGMENTS)?;
        let mut traces = Vec::new();
        for item in table.range::<&[u8]>(..)? {
            let (_key, value) = item?;
            let rec: SegmentRec = decode_versioned(value.value(), 1024 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            if rec.table != crate::segment::TABLE_SPANS
                || rec.state != "published"
                || rec.generation_removed.is_some()
            {
                continue;
            }
            let (rows, _, _) = self.load_segment_rows(&rec)?;
            traces.extend(rows.into_iter().map(|row| row.trace_id));
        }
        Ok(traces)
    }

    fn case_tombstones(&self) -> Result<HashSet<([u8; 16], [u8; 16])>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(TOMBSTONES)?;
        let mut hidden = HashSet::new();
        for item in table.range::<&[u8]>(..)? {
            let (key, _) = item?;
            let bytes = key.value();
            if bytes.len() >= 33 && bytes[16] == 2 {
                let mut namespace = [0u8; 16];
                let mut case_id = [0u8; 16];
                namespace.copy_from_slice(&bytes[..16]);
                case_id.copy_from_slice(&bytes[17..33]);
                hidden.insert((namespace, case_id));
            }
        }
        Ok(hidden)
    }

    fn purge_deleted_inbox(
        &self,
        hidden: &HashSet<([u8; 16], [u8; 16])>,
    ) -> Result<u64, StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let removed = {
            let mut table = txn.open_table(INBOX_SPANS)?;
            let mut doomed = Vec::new();
            for item in table.range::<u64>(..)? {
                let (seq, value) = item?;
                let rec: SpanRecord = decode_versioned(value.value(), MAX_SPAN)
                    .map_err(|err| StoreError::Other(err.to_string()))?;
                if hidden.contains(&(rec.namespace_id, rec.trace_id)) {
                    doomed.push(seq.value());
                }
            }
            for seq in &doomed {
                table.remove(seq)?;
            }
            doomed.len() as u64
        };
        txn.commit()?;
        Ok(removed)
    }

    fn purge_deleted_segments(
        &self,
        hidden: &HashSet<([u8; 16], [u8; 16])>,
    ) -> Result<u64, StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(SEGMENTS)?;
        let mut jobs = Vec::new();
        for item in table.range::<&[u8]>(..)? {
            let (key, value) = item?;
            if key.value().len() != 16 {
                continue;
            }
            let rec: SegmentRec = decode_versioned(value.value(), 1024 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            if rec.table != crate::segment::TABLE_SPANS
                || rec.state != "published"
                || rec.generation_removed.is_some()
            {
                continue;
            }
            let (rows, _, _) = self.load_segment_rows(&rec)?;
            let mut keep = Vec::new();
            let mut dropped = 0u64;
            for (index, row) in rows.into_iter().enumerate() {
                if hidden.contains(&(row.namespace_id, row.trace_id)) {
                    dropped += 1;
                } else {
                    keep.push((row.accepted_seq.max(index as u64 + 1), row));
                }
            }
            if dropped == 0 {
                continue;
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(key.value());
            jobs.push((id, rec.level, keep, dropped));
        }
        drop(table);
        drop(txn);
        let mut removed = 0u64;
        for (id, level, keep, dropped) in jobs {
            let written = if keep.is_empty() {
                Vec::new()
            } else {
                crate::segment::write_sealed_with(
                    &self.root,
                    "local",
                    &keep,
                    &[],
                    &[],
                    level,
                    &[hex::encode(id)],
                )?
            };
            let generation = self.commit_sealed(&written, &[id], "delete", false, None, None)?;
            self.write_case_index(&keep, &written, generation, &[id])?;
            removed += dropped;
        }
        Ok(removed)
    }

    pub fn drop_expired_span_days(&self, now: u64) -> Result<u64, StoreError> {
        let facts_days = self.read_u64_meta("facts_days")?;
        if facts_days == 0 {
            return Ok(0);
        }
        let mut removed = self.drop_expired_inbox_spans(facts_days, now)?;
        removed += self.retire_expired_span_segments(facts_days, now)?;
        Ok(removed)
    }

    fn drop_expired_inbox_spans(&self, facts_days: u64, now: u64) -> Result<u64, StoreError> {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let removed = {
            let mut table = txn.open_table(INBOX_SPANS)?;
            let mut doomed = Vec::new();
            for item in table.range::<u64>(..)? {
                let (seq, value) = item?;
                let rec: SpanRecord = decode_versioned(value.value(), MAX_SPAN)
                    .map_err(|err| StoreError::Other(err.to_string()))?;
                if !within_facts(rec.start_ns, facts_days, now) {
                    doomed.push(seq.value());
                }
            }
            for seq in &doomed {
                table.remove(seq)?;
            }
            doomed.len() as u64
        };
        txn.commit()?;
        Ok(removed)
    }

    fn retire_expired_span_segments(&self, facts_days: u64, now: u64) -> Result<u64, StoreError> {
        let indexed = self.segment_day_index(crate::segment::TABLE_SPANS)?;
        let txn = self.db.begin_read()?;
        let table = txn.open_table(SEGMENTS)?;
        let mut jobs = Vec::new();
        for (_day, id) in indexed {
            let Some(raw) = table.get(id.as_slice())? else {
                continue;
            };
            let rec: SegmentRec = decode_versioned(raw.value(), 1024 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            if rec.table != crate::segment::TABLE_SPANS
                || rec.state != "published"
                || rec.generation_removed.is_some()
                || within_facts(rec.start_max, facts_days, now)
            {
                continue;
            }
            jobs.push((id, rec.rows));
        }
        drop(table);
        drop(txn);
        let mut removed = 0u64;
        for (id, rows) in jobs {
            let generation = self.commit_sealed(&[], &[id], "retention", false, None, None)?;
            self.write_case_index(&[], &[], generation, &[id])?;
            removed += rows;
        }
        Ok(removed)
    }

    fn namespace_tenant(&self, namespace: &[u8; 16]) -> Result<[u8; 16], StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(NAMESPACES)?;
        let Some(raw) = table.get(namespace.as_slice())? else {
            return Ok([0; 16]);
        };
        let rec: NamespaceRec = decode_versioned(raw.value(), 64 * 1024)
            .map_err(|err| StoreError::Other(err.to_string()))?;
        Ok(rec.tenant)
    }

    fn price_summary(
        &self,
        namespace: &[u8; 16],
        summary: &mut CaseSummaryV1,
        spans: &[&SpanRecord],
        now: u64,
    ) -> Result<(), StoreError> {
        let tenant = self.namespace_tenant(namespace)?;
        let mut total = Decimal::ZERO;
        let mut any = false;
        let mut missing = false;
        let mut currency = None;
        let mut known = 0u64;
        let mut eligible = 0u64;
        for span in spans {
            if span.span_kind != "llm" {
                continue;
            }
            let Some(llm) = &span.llm else {
                continue;
            };
            eligible += 1;
            let stored = self.find_rate_card(&tenant, &llm.provider, &llm.request_model, now)?;
            let analytics = stored.as_ref().map(|card| card.to_rate_card()).transpose()?;
            let priced = infra_analytics::price_span(llm, analytics.as_ref());
            if let Some(card) = &stored {
                currency = Some(card.currency.clone());
            }
            if priced.status == "known" {
                if let Some(subtotal) = &priced.subtotal {
                    total += Decimal::from_str(subtotal)
                        .map_err(|err| StoreError::Other(err.to_string()))?;
                    any = true;
                    known += 1;
                }
            } else {
                missing = true;
                if priced.status == "partial" {
                    if let Some(subtotal) = &priced.subtotal {
                        total += Decimal::from_str(subtotal)
                            .map_err(|err| StoreError::Other(err.to_string()))?;
                        any = true;
                    }
                }
            }
        }
        summary.coverage_eligible = eligible;
        summary.coverage_known = known;
        summary.currency = currency;
        summary.priced_subtotal = if any {
            Some(total.to_string())
        } else {
            None
        };
        summary.price_status = if !any {
            "unknown".into()
        } else if missing {
            "partial".into()
        } else {
            "known".into()
        };
        Ok(())
    }

    pub fn exact_llm_calls(
        &self,
        snapshot: &SnapshotData,
        namespace: &[u8; 16],
    ) -> Result<u64, StoreError> {
        let coverage = self.rollup_coverage(namespace)?;
        let rolled = if coverage.is_some() {
            match self.sum_rollup_llm(namespace)? {
                Some(total) => total,
                None => return Ok(combine_llm_calls(snapshot, namespace, None, 0)),
            }
        } else {
            0
        };
        Ok(combine_llm_calls(snapshot, namespace, coverage, rolled))
    }

    fn rollup_coverage(&self, namespace: &[u8; 16]) -> Result<Option<RollupCoverage>, StoreError> {
        let txn = self.index.begin_read()?;
        let table = match txn.open_table(IDX_WATERMARKS) {
            Ok(table) => table,
            Err(_) => return Ok(None),
        };
        let key = format!("rollup-{}", hex::encode(namespace));
        let Some(raw) = table.get(key.as_str())? else {
            return Ok(None);
        };
        let bytes = raw.value();
        if bytes.len() != 24 {
            return Ok(None);
        }
        Ok(Some(RollupCoverage {
            generation: u64::from_be_bytes(bytes[0..8].try_into().unwrap_or([0; 8])),
            accepted_seq: u64::from_be_bytes(bytes[8..16].try_into().unwrap_or([0; 8])),
            deletion_epoch: u64::from_be_bytes(bytes[16..24].try_into().unwrap_or([0; 8])),
        }))
    }

    fn sum_rollup_llm(&self, namespace: &[u8; 16]) -> Result<Option<u64>, StoreError> {
        let txn = self.index.begin_read()?;
        let table = match txn.open_table(IDX_ROLLUP) {
            Ok(table) => table,
            Err(_) => return Ok(Some(0)),
        };
        let mut total = 0u64;
        for item in table.range::<&[u8]>(..)? {
            let (key, value) = item?;
            if !key.value().starts_with(namespace) {
                continue;
            }
            let Ok(rollup) = decode_versioned::<MinuteRollup>(value.value(), 64 * 1024) else {
                return Ok(None);
            };
            total += rollup.llm_calls;
        }
        Ok(Some(total))
    }

    fn rollup_dimensions(
        &self,
        snapshot: &SnapshotData,
        namespace: &[u8; 16],
    ) -> Result<HashMap<(String, String, String), (u32, u32, u32)>, StoreError> {
        let mut wanted = Vec::new();
        for span in &snapshot.spans {
            if span.namespace_id != *namespace {
                continue;
            }
            let (provider, model) = span
                .llm
                .as_ref()
                .map(|llm| (llm.provider.as_str(), llm.request_model.as_str()))
                .unwrap_or(("", ""));
            let key = rollup_dimensions_key(provider, model, &span.environment);
            if !wanted.contains(&key) {
                wanted.push(key);
            }
        }
        if wanted.is_empty() {
            return Ok(HashMap::new());
        }
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        let mut out = HashMap::new();
        for (provider, model, environment) in &wanted {
            let provider_id = intern(&txn, 5, provider)?;
            let model_id = intern(&txn, 6, model)?;
            let environment_id = intern(&txn, 4, environment)?;
            out.insert(
                (provider.clone(), model.clone(), environment.clone()),
                (provider_id, model_id, environment_id),
            );
        }
        txn.commit()?;
        Ok(out)
    }

    fn write_rollups(&self, namespace: &[u8; 16], snapshot: &SnapshotData) -> Result<(), StoreError> {
        let mut groups: HashMap<Vec<u8>, MinuteRollup> = HashMap::new();
        let dimensions = self.rollup_dimensions(snapshot, namespace)?;
        for span in &snapshot.spans {
            if span.namespace_id != *namespace {
                continue;
            }
            let minute = u32::try_from(span.start_ns / 60_000_000_000).unwrap_or(u32::MAX);
            let (provider, model) = span
                .llm
                .as_ref()
                .map(|llm| (llm.provider.as_str(), llm.request_model.as_str()))
                .unwrap_or(("", ""));
            let Some(&(provider_id, model_id, environment_id)) =
                dimensions.get(&rollup_dimensions_key(provider, model, &span.environment))
            else {
                continue;
            };
            let key = rollup_key(namespace, minute, provider_id, model_id, environment_id);
            let rollup = groups.entry(key).or_insert(MinuteRollup {
                minute,
                provider: provider.to_string(),
                model: model.to_string(),
                environment: span.environment.clone(),
                llm_calls: 0,
                tool_observations: 0,
                errors: 0,
                partial_captures: 0,
                input_tokens: 0,
                input_known_n: 0,
                output_tokens: 0,
                output_known_n: 0,
                latency_buckets: infra_analytics::empty_buckets(),
                ttft_buckets: infra_analytics::empty_buckets(),
            });
            if span.capture_partial {
                rollup.partial_captures += 1;
            }
            if span.span_kind == "llm" {
                rollup.llm_calls += 1;
                if span.status_code == 2 {
                    rollup.errors += 1;
                }
                if span.timing_source == "measured" && span.end_ns >= span.start_ns {
                    let ms = (span.end_ns - span.start_ns) as f64 / 1_000_000.0;
                    infra_analytics::observe_ms(&mut rollup.latency_buckets, ms);
                }
                if let Some(llm) = &span.llm {
                    if let Some(tokens) = llm.input_tokens {
                        rollup.input_tokens += tokens;
                        rollup.input_known_n += 1;
                    }
                    if let Some(tokens) = llm.output_tokens {
                        rollup.output_tokens += tokens;
                        rollup.output_known_n += 1;
                    }
                    if let Some(ttft) = llm.ttft_ms {
                        if ttft.is_finite() && ttft >= 0.0 {
                            infra_analytics::observe_ms(&mut rollup.ttft_buckets, ttft);
                        }
                    }
                }
            } else if span.span_kind == "tool" {
                rollup.tool_observations += 1;
            }
        }
        let mut txn = self.index.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut table = txn.open_table(IDX_ROLLUP)?;
            let stale: Vec<Vec<u8>> = table
                .range::<&[u8]>(..)?
                .filter_map(|item| {
                    let (key, _) = item.ok()?;
                    let bytes = key.value();
                    if bytes.starts_with(namespace) && !groups.contains_key(bytes) {
                        Some(bytes.to_vec())
                    } else {
                        None
                    }
                })
                .collect();
            for key in stale {
                table.remove(key.as_slice())?;
            }
            for (key, rollup) in &groups {
                let bytes = encode_versioned(rollup, 64 * 1024)
                    .map_err(|err| StoreError::Other(err.to_string()))?;
                table.insert(key.as_slice(), bytes.as_slice())?;
            }
            drop(table);
            let mut marks = txn.open_table(IDX_WATERMARKS)?;
            let key = format!("rollup-{}", hex::encode(namespace));
            let mut body = snapshot.generation.to_be_bytes().to_vec();
            body.extend_from_slice(&snapshot.accepted_seq.to_be_bytes());
            body.extend_from_slice(&snapshot.deletion_epoch.to_be_bytes());
            marks.insert(key.as_str(), body.as_slice())?;
        }
        txn.commit()?;
        Ok(())
    }

    pub fn case_deleted(&self, namespace: &[u8; 16], case_id: &[u8; 16]) -> Result<bool, StoreError> {
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(TOMBSTONES) {
            Ok(t) => t,
            Err(_) => return Ok(false),
        };
        for item in table.range::<&[u8]>(..)? {
            let (k, _) = item?;
            if key_is_case_tombstone(k.value(), namespace, case_id) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn backup_catalog(&self, dest_dir: &Path) -> Result<PathBuf, StoreError> {
        let started_ns = now_ns();
        std::fs::create_dir_all(dest_dir)?;
        let path = dest_dir.join("catalog.redb");
        if path.exists() {
            return Err(StoreError::Other("backup destination exists".into()));
        }
        let fresh = Database::create(&path)?;
        let read = self.db.begin_read()?;
        let mut write = fresh.begin_write()?;
        write.set_durability(Durability::Immediate)
            .map_err(|e| StoreError::Unavailable(e.to_string()))?;
        write.set_quick_repair(self.quick_repair);
        copy_str_table(&read, &write, META)?;
        copy_dict_table(&read, &write)?;
        copy_bytes_table(&read, &write, DICT_IDS)?;
        copy_bytes_table(&read, &write, TENANTS)?;
        copy_bytes_table(&read, &write, PROJECTS)?;
        copy_u64_table(&read, &write, INBOX_SPANS)?;
        copy_u64_table(&read, &write, INBOX_CONTENTS)?;
        copy_u64_table(&read, &write, INBOX_OBS)?;
        copy_u64_table(&read, &write, INBOX_PUBLISHED)?;
        copy_u64_table(&read, &write, AUDIT)?;
        copy_bytes_table(&read, &write, NAMESPACES)?;
        copy_bytes_table(&read, &write, API_KEYS)?;
        copy_bytes_table(&read, &write, SESSIONS)?;
        copy_bytes_table(&read, &write, TOMBSTONES)?;
        copy_bytes_table(&read, &write, CONFLICTS)?;
        copy_bytes_table(&read, &write, SEGMENTS)?;
        copy_bytes_table(&read, &write, SEGMENTS_BY_DAY)?;
        copy_bytes_table(&read, &write, NS_BY_TUPLE)?;
        copy_bytes_table(&read, &write, JOBS)?;
        copy_bytes_table(&read, &write, RATE_CARDS)?;
        copy_bytes_table(&read, &write, BACKUPS)?;
        write.commit()?;
        drop(fresh);
        copy_tree(&self.root.join("journal"), &dest_dir.join("journal"))?;
        copy_tree(&self.root.join("cache"), &dest_dir.join("cache"))?;
        self.require_segment_files(dest_dir)?;
        let digest = self.meta_raw("recovery_digest")?;
        let accepted_seq = self.read_u64_meta("accepted_seq")?;
        let catalog_generation = self.read_u64_meta("catalog_generation")?;
        let manifest = dest_dir.join("manifest.json");
        std::fs::write(
            &manifest,
            serde_json::json!({
                "format_version": FORMAT_VERSION,
                "accepted_seq": accepted_seq,
                "catalog_generation": catalog_generation,
                "deletion_epoch": self.read_u64_meta("deletion_epoch")?,
                "recovery_seq": self.read_u64_meta("recovery_seq")?,
                "recovery_digest": hex::encode(digest),
            })
            .to_string(),
        )?;
        std::fs::write(dest_dir.join("COMPLETE"), b"ok")?;
        let backup_id = *Uuid::now_v7().as_bytes();
        let completed_ns = now_ns();
        let rec = BackupRec {
            started_ns,
            completed_ns,
            catalog_generation,
            accepted_seq,
            object_key: dest_dir.to_string_lossy().into_owned(),
            state: "complete".into(),
        };
        let bytes = encode_versioned(&rec, 4096).map_err(|err| StoreError::Other(err.to_string()))?;
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut meta = txn.open_table(META)?;
            put_meta(&mut meta, "backup_completed_ns", &completed_ns.to_be_bytes())?;
            drop(meta);
            let mut backups = txn.open_table(BACKUPS)?;
            backups.insert(backup_id.as_slice(), bytes.as_slice())?;
        }
        txn.commit()?;
        Ok(path)
    }

    pub fn latest_backup(&self) -> Result<Option<BackupStatus>, StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(BACKUPS)?;
        let mut latest: Option<BackupStatus> = None;
        for item in table.range::<&[u8]>(..)? {
            let (key, value) = item?;
            if key.value().len() != 16 {
                continue;
            }
            let rec: BackupRec = decode_versioned(value.value(), 4096)
                .map_err(|err| StoreError::Corrupt(err.to_string()))?;
            let mut backup_id = [0u8; 16];
            backup_id.copy_from_slice(key.value());
            let candidate = BackupStatus {
                backup_id,
                started_ns: rec.started_ns,
                completed_ns: rec.completed_ns,
                catalog_generation: rec.catalog_generation,
                accepted_seq: rec.accepted_seq,
                object_key: rec.object_key,
                state: rec.state,
            };
            let replace = latest.as_ref().is_none_or(|current| {
                candidate.completed_ns > current.completed_ns
                    || (candidate.completed_ns == current.completed_ns && candidate.backup_id > current.backup_id)
            });
            if replace {
                latest = Some(candidate);
            }
        }
        Ok(latest)
    }

    pub fn migration_preflight(&self) -> Result<BackupStatus, StoreError> {
        match self.latest_backup()? {
            Some(status) if status.state == "complete" && !status.object_key.is_empty() => Ok(status),
            Some(_) => Err(StoreError::Other("backup is not complete".into())),
            None => Err(StoreError::Other("backup required before migration".into())),
        }
    }

    pub fn restore_from(
        backup: &Path,
        dest: &Path,
        identity_days: u32,
        content_ttl: std::time::Duration,
    ) -> Result<Self, StoreError> {
        if !backup.join("COMPLETE").is_file() {
            return Err(StoreError::Corrupt("backup is incomplete".into()));
        }
        if std::fs::symlink_metadata(backup.join("COMPLETE"))?.file_type().is_symlink() {
            return Err(StoreError::Other("path escapes the data root".into()));
        }
        if !backup.join("catalog.redb").is_file() {
            return Err(StoreError::Corrupt("backup is missing catalog.redb".into()));
        }
        if std::fs::symlink_metadata(backup.join("catalog.redb"))?.file_type().is_symlink() {
            return Err(StoreError::Other("path escapes the data root".into()));
        }
        if dest.join("catalog.redb").exists() {
            return Err(StoreError::Other(
                "restore destination already has a catalog".into(),
            ));
        }
        std::fs::create_dir_all(dest)?;
        let staging = dest.join(".restore-staging");
        if staging.exists() {
            std::fs::remove_dir_all(&staging)?;
        }
        std::fs::create_dir_all(&staging)?;
        let staged = (|| {
            std::fs::copy(backup.join("catalog.redb"), staging.join("catalog.redb"))?;
            copy_tree(&backup.join("journal"), &staging.join("journal"))?;
            copy_tree(&backup.join("cache"), &staging.join("cache"))?;
            Ok::<(), StoreError>(())
        })();
        if let Err(err) = staged {
            let _ = std::fs::remove_dir_all(&staging);
            return Err(err);
        }
        for name in ["catalog.redb", "journal", "cache"] {
            let from = staging.join(name);
            if std::fs::symlink_metadata(&from).is_ok() {
                std::fs::rename(&from, dest.join(name))?;
            }
        }
        let _ = std::fs::remove_dir_all(&staging);
        let catalog = Self::open(dest, true, identity_days, content_ttl)?;
        catalog.invalidate_sessions()?;
        catalog.rotate_cursor_key()?;
        catalog.replay_control_journal(dest)?;
        Ok(catalog)
    }

    fn rotate_cursor_key(&self) -> Result<(), StoreError> {
        let key = random_32()?;
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        txn.set_quick_repair(self.quick_repair);
        {
            let mut meta = txn.open_table(META)?;
            put_meta(&mut meta, "cursor_mac_key", &key)?;
        }
        txn.commit()?;
        Ok(())
    }

    pub fn set_segment_cache(
        &self,
        max_bytes: u64,
        store: Option<(Arc<dyn object_store::ObjectStore>, String)>,
    ) {
        self.cache_max_bytes.store(max_bytes, Ordering::Relaxed);
        *self
            .remote_cache
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = store.map(|(store, shard)| RemoteCache { store, shard });
    }

    fn load_segment_rows(
        &self,
        rec: &SegmentRec,
    ) -> Result<(Vec<SpanRecord>, Vec<ContentRecord>, Vec<ObservationRecord>), StoreError> {
        let path = self.ensure_cached(rec)?;
        let rows = crate::segment::read_segment_rows(&self.root, rec)?;
        if self.cache_max_bytes.load(Ordering::Relaxed) > 0 {
            if let Ok(file) = std::fs::File::options().write(true).open(&path) {
                let _ = file.set_modified(SystemTime::now());
            }
            self.trim_cache(&path)?;
        }
        Ok(rows)
    }

    fn ensure_cached(&self, rec: &SegmentRec) -> Result<PathBuf, StoreError> {
        let path = crate::segment::confined_join(&self.root, &rec.object_key)?;
        if cached_file_matches(&path, rec)? {
            return Ok(path);
        }
        let remote = self
            .remote_cache
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .as_ref()
            .map(|remote| (Arc::clone(&remote.store), remote.shard.clone()));
        let Some((store, shard)) = remote else {
            return Ok(path);
        };
        let id = segment_id_from_key(&rec.object_key)?;
        let key = crate::remote::object_key(&shard, rec.table, rec.day, &id);
        let Some(bytes) = crate::remote::drive(crate::remote::get_bytes(store.as_ref(), &key))? else {
            return Err(StoreError::Integrity(format!("object store is missing {key}")));
        };
        let digest: [u8; 32] = Sha256::digest(&bytes).into();
        if digest != rec.sha256 || bytes.len() as u64 != rec.size {
            return Err(StoreError::Integrity(format!(
                "downloaded segment {key} failed verification"
            )));
        }
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = path.with_extension("parquet.tmp");
        std::fs::write(&tmp, &bytes)?;
        std::fs::File::options().write(true).open(&tmp)?.sync_all()?;
        std::fs::rename(&tmp, &path)?;
        Ok(path)
    }

    fn trim_cache(&self, protect: &Path) -> Result<u64, StoreError> {
        let max = self.cache_max_bytes.load(Ordering::Relaxed);
        if max == 0 {
            return Ok(0);
        }
        let mut files = cache_files(&self.root.join("cache").join("segments"))?;
        let mut total: u64 = files.iter().map(|file| file.1).sum();
        if total <= max {
            return Ok(0);
        }
        files.sort_by(|left, right| left.2.cmp(&right.2).then(left.0.cmp(&right.0)));
        let mut removed = 0u64;
        for (path, len, _) in files {
            if total <= max {
                break;
            }
            if path == protect {
                continue;
            }
            if std::fs::remove_file(&path).is_ok() {
                total = total.saturating_sub(len);
                removed += 1;
            }
        }
        Ok(removed)
    }

    fn meta_raw(&self, key: &str) -> Result<Vec<u8>, StoreError> {
        let txn = self.db.begin_read()?;
        let meta = txn.open_table(META)?;
        Ok(meta
            .get(key)?
            .map(|value| value.value().to_vec())
            .unwrap_or_default())
    }

    fn require_segment_files(&self, dest_dir: &Path) -> Result<(), StoreError> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(SEGMENTS)?;
        for item in table.range::<&[u8]>(..)? {
            let (_key, value) = item?;
            let rec: SegmentRec = decode_versioned(value.value(), 1024 * 1024)
                .map_err(|err| StoreError::Other(err.to_string()))?;
            if rec.state != "published" && rec.state != "replaced" {
                continue;
            }
            let copied = crate::segment::confined_join(dest_dir, &rec.object_key)?;
            if !copied.is_file() {
                return Err(StoreError::Integrity(format!(
                    "backup is missing segment {}",
                    rec.object_key
                )));
            }
        }
        Ok(())
    }
}

fn cache_files(dir: &Path) -> Result<Vec<(PathBuf, u64, SystemTime)>, StoreError> {
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
                continue;
            }
            if path.extension().and_then(|ext| ext.to_str()) != Some("parquet") {
                continue;
            }
            let meta = entry.metadata()?;
            out.push((path, meta.len(), meta.modified().unwrap_or(UNIX_EPOCH)));
        }
    }
    Ok(out)
}

fn cached_file_matches(path: &Path, rec: &SegmentRec) -> Result<bool, StoreError> {
    if !path.is_file() {
        return Ok(false);
    }
    let bytes = std::fs::read(path)?;
    if bytes.len() as u64 != rec.size {
        return Ok(false);
    }
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    Ok(digest == rec.sha256)
}

fn segment_id_from_key(object_key: &str) -> Result<[u8; 16], StoreError> {
    let name = Path::new(object_key)
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or("");
    let bytes = hex::decode(name).map_err(|err| StoreError::Corrupt(err.to_string()))?;
    if bytes.len() != 16 {
        return Err(StoreError::Corrupt("segment id width".into()));
    }
    let mut id = [0u8; 16];
    id.copy_from_slice(&bytes);
    Ok(id)
}

fn copy_tree(src: &Path, dst: &Path) -> Result<(), StoreError> {
    let meta = match std::fs::symlink_metadata(src) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(StoreError::Other("path escapes the data root".into()));
    }
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            return Err(StoreError::Other("path escapes the data root".into()));
        };
        if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('\\') {
            return Err(StoreError::Other("path escapes the data root".into()));
        }
        let to = dst.join(name);
        let kind = entry.file_type()?;
        if kind.is_symlink() {
            return Err(StoreError::Other("path escapes the data root".into()));
        } else if kind.is_dir() {
            copy_tree(&entry.path(), &to)?;
        } else if kind.is_file() {
            std::fs::copy(entry.path(), &to)?;
        } else {
            return Err(StoreError::Other("path escapes the data root".into()));
        }
    }
    Ok(())
}

trait AcceptedContent {
    fn accepted_placeholder(&mut self, seq: u64, now: u64, ttl: u64);
}

impl AcceptedContent for ContentRecord {
    fn accepted_placeholder(&mut self, seq: u64, now: u64, ttl: u64) {
        self.first_accepted_seq = seq;
        self.first_accepted_ns = now;
        self.expires_ns = now.saturating_add(ttl);
        self.body_state = BodyState::Retained;
    }
}

fn summarize_case(spans: &[&SpanRecord], now: u64) -> CaseSummaryV1 {
    let mut summary = CaseSummaryV1 {
        namespace_id: spans[0].namespace_id,
        case_id: spans[0].trace_id,
        revision: spans.len() as u64,
        source_seq: 0,
        first_ns: u64::MAX,
        last_ns: 0,
        llm_calls: 0,
        tool_observations: 0,
        errors: 0,
        partial_captures: 0,
        session_id: None,
        case_source: spans[0].case_source.clone(),
        case_confidence_min: f64::MAX,
        input_tokens: 0,
        input_known_n: 0,
        output_tokens: 0,
        output_known_n: 0,
        activity: String::new(),
        priced_subtotal: None,
        price_status: "unknown".into(),
        currency: None,
        coverage_known: 0,
        coverage_eligible: 0,
    };
    for span in spans {
        summary.source_seq = summary.source_seq.max(span.accepted_seq);
        summary.first_ns = summary.first_ns.min(span.start_ns);
        summary.last_ns = summary.last_ns.max(span.end_ns);
        summary.case_confidence_min = summary.case_confidence_min.min(span.case_confidence);
        if summary.session_id.is_none() {
            summary.session_id = span.session_id.clone();
        }
        if span.capture_partial {
            summary.partial_captures += 1;
        }
        if span.span_kind == "llm" {
            summary.llm_calls += 1;
            summary.coverage_eligible += 1;
            if span.status_code == 2 {
                summary.errors += 1;
            }
            if let Some(llm) = &span.llm {
                if let Some(tokens) = llm.input_tokens {
                    summary.input_tokens += tokens;
                    summary.input_known_n += 1;
                }
                if let Some(tokens) = llm.output_tokens {
                    summary.output_tokens += tokens;
                    summary.output_known_n += 1;
                    summary.coverage_known += 1;
                }
            }
        } else if span.span_kind == "tool" {
            summary.tool_observations += 1;
        }
    }
    if summary.first_ns == u64::MAX {
        summary.first_ns = 0;
    }
    summary.activity = activity_state(summary.last_ns, now);
    summary
}

fn activity_state(last_ns: u64, now: u64) -> String {
    if now.saturating_sub(last_ns) <= ACTIVITY_WINDOW_NS {
        "active".into()
    } else {
        "quiescent".into()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StoredRateCard {
    pub scope: [u8; 16],
    pub provider: String,
    pub model: String,
    pub currency: String,
    pub version: String,
    pub effective_from_ns: u64,
    pub input_per_million: String,
    pub output_per_million: String,
    pub cache_read_per_million: Option<String>,
    pub cache_write_per_million: Option<String>,
}

impl StoredRateCard {
    pub fn to_rate_card(&self) -> Result<infra_analytics::RateCard, StoreError> {
        let parse = |text: &str| {
            Decimal::from_str(text).map_err(|err| StoreError::Other(err.to_string()))
        };
        Ok(infra_analytics::RateCard {
            provider: self.provider.clone(),
            model: self.model.clone(),
            currency: self.currency.clone(),
            version: self.version.clone(),
            input_per_million: parse(&self.input_per_million)?,
            output_per_million: parse(&self.output_per_million)?,
            cache_read_per_million: self
                .cache_read_per_million
                .as_deref()
                .map(parse)
                .transpose()?,
            cache_write_per_million: self
                .cache_write_per_million
                .as_deref()
                .map(parse)
                .transpose()?,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MinuteRollup {
    pub minute: u32,
    pub provider: String,
    pub model: String,
    pub environment: String,
    pub llm_calls: u64,
    pub tool_observations: u64,
    pub errors: u64,
    pub partial_captures: u64,
    pub input_tokens: u64,
    pub input_known_n: u64,
    pub output_tokens: u64,
    pub output_known_n: u64,
    pub latency_buckets: Vec<u64>,
    pub ttft_buckets: Vec<u64>,
}

fn rollup_dimensions_key(provider: &str, model: &str, environment: &str) -> (String, String, String) {
    (provider.to_string(), model.to_string(), environment.to_string())
}

#[derive(Debug, Serialize, Deserialize)]
struct NamespaceReplay {
    namespace_id: [u8; 16],
    tenant: [u8; 16],
    project: [u8; 16],
    service: String,
    environment: String,
    created_at: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct RetentionReplay {
    facts_days: u32,
    content_days: u32,
    policy_epoch: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct DeletionReplay {
    namespace_id: [u8; 16],
    case_id: [u8; 16],
    idempotency: String,
    deletion_epoch: u64,
    created_at: u64,
}

fn case_tombstone_key(namespace: &[u8; 16], case_id: &[u8; 16], idempotency: &str) -> Vec<u8> {
    let mut key = namespace.to_vec();
    key.push(2);
    key.extend_from_slice(case_id);
    key.extend_from_slice(idempotency.as_bytes());
    key
}

#[derive(Debug, Deserialize)]
struct AuditReplay {
    seq: u64,
    tenant: [u8; 16],
    actor_key: [u8; 16],
    kind: String,
    target: String,
    created_at: u64,
}

fn rate_key(card: &StoredRateCard) -> Vec<u8> {
    let mut key = Vec::new();
    key.extend_from_slice(&card.scope);
    push_str(&mut key, &card.provider);
    push_str(&mut key, &card.model);
    key.extend_from_slice(&card.effective_from_ns.to_be_bytes());
    key
}

fn rollup_key(namespace: &[u8; 16], minute: u32, provider: u32, model: u32, environment: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(32);
    key.extend_from_slice(namespace);
    key.extend_from_slice(&minute.to_be_bytes());
    key.extend_from_slice(&provider.to_be_bytes());
    key.extend_from_slice(&model.to_be_bytes());
    key.extend_from_slice(&environment.to_be_bytes());
    key
}

fn push_str(key: &mut Vec<u8>, text: &str) {
    let len = u16::try_from(text.len()).unwrap_or(u16::MAX);
    key.extend_from_slice(&len.to_be_bytes());
    key.extend_from_slice(&text.as_bytes()[..len as usize]);
}

fn summary_key(namespace: &[u8; 16], case_id: &[u8; 16]) -> Vec<u8> {
    let mut key = Vec::with_capacity(32);
    key.extend_from_slice(namespace);
    key.extend_from_slice(case_id);
    key
}

fn recent_key(namespace: &[u8; 16], last_ns: u64, case_id: &[u8; 16]) -> Vec<u8> {
    let mut key = Vec::with_capacity(40);
    key.extend_from_slice(namespace);
    key.extend_from_slice(&last_ns.to_be_bytes());
    key.extend_from_slice(case_id);
    key
}

const INBOX_QUOTA_BYTES: u64 = 10 * 1024 * 1024 * 1024;

fn key_is_active(
    txn: &redb::WriteTransaction,
    key_id: &[u8; 16],
    now: u64,
) -> Result<bool, StoreError> {
    let keys = txn.open_table(API_KEYS)?;
    let Some(raw) = keys.get(key_id.as_slice())? else {
        return Ok(false);
    };
    let rec: KeyRec = decode_versioned(raw.value(), 64 * 1024)
        .map_err(|err| StoreError::Other(err.to_string()))?;
    if rec.status != "active" {
        return Ok(false);
    }
    Ok(rec.expires_at.is_none_or(|expires_at| expires_at > now))
}

fn inbox_span_stats(
    table: &redb::ReadOnlyTable<u64, &[u8]>,
) -> Result<(u64, Option<u64>), StoreError> {
    let mut bytes = 0u64;
    let mut oldest = None;
    for item in table.range::<u64>(..)? {
        let (_key, value) = item?;
        bytes += value.value().len() as u64;
        if let Ok(rec) = decode_versioned::<SpanRecord>(value.value(), MAX_SPAN) {
            oldest = Some(oldest.map_or(rec.received_ns, |ns: u64| ns.min(rec.received_ns)));
        }
    }
    Ok((bytes, oldest))
}

fn inbox_content_stats(
    table: &redb::ReadOnlyTable<u64, &[u8]>,
) -> Result<(u64, Option<u64>), StoreError> {
    let mut bytes = 0u64;
    let mut oldest = None;
    for item in table.range::<u64>(..)? {
        let (_key, value) = item?;
        bytes += value.value().len() as u64;
        if let Ok(rec) = decode_versioned::<ContentRecord>(value.value(), MAX_CONTENT) {
            oldest = Some(
                oldest.map_or(rec.first_accepted_ns, |ns: u64| ns.min(rec.first_accepted_ns)),
            );
        }
    }
    Ok((bytes, oldest))
}

fn inbox_observation_stats(
    table: &redb::ReadOnlyTable<u64, &[u8]>,
) -> Result<(u64, Option<u64>), StoreError> {
    let mut bytes = 0u64;
    let mut oldest = None;
    for item in table.range::<u64>(..)? {
        let (_key, value) = item?;
        bytes += value.value().len() as u64;
        if let Ok(rec) = decode_versioned::<ObservationRecord>(value.value(), 256 * 1024) {
            oldest = Some(oldest.map_or(rec.received_ns, |ns: u64| ns.min(rec.received_ns)));
        }
    }
    Ok((bytes, oldest))
}

fn volume_free_ratio(path: &Path) -> Option<f64> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
        let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) } != 0 || stat.f_blocks == 0 {
            return None;
        }
        return Some(stat.f_bavail as f64 / stat.f_blocks as f64);
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

fn oldest_segment_age_ns(root: &Path, segs: &[StoredSegment], now: u64) -> Option<u64> {
    let mut oldest = None;
    for seg in segs {
        let Ok(path) = crate::segment::confined_join(root, &seg.rec.object_key) else {
            continue;
        };
        let Ok(meta) = std::fs::metadata(&path) else {
            continue;
        };
        let Ok(modified) = meta.modified() else {
            continue;
        };
        let Ok(published) = modified.duration_since(std::time::UNIX_EPOCH) else {
            continue;
        };
        let age = now.saturating_sub(published.as_nanos() as u64);
        oldest = Some(oldest.map_or(age, |prior: u64| prior.max(age)));
    }
    oldest
}

fn referenced_hashes(spans: &[SpanRecord]) -> HashSet<([u8; 16], [u8; 16])> {
    let mut referenced = HashSet::new();
    for span in spans {
        if let Some(llm) = &span.llm {
            for hash in llm
                .input_hashes
                .iter()
                .chain(llm.output_hashes.iter().flatten())
            {
                referenced.insert((span.namespace_id, *hash));
            }
            if let Some(hash) = llm.tool_defs_hash {
                referenced.insert((span.namespace_id, hash));
            }
        }
        if let Some(tool) = &span.tool {
            referenced.insert((span.namespace_id, tool.call_message_hash));
            if let Some(hash) = tool.result_message_hash {
                referenced.insert((span.namespace_id, hash));
            }
        }
    }
    referenced
}

fn unreferenced_marker(
    row: &ContentRecord,
    now: u64,
    referenced: &HashSet<([u8; 16], [u8; 16])>,
) -> bool {
    row.body.is_none()
        && row.body_state == BodyState::Expired
        && row.expires_ns > 0
        && row.expires_ns <= now
        && !referenced.contains(&(row.namespace_id, row.hash))
}

fn forget_content_ident(
    txn: &redb::WriteTransaction,
    identity_days: u32,
    rec: &ContentRecord,
) -> Result<(), StoreError> {
    let schema = intern(txn, 1, &rec.wire_schema_version)?;
    let policy = intern(txn, 2, &rec.redaction_policy)?;
    let key = content_key(&rec.namespace_id, schema, policy, &rec.hash);
    let today = day_of(now_ns());
    let mut days = vec![day_of(rec.first_accepted_ns), today];
    for offset in 0..identity_days {
        days.push(today.saturating_sub(offset));
    }
    days.sort_unstable();
    days.dedup();
    for day in days {
        let mut table = txn.open_table(content_ident_table(day))?;
        table.remove(key.as_slice())?;
    }
    Ok(())
}

fn body_due(row: &ContentRecord, now: u64) -> bool {
    row.expires_ns > 0
        && row.expires_ns <= now
        && (row.body.is_some() || row.body_state == BodyState::Retained)
}

struct RollupCoverage {
    generation: u64,
    accepted_seq: u64,
    deletion_epoch: u64,
}

fn combine_llm_calls(
    snapshot: &SnapshotData,
    namespace: &[u8; 16],
    coverage: Option<RollupCoverage>,
    rolled: u64,
) -> u64 {
    let raw = |after: Option<u64>| {
        snapshot
            .spans
            .iter()
            .filter(|span| {
                span.namespace_id == *namespace
                    && span.span_kind == "llm"
                    && after.is_none_or(|seq| span.accepted_seq > seq)
            })
            .count() as u64
    };
    let Some(coverage) = coverage else {
        return raw(None);
    };
    if coverage.generation != snapshot.generation || coverage.deletion_epoch != snapshot.deletion_epoch
    {
        return raw(None);
    }
    if coverage.accepted_seq == snapshot.accepted_seq {
        let full = raw(None);
        if rolled == full {
            rolled
        } else {
            full
        }
    } else if coverage.accepted_seq < snapshot.accepted_seq {
        rolled + raw(Some(coverage.accepted_seq))
    } else {
        raw(None)
    }
}

fn within_facts(start_ns: u64, facts_days: u64, now: u64) -> bool {
    if facts_days == 0 {
        return true;
    }
    let window = facts_days.saturating_mul(86_400).saturating_mul(1_000_000_000);
    start_ns.saturating_add(window) >= now
}

fn count_u64_table(table: &redb::ReadOnlyTable<u64, &[u8]>) -> Result<u64, StoreError> {
    let mut rows = 0u64;
    for item in table.range::<u64>(..)? {
        let _ = item?;
        rows += 1;
    }
    Ok(rows)
}

fn span_visible(span: &SpanRecord, namespaces: &[[u8; 16]], hidden: &[([u8; 16], [u8; 16])]) -> bool {
    if !(namespaces.is_empty() || namespaces.contains(&span.namespace_id)) {
        return false;
    }
    !hidden
        .iter()
        .any(|(ns, case_id)| ns == &span.namespace_id && case_id == &span.trace_id)
}

fn merge_contents(rows: Vec<(u64, ContentRecord)>) -> Result<Vec<(u64, ContentRecord)>, StoreError> {
    let mut best: HashMap<Vec<u8>, (u64, ContentRecord)> = HashMap::new();
    for (seq, row) in rows {
        let mut key = row.namespace_id.to_vec();
        key.extend_from_slice(&row.hash);
        key.extend_from_slice(row.wire_schema_version.as_bytes());
        key.extend_from_slice(row.redaction_policy.as_bytes());
        if let Some(existing) = best.get(&key) {
            if existing.1.sha256 != row.sha256 {
                return Err(StoreError::Integrity(
                    "content digest conflict during compaction".into(),
                ));
            }
            if row.first_accepted_seq < existing.1.first_accepted_seq {
                best.insert(key, (row.first_accepted_seq, row));
            }
            let _ = seq;
        } else {
            best.insert(key, (row.first_accepted_seq, row));
        }
    }
    Ok(best.into_values().collect())
}

fn merge_observations(rows: Vec<(u64, ObservationRecord)>) -> Vec<(u64, ObservationRecord)> {
    let mut best: HashMap<[u8; 32], (u64, ObservationRecord)> = HashMap::new();
    for (seq, row) in rows {
        if let Some(existing) = best.get(&row.observation_id) {
            if row.accepted_seq < existing.1.accepted_seq {
                best.insert(row.observation_id, (row.accepted_seq, row));
            }
            let _ = seq;
        } else {
            best.insert(row.observation_id, (row.accepted_seq, row));
        }
    }
    best.into_values().collect()
}

fn row_weight(file_bytes: u64, rows: usize) -> u64 {
    if rows == 0 {
        return 1;
    }
    (file_bytes / rows as u64).max(1)
}

fn pack_ranges(weights: &[u64], bounds: Option<(u64, u64)>) -> Vec<(usize, usize)> {
    if weights.is_empty() {
        return Vec::new();
    }
    let Some((min_bytes, max_bytes)) = bounds else {
        return vec![(0, weights.len())];
    };
    let total = weights.iter().fold(0u64, |sum, weight| sum.saturating_add(*weight));
    if total <= max_bytes {
        return vec![(0, weights.len())];
    }
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut acc = 0u64;
    for (index, weight) in weights.iter().copied().enumerate() {
        if index > start && acc >= min_bytes && acc.saturating_add(weight) > max_bytes {
            out.push((start, index));
            start = index;
            acc = 0;
        }
        acc = acc.saturating_add(weight);
    }
    if start < weights.len() {
        out.push((start, weights.len()));
    }
    out
}

fn content_weight_key(row: &ContentRecord) -> Vec<u8> {
    let mut key = row.namespace_id.to_vec();
    key.extend_from_slice(&row.hash);
    key.extend_from_slice(row.wire_schema_version.as_bytes());
    key.extend_from_slice(row.redaction_policy.as_bytes());
    key
}

fn span_key(ns: &[u8; 16], trace: &[u8; 16], span: &[u8; 8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(40);
    key.extend_from_slice(ns);
    key.extend_from_slice(trace);
    key.extend_from_slice(span);
    key
}

fn content_key(ns: &[u8; 16], schema: u32, policy: u32, hash: &[u8; 16]) -> Vec<u8> {
    let mut key = Vec::with_capacity(40);
    key.extend_from_slice(ns);
    key.extend_from_slice(&schema.to_be_bytes());
    key.extend_from_slice(&policy.to_be_bytes());
    key.extend_from_slice(hash);
    key
}

fn lookup_dict(db: &Database, kind: u8, value: &str) -> Result<Option<u32>, StoreError> {
    let txn = db.begin_read()?;
    let table = match txn.open_table(DICT_STRINGS) {
        Ok(table) => table,
        Err(_) => return Ok(None),
    };
    Ok(table.get(dict_key(kind, value).as_slice())?.map(|row| row.value()))
}

fn dict_key(kind: u8, value: &str) -> Vec<u8> {
    let mut key = vec![kind];
    let len = u16::try_from(value.len()).unwrap_or(u16::MAX);
    key.extend_from_slice(&len.to_be_bytes());
    key.extend_from_slice(&value.as_bytes()[..len as usize]);
    key
}

fn intern(txn: &redb::WriteTransaction, kind: u8, value: &str) -> Result<u32, StoreError> {
    let key = dict_key(kind, value);
    let table = txn.open_table(DICT_STRINGS)?;
    if let Some(id) = table.get(key.as_slice())? {
        return Ok(id.value());
    }
    drop(table);
    let mut meta = txn.open_table(META)?;
    let counter_key = format!("dict_next_{kind}");
    let next = read_meta_rw(&meta, &counter_key)? + 1;
    put_meta(&mut meta, &counter_key, &next.to_be_bytes())?;
    drop(meta);
    let id = u32::try_from(next).unwrap_or(u32::MAX);
    let mut strings = txn.open_table(DICT_STRINGS)?;
    strings.insert(key.as_slice(), id)?;
    drop(strings);
    let mut id_key = vec![kind];
    id_key.extend_from_slice(&id.to_be_bytes());
    let mut ids = txn.open_table(DICT_IDS)?;
    ids.insert(id_key.as_slice(), value.as_bytes())?;
    Ok(id)
}

fn u64_from_bytes(bytes: &[u8]) -> u64 {
    if bytes.len() != 8 {
        return 0;
    }
    let mut arr = [0u8; 8];
    arr.copy_from_slice(bytes);
    u64::from_be_bytes(arr)
}

fn read_meta_ro(meta: &redb::ReadOnlyTable<&str, &[u8]>, key: &str) -> Result<u64, StoreError> {
    Ok(match meta.get(key)? {
        Some(v) => u64_from_bytes(v.value()),
        None => 0,
    })
}

fn read_meta_rw(meta: &redb::Table<'_, &str, &[u8]>, key: &str) -> Result<u64, StoreError> {
    Ok(match meta.get(key)? {
        Some(v) => u64_from_bytes(v.value()),
        None => 0,
    })
}

fn key_is_case_tombstone(key: &[u8], ns: &[u8; 16], case_id: &[u8; 16]) -> bool {
    key.len() >= 33 && key.starts_with(ns) && key[16] == 2 && &key[17..33] == case_id
}

fn case_tombstone_write(
    txn: &redb::WriteTransaction,
    ns: &[u8; 16],
    case_id: &[u8; 16],
) -> Result<bool, StoreError> {
    let table = txn.open_table(TOMBSTONES)?;
    for item in table.range::<&[u8]>(..)? {
        let (k, _) = item?;
        if key_is_case_tombstone(k.value(), ns, case_id) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn copy_str_table(
    read: &redb::ReadTransaction,
    write: &redb::WriteTransaction,
    def: TableDefinition<&str, &[u8]>,
) -> Result<(), StoreError> {
    let src = read.open_table(def)?;
    let mut dst = write.open_table(def)?;
    for item in src.range::<&str>(..)? {
        let (key, value) = item?;
        dst.insert(key.value(), value.value())?;
    }
    Ok(())
}

fn copy_bytes_table(
    read: &redb::ReadTransaction,
    write: &redb::WriteTransaction,
    def: TableDefinition<&[u8], &[u8]>,
) -> Result<(), StoreError> {
    let src = read.open_table(def)?;
    let mut dst = write.open_table(def)?;
    for item in src.range::<&[u8]>(..)? {
        let (key, value) = item?;
        dst.insert(key.value(), value.value())?;
    }
    Ok(())
}

fn copy_dict_table(
    read: &redb::ReadTransaction,
    write: &redb::WriteTransaction,
) -> Result<(), StoreError> {
    let src = read.open_table(DICT_STRINGS)?;
    let mut dst = write.open_table(DICT_STRINGS)?;
    for item in src.range::<&[u8]>(..)? {
        let (key, value) = item?;
        dst.insert(key.value(), value.value())?;
    }
    Ok(())
}

fn copy_u64_table(
    read: &redb::ReadTransaction,
    write: &redb::WriteTransaction,
    def: TableDefinition<u64, &[u8]>,
) -> Result<(), StoreError> {
    let src = read.open_table(def)?;
    let mut dst = write.open_table(def)?;
    for item in src.range::<u64>(..)? {
        let (k, v) = item?;
        dst.insert(k.value(), v.value())?;
    }
    Ok(())
}

fn split_token(token: &str) -> Option<(&str, &str)> {
    for prefix in ["aik_", "ark_", "ack_", "adk_"] {
        if let Some(rest) = token.strip_prefix(prefix) {
            return Some((prefix, rest));
        }
    }
    None
}

fn host_roles(kind: u8) -> Option<Vec<String>> {
    match kind {
        1 => Some(vec!["ingest".into()]),
        2 => Some(vec!["read".into()]),
        3 => Some(vec!["read".into(), "content".into()]),
        4 => Some(vec!["read".into(), "admin".into()]),
        _ => None,
    }
}

fn random_32() -> Result<[u8; 32], StoreError> {
    let mut secret = [0u8; 32];
    let mut filled = 0;
    while filled < secret.len() {
        let read = unsafe {
            libc::getrandom(
                secret[filled..].as_mut_ptr().cast(),
                secret.len() - filled,
                0,
            )
        };
        if read < 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            return Err(StoreError::Unavailable(format!("random bytes: {err}")));
        }
        if read == 0 {
            return Err(StoreError::Unavailable("random bytes: empty read".into()));
        }
        filled += read as usize;
    }
    Ok(secret)
}

fn base64_secret(secret: &[u8]) -> String {
    const T: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    let mut i = 0;
    while i + 3 <= secret.len() {
        let n = ((secret[i] as u32) << 16) | ((secret[i + 1] as u32) << 8) | secret[i + 2] as u32;
        out.push(T[((n >> 18) & 63) as usize] as char);
        out.push(T[((n >> 12) & 63) as usize] as char);
        out.push(T[((n >> 6) & 63) as usize] as char);
        out.push(T[(n & 63) as usize] as char);
        i += 3;
    }
    if i < secret.len() {
        let mut n = (secret[i] as u32) << 16;
        out.push(T[((n >> 18) & 63) as usize] as char);
        if i + 1 < secret.len() {
            n |= (secret[i + 1] as u32) << 8;
            out.push(T[((n >> 12) & 63) as usize] as char);
            out.push(T[((n >> 6) & 63) as usize] as char);
        } else {
            out.push(T[((n >> 12) & 63) as usize] as char);
        }
    }
    out
}

fn decode_secret(text: &str) -> Option<Vec<u8>> {
    fn val(c: u8) -> Option<u8> {
        match c {
            b'A'..=b'Z' => Some(c - b'A'),
            b'a'..=b'z' => Some(c - b'a' + 26),
            b'0'..=b'9' => Some(c - b'0' + 52),
            b'-' => Some(62),
            b'_' => Some(63),
            _ => None,
        }
    }
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i + 4 <= bytes.len() {
        let a = val(bytes[i])? as u32;
        let b = val(bytes[i + 1])? as u32;
        let c = val(bytes[i + 2])? as u32;
        let d = val(bytes[i + 3])? as u32;
        let n = (a << 18) | (b << 12) | (c << 6) | d;
        out.push((n >> 16) as u8);
        out.push((n >> 8) as u8);
        out.push(n as u8);
        i += 4;
    }
    if i < bytes.len() {
        let a = val(*bytes.get(i)?)? as u32;
        let b = val(*bytes.get(i + 1)?)? as u32;
        let n = (a << 18) | (b << 12);
        out.push((n >> 16) as u8);
        if i + 2 < bytes.len() {
            let c = val(bytes[i + 2])? as u32;
            let n = n | (c << 6);
            out.push((n >> 8) as u8);
        }
    }
    if out.len() > 32 {
        out.truncate(32);
    }
    Some(out)
}

fn subtle_eq(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for i in 0..32 {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

fn new_flush_job(table: u8, seq_lo: u64, seq_hi: u64, created_at: u64) -> FlushStatus {
    FlushStatus {
        job_id: *Uuid::now_v7().as_bytes(),
        table,
        seq_lo,
        seq_hi,
        outputs: Vec::new(),
        state: "active".into(),
        attempt: 1,
        created_at,
    }
}

fn job_record(job: &FlushStatus) -> FlushJob {
    FlushJob {
        table: job.table,
        seq_lo: job.seq_lo,
        seq_hi: job.seq_hi,
        outputs: job.outputs.clone(),
        state: job.state.clone(),
        attempt: job.attempt,
        created_at: job.created_at,
    }
}

fn flush_from_bytes(key: &[u8], value: &[u8]) -> Result<Option<FlushStatus>, StoreError> {
    if key.len() != 16 {
        return Ok(None);
    }
    let rec: FlushJob = decode_versioned(value, 64 * 1024)
        .map_err(|err| StoreError::Corrupt(err.to_string()))?;
    let mut job_id = [0u8; 16];
    job_id.copy_from_slice(key);
    Ok(Some(FlushStatus {
        job_id,
        table: rec.table,
        seq_lo: rec.seq_lo,
        seq_hi: rec.seq_hi,
        outputs: rec.outputs,
        state: rec.state,
        attempt: rec.attempt,
        created_at: rec.created_at,
    }))
}

fn read_flush_jobs(table: &redb::ReadOnlyTable<&[u8], &[u8]>) -> Result<Vec<FlushStatus>, StoreError> {
    let mut jobs = Vec::new();
    for item in table.range::<&[u8]>(..)? {
        let (key, value) = item?;
        if let Some(job) = flush_from_bytes(key.value(), value.value())? {
            jobs.push(job);
        }
    }
    Ok(jobs)
}

fn read_open_flush_jobs(table: &redb::Table<&[u8], &[u8]>) -> Result<Vec<FlushStatus>, StoreError> {
    let mut jobs = Vec::new();
    for item in table.range::<&[u8]>(..)? {
        let (key, value) = item?;
        if let Some(job) = flush_from_bytes(key.value(), value.value())? {
            jobs.push(job);
        }
    }
    Ok(jobs)
}

fn flush_seqs(pending: &Unpublished, table: u8) -> Vec<u64> {
    match table {
        crate::segment::TABLE_SPANS => pending.spans.iter().map(|(seq, _)| *seq).collect(),
        crate::segment::TABLE_CONTENTS => pending.contents.iter().map(|(seq, _)| *seq).collect(),
        crate::segment::TABLE_OBSERVATIONS => pending.observations.iter().map(|(seq, _)| *seq).collect(),
        _ => Vec::new(),
    }
}

fn flush_has_member(pending: &Unpublished, job: &FlushStatus) -> bool {
    flush_seqs(pending, job.table)
        .into_iter()
        .any(|seq| seq >= job.seq_lo && seq <= job.seq_hi)
}

fn filter_flush_members(pending: Unpublished, jobs: &[FlushStatus]) -> Unpublished {
    let covered = |table, seq: u64| {
        jobs.iter().any(|job| {
            job.state == "active" && job.table == table && seq >= job.seq_lo && seq <= job.seq_hi
        })
    };
    Unpublished {
        spans: pending
            .spans
            .into_iter()
            .filter(|(seq, _)| covered(crate::segment::TABLE_SPANS, *seq))
            .collect(),
        contents: pending
            .contents
            .into_iter()
            .filter(|(seq, _)| covered(crate::segment::TABLE_CONTENTS, *seq))
            .collect(),
        observations: pending
            .observations
            .into_iter()
            .filter(|(seq, _)| covered(crate::segment::TABLE_OBSERVATIONS, *seq))
            .collect(),
    }
}

fn derived_key(kind: u8, scope: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + scope.len());
    key.push(kind);
    key.extend_from_slice(scope);
    key
}

fn decode_job(bytes: &[u8]) -> Result<JobRec, StoreError> {
    if bytes.len() == 8 {
        let mut seq = [0u8; 8];
        seq.copy_from_slice(bytes);
        let mut rec = JobRec::queued();
        rec.target_seq = u64::from_be_bytes(seq);
        return Ok(rec);
    }
    decode_versioned(bytes, 1024).map_err(|err| StoreError::Corrupt(err.to_string()))
}

fn segment_day_key(table: u8, day: u32, id: &[u8; 16]) -> [u8; 21] {
    let mut key = [0u8; 21];
    key[0] = table;
    key[1..5].copy_from_slice(&day.to_be_bytes());
    key[5..].copy_from_slice(id);
    key
}

fn same_ids(left: &[[u8; 16]], right: &[[u8; 16]]) -> bool {
    let mut left = left.to_vec();
    let mut right = right.to_vec();
    left.sort();
    right.sort();
    left == right
}

fn overlaps(left: &[[u8; 16]], right: &[[u8; 16]]) -> bool {
    left.iter().any(|id| right.contains(id))
}

fn new_compaction_job(inputs: Vec<[u8; 16]>) -> CompactionStatus {
    CompactionStatus {
        job_id: *Uuid::now_v7().as_bytes(),
        inputs,
        outputs: Vec::new(),
        state: "active".into(),
        attempt: 1,
    }
}

fn compaction_record(job: &CompactionStatus) -> CompactionJob {
    CompactionJob {
        inputs: job.inputs.clone(),
        outputs: job.outputs.clone(),
        state: job.state.clone(),
        attempt: job.attempt,
    }
}

fn compaction_from_bytes(key: &[u8], value: &[u8]) -> Result<Option<CompactionStatus>, StoreError> {
    if key.len() != 16 {
        return Ok(None);
    }
    let rec: CompactionJob = decode_versioned(value, 64 * 1024)
        .map_err(|err| StoreError::Corrupt(err.to_string()))?;
    let mut job_id = [0u8; 16];
    job_id.copy_from_slice(key);
    Ok(Some(CompactionStatus {
        job_id,
        inputs: rec.inputs,
        outputs: rec.outputs,
        state: rec.state,
        attempt: rec.attempt,
    }))
}

fn read_compaction_jobs(
    table: &redb::ReadOnlyTable<&[u8], &[u8]>,
) -> Result<Vec<CompactionStatus>, StoreError> {
    let mut jobs = Vec::new();
    for item in table.range::<&[u8]>(..)? {
        let (key, value) = item?;
        if let Some(job) = compaction_from_bytes(key.value(), value.value())? {
            jobs.push(job);
        }
    }
    Ok(jobs)
}

fn read_open_compaction_jobs(
    table: &redb::Table<&[u8], &[u8]>,
) -> Result<Vec<CompactionStatus>, StoreError> {
    let mut jobs = Vec::new();
    for item in table.range::<&[u8]>(..)? {
        let (key, value) = item?;
        if let Some(job) = compaction_from_bytes(key.value(), value.value())? {
            jobs.push(job);
        }
    }
    Ok(jobs)
}

#[cfg(test)]
mod coverage_tests {
    use super::*;

    fn llm(seq: u64) -> SpanRecord {
        SpanRecord {
            namespace_id: [1; 16],
            span_record_id: [seq as u8; 16],
            accepted_seq: seq,
            received_ns: 1,
            source_digest: [0; 32],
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
            llm: None,
            tool: None,
            extra_attributes: Vec::new(),
            source_metadata: Vec::new(),
        }
    }

    fn snap(spans: Vec<SpanRecord>, seq: u64, deletion: u64) -> SnapshotData {
        SnapshotData {
            generation: 4,
            accepted_seq: seq,
            deletion_epoch: deletion,
            spans,
            contents: Vec::new(),
            observations: Vec::new(),
        }
    }

    #[test]
    fn a_covered_rollup_does_not_add_its_spans_again() {
        let snapshot = snap(vec![llm(1), llm(2)], 2, 0);
        let coverage = RollupCoverage {
            generation: 4,
            accepted_seq: 1,
            deletion_epoch: 0,
        };
        assert_eq!(combine_llm_calls(&snapshot, &[1; 16], Some(coverage), 1), 2);
    }

    #[test]
    fn l2_bounds_keep_a_small_day_together_and_split_a_large_one() {
        assert_eq!(pack_ranges(&[40, 40], Some((10, 100))), vec![(0, 2)]);
        assert_eq!(pack_ranges(&[100, 100, 100], Some((150, 250))), vec![(0, 2), (2, 3)]);
        assert_eq!(pack_ranges(&[500], Some((150, 250))), vec![(0, 1)]);
        assert_eq!(pack_ranges(&[10, 10], None), vec![(0, 2)]);
    }

    #[test]
    fn a_deletion_epoch_change_uses_the_raw_spans() {
        let snapshot = snap(vec![llm(2)], 2, 3);
        let coverage = RollupCoverage {
            generation: 4,
            accepted_seq: 1,
            deletion_epoch: 2,
        };
        assert_eq!(combine_llm_calls(&snapshot, &[1; 16], Some(coverage), 5), 1);
    }
}
