//! Durable catalog, inbox, and local recovery.

mod arrow_batch;
mod backfill;
mod catalog;
mod error;
mod journal;
mod oidc_bind;
mod owner;
mod remote;
mod schema_gate;
mod segment;
mod shard;
mod snapshots;

pub use backfill::import_backfill;
pub use oidc_bind::{bind_oidc, find_oidc, OidcBinding};
pub use shard::{cutover, route_tenant, ShardRoute};
pub use snapshots::{freeze_snapshot, read_snapshot, FrozenSnapshot, FrozenSpan, FrozenView};
pub use catalog::{
    AuthScope, AuditReceipt, BackupStatus, Catalog, CompactionStatus, ConsoleSession, DerivedClaim, DerivedJob, FlushStatus, HostKey, IngestBatch, IngestReceipt, KeyInfo, KeyRec, MinuteRollup,
    NamespaceRec,
    TableBacklog, UnpublishedBacklog,
    OpsSample, RecordOutcome, RetentionPolicy, ScrubReport, SegmentRec, SessionRec, SnapshotData, SpanSources,
    StoredRateCard,
};
pub use segment::{bloom_may_contain, trace_bloom_may_contain, write_sealed, WrittenSegment};
pub use error::StoreError;
pub use journal::{reconstruct_dry_run, ReconstructOp, ReconstructPlan};
pub use remote::open_s3;
