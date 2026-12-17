//! Frozen dashboard membership. Later accepts do not change a snapshot.
//! A deletion tombstone removes a case from the readable membership.

use std::fs;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::{Catalog, StoreError};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct FrozenSnapshot {
    pub id: String,
    pub tenant: [u8; 16],
    pub namespaces: Vec<[u8; 16]>,
    pub spans: Vec<FrozenSpan>,
    pub generation: u64,
    pub accepted_seq: u64,
    pub deletion_epoch: u64,
    pub created_ns: u64,
    pub expires_ns: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct FrozenSpan {
    pub namespace_id: [u8; 16],
    pub trace_id: [u8; 16],
    pub span_record_id: [u8; 16],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrozenView {
    pub snapshot: FrozenSnapshot,
    pub span_record_ids: Vec<[u8; 16]>,
}

pub fn freeze_snapshot(
    catalog: &Catalog,
    tenant: &[u8; 16],
    namespaces: &[[u8; 16]],
    now_ns: u64,
    ttl_ns: u64,
) -> Result<FrozenSnapshot, StoreError> {
    let owned = catalog.list_namespace_ids(tenant)?;
    if namespaces.is_empty()
        || namespaces
            .iter()
            .any(|id| !owned.iter().any(|(owned_id, _)| owned_id == id))
    {
        return Err(StoreError::Other(
            "snapshot namespace is outside the tenant".into(),
        ));
    }
    let live = catalog.snapshot(namespaces)?;
    let mut spans: Vec<FrozenSpan> = live
        .spans
        .iter()
        .map(|span| FrozenSpan {
            namespace_id: span.namespace_id,
            trace_id: span.trace_id,
            span_record_id: span.span_record_id,
        })
        .collect();
    spans.sort_by_key(|span| (span.namespace_id, span.trace_id, span.span_record_id));
    spans.dedup();
    let snapshot = FrozenSnapshot {
        id: hex_encode(&random_id()?),
        tenant: *tenant,
        namespaces: namespaces.to_vec(),
        spans,
        generation: live.generation,
        accepted_seq: live.accepted_seq,
        deletion_epoch: live.deletion_epoch,
        created_ns: now_ns,
        expires_ns: now_ns.saturating_add(ttl_ns),
    };
    let path = snapshot_path(catalog, &snapshot.id);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let bytes = serde_json::to_vec(&snapshot).map_err(|err| StoreError::Other(err.to_string()))?;
    let temporary = path.with_extension("json.tmp");
    fs::write(&temporary, &bytes)?;
    fs::File::open(&temporary)?.sync_all()?;
    fs::rename(&temporary, &path)?;
    Ok(snapshot)
}

pub fn read_snapshot(
    catalog: &Catalog,
    tenant: &[u8; 16],
    id: &str,
    now_ns: u64,
) -> Result<FrozenView, StoreError> {
    if !id.chars().all(|ch| ch.is_ascii_hexdigit()) || id.len() != 32 {
        return Err(StoreError::Other("unknown snapshot".into()));
    }
    let bytes = fs::read(snapshot_path(catalog, id))
        .map_err(|_| StoreError::Other("unknown snapshot".into()))?;
    let snapshot: FrozenSnapshot =
        serde_json::from_slice(&bytes).map_err(|err| StoreError::Other(err.to_string()))?;
    if snapshot.tenant != *tenant {
        return Err(StoreError::Other("unknown snapshot".into()));
    }
    if now_ns >= snapshot.expires_ns {
        return Err(StoreError::Other("snapshot expired".into()));
    }
    let mut span_record_ids = Vec::new();
    for span in &snapshot.spans {
        if catalog.case_deleted(&span.namespace_id, &span.trace_id)? {
            continue;
        }
        span_record_ids.push(span.span_record_id);
    }
    Ok(FrozenView {
        snapshot,
        span_record_ids,
    })
}

fn snapshot_path(catalog: &Catalog, id: &str) -> PathBuf {
    catalog.root().join("frozen").join(format!("{id}.json"))
}

fn random_id() -> Result<[u8; 16], StoreError> {
    let mut bytes = [0u8; 16];
    fill_random(&mut bytes)?;
    Ok(bytes)
}

/// Fills `bytes` from the OS CSPRNG via `/dev/urandom`, which exists on both
/// Linux and macOS (unlike `libc::getrandom`, which is Linux-only).
/// `read_exact` retries on EINTR and errors on a short read.
pub(crate) fn fill_random(bytes: &mut [u8]) -> Result<(), StoreError> {
    let mut file = fs::File::open("/dev/urandom")?;
    use std::io::Read;
    file.read_exact(bytes)?;
    Ok(())
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

#[cfg(test)]
pub(crate) fn wall_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}

#[cfg(test)]
pub(crate) fn sample_span(trace: [u8; 16], span_id: [u8; 8]) -> infra_model::SpanRecord {
    infra_model::SpanRecord {
        namespace_id: [0; 16],
        span_record_id: [0; 16],
        accepted_seq: 0,
        received_ns: 0,
        source_digest: [span_id[0]; 32],
        wire_schema_version: "0.2".into(),
        normalizer_version: 1,
        service_name: "demo".into(),
        service_version: None,
        environment: "dev".into(),
        service_instance_id: "i1".into(),
        sdk_name: "aelio-python".into(),
        sdk_version: "0.2.0".into(),
        sdk_language: "python".into(),
        content_capture: false,
        redaction_policy: "default-v1".into(),
        scope_name: "aelio".into(),
        scope_version: None,
        trace_id: trace,
        span_id,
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
        extra_attributes: vec![],
        source_metadata: vec![],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use infra_model::span_record_id;
    use std::time::Duration;

    #[test]
    fn a_later_accept_does_not_change_frozen_membership() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Catalog::open(dir.path(), true, 3, Duration::from_secs(86_400)).unwrap();
        let (token, _) = catalog
            .provision_key(1, [7; 16], [8; 16], vec!["ingest".into()])
            .unwrap();
        let scope = catalog.authenticate(&token).unwrap();
        let now = wall_ns();
        catalog
            .accept(
                &scope,
                "demo",
                "dev",
                vec![sample_span([9; 16], [1; 8])],
                vec![],
                now,
            )
            .unwrap();
        let namespaces = catalog.list_namespace_ids(&scope.tenant).unwrap();
        let ids: Vec<_> = namespaces.into_iter().map(|(id, _)| id).collect();
        let frozen = freeze_snapshot(&catalog, &scope.tenant, &ids, now + 1, 10_000).unwrap();
        catalog
            .accept(
                &scope,
                "demo",
                "dev",
                vec![sample_span([9; 16], [2; 8])],
                vec![],
                now + 2,
            )
            .unwrap();
        let view = read_snapshot(&catalog, &scope.tenant, &frozen.id, now + 3).unwrap();
        assert_eq!(view.span_record_ids.len(), 1);
        assert_eq!(
            view.span_record_ids[0],
            span_record_id(&ids[0], &[9; 16], &[1; 8])
        );
    }
}
