use std::fs::File;
use std::path::Path;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::error::StoreError;
use crate::segment::WrittenSegment;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct JournalHead {
    pub operation_id: String,
    pub digest: String,
    pub recovery_seq: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RecoveryOp {
    version: u32,
    operation_id: String,
    predecessor_digest: String,
    recovery_seq: u64,
    kind: String,
    outputs: Vec<OutputDesc>,
    retire: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replay: Option<serde_json::Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct OutputDesc {
    segment_id: String,
    object_key: String,
    sha256: String,
    rows: u64,
    table: u8,
    level: u8,
}

pub struct PreparedJournal {
    pub operation_id: String,
    pub recovery_seq: u64,
    pub digest: [u8; 32],
}

#[derive(Clone, Debug)]
pub struct JournalOp {
    pub recovery_seq: u64,
    pub kind: String,
    pub replay: Option<serde_json::Value>,
}

pub fn prepare(
    root: &Path,
    kind: &str,
    predecessor: &JournalHead,
    written: &[WrittenSegment],
    retire: &[String],
) -> Result<PreparedJournal, StoreError> {
    let operation_id = hex::encode(*Uuid::now_v7().as_bytes());
    let op = RecoveryOp {
        version: 1,
        operation_id: operation_id.clone(),
        predecessor_digest: predecessor.digest.clone(),
        recovery_seq: predecessor.recovery_seq.saturating_add(1),
        kind: kind.to_string(),
        outputs: written
            .iter()
            .map(|file| OutputDesc {
                segment_id: hex::encode(file.id),
                object_key: file.rec.object_key.clone(),
                sha256: hex::encode(file.rec.sha256),
                rows: file.rec.rows,
                table: file.rec.table,
                level: file.rec.level,
            })
            .collect(),
        retire: retire.to_vec(),
        replay: None,
    };
    write_operation(root, &op)
}

fn write_operation(root: &Path, op: &RecoveryOp) -> Result<PreparedJournal, StoreError> {
    let bytes = serde_json::to_vec(op).map_err(|err| StoreError::Other(err.to_string()))?;
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    let dir = root.join("journal").join("operations");
    std::fs::create_dir_all(&dir)?;
    let path = dir.join(format!("{}.json", op.operation_id));
    let tmp = dir.join(format!("{}.json.tmp", op.operation_id));
    std::fs::write(&tmp, &bytes)?;
    File::options().write(true).open(&tmp)?.sync_all()?;
    std::fs::rename(&tmp, &path)?;
    sync_dir(&dir)?;
    Ok(PreparedJournal {
        operation_id: op.operation_id.clone(),
        recovery_seq: op.recovery_seq,
        digest,
    })
}

pub fn prepare_control(
    root: &Path,
    kind: &str,
    predecessor: &JournalHead,
    replay: serde_json::Value,
) -> Result<PreparedJournal, StoreError> {
    let operation_id = hex::encode(*Uuid::now_v7().as_bytes());
    let op = RecoveryOp {
        version: 1,
        operation_id: operation_id.clone(),
        predecessor_digest: predecessor.digest.clone(),
        recovery_seq: predecessor.recovery_seq.saturating_add(1),
        kind: kind.to_string(),
        outputs: Vec::new(),
        retire: Vec::new(),
        replay: Some(replay),
    };
    write_operation(root, &op)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReconstructOp {
    pub recovery_seq: u64,
    pub kind: String,
    pub outputs: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReconstructPlan {
    pub checkpoint_seq: u64,
    pub head_seq: u64,
    pub replay: Vec<ReconstructOp>,
    pub excluded: Vec<String>,
}

pub fn reconstruct_dry_run(backup: &Path) -> Result<ReconstructPlan, StoreError> {
    if !backup.join("COMPLETE").is_file() {
        return Err(StoreError::Corrupt("backup is incomplete".into()));
    }
    let manifest_bytes = std::fs::read(backup.join("manifest.json"))?;
    let manifest: serde_json::Value = serde_json::from_slice(&manifest_bytes)
        .map_err(|err| StoreError::Corrupt(err.to_string()))?;
    let checkpoint_seq = manifest
        .get("recovery_seq")
        .and_then(|value| value.as_u64())
        .ok_or_else(|| StoreError::Corrupt("backup manifest has no recovery head".into()))?;
    let checkpoint_digest = manifest
        .get("recovery_digest")
        .and_then(|value| value.as_str())
        .unwrap_or("")
        .to_string();
    let head = read_head(backup)?;
    if head.recovery_seq < checkpoint_seq {
        return Err(StoreError::Corrupt(
            "journal head is behind the backup checkpoint".into(),
        ));
    }
    let (linked, excluded) = linked_operations(backup, &head)?;
    if checkpoint_seq == 0 {
        if !digest_is_empty(&checkpoint_digest) {
            return Err(StoreError::Integrity(
                "backup checkpoint digest does not match the journal".into(),
            ));
        }
    } else {
        let Some(found) = linked.iter().find(|op| op.recovery_seq == checkpoint_seq) else {
            return Err(StoreError::Corrupt(
                "journal chain does not contain the backup checkpoint".into(),
            ));
        };
        if found.digest != checkpoint_digest {
            return Err(StoreError::Integrity(
                "backup checkpoint digest does not match the journal".into(),
            ));
        }
    }
    let mut replay = Vec::new();
    for op in &linked {
        if op.recovery_seq <= checkpoint_seq {
            continue;
        }
        for output in &op.outputs {
            let path = crate::segment::confined_join(backup, &output.object_key)?;
            let bytes = std::fs::read(&path).map_err(|_| {
                StoreError::Integrity(format!("missing committed object {}", output.object_key))
            })?;
            if hex::encode(Sha256::digest(&bytes)) != output.sha256 {
                return Err(StoreError::Integrity(format!(
                    "committed object {} does not match the journal",
                    output.object_key
                )));
            }
        }
        replay.push(ReconstructOp {
            recovery_seq: op.recovery_seq,
            kind: op.kind.clone(),
            outputs: op.outputs.len() as u64,
        });
    }
    Ok(ReconstructPlan {
        checkpoint_seq,
        head_seq: head.recovery_seq,
        replay,
        excluded,
    })
}

struct LinkedOp {
    digest: String,
    recovery_seq: u64,
    kind: String,
    outputs: Vec<OutputDesc>,
}

fn linked_operations(
    root: &Path,
    head: &JournalHead,
) -> Result<(Vec<LinkedOp>, Vec<String>), StoreError> {
    let mut by_digest = std::collections::HashMap::new();
    let mut files = Vec::new();
    let dir = root.join("journal").join("operations");
    if dir.is_dir() {
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if !name.ends_with(".json") || name.ends_with(".tmp") {
                continue;
            }
            let bytes = std::fs::read(entry.path())?;
            let digest = hex::encode(Sha256::digest(&bytes));
            let op: RecoveryOp = serde_json::from_slice(&bytes)
                .map_err(|err| StoreError::Corrupt(err.to_string()))?;
            files.push((op.operation_id.clone(), digest.clone()));
            by_digest.insert(digest, op);
        }
    }
    let mut linked = Vec::new();
    let mut seen = std::collections::HashSet::new();
    if head.recovery_seq != 0 && !head.operation_id.is_empty() {
        if by_digest.is_empty() {
            return Err(StoreError::Corrupt("journal chain is missing its head".into()));
        }
        let mut digest = head.digest.clone();
        let empty = "0".repeat(64);
        while digest != empty {
            let Some(op) = by_digest.get(&digest) else {
                return Err(StoreError::Corrupt(
                    "journal chain is missing an operation".into(),
                ));
            };
            if linked.is_empty() && op.operation_id != head.operation_id {
                return Err(StoreError::Corrupt(
                    "journal head does not name its operation".into(),
                ));
            }
            seen.insert(digest.clone());
            let recovery_seq = op.recovery_seq;
            let predecessor = op.predecessor_digest.clone();
            linked.push(LinkedOp {
                digest: digest.clone(),
                recovery_seq,
                kind: op.kind.clone(),
                outputs: op.outputs.clone(),
            });
            if stop_at_pruned_predecessor(root, recovery_seq, &digest, &predecessor, &by_digest)? {
                break;
            }
            digest = predecessor;
            if linked.len() > by_digest.len() {
                return Err(StoreError::Corrupt("journal chain is cyclic".into()));
            }
        }
        linked.reverse();
        if linked.last().is_some_and(|op| op.recovery_seq != head.recovery_seq) {
            return Err(StoreError::Corrupt(
                "journal head does not match its chain".into(),
            ));
        }
    }
    let mut excluded: Vec<String> = files
        .into_iter()
        .filter(|(_id, digest)| !seen.contains(digest))
        .map(|(id, _digest)| id)
        .collect();
    excluded.sort();
    Ok((linked, excluded))
}

fn digest_is_empty(digest: &str) -> bool {
    digest.is_empty() || digest.chars().all(|ch| ch == '0')
}

fn stop_at_pruned_predecessor(
    root: &Path,
    recovery_seq: u64,
    digest: &str,
    predecessor: &str,
    present: &std::collections::HashMap<String, RecoveryOp>,
) -> Result<bool, StoreError> {
    let empty = "0".repeat(64);
    if predecessor == empty {
        return Ok(true);
    }
    if present.contains_key(predecessor) {
        return Ok(false);
    }
    let Some((anchor_seq, anchor_digest)) = read_pruned(root)? else {
        return Err(StoreError::Corrupt(
            "journal chain is missing an operation".into(),
        ));
    };
    if anchor_seq == recovery_seq && anchor_digest == digest {
        return Ok(true);
    }
    Err(StoreError::Corrupt(
        "journal chain is missing an operation".into(),
    ))
}

pub fn prune_retained_journal(live: &Path, backups: &[std::path::PathBuf]) -> Result<u64, StoreError> {
    if backups.is_empty() {
        return Ok(0);
    }
    let mut floor: Option<(u64, String)> = None;
    for backup in backups {
        if !backup.join("COMPLETE").is_file() {
            return Err(StoreError::Corrupt("retained backup is incomplete".into()));
        }
        let manifest_bytes = std::fs::read(backup.join("manifest.json"))?;
        let manifest: serde_json::Value = serde_json::from_slice(&manifest_bytes)
            .map_err(|err| StoreError::Corrupt(err.to_string()))?;
        let seq = manifest
            .get("recovery_seq")
            .and_then(|value| value.as_u64())
            .ok_or_else(|| StoreError::Corrupt("backup manifest has no recovery head".into()))?;
        let digest = manifest
            .get("recovery_digest")
            .and_then(|value| value.as_str())
            .unwrap_or("")
            .to_string();
        if seq == 0 {
            if !digest_is_empty(&digest) {
                return Err(StoreError::Integrity(
                    "backup checkpoint digest does not match the journal".into(),
                ));
            }
            return Ok(0);
        }
        match &floor {
            None => floor = Some((seq, digest)),
            Some((best_seq, best_digest)) if seq == *best_seq && digest != *best_digest => {
                return Err(StoreError::Integrity(
                    "retained backups disagree on the checkpoint".into(),
                ));
            }
            Some((best_seq, _)) if seq < *best_seq => floor = Some((seq, digest)),
            _ => {}
        }
    }
    let Some((floor_seq, floor_digest)) = floor else {
        return Ok(0);
    };
    let head = read_head(live)?;
    let (linked, _) = linked_operations(live, &head)?;
    let Some(anchor) = linked.iter().find(|op| op.recovery_seq == floor_seq) else {
        return Err(StoreError::Corrupt(
            "retained backup checkpoint is not on the journal".into(),
        ));
    };
    if anchor.digest != floor_digest {
        return Err(StoreError::Integrity(
            "retained backup checkpoint digest does not match the journal".into(),
        ));
    }
    let linked_digests: std::collections::HashSet<String> = linked
        .iter()
        .filter(|op| op.recovery_seq < floor_seq)
        .map(|op| op.digest.clone())
        .collect();
    if linked_digests.is_empty() {
        return Ok(0);
    }
    write_pruned(live, floor_seq, &floor_digest)?;
    let dir = live.join("journal").join("operations");
    let mut removed = 0u64;
    for entry in std::fs::read_dir(&dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if !name.ends_with(".json") || name.ends_with(".tmp") {
            continue;
        }
        let bytes = std::fs::read(entry.path())?;
        let digest = hex::encode(Sha256::digest(&bytes));
        if linked_digests.contains(&digest) {
            std::fs::remove_file(entry.path())?;
            removed += 1;
        }
    }
    Ok(removed)
}

fn read_pruned(root: &Path) -> Result<Option<(u64, String)>, StoreError> {
    let path = root.join("journal").join("PRUNED.json");
    if !path.exists() {
        return Ok(None);
    }
    let value: serde_json::Value = serde_json::from_slice(&std::fs::read(&path)?)
        .map_err(|err| StoreError::Corrupt(err.to_string()))?;
    let seq = value
        .get("recovery_seq")
        .and_then(|item| item.as_u64())
        .ok_or_else(|| StoreError::Corrupt("pruned journal anchor is incomplete".into()))?;
    let digest = value
        .get("digest")
        .and_then(|item| item.as_str())
        .ok_or_else(|| StoreError::Corrupt("pruned journal anchor is incomplete".into()))?
        .to_string();
    Ok(Some((seq, digest)))
}

fn write_pruned(root: &Path, recovery_seq: u64, digest: &str) -> Result<(), StoreError> {
    let dir = root.join("journal");
    std::fs::create_dir_all(&dir)?;
    let path = dir.join("PRUNED.json");
    let tmp = dir.join("PRUNED.json.tmp");
    let bytes = serde_json::to_vec(&serde_json::json!({
        "recovery_seq": recovery_seq,
        "digest": digest,
    }))
    .map_err(|err| StoreError::Other(err.to_string()))?;
    std::fs::write(&tmp, bytes)?;
    File::options().write(true).open(&tmp)?.sync_all()?;
    std::fs::rename(&tmp, &path)?;
    sync_dir(&dir)?;
    Ok(())
}

pub fn committed_chain(root: &Path) -> Result<Vec<JournalOp>, StoreError> {
    let head = read_head(root)?;
    if head.recovery_seq == 0 || head.operation_id.is_empty() {
        return Ok(Vec::new());
    }
    let mut by_digest = std::collections::HashMap::new();
    let dir = root.join("journal").join("operations");
    if !dir.is_dir() {
        return Err(StoreError::Corrupt("journal chain is missing its head".into()));
    }
    for entry in std::fs::read_dir(&dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if !name.ends_with(".json") || name.ends_with(".tmp") {
            continue;
        }
        let bytes = std::fs::read(entry.path())?;
        let digest = hex::encode(Sha256::digest(&bytes));
        let op: RecoveryOp = serde_json::from_slice(&bytes)
            .map_err(|err| StoreError::Corrupt(err.to_string()))?;
        by_digest.insert(digest, op);
    }
    let mut chain = Vec::new();
    let mut digest = head.digest.clone();
    let empty = "0".repeat(64);
    while digest != empty {
        let Some(op) = by_digest.get(&digest) else {
            return Err(StoreError::Corrupt(
                "journal chain is missing an operation".into(),
            ));
        };
        if chain.is_empty() && op.operation_id != head.operation_id {
            return Err(StoreError::Corrupt(
                "journal head does not name its operation".into(),
            ));
        }
        if hex::encode(Sha256::digest(
            std::fs::read(dir.join(format!("{}.json", op.operation_id)))?,
        )) != digest
        {
            return Err(StoreError::Integrity(
                "journal operation digest does not match its file".into(),
            ));
        }
        let recovery_seq = op.recovery_seq;
        let predecessor = op.predecessor_digest.clone();
        chain.push(JournalOp {
            recovery_seq,
            kind: op.kind.clone(),
            replay: op.replay.clone(),
        });
        if stop_at_pruned_predecessor(root, recovery_seq, &digest, &predecessor, &by_digest)? {
            break;
        }
        digest = predecessor;
        if chain.len() > by_digest.len() {
            return Err(StoreError::Corrupt("journal chain is cyclic".into()));
        }
    }
    chain.reverse();
    if chain.last().is_some_and(|op| op.recovery_seq != head.recovery_seq) {
        return Err(StoreError::Corrupt("journal head does not match its chain".into()));
    }
    Ok(chain)
}

pub fn read_head(root: &Path) -> Result<JournalHead, StoreError> {
    let path = root.join("journal").join("HEAD.json");
    if !path.exists() {
        return Ok(empty_head());
    }
    let bytes = std::fs::read(&path)?;
    serde_json::from_slice(&bytes).map_err(|err| StoreError::Corrupt(err.to_string()))
}

pub fn write_head(root: &Path, prepared: &PreparedJournal) -> Result<(), StoreError> {
    let head = JournalHead {
        operation_id: prepared.operation_id.clone(),
        digest: hex::encode(prepared.digest),
        recovery_seq: prepared.recovery_seq,
    };
    let dir = root.join("journal");
    std::fs::create_dir_all(&dir)?;
    let path = dir.join("HEAD.json");
    let tmp = dir.join("HEAD.json.tmp");
    let bytes = serde_json::to_vec(&head).map_err(|err| StoreError::Other(err.to_string()))?;
    std::fs::write(&tmp, bytes)?;
    File::options().write(true).open(&tmp)?.sync_all()?;
    std::fs::rename(&tmp, &path)?;
    sync_dir(&dir)?;
    Ok(())
}

pub fn operation_digest(root: &Path, operation_id: &str) -> Result<[u8; 32], StoreError> {
    let path = root
        .join("journal")
        .join("operations")
        .join(format!("{operation_id}.json"));
    let bytes = std::fs::read(&path)?;
    Ok(Sha256::digest(bytes).into())
}

fn empty_head() -> JournalHead {
    JournalHead {
        operation_id: String::new(),
        digest: "0".repeat(64),
        recovery_seq: 0,
    }
}

fn sync_dir(path: &Path) -> Result<(), StoreError> {
    File::open(path)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn backup_root() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("COMPLETE"), b"ok").unwrap();
        std::fs::write(
            dir.path().join("manifest.json"),
            serde_json::json!({
                "recovery_seq": 0,
                "recovery_digest": "",
            })
            .to_string(),
        )
        .unwrap();
        dir
    }

    #[test]
    fn dry_run_replays_only_the_committed_suffix() {
        let dir = backup_root();
        let empty = reconstruct_dry_run(dir.path()).unwrap();
        assert_eq!(empty.head_seq, 0);
        assert!(empty.replay.is_empty());
        assert!(empty.excluded.is_empty());

        let prepared = prepare(dir.path(), "publish", &empty_head(), &[], &[]).unwrap();
        let staged = reconstruct_dry_run(dir.path()).unwrap();
        assert_eq!(staged.excluded, vec![prepared.operation_id.clone()]);
        assert!(staged.replay.is_empty());

        write_head(dir.path(), &prepared).unwrap();
        let replay = reconstruct_dry_run(dir.path()).unwrap();
        assert!(replay.excluded.is_empty());
        assert_eq!(replay.replay.len(), 1);
        assert_eq!(replay.replay[0].kind, "publish");
        assert_eq!(replay.head_seq, prepared.recovery_seq);

        std::fs::write(
            dir.path().join("manifest.json"),
            serde_json::json!({
                "recovery_seq": prepared.recovery_seq,
                "recovery_digest": hex::encode(prepared.digest),
            })
            .to_string(),
        )
        .unwrap();
        let current = reconstruct_dry_run(dir.path()).unwrap();
        assert!(current.replay.is_empty());

        let orphan = prepare(dir.path(), "publish", &read_head(dir.path()).unwrap(), &[], &[]).unwrap();
        let with_orphan = reconstruct_dry_run(dir.path()).unwrap();
        assert_eq!(with_orphan.excluded, vec![orphan.operation_id]);
        assert!(with_orphan.replay.is_empty());

        std::fs::remove_file(dir.path().join("COMPLETE")).unwrap();
        assert!(reconstruct_dry_run(dir.path()).is_err());
    }

    #[test]
    fn pruning_stops_at_the_oldest_retained_checkpoint() {
        let live = tempfile::tempdir().unwrap();
        let mut head = empty_head();
        let mut digests = Vec::new();
        for _ in 0..3 {
            let prepared = prepare(live.path(), "publish", &head, &[], &[]).unwrap();
            write_head(live.path(), &prepared).unwrap();
            digests.push(hex::encode(prepared.digest));
            head = read_head(live.path()).unwrap();
        }
        let bad = tempfile::tempdir().unwrap();
        std::fs::write(bad.path().join("COMPLETE"), b"ok").unwrap();
        std::fs::write(
            bad.path().join("manifest.json"),
            serde_json::json!({
                "recovery_seq": 2,
                "recovery_digest": "ab".repeat(32),
            })
            .to_string(),
        )
        .unwrap();
        assert!(prune_retained_journal(live.path(), &[bad.path().to_path_buf()]).is_err());
        assert_eq!(committed_chain(live.path()).unwrap().len(), 3);

        let backup = tempfile::tempdir().unwrap();
        std::fs::write(backup.path().join("COMPLETE"), b"ok").unwrap();
        std::fs::write(
            backup.path().join("manifest.json"),
            serde_json::json!({
                "recovery_seq": 2,
                "recovery_digest": digests[1],
            })
            .to_string(),
        )
        .unwrap();
        let removed = prune_retained_journal(live.path(), &[backup.path().to_path_buf()]).unwrap();
        assert_eq!(removed, 1);
        let chain = committed_chain(live.path()).unwrap();
        assert_eq!(
            chain.iter().map(|op| op.recovery_seq).collect::<Vec<_>>(),
            vec![2, 3]
        );
        assert_eq!(
            prune_retained_journal(live.path(), &[backup.path().to_path_buf()]).unwrap(),
            0
        );

        let genesis = tempfile::tempdir().unwrap();
        std::fs::write(genesis.path().join("COMPLETE"), b"ok").unwrap();
        std::fs::write(
            genesis.path().join("manifest.json"),
            serde_json::json!({
                "recovery_seq": 0,
                "recovery_digest": "",
            })
            .to_string(),
        )
        .unwrap();
        assert_eq!(
            prune_retained_journal(live.path(), &[genesis.path().to_path_buf()]).unwrap(),
            0
        );
        assert_eq!(committed_chain(live.path()).unwrap().len(), 2);
    }
}
