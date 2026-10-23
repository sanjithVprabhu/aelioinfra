use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;

use arrow::array::RecordBatch;
use infra_model::{
    content_observations_schema, contents_schema, spans_schema, ContentRecord, ObservationRecord,
    SpanRecord, NORMALIZER_VERSION,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::arrow_batch::{
    contents_batch, contents_from_batches, observations_batch, observations_from_batches,
    spans_batch, spans_from_batches,
};
use crate::catalog::SegmentRec;
use crate::error::StoreError;

pub const TABLE_SPANS: u8 = 1;
pub const TABLE_CONTENTS: u8 = 2;
pub const TABLE_OBSERVATIONS: u8 = 3;

pub struct WrittenSegment {
    pub id: [u8; 16],
    pub rec: SegmentRec,
    pub member_seqs: Vec<u64>,
}

pub fn write_sealed(
    root: &Path,
    shard_id: &str,
    spans: &[(u64, SpanRecord)],
    contents: &[(u64, ContentRecord)],
    observations: &[(u64, ObservationRecord)],
) -> Result<Vec<WrittenSegment>, StoreError> {
    write_sealed_with(root, shard_id, spans, contents, observations, 0, &[])
}

pub fn write_sealed_with(
    root: &Path,
    shard_id: &str,
    spans: &[(u64, SpanRecord)],
    contents: &[(u64, ContentRecord)],
    observations: &[(u64, ObservationRecord)],
    level: u8,
    replaces: &[String],
) -> Result<Vec<WrittenSegment>, StoreError> {
    let mut written = Vec::new();
    let mut span_days: BTreeMap<u32, Vec<(u64, SpanRecord)>> = BTreeMap::new();
    for (seq, span) in spans {
        span_days
            .entry(day_of(span.start_ns))
            .or_default()
            .push((*seq, span.clone()));
    }
    for (day, mut rows) in span_days {
        rows.sort_by(|left, right| {
            left.1
                .namespace_id
                .cmp(&right.1.namespace_id)
                .then(left.1.start_ns.cmp(&right.1.start_ns))
                .then(left.1.trace_id.cmp(&right.1.trace_id))
                .then(left.1.span_id.cmp(&right.1.span_id))
        });
        let records: Vec<SpanRecord> = rows.iter().map(|(_, span)| span.clone()).collect();
        let seqs: Vec<u64> = rows.iter().map(|(seq, _)| *seq).collect();
        let batch = spans_batch(&records)?;
        written.push(write_file(
            root,
            shard_id,
            "spans_v1",
            TABLE_SPANS,
            day,
            131_072,
            128 * 1024 * 1024,
            &batch,
            &seqs,
            records.iter().map(|span| span.start_ns),
            &records.iter().map(|span| span.namespace_id).collect::<Vec<_>>(),
            &[
                (&["trace_id"][..], 0.01),
                (&["input_hashes", "list", "item"][..], 0.05),
            ],
            level,
            replaces,
        )?);
    }
    let mut content_days: BTreeMap<u32, Vec<(u64, ContentRecord)>> = BTreeMap::new();
    for (seq, row) in contents {
        content_days
            .entry(day_of(row.first_accepted_ns))
            .or_default()
            .push((*seq, row.clone()));
    }
    for (day, mut rows) in content_days {
        rows.sort_by(|left, right| {
            left.1
                .namespace_id
                .cmp(&right.1.namespace_id)
                .then(left.1.hash.cmp(&right.1.hash))
        });
        let records: Vec<_> = rows.iter().map(|(_, row)| row.clone()).collect();
        let seqs: Vec<u64> = rows.iter().map(|(seq, _)| *seq).collect();
        let batch = contents_batch(&records)?;
        written.push(write_file(
            root,
            shard_id,
            "contents_v1",
            TABLE_CONTENTS,
            day,
            1_024,
            8 * 1024 * 1024,
            &batch,
            &seqs,
            records.iter().map(|row| row.first_accepted_ns),
            &records.iter().map(|row| row.namespace_id).collect::<Vec<_>>(),
            &[(&["hash"][..], 0.01)],
            level,
            replaces,
        )?);
    }
    let mut obs_days: BTreeMap<u32, Vec<(u64, ObservationRecord)>> = BTreeMap::new();
    for (seq, row) in observations {
        obs_days
            .entry(day_of(row.received_ns))
            .or_default()
            .push((*seq, row.clone()));
    }
    for (day, mut rows) in obs_days {
        rows.sort_by(|left, right| {
            left.1
                .namespace_id
                .cmp(&right.1.namespace_id)
                .then(left.1.hash.cmp(&right.1.hash))
                .then(left.1.accepted_seq.cmp(&right.1.accepted_seq))
        });
        let records: Vec<_> = rows.iter().map(|(_, row)| row.clone()).collect();
        let seqs: Vec<u64> = rows.iter().map(|(seq, _)| *seq).collect();
        let batch = observations_batch(&records)?;
        written.push(write_file(
            root,
            shard_id,
            "content_observations_v1",
            TABLE_OBSERVATIONS,
            day,
            131_072,
            128 * 1024 * 1024,
            &batch,
            &seqs,
            records.iter().map(|row| row.received_ns),
            &records.iter().map(|row| row.namespace_id).collect::<Vec<_>>(),
            &[],
            level,
            replaces,
        )?);
    }
    Ok(written)
}

fn write_file(
    root: &Path,
    shard_id: &str,
    table: &str,
    table_id: u8,
    day: u32,
    max_rows: usize,
    max_bytes: usize,
    batch: &RecordBatch,
    seqs: &[u64],
    times: impl Iterator<Item = u64>,
    namespaces: &[[u8; 16]],
    blooms: &[(&[&str], f64)],
    level: u8,
    replaces: &[String],
) -> Result<WrittenSegment, StoreError> {
    let id = *Uuid::now_v7().as_bytes();
    let day_text = ymd(day);
    let relative = format!(
        "cache/segments/{table}/{day_text}/{}.parquet",
        hex::encode(id)
    );
    let final_path = root.join(&relative);
    let staging = root.join(format!("staging/{}.parquet", hex::encode(id)));
    if let Some(parent) = staging.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if let Some(parent) = final_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut counts: BTreeMap<String, u64> = BTreeMap::new();
    for ns in namespaces {
        *counts.entry(hex::encode(ns)).or_default() += 1;
    }
    let ns_json = serde_json::to_string(
        &counts
            .iter()
            .map(|(ns, rows)| serde_json::json!([ns, rows]))
            .collect::<Vec<_>>(),
    )
    .unwrap_or_else(|_| "[]".into());
    let seq_min = seqs.iter().copied().min().unwrap_or(0);
    let seq_max = seqs.iter().copied().max().unwrap_or(0);
    let mut start_min = u64::MAX;
    let mut start_max = 0u64;
    for value in times {
        start_min = start_min.min(value);
        start_max = start_max.max(value);
    }
    if start_min == u64::MAX {
        start_min = 0;
    }
    let metadata = vec![
        KeyValue::new("aelio.segment_id".into(), Some(hex::encode(id))),
        KeyValue::new("aelio.shard_id".into(), Some(shard_id.to_string())),
        KeyValue::new("aelio.table".into(), Some(table.to_string())),
        KeyValue::new("aelio.storage_schema".into(), Some("1".into())),
        KeyValue::new(
            "aelio.normalizer_version".into(),
            Some(NORMALIZER_VERSION.to_string()),
        ),
        KeyValue::new("aelio.day".into(), Some(day_text)),
        KeyValue::new("aelio.level".into(), Some(level.to_string())),
        KeyValue::new("aelio.accepted_seq_min".into(), Some(seq_min.to_string())),
        KeyValue::new("aelio.accepted_seq_max".into(), Some(seq_max.to_string())),
        KeyValue::new(
            "aelio.row_count".into(),
            Some(batch.num_rows().to_string()),
        ),
        KeyValue::new("aelio.namespaces".into(), Some(ns_json)),
        KeyValue::new(
            "aelio.replaces".into(),
            Some(serde_json::to_string(replaces).unwrap_or_else(|_| "[]".into())),
        ),
        KeyValue::new("aelio.created_at".into(), Some(now_ns().to_string())),
    ];
    let mut props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_max_row_group_row_count(Some(max_rows))
        .set_max_row_group_bytes(Some(max_bytes))
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_key_value_metadata(Some(metadata));
    for (column, fpp) in blooms {
        let path = ColumnPath::new(column.iter().map(|part| (*part).to_string()).collect());
        props = props
            .set_column_bloom_filter_enabled(path.clone(), true)
            .set_column_bloom_filter_fpp(path, *fpp);
    }
    let file = File::create(&staging)?;
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props.build()))
        .map_err(|err| StoreError::Other(err.to_string()))?;
    writer
        .write(batch)
        .map_err(|err| StoreError::Other(err.to_string()))?;
    writer
        .close()
        .map_err(|err| StoreError::Other(err.to_string()))?;
    File::options().write(true).open(&staging)?.sync_all()?;
    std::fs::rename(&staging, &final_path)?;
    sync_dir(final_path.parent().unwrap_or(root))?;
    let bytes = std::fs::read(&final_path)?;
    let sha: [u8; 32] = Sha256::digest(&bytes).into();
    let verified = read_batches(&final_path)?;
    if verified.iter().map(|batch| batch.num_rows()).sum::<usize>() != namespaces.len() {
        return Err(StoreError::Integrity(
            "sealed parquet row count does not match".into(),
        ));
    }
    Ok(WrittenSegment {
        id,
        rec: SegmentRec {
            table: table_id,
            day,
            level,
            object_key: relative,
            size: bytes.len() as u64,
            sha256: sha,
            rows: namespaces.len() as u64,
            seq_min,
            seq_max,
            start_min,
            start_max,
            generation_added: 0,
            generation_removed: None,
            state: "staged".into(),
            namespaces: counts
                .into_iter()
                .map(|(ns, rows)| {
                    let mut id = [0u8; 16];
                    let decoded = hex::decode(ns).unwrap_or_default();
                    if decoded.len() == 16 {
                        id.copy_from_slice(&decoded);
                    }
                    (id, rows)
                })
                .collect(),
            last_scrub_ns: None,
        },
        member_seqs: seqs.to_vec(),
    })
}

pub fn trace_bloom_may_contain(path: &Path, trace_id: &[u8]) -> Result<Option<bool>, StoreError> {
    bloom_may_contain(path, &["trace_id"], trace_id)
}

pub fn bloom_may_contain(path: &Path, column: &[&str], value: &[u8]) -> Result<Option<bool>, StoreError> {
    use parquet::bloom_filter::Sbbf;
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let file = File::open(path)?;
    let reader = SerializedFileReader::new(file)
        .map_err(|err| StoreError::Corrupt(err.to_string()))?;
    let metadata = reader.metadata().clone();
    drop(reader);
    let file = File::open(path)?;
    let mut saw_column = false;
    let mut saw_bloom = false;
    let mut hit = false;
    for group in metadata.row_groups() {
        for chunk in group.columns() {
            let parts = chunk.column_descr().path().parts();
            if parts.len() != column.len() || parts.iter().zip(column).any(|(got, want)| got != want) {
                continue;
            }
            saw_column = true;
            match Sbbf::read_from_column_chunk(chunk, &file) {
                Ok(Some(filter)) => {
                    saw_bloom = true;
                    if filter.check(value) {
                        hit = true;
                    }
                }
                Ok(None) | Err(_) => return Ok(None),
            }
        }
    }
    if !saw_column || !saw_bloom {
        return Ok(None);
    }
    Ok(Some(hit))
}

pub fn read_segment_rows(
    root: &Path,
    rec: &SegmentRec,
) -> Result<(Vec<SpanRecord>, Vec<ContentRecord>, Vec<ObservationRecord>), StoreError> {
    let path = confined_join(root, &rec.object_key)?;
    let bytes = std::fs::read(&path)?;
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    let marker = crate::schema_gate::quarantine_name(&rec.object_key);
    if digest != rec.sha256 {
        let _ = crate::schema_gate::note_quarantine(
            root,
            &marker,
            &format!("segment checksum mismatch {}", rec.object_key),
        );
        return Err(StoreError::Integrity(format!(
            "segment checksum mismatch {}",
            rec.object_key
        )));
    }
    let reader_schema = match rec.table {
        TABLE_SPANS => spans_schema(),
        TABLE_CONTENTS => contents_schema(),
        TABLE_OBSERVATIONS => content_observations_schema(),
        other => return Err(StoreError::Corrupt(format!("unknown segment table {other}"))),
    };
    let inspected = match crate::schema_gate::inspect_parquet(&path) {
        Ok(inspected) => inspected,
        Err(err) => {
            let _ = crate::schema_gate::note_quarantine(root, &marker, &err.to_string());
            return Err(err);
        }
    };
    let plan = crate::schema_gate::plan_schema(
        &inspected.schema,
        &reader_schema,
        &inspected.storage_schema,
        crate::schema_gate::reader_version(),
    );
    if let crate::schema_gate::MigrationPlan::Rejected { reason } = &plan {
        let _ = crate::schema_gate::note_quarantine(root, &marker, reason);
        return Err(StoreError::Integrity(reason.clone()));
    }
    let _ = crate::schema_gate::clear_quarantine(root, &marker);
    let batches = read_batches(&path)?;
    let projected;
    let batches = match &plan {
        crate::schema_gate::MigrationPlan::Copy { .. } => {
            projected = batches
                .iter()
                .map(|batch| crate::schema_gate::project_batch(batch, &reader_schema))
                .collect::<Result<Vec<_>, _>>()?;
            projected.as_slice()
        }
        crate::schema_gate::MigrationPlan::Current => batches.as_slice(),
        crate::schema_gate::MigrationPlan::Rejected { .. } => unreachable!("rejected plans return above"),
    };
    match rec.table {
        TABLE_SPANS => Ok((spans_from_batches(&batches)?, Vec::new(), Vec::new())),
        TABLE_CONTENTS => Ok((Vec::new(), contents_from_batches(&batches)?, Vec::new())),
        TABLE_OBSERVATIONS => Ok((Vec::new(), Vec::new(), observations_from_batches(&batches)?)),
        other => Err(StoreError::Corrupt(format!("unknown segment table {other}"))),
    }
}

fn read_batches(path: &Path) -> Result<Vec<RecordBatch>, StoreError> {
    let file = File::open(path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|err| StoreError::Corrupt(err.to_string()))?
        .build()
        .map_err(|err| StoreError::Corrupt(err.to_string()))?;
    let mut out = Vec::new();
    for batch in reader {
        out.push(batch.map_err(|err| StoreError::Corrupt(err.to_string()))?);
    }
    Ok(out)
}

fn sync_dir(path: &Path) -> Result<(), StoreError> {
    File::open(path)?.sync_all()?;
    Ok(())
}

pub(crate) fn confined_join(root: &Path, relative: &str) -> Result<std::path::PathBuf, StoreError> {
    if relative.is_empty() || relative.contains('\0') {
        return Err(StoreError::Other("path escapes the data root".into()));
    }
    let rel = Path::new(relative);
    if rel.is_absolute() {
        return Err(StoreError::Other("path escapes the data root".into()));
    }
    let root_real = std::fs::canonicalize(root)?;
    let mut acc = root_real.clone();
    let mut missing = false;
    for component in rel.components() {
        let std::path::Component::Normal(name) = component else {
            return Err(StoreError::Other("path escapes the data root".into()));
        };
        acc.push(name);
        if missing {
            continue;
        }
        match std::fs::symlink_metadata(&acc) {
            Ok(meta) if meta.file_type().is_symlink() => {
                return Err(StoreError::Other("path escapes the data root".into()));
            }
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => missing = true,
            Err(err) => return Err(err.into()),
        }
    }
    if missing {
        if acc.starts_with(&root_real) {
            return Ok(acc);
        }
        return Err(StoreError::Other("path escapes the data root".into()));
    }
    let real = std::fs::canonicalize(&acc)?;
    if real.starts_with(&root_real) {
        Ok(real)
    } else {
        Err(StoreError::Other("path escapes the data root".into()))
    }
}

fn day_of(ns: u64) -> u32 {
    (ns / 1_000_000_000 / 86_400) as u32
}

fn now_ns() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

pub fn ymd(day: u32) -> String {
    let z = day as i64 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let mut year = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    if m <= 2 {
        year += 1;
    }
    format!("{year:04}-{m:02}-{d:02}")
}

#[cfg(test)]
mod tests {
    use super::confined_join;

    #[test]
    fn a_segment_path_stays_inside_the_data_root() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("secret"), b"secret").unwrap();
        std::os::unix::fs::symlink(outside.path().join("secret"), root.path().join("link.parquet")).unwrap();
        assert!(confined_join(root.path(), "cache/segments/day.parquet").is_ok());
        assert!(confined_join(root.path(), "../outside.parquet").is_err());
        assert!(confined_join(root.path(), "/etc/passwd").is_err());
        assert!(confined_join(root.path(), "link.parquet").is_err());
    }
}

