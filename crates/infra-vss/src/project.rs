//! Tenant-scoped VSS1 projection.
//!
//! The file stores content ids and vectors for one namespace. Search returns
//! cosine candidates inside that namespace. A corrupt file fails closed and
//! returns no ids. Candidates are not analytical totals.

use std::path::Path;

use crate::column::Column;
use crate::file::{read_file, write_file, FileMeta};
use crate::footer::MvccSummary;
use crate::types::ColumnValues;

#[derive(Clone, Debug, PartialEq)]
pub struct VectorRow {
    pub content_id: String,
    pub vector: Vec<f32>,
}

pub fn write_projection(
    path: &Path,
    namespace: [u8; 16],
    rows: &[VectorRow],
) -> Result<(), String> {
    let dim = match rows.first() {
        Some(row) => u16::try_from(row.vector.len())
            .map_err(|_| "vector dimension does not fit".to_string())?,
        None => 0,
    };
    if rows
        .iter()
        .any(|row| row.vector.len() != dim as usize || row.content_id.is_empty())
    {
        return Err("projection rows must share one dimension and a content id".into());
    }
    let mut schema_blob = Vec::with_capacity(18);
    schema_blob.extend_from_slice(&namespace);
    schema_blob.extend_from_slice(&dim.to_le_bytes());
    let ids = Column {
        column_id: 0,
        is_system: false,
        values: ColumnValues::Utf8(
            rows.iter()
                .map(|row| Some(row.content_id.clone()))
                .collect(),
        ),
    };
    let vectors = Column {
        column_id: 1,
        is_system: false,
        values: ColumnValues::Vector {
            dim,
            data: rows.iter().map(|row| Some(row.vector.clone())).collect(),
        },
    };
    let count = rows.len() as u64;
    let meta = FileMeta {
        file_uuid: namespace,
        min_lsn: 0,
        max_lsn: count,
        row_count: count,
        schema_fingerprint: u64::from(dim),
        creation_unix_nanos: 0,
        schema_blob,
        mvcc: MvccSummary {
            live_count: count,
            ..MvccSummary::default()
        },
        writer_version: "aelioinfra-vss/1".into(),
    };
    let translation: Vec<u64> = (0..count).collect();
    write_file(path, &meta, &[ids, vectors], &translation).map_err(|err| err.to_string())
}

pub fn search_projection(
    path: &Path,
    namespace: [u8; 16],
    query: &[f32],
    limit: usize,
) -> Result<Vec<(String, f32)>, String> {
    if limit == 0 || query.is_empty() {
        return Ok(Vec::new());
    }
    let file = read_file(path).map_err(|err| err.to_string())?;
    let blob = &file.footer.schema_blob;
    if blob.len() != 18 {
        return Err("projection schema is not a namespace and dimension".into());
    }
    let mut stored_namespace = [0u8; 16];
    stored_namespace.copy_from_slice(&blob[..16]);
    if stored_namespace != namespace {
        return Ok(Vec::new());
    }
    let dim = u16::from_le_bytes([blob[16], blob[17]]);
    if query.len() != dim as usize {
        return Ok(Vec::new());
    }
    let ids = file
        .columns
        .iter()
        .find(|column| column.column_id == 0)
        .ok_or("projection is missing content ids")?;
    let vectors = file
        .columns
        .iter()
        .find(|column| column.column_id == 1)
        .ok_or("projection is missing vectors")?;
    let ColumnValues::Utf8(ids) = &ids.values else {
        return Err("content id column is not utf8".into());
    };
    let ColumnValues::Vector {
        dim: stored_dim,
        data,
    } = &vectors.values
    else {
        return Err("vector column is not a vector".into());
    };
    if *stored_dim != dim || ids.len() != data.len() {
        return Err("projection columns do not agree".into());
    }
    let mut hits = Vec::new();
    for (id, vector) in ids.iter().zip(data.iter()) {
        let (Some(id), Some(vector)) = (id, vector) else {
            continue;
        };
        if vector.len() != query.len() {
            return Err("vector row has the wrong dimension".into());
        }
        let score = cosine(vector, query);
        if score.is_finite() {
            hits.push((id.clone(), score));
        }
    }
    hits.sort_by(|left, right| {
        right
            .1
            .partial_cmp(&left.1)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(left.0.cmp(&right.0))
    });
    hits.truncate(limit);
    Ok(hits)
}

fn cosine(left: &[f32], right: &[f32]) -> f32 {
    let mut dot = 0.0f32;
    let mut left_norm = 0.0f32;
    let mut right_norm = 0.0f32;
    for (lhs, rhs) in left.iter().zip(right) {
        dot += lhs * rhs;
        left_norm += lhs * lhs;
        right_norm += rhs * rhs;
    }
    if left_norm == 0.0 || right_norm == 0.0 {
        return f32::NAN;
    }
    dot / (left_norm.sqrt() * right_norm.sqrt())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(name: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("aelio-vss-{name}-{nanos}.vss"))
    }

    #[test]
    fn a_projection_returns_the_nearer_vector_in_its_namespace_only() {
        let file = path("ok");
        let rows = vec![
            VectorRow {
                content_id: "near".into(),
                vector: vec![1.0, 0.0],
            },
            VectorRow {
                content_id: "far".into(),
                vector: vec![0.0, 1.0],
            },
            VectorRow {
                content_id: "zero".into(),
                vector: vec![0.0, 0.0],
            },
        ];
        write_projection(&file, [1; 16], &rows).unwrap();
        let hits = search_projection(&file, [1; 16], &[1.0, 0.0], 1).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].0, "near");
        assert!(hits[0].1 > 0.9);
        assert!(search_projection(&file, [2; 16], &[1.0, 0.0], 5)
            .unwrap()
            .is_empty());
        let bytes = std::fs::read(&file).unwrap();
        let mut corrupt = bytes.clone();
        let last = corrupt.len() - 1;
        corrupt[last] ^= 0xff;
        std::fs::write(&file, &corrupt).unwrap();
        let err = search_projection(&file, [1; 16], &[1.0, 0.0], 5).unwrap_err();
        assert!(!err.contains("near"), "{err}");
        let _ = std::fs::remove_file(&file);
    }
}
