//! Tenant-scoped brute-force vector lookup.
//!
//! A hit is a candidate id. It is not an analytical total and it does not
//! authorize a content body on its own.

#[derive(Clone, Debug)]
pub struct VectorPoint {
    pub namespace_id: [u8; 16],
    pub content_id: [u8; 16],
    pub vector: Vec<f32>,
}

#[derive(Clone, Debug)]
pub struct VectorHit {
    pub namespace_id: [u8; 16],
    pub content_id: [u8; 16],
    pub score: f32,
}

pub fn search_vectors(
    points: &[VectorPoint],
    namespace: &[u8; 16],
    query: &[f32],
    limit: usize,
) -> Vec<VectorHit> {
    let mut hits: Vec<VectorHit> = points
        .iter()
        .filter(|point| point.namespace_id == *namespace && point.vector.len() == query.len())
        .map(|point| VectorHit {
            namespace_id: point.namespace_id,
            content_id: point.content_id,
            score: cosine(&point.vector, query),
        })
        .filter(|hit| hit.score.is_finite())
        .collect();
    hits.sort_by(|left, right| {
        right
            .score
            .partial_cmp(&left.score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(left.content_id.cmp(&right.content_id))
    });
    hits.truncate(limit);
    hits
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

    #[test]
    fn another_tenant_vector_is_not_a_hit() {
        let points = vec![
            VectorPoint {
                namespace_id: [1; 16],
                content_id: [9; 16],
                vector: vec![1.0, 0.0],
            },
            VectorPoint {
                namespace_id: [2; 16],
                content_id: [8; 16],
                vector: vec![1.0, 0.0],
            },
            VectorPoint {
                namespace_id: [1; 16],
                content_id: [7; 16],
                vector: vec![0.0, 1.0],
            },
        ];
        let hits = search_vectors(&points, &[1; 16], &[1.0, 0.0], 5);
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].content_id, [9; 16]);
        assert!(hits.iter().all(|hit| hit.namespace_id == [1; 16]));
    }
}
