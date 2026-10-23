//! Rebuildable trigram index. Exact scan remains the authority: a budgeted or
//! divergent candidate set falls back to `search_contents`.

use infra_model::{ContentRecord, SpanRecord};

use crate::{SearchHit, search_contents};

#[derive(Clone, Debug)]
pub struct ContentIndex {
    trigrams: Vec<(String, Vec<usize>)>,
    len: usize,
}

pub fn build_index(contents: &[ContentRecord]) -> ContentIndex {
    let mut map: Vec<(String, Vec<usize>)> = Vec::new();
    for (index, content) in contents.iter().enumerate() {
        let Some(body) = content.body.as_deref() else {
            continue;
        };
        let lower: Vec<char> = body.to_lowercase().chars().collect();
        if lower.len() < 3 {
            continue;
        }
        let mut seen = Vec::new();
        for window in lower.windows(3) {
            let gram: String = window.iter().collect();
            if seen.contains(&gram) {
                continue;
            }
            seen.push(gram.clone());
            if let Some((_, rows)) = map.iter_mut().find(|(key, _)| key == &gram) {
                rows.push(index);
            } else {
                map.push((gram, vec![index]));
            }
        }
    }
    map.sort_by(|left, right| left.0.cmp(&right.0));
    ContentIndex {
        trigrams: map,
        len: contents.len(),
    }
}

pub fn search_indexed(
    index: &ContentIndex,
    contents: &[ContentRecord],
    spans: &[SpanRecord],
    query: &str,
    mode: &str,
    namespace_allow: &[[u8; 16]],
    max_bytes: u64,
    window: Option<(u64, u64)>,
    now_ns: u64,
) -> (Vec<SearchHit>, bool, u64) {
    let exact = search_contents(
        contents,
        spans,
        query,
        mode,
        namespace_allow,
        max_bytes,
        window,
        now_ns,
    );
    if mode != "token" || index.len != contents.len() {
        return exact;
    }
    let Some(candidates) = candidates(index, query) else {
        return exact;
    };
    let selected: Vec<ContentRecord> = candidates
        .into_iter()
        .map(|at| contents[at].clone())
        .collect();
    let indexed = search_contents(
        &selected,
        spans,
        query,
        mode,
        namespace_allow,
        max_bytes,
        window,
        now_ns,
    );
    if hit_keys(&indexed.0) == hit_keys(&exact.0) && indexed.1 == exact.1 {
        indexed
    } else {
        exact
    }
}

fn candidates(index: &ContentIndex, query: &str) -> Option<Vec<usize>> {
    let tokens: Vec<Vec<char>> = query
        .to_lowercase()
        .split_whitespace()
        .filter(|token| !token.is_empty())
        .map(|token| token.chars().collect())
        .collect();
    if tokens.is_empty() || tokens.iter().any(|token| token.len() < 3) {
        return None;
    }
    let mut current: Option<Vec<usize>> = None;
    for token in tokens {
        let mut rows: Option<Vec<usize>> = None;
        for window in token.windows(3) {
            let gram: String = window.iter().collect();
            let Some((_, posted)) = index.trigrams.iter().find(|(key, _)| key == &gram) else {
                return Some(Vec::new());
            };
            rows = Some(match rows {
                None => posted.clone(),
                Some(existing) => existing
                    .into_iter()
                    .filter(|row| posted.contains(row))
                    .collect(),
            });
        }
        let rows = rows.unwrap_or_default();
        current = Some(match current {
            None => rows,
            Some(existing) => existing
                .into_iter()
                .filter(|row| rows.contains(row))
                .collect(),
        });
    }
    current
}

fn hit_keys(hits: &[SearchHit]) -> Vec<([u8; 16], [u8; 16], String, String)> {
    hits.iter()
        .map(|hit| {
            (
                hit.namespace_id,
                hit.hash,
                hit.wire_schema_version.clone(),
                hit.redaction_policy.clone(),
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use infra_model::BodyState;

    fn body(hash: u8, text: &str) -> ContentRecord {
        ContentRecord {
            namespace_id: [1; 16],
            content_id: [hash; 16],
            hash: [hash; 16],
            sha256: [4; 32],
            wire_schema_version: "0.2".into(),
            redaction_policy: "default-v1".into(),
            kind: "text".into(),
            byte_len: text.len() as u32,
            body: Some(text.into()),
            body_state: BodyState::Retained,
            first_accepted_seq: 1,
            first_accepted_ns: 1,
            expires_ns: u64::MAX,
        }
    }

    #[test]
    fn an_exhaustive_token_query_matches_the_exact_scan() {
        let contents = vec![
            body(1, "alpha invoice total"),
            body(2, "beta shipping note"),
            body(3, "alpha refund total"),
        ];
        let index = build_index(&contents);
        let (indexed, exhaustive, _) = search_indexed(
            &index,
            &contents,
            &[],
            "alpha total",
            "token",
            &[[1; 16]],
            u64::MAX,
            None,
            1,
        );
        let (exact, _, _) = search_contents(
            &contents,
            &[],
            "alpha total",
            "token",
            &[[1; 16]],
            u64::MAX,
            None,
            1,
        );
        assert!(exhaustive);
        assert_eq!(hit_keys(&indexed), hit_keys(&exact));
        assert_eq!(indexed.len(), 2);
    }
}
