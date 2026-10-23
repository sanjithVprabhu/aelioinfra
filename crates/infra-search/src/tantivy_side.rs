//! In-memory Tantivy sidecar. The exact scan stays the result.
//!
//! A token query is also run through Tantivy. Its candidate rows are checked
//! with `search_contents`. The sidecar agrees only when those hits and the
//! exhaustiveness flag match the full scan. Agreement does not replace the
//! scan: callers still receive the exact result.

use infra_model::{ContentRecord, SpanRecord};
use tantivy::collector::TopDocs;
use tantivy::query::QueryParser;
use tantivy::schema::{STORED, Schema, TEXT, Value};
use tantivy::{Index, doc};

use crate::{SearchHit, search_contents};

pub fn search_checked(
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
    let _agreed = sidecar_agrees(
        contents,
        spans,
        query,
        mode,
        namespace_allow,
        max_bytes,
        window,
        now_ns,
        &exact,
    );
    exact
}

pub fn sidecar_agrees(
    contents: &[ContentRecord],
    spans: &[SpanRecord],
    query: &str,
    mode: &str,
    namespace_allow: &[[u8; 16]],
    max_bytes: u64,
    window: Option<(u64, u64)>,
    now_ns: u64,
    exact: &(Vec<SearchHit>, bool, u64),
) -> bool {
    if mode != "token" || !plain_tokens(query) {
        return false;
    }
    let Some(rows) = tantivy_rows(contents, query) else {
        return false;
    };
    let selected: Vec<ContentRecord> = rows
        .into_iter()
        .filter_map(|index| contents.get(index).cloned())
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
    indexed.1 == exact.1 && hit_keys(&indexed.0) == hit_keys(&exact.0)
}

fn plain_tokens(query: &str) -> bool {
    let tokens: Vec<&str> = query
        .split_whitespace()
        .filter(|token| !token.is_empty())
        .collect();
    !tokens.is_empty()
        && tokens
            .iter()
            .all(|token| token.len() >= 3 && token.bytes().all(|byte| byte.is_ascii_alphanumeric()))
}

fn tantivy_rows(contents: &[ContentRecord], query: &str) -> Option<Vec<usize>> {
    let mut builder = Schema::builder();
    let body = builder.add_text_field("body", TEXT);
    let row = builder.add_u64_field("row", STORED);
    let schema = builder.build();
    let index = Index::create_in_ram(schema);
    let mut writer = index.writer(15_000_000).ok()?;
    for (index, content) in contents.iter().enumerate() {
        let Some(text) = content.body.as_deref() else {
            continue;
        };
        writer
            .add_document(doc!(body => text, row => index as u64))
            .ok()?;
    }
    writer.commit().ok()?;
    let reader = index.reader().ok()?;
    let searcher = reader.searcher();
    let parsed = QueryParser::for_index(&index, vec![body])
        .parse_query(query)
        .ok()?;
    let found = searcher
        .search(
            &parsed,
            &TopDocs::with_limit(contents.len().max(1)).order_by_score(),
        )
        .ok()?;
    let mut rows = Vec::new();
    for (_score, address) in found {
        let document = searcher.doc::<tantivy::TantivyDocument>(address).ok()?;
        let value = document.get_first(row)?.as_u64()?;
        rows.push(usize::try_from(value).ok()?);
    }
    rows.sort_unstable();
    rows.dedup();
    Some(rows)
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

    fn body(text: &str, hash: u8) -> ContentRecord {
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
    fn a_whole_word_agrees_and_a_substring_keeps_the_exact_hit() {
        let contents = vec![body("hello world", 1), body("other text", 2)];
        let exact = search_contents(
            &contents,
            &[],
            "hello",
            "token",
            &[[1; 16]],
            1_000_000,
            None,
            0,
        );
        assert_eq!(exact.0.len(), 1);
        assert!(sidecar_agrees(
            &contents,
            &[],
            "hello",
            "token",
            &[[1; 16]],
            1_000_000,
            None,
            0,
            &exact
        ));
        let (hits, exhaustive, _) = search_checked(
            &contents,
            &[],
            "ell",
            "token",
            &[[1; 16]],
            1_000_000,
            None,
            0,
        );
        assert!(exhaustive);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].hash, [1; 16]);
    }
}
