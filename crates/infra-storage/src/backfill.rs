//! Administrative importer. Live admission stays on its short window.
//! A backfill key may replay older spans, and a span already stored in a
//! segment or the inbox is a duplicate instead of a second row.

use infra_contract::RejectCode;
use infra_model::{SpanRecord, span_record_id};

use crate::{AuthScope, Catalog, IngestReceipt, RecordOutcome, StoreError};

enum Plan {
    Duplicate,
    Conflict,
    Fresh(usize),
}

pub fn import_backfill(
    catalog: &Catalog,
    scope: &AuthScope,
    service: &str,
    environment: &str,
    spans: Vec<SpanRecord>,
    now: u64,
    quota: u64,
) -> Result<IngestReceipt, StoreError> {
    if !scope.roles.iter().any(|role| role == "backfill") {
        return Err(StoreError::Other("backfill role required".into()));
    }
    if spans.len() as u64 > quota {
        return Err(StoreError::Quota);
    }
    let listed = catalog.list_namespace_ids(&scope.tenant)?;
    let namespace = listed
        .iter()
        .find(|(_, rec)| rec.service == service && rec.environment == environment)
        .map(|(id, _)| *id);
    let known = if let Some(namespace) = namespace {
        catalog.snapshot(&[namespace])?.spans
    } else {
        Vec::new()
    };
    let mut fresh = Vec::new();
    let mut plan = Vec::new();
    for span in spans {
        if let Some(namespace) = namespace {
            let id = span_record_id(&namespace, &span.trace_id, &span.span_id);
            if let Some(existing) = known.iter().find(|row| row.span_record_id == id) {
                if existing.source_digest == span.source_digest {
                    plan.push(Plan::Duplicate);
                } else {
                    plan.push(Plan::Conflict);
                }
                continue;
            }
        }
        plan.push(Plan::Fresh(fresh.len()));
        fresh.push(span);
    }
    let accepted = if fresh.is_empty() {
        IngestReceipt {
            spans: Vec::new(),
            contents: Vec::new(),
            accepted_watermark: catalog.read_u64_meta("accepted_seq").unwrap_or(0),
            new_spans: 0,
            duplicate_spans: 0,
        }
    } else {
        catalog.accept(scope, service, environment, fresh, Vec::new(), now)?
    };
    let mut spans_out = Vec::new();
    let mut new_spans = 0u64;
    let mut duplicate_spans = 0u64;
    for item in plan {
        match item {
            Plan::Duplicate => {
                duplicate_spans += 1;
                spans_out.push(RecordOutcome::Duplicate);
            }
            Plan::Conflict => spans_out.push(RecordOutcome::Rejected(RejectCode::SpanConflict)),
            Plan::Fresh(index) => {
                let outcome = accepted
                    .spans
                    .get(index)
                    .cloned()
                    .unwrap_or(RecordOutcome::Rejected(RejectCode::SpanConflict));
                if matches!(outcome, RecordOutcome::Accepted) {
                    new_spans += 1;
                }
                if matches!(outcome, RecordOutcome::Duplicate) {
                    duplicate_spans += 1;
                }
                spans_out.push(outcome);
            }
        }
    }
    Ok(IngestReceipt {
        spans: spans_out,
        contents: accepted.contents,
        accepted_watermark: accepted.accepted_watermark,
        new_spans,
        duplicate_spans,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshots::sample_span;
    use std::time::Duration;

    #[test]
    fn a_stored_span_is_a_duplicate_and_a_changed_digest_conflicts() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Catalog::open(dir.path(), true, 3, Duration::from_secs(86_400)).unwrap();
        let (token, _) = catalog
            .provision_key(
                1,
                [7; 16],
                [8; 16],
                vec!["ingest".into(), "backfill".into()],
            )
            .unwrap();
        let scope = catalog.authenticate(&token).unwrap();
        let now = crate::snapshots::wall_ns();
        let original = sample_span([9; 16], [1; 8]);
        let first = import_backfill(
            &catalog,
            &scope,
            "demo",
            "dev",
            vec![original.clone()],
            now,
            10,
        )
        .unwrap();
        assert!(matches!(first.spans[0], RecordOutcome::Accepted));
        let second = import_backfill(
            &catalog,
            &scope,
            "demo",
            "dev",
            vec![original.clone()],
            now + 1,
            10,
        )
        .unwrap();
        assert!(matches!(second.spans[0], RecordOutcome::Duplicate));
        assert_eq!(second.new_spans, 0);
        let mut changed = original;
        changed.source_digest = [9; 32];
        let third =
            import_backfill(&catalog, &scope, "demo", "dev", vec![changed], now + 2, 10).unwrap();
        assert!(matches!(
            third.spans[0],
            RecordOutcome::Rejected(RejectCode::SpanConflict)
        ));
    }

    #[test]
    fn an_ingest_key_cannot_backfill() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Catalog::open(dir.path(), true, 3, Duration::from_secs(86_400)).unwrap();
        let (token, _) = catalog
            .provision_key(1, [7; 16], [8; 16], vec!["ingest".into()])
            .unwrap();
        let scope = catalog.authenticate(&token).unwrap();
        let err = import_backfill(
            &catalog,
            &scope,
            "demo",
            "dev",
            vec![sample_span([1; 16], [1; 8])],
            crate::snapshots::wall_ns(),
            10,
        )
        .unwrap_err();
        assert!(err.to_string().contains("backfill"));
    }
}
