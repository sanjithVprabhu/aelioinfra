use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use infra_contract::{
    validate_span, AdmitWindow, AttrVal, RawResource, RawScope, RawSpan, RejectCode,
};
use infra_model::{BodyState, ContentRecord, ObservationRecord};
use infra_storage::{
    bloom_may_contain, Catalog, IngestBatch, RecordOutcome, StoreError, StoredRateCard,
};

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}

fn attr(key: &str, value: AttrVal) -> (String, AttrVal) {
    (key.to_string(), value)
}

fn s(v: &str) -> AttrVal {
    AttrVal::String(v.to_string())
}

fn sample_span() -> infra_contract::ValidatedSpan {
    sample_span_ids([9u8; 16], [4u8; 8])
}

fn sample_span_ids(trace: [u8; 16], span_id: [u8; 8]) -> infra_contract::ValidatedSpan {
    let window = AdmitWindow {
        now_ns: now(),
        past: std::time::Duration::from_secs(24 * 3600),
        future: std::time::Duration::from_secs(600),
        permit_user_hash: false,
        supported_versions: vec!["0.2".into()],
        accept_unknown: true,
    };
    let resource = RawResource {
        attributes: vec![
            attr("service.name", s("demo")),
            attr("service.instance.id", s("i1")),
            attr("aelio.schema_version", s("0.2")),
            attr("aelio.sdk.name", s("aelio-python")),
            attr("aelio.sdk.version", s("0.2.0")),
            attr("aelio.sdk.language", s("python")),
            attr("aelio.content.capture", AttrVal::Bool(false)),
            attr("aelio.redaction.policy", s("default-v1")),
        ],
        schema_url: None,
        dropped_attributes_count: 0,
    };
    let scope_meta = RawScope {
        name: "aelio".into(),
        version: Some("0.2.0".into()),
        attributes: vec![],
    };
    let span = RawSpan {
        trace_id: trace,
        span_id,
        parent_span_id: [0; 8],
        name: "chat".into(),
        kind: 1,
        start_ns: now() - 1_000_000,
        end_ns: now(),
        status_code: 0,
        status_message: None,
        attributes: vec![
            attr("aelio.span.kind", s("llm")),
            attr("aelio.capture.layer", s("wire")),
            attr("aelio.timing.source", s("measured")),
            attr("aelio.case.id", s(&hex::encode(trace))),
            attr("aelio.case.source", s("new")),
            attr("aelio.case.confidence", AttrVal::Double(1.0)),
            attr("aelio.capture.partial", AttrVal::Bool(false)),
            attr("aelio.llm.provider", s("openai")),
            attr("aelio.llm.api", s("openai.chat_completions")),
            attr("aelio.llm.request.model", s("gpt-test")),
            attr("aelio.llm.request.stream", AttrVal::Bool(false)),
            attr("aelio.llm.input.messages", AttrVal::Json("[]".into())),
            attr("aelio.llm.output.messages", AttrVal::Json("[]".into())),
            attr("aelio.usage.status", s("absent")),
        ],
        trace_state: None,
        flags: 0,
        dropped_attributes_count: 0,
    };
    validate_span([0; 16], &resource, &scope_meta, &span, &window).unwrap()
}

#[test]
fn duplicate_span_does_not_double_count_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    let trace = [9u8; 16];
    let span_id = [4u8; 8];
    let window = AdmitWindow {
        now_ns: now(),
        past: std::time::Duration::from_secs(24 * 3600),
        future: std::time::Duration::from_secs(600),
        permit_user_hash: false,
        supported_versions: vec!["0.2".into()],
        accept_unknown: true,
    };
    let resource = RawResource {
        attributes: vec![
            attr("service.name", s("demo")),
            attr("service.instance.id", s("i1")),
            attr("aelio.schema_version", s("0.2")),
            attr("aelio.sdk.name", s("aelio-python")),
            attr("aelio.sdk.version", s("0.2.0")),
            attr("aelio.sdk.language", s("python")),
            attr("aelio.content.capture", AttrVal::Bool(false)),
            attr("aelio.redaction.policy", s("default-v1")),
        ],
        schema_url: None,
        dropped_attributes_count: 0,
    };
    let scope_meta = RawScope {
        name: "aelio".into(),
        version: Some("0.2.0".into()),
        attributes: vec![],
    };
    let span = RawSpan {
        trace_id: trace,
        span_id,
        parent_span_id: [0; 8],
        name: "chat".into(),
        kind: 1,
        start_ns: now() - 1_000_000,
        end_ns: now(),
        status_code: 0,
        status_message: None,
        attributes: vec![
            attr("aelio.span.kind", s("llm")),
            attr("aelio.capture.layer", s("wire")),
            attr("aelio.timing.source", s("measured")),
            attr("aelio.case.id", s(&hex::encode(trace))),
            attr("aelio.case.source", s("new")),
            attr("aelio.case.confidence", AttrVal::Double(1.0)),
            attr("aelio.capture.partial", AttrVal::Bool(false)),
            attr("aelio.llm.provider", s("openai")),
            attr("aelio.llm.api", s("openai.chat_completions")),
            attr("aelio.llm.request.model", s("gpt-test")),
            attr("aelio.llm.request.stream", AttrVal::Bool(false)),
            attr("aelio.llm.input.messages", AttrVal::Json("[]".into())),
            attr("aelio.llm.output.messages", AttrVal::Json("[]".into())),
            attr("aelio.usage.status", s("absent")),
        ],
        trace_state: None,
        flags: 0,
        dropped_attributes_count: 0,
    };
    let validated = validate_span([0; 16], &resource, &scope_meta, &span, &window).unwrap();
    let first = catalog
        .accept(&scope, "demo", "", vec![validated.record.clone()], vec![], now())
        .unwrap();
    assert_eq!(first.new_spans, 1);
    assert_eq!(catalog.read_u64_meta("seq_reserved_until").unwrap(), 2_000_000);
    assert_eq!(catalog.read_u64_meta("recovery_seq").unwrap(), 2);
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    let summary = catalog.case_summary(&ids[0].0, &trace).unwrap().unwrap();
    assert_eq!(summary.llm_calls, 1);
    assert_eq!(summary.activity, "active");
    let second = catalog
        .accept(&scope, "demo", "", vec![validated.record.clone()], vec![], now())
        .unwrap();
    assert_eq!(second.duplicate_spans, 1);
    assert_eq!(catalog.read_u64_meta("recovery_seq").unwrap(), 2);
    assert_eq!(catalog.case_summary(&ids[0].0, &trace).unwrap().unwrap().llm_calls, 1);
    assert_eq!(catalog.refresh_case_activity(now() + 16 * 60 * 1_000_000_000).unwrap(), 1);
    assert_eq!(
        catalog.case_summary(&ids[0].0, &trace).unwrap().unwrap().activity,
        "quiescent"
    );
    drop(catalog);
    let reopened = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let ids = reopened.list_namespace_ids(&[1u8; 16]).unwrap();
    assert_eq!(ids.len(), 1);
    let snap = reopened.snapshot(&[ids[0].0]).unwrap();
    assert_eq!(snap.spans.len(), 1);
    assert_eq!(snap.spans[0].llm.as_ref().unwrap().request_model, "gpt-test");
}

#[test]
fn seal_moves_span_into_parquet_and_keeps_it_readable() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    let validated = sample_span();
    catalog
        .accept(&scope, "demo", "", vec![validated.record.clone()], vec![], now())
        .unwrap();
    assert_eq!(catalog.inbox_rows().unwrap().0, 1);
    assert!(catalog.catalog_bytes().unwrap() > 0);
    let listed = catalog.list_keys(&[1u8; 16]).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].kind, 1);
    assert_eq!(catalog.seal_local().unwrap(), 1);
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    assert_eq!(catalog.segments_matching_trace(&[9u8; 16]).unwrap().len(), 1);
    assert!(catalog.segments_matching_trace(&[1u8; 16]).unwrap().is_empty());
    let snap = catalog.snapshot(&[ids[0].0]).unwrap();
    assert_eq!(snap.generation, 1);
    assert_eq!(snap.spans.len(), 1);
    assert_eq!(snap.spans[0].llm.as_ref().unwrap().request_model, "gpt-test");
    assert_eq!(catalog.seal_local().unwrap(), 0);
    assert_eq!(catalog.reclaim_published_inbox().unwrap(), 1);
    assert_eq!(catalog.reclaim_published_inbox().unwrap(), 0);
    assert_eq!(catalog.inbox_rows().unwrap().0, 0);
    let after_reclaim = catalog.snapshot(&[ids[0].0]).unwrap();
    assert_eq!(after_reclaim.spans.len(), 1);
    assert_eq!(catalog.read_u64_meta("recovery_seq").unwrap(), 3);
    let head = dir.path().join("journal/HEAD.json");
    assert!(head.is_file());
    std::fs::remove_file(&head).unwrap();
    drop(catalog);
    let reopened = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let restored = std::fs::read_to_string(dir.path().join("journal/HEAD.json")).unwrap();
    assert!(restored.contains("\"recovery_seq\":3"), "{restored}");
    assert_eq!(reopened.snapshot(&[ids[0].0]).unwrap().spans.len(), 1);
    assert_eq!(reopened.spans_for_case(&ids[0].0, &[9u8; 16]).unwrap().len(), 1);
    let span_file = parquet_under(&dir.path().join("cache/segments/spans_v1"));
    let input = reopened.snapshot(&[ids[0].0]).unwrap().spans[0]
        .llm
        .as_ref()
        .unwrap()
        .input_hashes
        .first()
        .copied();
    if let Some(hash) = input {
        assert_eq!(
            bloom_may_contain(&span_file, &["input_hashes", "list", "item"], &hash).unwrap(),
            Some(true)
        );
    }
    assert_eq!(
        bloom_may_contain(&span_file, &["input_hashes", "list", "item"], &[1; 16]).unwrap(),
        Some(false)
    );
    drop(reopened);
    std::fs::remove_file(dir.path().join("index.redb")).unwrap();
    let bloom = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    assert_eq!(bloom.spans_for_case(&ids[0].0, &[9u8; 16]).unwrap().len(), 1);
    assert!(bloom.spans_for_case(&ids[0].0, &[1u8; 16]).unwrap().is_empty());
}

#[test]
fn compaction_replaces_l0_and_deletion_hides_one_case() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    for (trace, span_id) in [([9u8; 16], [4u8; 8]), ([8u8; 16], [5u8; 8])] {
        let validated = sample_span_ids(trace, span_id);
        catalog
            .accept(&scope, "demo", "", vec![validated.record], vec![], now())
            .unwrap();
        assert_eq!(catalog.seal_local().unwrap(), 1);
    }
    assert_eq!(catalog.segment_levels().unwrap(), (2, 0, 0));
    assert_eq!(catalog.compact_l1(2).unwrap(), 1);
    assert_eq!(catalog.segment_levels().unwrap(), (0, 1, 0));
    assert_eq!(
        catalog
            .compact_l2(0, std::time::Duration::from_secs(24 * 3600))
            .unwrap(),
        0
    );
    assert_eq!(
        catalog
            .compact_l2(u64::MAX, std::time::Duration::from_secs(24 * 3600))
            .unwrap(),
        1
    );
    assert_eq!(catalog.segment_levels().unwrap(), (0, 0, 1));
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    let snap = catalog.snapshot(&[ids[0].0]).unwrap();
    assert_eq!(snap.spans.len(), 2);
    catalog.delete_case(ids[0].0, [9u8; 16], "idem-1").unwrap();
    let hidden = catalog.snapshot(&[ids[0].0]).unwrap();
    assert_eq!(hidden.spans.len(), 1);
    assert_eq!(hidden.spans[0].trace_id, [8u8; 16]);
}

#[test]
fn one_level0_file_compacts_once_it_is_older_than_the_l1_age() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    let validated = sample_span_ids([9u8; 16], [4u8; 8]);
    catalog
        .accept(&scope, "demo", "", vec![validated.record], vec![], now())
        .unwrap();
    assert_eq!(catalog.seal_local().unwrap(), 1);
    assert_eq!(
        catalog
            .compact_l1_due(32, std::time::Duration::from_secs(15 * 60), None)
            .unwrap(),
        0
    );
    assert_eq!(catalog.segment_levels().unwrap(), (1, 0, 0));
    assert_eq!(
        catalog
            .compact_l1_due(32, std::time::Duration::ZERO, None)
            .unwrap(),
        1
    );
    assert_eq!(catalog.segment_levels().unwrap(), (0, 1, 0));
}

#[test]
fn an_evicted_cache_file_is_read_back_from_the_object_store() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    let store = object_store::memory::InMemory::new();
    for (trace, span_id) in [([9u8; 16], [4u8; 8]), ([8u8; 16], [5u8; 8])] {
        let validated = sample_span_ids(trace, span_id);
        catalog
            .accept(&scope, "demo", "", vec![validated.record], vec![], now())
            .unwrap();
        assert_eq!(catalog.publish_remote(&store, "shard-a").unwrap(), 1);
    }
    catalog.set_segment_cache(1, Some((Arc::new(store), "shard-a".into())));
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    let snap = catalog.snapshot(&[ids[0].0]).unwrap();
    assert_eq!(snap.spans.len(), 2);
    let cached = parquet_files(dir.path());
    assert_eq!(cached, 1, "the cache keeps the file just read");
    let again = catalog.snapshot(&[ids[0].0]).unwrap();
    assert_eq!(again.spans.len(), 2);
}

fn parquet_files(root: &std::path::Path) -> usize {
    let mut count = 0usize;
    let mut stack = vec![root.join("cache/segments")];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().and_then(|ext| ext.to_str()) == Some("parquet") {
                count += 1;
            }
        }
    }
    count
}

#[test]
fn a_closed_day_larger_than_the_l2_cap_becomes_several_files() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    for (trace, span_id) in [([9u8; 16], [4u8; 8]), ([8u8; 16], [5u8; 8])] {
        let validated = sample_span_ids(trace, span_id);
        catalog
            .accept(&scope, "demo", "", vec![validated.record], vec![], now())
            .unwrap();
        assert_eq!(catalog.seal_local().unwrap(), 1);
    }
    assert_eq!(catalog.compact_l1(2).unwrap(), 1);
    let outputs = catalog
            .compact_l2_bounded(u64::MAX, std::time::Duration::from_secs(24 * 3600), 1, 1, None)
        .unwrap();
    assert_eq!(outputs, 2);
    assert_eq!(catalog.segment_levels().unwrap(), (0, 0, 2));
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    let snap = catalog.snapshot(&[ids[0].0]).unwrap();
    assert_eq!(snap.spans.len(), 2);
}

#[test]
fn an_open_snapshot_keeps_published_inbox_rows() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    catalog
        .accept(&scope, "demo", "", vec![sample_span().record], vec![], now())
        .unwrap();
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    let (pin, snap) = catalog.open_read_snapshot(&[ids[0].0]).unwrap();
    assert_eq!(snap.spans.len(), 1);
    assert_eq!(catalog.seal_local().unwrap(), 1);
    assert_eq!(catalog.reclaim_published_inbox().unwrap(), 0);
    catalog.close_read_snapshot(pin);
    assert_eq!(catalog.reclaim_published_inbox().unwrap(), 1);
    assert_eq!(catalog.snapshot(&[ids[0].0]).unwrap().spans.len(), 1);
}

#[test]
fn an_expired_pin_allows_inbox_reclaim_and_chunks_still_return_every_span() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    catalog.set_pin_timeouts(std::time::Duration::from_nanos(0), std::time::Duration::from_secs(300));
    catalog.set_inbox_chunk(1);
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    catalog
        .accept(
            &scope,
            "demo",
            "",
            vec![
                sample_span_ids([9u8; 16], [4u8; 8]).record,
                sample_span_ids([8u8; 16], [5u8; 8]).record,
                sample_span_ids([7u8; 16], [6u8; 8]).record,
            ],
            vec![],
            now(),
        )
        .unwrap();
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    assert_eq!(catalog.snapshot(&[ids[0].0]).unwrap().spans.len(), 3);
    let (pin, _) = catalog.open_read_snapshot(&[ids[0].0]).unwrap();
    assert_eq!(catalog.seal_local().unwrap(), 1);
    assert_eq!(catalog.reclaim_published_inbox().unwrap(), 3);
    catalog.close_read_snapshot(pin);
    catalog.set_pin_timeouts(std::time::Duration::from_secs(3600), std::time::Duration::from_nanos(0));
    catalog
        .accept(&scope, "demo", "", vec![sample_span_ids([6u8; 16], [3u8; 8]).record], vec![], now())
        .unwrap();
    let (export_pin, export_snap) = catalog.open_export_snapshot(&[ids[0].0]).unwrap();
    assert!(export_snap.spans.len() >= 1);
    assert_eq!(catalog.seal_local().unwrap(), 1);
    assert_eq!(catalog.reclaim_published_inbox().unwrap(), 1);
    catalog.close_read_snapshot(export_pin);
}

#[test]
fn a_rate_card_is_attached_to_the_case_summary_and_minute_rollup() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    catalog
        .put_rate_card(&StoredRateCard {
            scope: [1; 16],
            provider: "openai".into(),
            model: "gpt-test".into(),
            currency: "USD".into(),
            version: "2026-01".into(),
            effective_from_ns: 0,
            input_per_million: "1.5".into(),
            output_per_million: "2".into(),
            cache_read_per_million: None,
            cache_write_per_million: None,
        })
        .unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    let mut validated = sample_span();
    let llm = validated.record.llm.as_mut().unwrap();
    llm.usage_status = "reported".into();
    llm.input_tokens = Some(1_000_000);
    llm.output_tokens = Some(0);
    catalog
        .accept(&scope, "demo", "", vec![validated.record], vec![], now())
        .unwrap();
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    let summary = catalog.case_summary(&ids[0].0, &[9u8; 16]).unwrap().unwrap();
    assert_eq!(summary.currency.as_deref(), Some("USD"));
    assert_eq!(summary.price_status, "known");
    assert_eq!(summary.priced_subtotal.as_deref(), Some("1.5"));
    assert_eq!(summary.input_tokens, 1_000_000);
    let snap = catalog.snapshot(&[ids[0].0]).unwrap();
    let minute = u32::try_from(snap.spans[0].start_ns / 60_000_000_000).unwrap();
    let rollup = catalog
        .minute_rollup(&ids[0].0, minute, "openai", "gpt-test", "")
        .unwrap()
        .unwrap();
    assert_eq!(rollup.llm_calls, 1);
    assert_eq!(rollup.input_known_n, 1);
    assert_eq!(rollup.output_known_n, 1);
    assert_eq!(rollup.latency_buckets.len(), infra_analytics::HISTOGRAM_BUCKETS);
    assert_eq!(rollup.latency_buckets.iter().sum::<u64>(), 1);
    assert_eq!(*rollup.latency_buckets.last().unwrap(), 0);
    catalog
        .put_rate_card(&StoredRateCard {
            scope: [2; 16],
            provider: "openai".into(),
            model: "other".into(),
            currency: "USD".into(),
            version: "hidden".into(),
            effective_from_ns: 0,
            input_per_million: "9".into(),
            output_per_million: "9".into(),
            cache_read_per_million: None,
            cache_write_per_million: None,
        })
        .unwrap();
    let listed = catalog.list_rate_cards(&[1; 16]).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].version, "2026-01");
    assert!(catalog.list_rate_cards(&[9; 16]).unwrap().is_empty());
}

#[test]
fn an_audit_receipt_is_listed_for_its_tenant() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let receipt = catalog.append_audit([1; 16], [3; 16], "retention", "30 7").unwrap();
    catalog.append_audit([2; 16], [4; 16], "retention", "hidden").unwrap();
    let listed = catalog.list_audit(&[1; 16], 10).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].seq, receipt.seq);
    assert_eq!(listed[0].kind, "retention");
    assert_eq!(listed[0].target, "30 7");
    assert!(catalog.append_audit([1; 16], [0; 16], "bad\nkind", "x").is_err());
}

#[test]
fn sealed_content_is_found_through_the_locator() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    let hash = [9u8; 16];
    let content = ContentRecord {
        namespace_id: [0; 16],
        content_id: [0; 16],
        hash,
        sha256: [4u8; 32],
        wire_schema_version: "0.2".into(),
        redaction_policy: "default-v1".into(),
        kind: "message".into(),
        byte_len: 2,
        body: Some("{}".into()),
        body_state: BodyState::Retained,
        first_accepted_seq: 0,
        first_accepted_ns: 0,
        expires_ns: 0,
    };
    let observation = ObservationRecord {
        namespace_id: [0; 16],
        content_id: [0; 16],
        hash,
        wire_schema_version: "0.2".into(),
        redaction_policy: "default-v1".into(),
        observation_id: [7u8; 32],
        accepted_seq: 0,
        received_ns: 0,
        service_name: "demo".into(),
        service_instance_id: "i1".into(),
        sdk_name: "aelio-python".into(),
        sdk_version: "0.2.0".into(),
        redacted: false,
        source_metadata: Vec::new(),
    };
    catalog
        .accept(&scope, "demo", "", vec![], vec![(content, observation)], now())
        .unwrap();
    assert_eq!(catalog.seal_local().unwrap(), 2);
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    let segment = catalog
        .content_segment(&ids[0].0, &hash, "0.2", "default-v1")
        .unwrap();
    assert!(segment.is_some());
    let found = catalog
        .find_content(&ids[0].0, &hash, "0.2", "default-v1")
        .unwrap()
        .unwrap();
    assert_eq!(found.body.as_deref(), Some("{}"));
    let content_file = parquet_under(&dir.path().join("cache/segments/contents_v1"));
    assert_eq!(bloom_may_contain(&content_file, &["hash"], &hash).unwrap(), Some(true));
    assert_eq!(bloom_may_contain(&content_file, &["hash"], &[1; 16]).unwrap(), Some(false));
    assert_eq!(catalog.reclaim_published_inbox().unwrap(), 2);
    drop(catalog);
    std::fs::remove_file(dir.path().join("index.redb")).unwrap();
    let restored = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    assert!(restored.content_segment(&ids[0].0, &hash, "0.2", "default-v1").unwrap().is_none());
    let found = restored
        .find_content(&ids[0].0, &hash, "0.2", "default-v1")
        .unwrap()
        .unwrap();
    assert_eq!(found.body.as_deref(), Some("{}"));
    assert!(restored.find_content(&ids[0].0, &[1; 16], "0.2", "default-v1").unwrap().is_none());
}

fn parquet_under(dir: &std::path::Path) -> std::path::PathBuf {
    fn walk(dir: &std::path::Path, found: &mut Option<std::path::PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            if found.is_some() {
                return;
            }
            let path = entry.path();
            if path.is_dir() {
                walk(&path, found);
            } else if path.extension().and_then(|ext| ext.to_str()) == Some("parquet") {
                *found = Some(path);
            }
        }
    }
    let mut found = None;
    walk(dir, &mut found);
    found.expect("parquet segment")
}

#[test]
fn object_store_publish_uploads_the_segment_and_advances_head() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    catalog
        .accept(&scope, "demo", "", vec![sample_span().record], vec![], now())
        .unwrap();
    let store = object_store::memory::InMemory::new();
    assert_eq!(catalog.publish_remote(&store, "shard-a").unwrap(), 1);
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    let snap = catalog.snapshot(&[ids[0].0]).unwrap();
    assert_eq!(snap.spans.len(), 1);
    assert_eq!(snap.spans[0].llm.as_ref().unwrap().request_model, "gpt-test");
    assert_eq!(catalog.publish_remote(&store, "shard-a").unwrap(), 0);
    assert!(!dir.path().join("journal/REMOTE_PREPARED.json").exists());
    let head = runtime_get(&store, "shard=shard-a/journal/HEAD.json").unwrap();
    let head_text = String::from_utf8(head).unwrap();
    assert!(head_text.contains("\"recovery_seq\":3"), "{head_text}");
    let local = std::fs::read_dir(dir.path().join("cache/segments/spans_v1"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let day = local.file_name().unwrap().to_string_lossy().to_string();
    let file = std::fs::read_dir(&local).unwrap().next().unwrap().unwrap().path();
    let name = file.file_name().unwrap().to_string_lossy().to_string();
    let remote = runtime_get(
        &store,
        &format!("shard=shard-a/spans_v1/day={day}/{name}"),
    )
    .unwrap();
    assert_eq!(remote, std::fs::read(file).unwrap());
    std::fs::remove_dir_all(dir.path().join("cache")).unwrap();
    std::fs::remove_file(dir.path().join("index.redb")).unwrap();
    drop(catalog);
    let reopened = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    assert_eq!(reopened.hydrate_cache(&store, "shard-a").unwrap(), 1);
    let again = reopened.snapshot(&[ids[0].0]).unwrap();
    assert_eq!(again.spans.len(), 1);
    assert_eq!(again.spans[0].llm.as_ref().unwrap().request_model, "gpt-test");
}

#[test]
fn a_remote_head_is_replayed_when_the_local_commit_did_not_finish() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    catalog
        .accept(&scope, "demo", "", vec![sample_span().record], vec![], now())
        .unwrap();
    let store = object_store::memory::InMemory::new();
    assert_eq!(catalog.stage_remote_commit(&store, "shard-a").unwrap(), 1);
    assert_eq!(catalog.read_u64_meta("catalog_generation").unwrap(), 0);
    assert!(dir.path().join("journal/REMOTE_PREPARED.json").is_file());
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    assert_eq!(catalog.snapshot(&[ids[0].0]).unwrap().spans.len(), 1);
    assert_eq!(catalog.publish_remote(&store, "shard-a").unwrap(), 0);
    assert!(catalog.read_u64_meta("catalog_generation").unwrap() >= 1);
    assert!(!dir.path().join("journal/REMOTE_PREPARED.json").exists());
    let snap = catalog.snapshot(&[ids[0].0]).unwrap();
    assert_eq!(snap.spans.len(), 1);
    assert_eq!(snap.spans[0].llm.as_ref().unwrap().request_model, "gpt-test");
    assert_eq!(catalog.seal_local().unwrap(), 0);
}

#[test]
fn backup_restore_reopens_the_sealed_span() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    catalog
        .accept(&scope, "demo", "", vec![sample_span().record], vec![], now())
        .unwrap();
    assert!(catalog.migration_preflight().is_err());
    assert_eq!(catalog.seal_local().unwrap(), 1);
    let backup = tempfile::tempdir().unwrap();
    catalog.backup_catalog(backup.path()).unwrap();
    assert!(backup.path().join("COMPLETE").is_file());
    let sample = catalog.sample_ops().unwrap();
    assert!(sample.inbox_bytes > 0 || sample.recovery_committed_ns.is_some());
    assert!(sample.backup_completed_ns.is_some());
    let recorded = catalog.latest_backup().unwrap().expect("backup row");
    assert_eq!(recorded.state, "complete");
    assert_eq!(recorded.object_key, backup.path().to_string_lossy());
    assert_eq!(recorded.accepted_seq, catalog.read_u64_meta("accepted_seq").unwrap());
    assert!(recorded.completed_ns >= recorded.started_ns);
    assert!(sample.disk_free_ratio.unwrap() > 0.0);
    assert!(sample.disk_free_ratio.unwrap() <= 1.0);
    assert_eq!(sample.index_lag_generations, 0);
    assert!(catalog.migration_preflight().unwrap().backup_id == recorded.backup_id);
    let (pin, _) = catalog.open_read_snapshot(&[]).unwrap();
    assert!(catalog.sample_ops().unwrap().oldest_snapshot_ns.is_some());
    catalog.close_read_snapshot(pin);
    assert!(backup.path().join("journal/HEAD.json").is_file());
    let cursor = catalog.cursor_key().unwrap();
    drop(catalog);
    let restored_dir = tempfile::tempdir().unwrap();
    let restored = Catalog::restore_from(
        backup.path(),
        restored_dir.path(),
        3,
        std::time::Duration::from_secs(7 * 86400),
    )
    .unwrap();
    assert_ne!(restored.cursor_key().unwrap(), cursor);
    let ids = restored.list_namespace_ids(&[1u8; 16]).unwrap();
    let snap = restored.snapshot(&[ids[0].0]).unwrap();
    assert_eq!(snap.spans.len(), 1);
    assert_eq!(snap.spans[0].llm.as_ref().unwrap().request_model, "gpt-test");
    let incomplete = tempfile::tempdir().unwrap();
    match Catalog::restore_from(
        incomplete.path(),
        &incomplete.path().join("dest"),
        3,
        std::time::Duration::from_secs(7 * 86400),
    ) {
        Err(infra_storage::StoreError::Corrupt(_)) => {}
        Err(err) => panic!("expected incomplete backup to fail closed, got {err}"),
        Ok(_) => panic!("expected incomplete backup to fail closed"),
    }
}

#[test]
fn a_revoked_or_expired_key_stops_authenticating() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, key_id) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    assert!(catalog.authenticate(&token).is_ok());
    catalog.set_key_expiry(&[1u8; 16], &key_id, 1).unwrap();
    assert!(catalog.authenticate(&token).is_err());
    catalog.set_key_expiry(&[1u8; 16], &key_id, u64::MAX).unwrap();
    assert!(catalog.authenticate(&token).is_ok());
    assert!(catalog.revoke_key(&[9u8; 16], &key_id).is_err());
    catalog.revoke_key(&[1u8; 16], &key_id).unwrap();
    assert!(catalog.authenticate(&token).is_err());
    let listed = catalog.list_keys(&[1u8; 16]).unwrap();
    assert_eq!(listed[0].status, "revoked");
    catalog.revoke_key(&[1u8; 16], &key_id).unwrap();
}

#[test]
fn a_second_host_key_keeps_the_tenant_and_content_can_read() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let first = catalog.provision_host_key(1).unwrap();
    let second = catalog.provision_host_key(3).unwrap();
    let admin = catalog.provision_host_key(4).unwrap();
    assert_eq!(first.tenant, second.tenant);
    assert_eq!(first.project, second.project);
    assert_eq!(first.tenant, admin.tenant);
    assert_eq!(second.roles, vec!["read".to_string(), "content".to_string()]);
    assert_eq!(admin.roles, vec!["read".to_string(), "admin".to_string()]);
    catalog.authenticate(&first.token).unwrap();
    catalog.authenticate(&second.token).unwrap();
    assert!(catalog.provision_host_key(9).is_err());
}

#[test]
fn key_secrets_are_32_random_bytes_and_cursor_keys_differ() {
    let mut secrets = Vec::new();
    for _ in 0..16 {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
        let (token, _) = catalog
            .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
            .unwrap();
        catalog.authenticate(&token).unwrap();
        let encoded = token.split_once('.').unwrap().1;
        let secret = decode_b64url(encoded);
        assert_eq!(secret.len(), 32);
        secrets.push(secret);
        assert_eq!(catalog.cursor_key().unwrap().len(), 32);
    }
    assert!(secrets.iter().any(|secret| {
        secret[6] & 0xf0 != 0x70 || secret[22] & 0xf0 != 0x70
    }));
    let left = tempfile::tempdir().unwrap();
    let right = tempfile::tempdir().unwrap();
    let one = Catalog::open(left.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let two = Catalog::open(right.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    assert_ne!(one.cursor_key().unwrap(), two.cursor_key().unwrap());
}

fn decode_b64url(text: &str) -> Vec<u8> {
    const T: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = Vec::new();
    let mut acc = 0u32;
    let mut bits = 0;
    for byte in text.bytes() {
        let value = T.iter().position(|item| *item == byte).unwrap() as u32;
        acc = (acc << 6) | value;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    out
}

fn content_pair(hash: [u8; 16], observation: [u8; 32]) -> (ContentRecord, ObservationRecord) {
    (
        ContentRecord {
            namespace_id: [0; 16],
            content_id: [0; 16],
            hash,
            sha256: [hash[0]; 32],
            wire_schema_version: "0.2".into(),
            redaction_policy: "default-v1".into(),
            kind: "message".into(),
            byte_len: 2,
            body: Some("{}".into()),
            body_state: BodyState::Retained,
            first_accepted_seq: 0,
            first_accepted_ns: 0,
            expires_ns: 0,
        },
        ObservationRecord {
            namespace_id: [0; 16],
            content_id: [0; 16],
            hash,
            wire_schema_version: "0.2".into(),
            redaction_policy: "default-v1".into(),
            observation_id: observation,
            accepted_seq: 0,
            received_ns: 0,
            service_name: "demo".into(),
            service_instance_id: "i1".into(),
            sdk_name: "aelio-python".into(),
            sdk_version: "0.2.0".into(),
            redacted: false,
            source_metadata: Vec::new(),
        },
    )
}

#[test]
fn retention_changes_new_content_expiry_and_hides_old_spans() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    let started = now();
    catalog
        .accept(
            &scope,
            "demo",
            "",
            vec![],
            vec![content_pair([9u8; 16], [7u8; 32])],
            started,
        )
        .unwrap();
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    let first = catalog.snapshot(&[ids[0].0]).unwrap().contents;
    let day = 86_400 * 1_000_000_000;
    assert!(first[0].expires_ns >= started + 7 * day - day);
    assert!(first[0].expires_ns <= started + 7 * day + day);
    assert!(catalog.set_retention(0, 1).is_err());
    assert_eq!(catalog.set_retention(1, 1).unwrap(), 2);
    let later = now();
    catalog
        .accept(
            &scope,
            "demo",
            "",
            vec![],
            vec![content_pair([8u8; 16], [8u8; 32])],
            later,
        )
        .unwrap();
    let contents = catalog.snapshot(&[ids[0].0]).unwrap().contents;
    let second = contents.iter().find(|item| item.hash == [8u8; 16]).unwrap();
    assert!(second.expires_ns >= later + day - day / 24);
    assert!(second.expires_ns <= later + day + day / 24);
    let mut old = sample_span_ids([7u8; 16], [7u8; 8]).record;
    old.start_ns = started.saturating_sub(3 * day);
    old.end_ns = old.start_ns + 1_000;
    let recent = sample_span_ids([6u8; 16], [6u8; 8]).record;
    catalog
        .accept(&scope, "demo", "", vec![old, recent], vec![], now())
        .unwrap();
    assert!(catalog.spans_for_case(&ids[0].0, &[7u8; 16]).unwrap().is_empty());
    assert_eq!(catalog.spans_for_case(&ids[0].0, &[6u8; 16]).unwrap().len(), 1);
}

#[test]
fn purge_rewrites_an_expired_body_into_a_marker() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    catalog
        .accept(&scope, "demo", "", vec![], vec![content_pair([9u8; 16], [7u8; 32])], now())
        .unwrap();
    assert_eq!(catalog.seal_local().unwrap(), 2);
    assert_eq!(catalog.reclaim_published_inbox().unwrap(), 2);
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    let before = catalog
        .find_content(&ids[0].0, &[9u8; 16], "0.2", "default-v1")
        .unwrap()
        .unwrap();
    assert_eq!(before.body.as_deref(), Some("{}"));
    assert_eq!(catalog.purge_expired_bodies(before.expires_ns - 1).unwrap(), 0);
    assert_eq!(catalog.purge_expired_bodies(before.expires_ns).unwrap(), 1);
    let after = catalog
        .find_content(&ids[0].0, &[9u8; 16], "0.2", "default-v1")
        .unwrap()
        .unwrap();
    assert!(after.body.is_none());
    assert_eq!(after.body_state, BodyState::Expired);
    assert_eq!(after.sha256, before.sha256);
    assert_eq!(after.hash, before.hash);
    assert_eq!(after.first_accepted_ns, before.first_accepted_ns);
    assert_eq!(after.expires_ns, before.expires_ns);
    assert!(catalog.content_segment(&ids[0].0, &[9u8; 16], "0.2", "default-v1").unwrap().is_some());
    assert_eq!(catalog.purge_expired_bodies(before.expires_ns).unwrap(), 0);
    assert_eq!(catalog.gc_unreferenced_markers(before.expires_ns).unwrap(), 1);
    assert!(catalog
        .find_content(&ids[0].0, &[9u8; 16], "0.2", "default-v1")
        .unwrap()
        .is_none());
    catalog
        .accept(&scope, "demo", "", vec![], vec![content_pair([9u8; 16], [7u8; 32])], now())
        .unwrap();
    let renewed = catalog
        .find_content(&ids[0].0, &[9u8; 16], "0.2", "default-v1")
        .unwrap()
        .unwrap();
    assert_eq!(renewed.body.as_deref(), Some("{}"));
    assert!(renewed.first_accepted_ns > before.first_accepted_ns);
}

#[test]
fn a_referenced_marker_stays_until_the_span_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    let mut span = sample_span().record;
    span.llm.as_mut().unwrap().input_hashes = vec![[9u8; 16]];
    catalog
        .accept(
            &scope,
            "demo",
            "",
            vec![span],
            vec![content_pair([9u8; 16], [8u8; 32])],
            now(),
        )
        .unwrap();
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    let before = catalog
        .find_content(&ids[0].0, &[9u8; 16], "0.2", "default-v1")
        .unwrap()
        .unwrap();
    assert_eq!(catalog.purge_expired_bodies(before.expires_ns).unwrap(), 1);
    assert_eq!(catalog.gc_unreferenced_markers(before.expires_ns).unwrap(), 0);
    let kept = catalog
        .find_content(&ids[0].0, &[9u8; 16], "0.2", "default-v1")
        .unwrap()
        .unwrap();
    assert!(kept.body.is_none());
    assert_eq!(kept.body_state, BodyState::Expired);
}

#[test]
fn deletion_removes_the_span_from_the_sealed_file() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    let deleted = sample_span_ids([9u8; 16], [4u8; 8]).record;
    let kept = sample_span_ids([8u8; 16], [5u8; 8]).record;
    catalog
        .accept(&scope, "demo", "", vec![deleted.clone(), kept], vec![], now())
        .unwrap();
    assert_eq!(catalog.seal_local().unwrap(), 1);
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    catalog.delete_case(ids[0].0, [9u8; 16], "idem-erase").unwrap();
    let traces = catalog.published_span_traces().unwrap();
    assert!(traces.contains(&[8u8; 16]));
    assert!(!traces.contains(&[9u8; 16]));
    assert!(catalog.spans_for_case(&ids[0].0, &[9u8; 16]).unwrap().is_empty());
    assert_eq!(catalog.spans_for_case(&ids[0].0, &[8u8; 16]).unwrap().len(), 1);
    assert_eq!(catalog.inbox_rows().unwrap().0, 1);
    let again = catalog
        .accept(
            &scope,
            "demo",
            "",
            vec![deleted],
            vec![],
            now(),
        )
        .unwrap();
    assert_eq!(again.duplicate_spans, 1);
    assert!(!catalog.published_span_traces().unwrap().contains(&[9u8; 16]));
    assert_eq!(catalog.purge_deleted_spans().unwrap(), 0);
}

#[test]
fn an_expired_span_day_is_retired_and_a_current_day_stays() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    let recent = sample_span_ids([6u8; 16], [6u8; 8]).record;
    catalog
        .accept(&scope, "demo", "", vec![recent], vec![], now())
        .unwrap();
    assert_eq!(catalog.seal_local().unwrap(), 1);
    assert_eq!(catalog.drop_expired_span_days(now()).unwrap(), 0);
    assert!(catalog.published_span_traces().unwrap().contains(&[6u8; 16]));
    catalog.set_retention(1, 1).unwrap();
    let day = 86_400 * 1_000_000_000;
    let mut old = sample_span_ids([7u8; 16], [7u8; 8]).record;
    old.start_ns = now().saturating_sub(3 * day);
    old.end_ns = old.start_ns + 1_000;
    catalog
        .accept(&scope, "demo", "", vec![old], vec![], now())
        .unwrap();
    assert_eq!(catalog.seal_local().unwrap(), 1);
    assert!(catalog.drop_expired_span_days(now()).unwrap() >= 1);
    let traces = catalog.published_span_traces().unwrap();
    assert!(traces.contains(&[6u8; 16]));
    assert!(!traces.contains(&[7u8; 16]));
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    assert_eq!(catalog.spans_for_case(&ids[0].0, &[6u8; 16]).unwrap().len(), 1);
    assert!(catalog.spans_for_case(&ids[0].0, &[7u8; 16]).unwrap().is_empty());
    assert_eq!(catalog.drop_expired_span_days(now()).unwrap(), 0);
}

#[test]
fn a_sealed_body_keeps_its_first_acceptance_after_the_identity_window() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 1, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    let started = now();
    catalog
        .accept(
            &scope,
            "demo",
            "",
            vec![],
            vec![content_pair([9u8; 16], [7u8; 32])],
            started,
        )
        .unwrap();
    assert_eq!(catalog.seal_local().unwrap(), 2);
    assert_eq!(catalog.reclaim_published_inbox().unwrap(), 2);
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    let before = catalog
        .find_content(&ids[0].0, &[9u8; 16], "0.2", "default-v1")
        .unwrap()
        .unwrap();
    let later = started + 2 * 86_400 * 1_000_000_000;
    let renewed = catalog
        .accept(
            &scope,
            "demo",
            "",
            vec![],
            vec![content_pair([9u8; 16], [8u8; 32])],
            later,
        )
        .unwrap();
    assert!(matches!(renewed.contents[0], RecordOutcome::Accepted));
    let after = catalog
        .find_content(&ids[0].0, &[9u8; 16], "0.2", "default-v1")
        .unwrap()
        .unwrap();
    assert_eq!(after.first_accepted_ns, before.first_accepted_ns);
    assert_eq!(after.expires_ns, before.expires_ns);
    assert_eq!(after.body.as_deref(), Some("{}"));
    let mut conflict = content_pair([9u8; 16], [6u8; 32]);
    conflict.0.sha256 = [3u8; 32];
    let rejected = catalog
        .accept(&scope, "demo", "", vec![], vec![conflict], later)
        .unwrap();
    assert!(matches!(
        rejected.contents[0],
        RecordOutcome::Rejected(RejectCode::ContentConflict)
    ));
}

#[test]
fn replay_restores_the_namespace_rate_card_and_retention() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    catalog
        .accept(&scope, "demo", "prod", vec![sample_span().record], vec![], now())
        .unwrap();
    catalog
        .put_rate_card(&StoredRateCard {
            scope: [1; 16],
            provider: "openai".into(),
            model: "gpt-test".into(),
            currency: "USD".into(),
            version: "2026-01".into(),
            effective_from_ns: 0,
            input_per_million: "1.5".into(),
            output_per_million: "2".into(),
            cache_read_per_million: None,
            cache_write_per_million: None,
        })
        .unwrap();
    assert_eq!(catalog.set_retention(9, 4).unwrap(), 2);
    let source_ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    assert_eq!(source_ids.len(), 1);
    let journal = std::fs::read_dir(dir.path().join("journal/operations")).unwrap();
    let mut saw_namespace = false;
    let mut saw_rate = false;
    for entry in journal.flatten() {
        let text = std::fs::read_to_string(entry.path()).unwrap();
        assert!(!text.contains("secret"), "{text}");
        if text.contains("\"kind\":\"namespace\"") {
            saw_namespace = true;
            assert!(text.contains("demo"), "{text}");
            assert!(text.contains("prod"), "{text}");
        }
        if text.contains("\"kind\":\"rate_card\"") {
            saw_rate = true;
            assert!(text.contains("1.5"), "{text}");
        }
    }
    assert!(saw_namespace);
    assert!(saw_rate);
    let reserved = catalog.read_u64_meta("seq_reserved_until").unwrap();
    assert!(reserved >= 1_000_000, "{reserved}");
    let restored_dir = tempfile::tempdir().unwrap();
    let restored = Catalog::open(
        restored_dir.path(),
        true,
        3,
        std::time::Duration::from_secs(7 * 86400),
    )
    .unwrap();
    assert_eq!(restored.replay_control_journal(dir.path()).unwrap(), 4);
    assert_eq!(restored.replay_control_journal(dir.path()).unwrap(), 0);
    assert_eq!(restored.read_u64_meta("seq_reserved_until").unwrap(), reserved);
    assert_eq!(restored.read_u64_meta("next_seq").unwrap(), reserved);
    let ids = restored.list_namespace_ids(&[1u8; 16]).unwrap();
    assert_eq!(ids.len(), 1);
    assert_eq!(ids[0].0, source_ids[0].0);
    assert_eq!(ids[0].1.service, "demo");
    assert_eq!(ids[0].1.environment, "prod");
    let card = restored
        .find_rate_card(&[1; 16], "openai", "gpt-test", now())
        .unwrap()
        .unwrap();
    assert_eq!(card.input_per_million, "1.5");
    assert_eq!(card.currency, "USD");
    let retention = restored.retention().unwrap();
    assert_eq!(retention.facts_days, 9);
    assert_eq!(retention.content_days, 4);
    assert_eq!(retention.policy_epoch, 2);
}

#[test]
fn a_group_shares_one_watermark_and_skips_a_backwards_clock() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    let stamped = now();
    let results = catalog
        .accept_group(vec![
            IngestBatch {
                scope: scope.clone(),
                service: "demo".into(),
                environment: String::new(),
                spans: vec![sample_span_ids([9u8; 16], [4u8; 8]).record],
                contents: vec![],
                now: stamped,
            },
            IngestBatch {
                scope: scope.clone(),
                service: "demo".into(),
                environment: String::new(),
                spans: vec![sample_span_ids([8u8; 16], [5u8; 8]).record],
                contents: vec![],
                now: stamped,
            },
        ])
        .unwrap();
    let first = results[0].as_ref().unwrap();
    let second = results[1].as_ref().unwrap();
    assert_eq!(first.accepted_watermark, second.accepted_watermark);
    assert_eq!(first.new_spans, 1);
    let mixed = catalog
        .accept_group(vec![
            IngestBatch {
                scope: scope.clone(),
                service: "demo".into(),
                environment: String::new(),
                spans: vec![sample_span_ids([7u8; 16], [6u8; 8]).record],
                contents: vec![],
                now: 1,
            },
            IngestBatch {
                scope: scope.clone(),
                service: "demo".into(),
                environment: String::new(),
                spans: vec![sample_span_ids([6u8; 16], [3u8; 8]).record],
                contents: vec![],
                now: stamped,
            },
        ])
        .unwrap();
    assert!(mixed[0].is_err());
    assert!(mixed[1].is_ok());
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    assert_eq!(catalog.snapshot(&[ids[0].0]).unwrap().spans.len(), 3);
}

#[test]
fn a_rollup_total_matches_the_raw_llm_spans() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    catalog
        .accept(&scope, "demo", "", vec![sample_span().record], vec![], now())
        .unwrap();
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    let snap = catalog.snapshot(&[ids[0].0]).unwrap();
    let raw = snap
        .spans
        .iter()
        .filter(|span| span.span_kind == "llm")
        .count() as u64;
    assert_eq!(catalog.exact_llm_calls(&snap, &ids[0].0).unwrap(), raw);
    assert_eq!(raw, 1);
}

#[test]
fn a_revoked_key_is_rejected_inside_accept() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(
        dir.path(),
        true,
        3,
        std::time::Duration::from_secs(7 * 86400),
    )
    .unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    catalog
        .accept(
            &scope,
            "demo",
            "",
            vec![sample_span().record.clone()],
            vec![],
            now(),
        )
        .unwrap();
    catalog.revoke_key(&scope.tenant, &scope.key_id).unwrap();
    let err = catalog
        .accept(&scope, "demo", "", vec![sample_span().record], vec![], now())
        .unwrap_err();
    assert!(matches!(err, StoreError::Revoked), "{err}");
}

#[test]
fn a_flush_job_keeps_its_membership_until_seal() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(
        dir.path(),
        true,
        3,
        std::time::Duration::from_secs(7 * 86400),
    )
    .unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    catalog
        .accept(&scope, "demo", "", vec![sample_span().record], vec![], now())
        .unwrap();
    let seq = catalog.read_u64_meta("accepted_seq").unwrap();
    let opened = catalog.open_flush_job(1, seq, seq).unwrap();
    assert_eq!(opened.state, "active");
    assert_eq!(opened.attempt, 1);
    let again = catalog.open_flush_job(1, seq, seq.saturating_add(10)).unwrap();
    assert_eq!(again.job_id, opened.job_id);
    assert_eq!(again.seq_hi, seq);
    assert_eq!(catalog.seal_local().unwrap(), 1);
    let jobs = catalog.list_flush_jobs().unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].job_id, opened.job_id);
    assert_eq!(jobs[0].state, "complete");
    assert_eq!(jobs[0].attempt, 2);
    assert_eq!(jobs[0].seq_lo, seq);
    assert_eq!(jobs[0].seq_hi, seq);
    assert_eq!(jobs[0].outputs.len(), 1);
    assert_eq!(catalog.seal_local().unwrap(), 0);
    assert_eq!(catalog.list_flush_jobs().unwrap().len(), 1);
}

#[test]
fn a_compaction_job_keeps_its_input_set() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(
        dir.path(),
        true,
        3,
        std::time::Duration::from_secs(7 * 86400),
    )
    .unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    for (trace, span_id) in [([9u8; 16], [4u8; 8]), ([8u8; 16], [5u8; 8])] {
        catalog
            .accept(
                &scope,
                "demo",
                "",
                vec![sample_span_ids(trace, span_id).record],
                vec![],
                now(),
            )
            .unwrap();
        assert_eq!(catalog.seal_local().unwrap(), 1);
    }
    let mut inputs: Vec<[u8; 16]> = catalog
        .list_flush_jobs()
        .unwrap()
        .into_iter()
        .flat_map(|job| job.outputs)
        .collect();
    inputs.sort();
    assert_eq!(inputs.len(), 2);
    let opened = catalog.open_compaction_job(&inputs).unwrap();
    assert_eq!(opened.state, "active");
    assert_eq!(opened.attempt, 1);
    assert_eq!(opened.inputs, inputs);
    let mut wider = inputs.clone();
    wider.push([7u8; 16]);
    let again = catalog.open_compaction_job(&wider).unwrap();
    assert_eq!(again.job_id, opened.job_id);
    assert_eq!(again.inputs, inputs);
    assert_eq!(again.attempt, 1);
    assert_eq!(catalog.compact_l1(2).unwrap(), 1);
    let jobs = catalog.list_compaction_jobs().unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].job_id, opened.job_id);
    assert_eq!(jobs[0].state, "complete");
    assert_eq!(jobs[0].attempt, 2);
    assert_eq!(jobs[0].inputs, inputs);
    assert_eq!(jobs[0].outputs.len(), 1);
    assert_eq!(catalog.segment_levels().unwrap(), (0, 1, 0));
}

#[test]
fn a_derived_job_keeps_the_target_until_the_output_covers_it() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(
        dir.path(),
        true,
        3,
        std::time::Duration::from_secs(7 * 86400),
    )
    .unwrap();
    let scope = [4u8; 8];
    catalog.enqueue_derived(2, &scope, 5).unwrap();
    catalog.enqueue_derived(2, &scope, 3).unwrap();
    let job = catalog.derived_job(2, &scope).unwrap().unwrap();
    assert_eq!(job.target_seq, 5);
    assert_eq!(job.status, "queued");
    let claim = catalog.claim_derived(2, &scope, 10, 100, 2).unwrap().unwrap();
    assert_eq!(claim.attempt, 1);
    assert_eq!(claim.target_seq, 5);
    assert!(catalog.claim_derived(2, &scope, 20, 100, 2).unwrap().is_none());
    let renewed = catalog.claim_derived(2, &scope, 110, 100, 2).unwrap().unwrap();
    assert_eq!(renewed.attempt, 2);
    assert!(catalog.claim_derived(2, &scope, 210, 100, 2).unwrap().is_none());
    let saturated = catalog.derived_job(2, &scope).unwrap().unwrap();
    assert_eq!(saturated.status, "failed");
    assert_eq!(saturated.safe_error, "retry saturation");
    catalog.finish_derived(2, &scope, 2, 5).unwrap();
    assert_eq!(catalog.derived_job(2, &scope).unwrap().unwrap().status, "failed");
    catalog.enqueue_derived(2, &scope, 9).unwrap();
    let claim = catalog.claim_derived(2, &scope, 300, 100, 2).unwrap().unwrap();
    catalog.finish_derived(2, &scope, claim.attempt, 5).unwrap();
    assert_eq!(catalog.derived_job(2, &scope).unwrap().unwrap().status, "queued");
    assert_eq!(catalog.derived_job(2, &scope).unwrap().unwrap().target_seq, 9);
    let claim = catalog.claim_derived(2, &scope, 400, 100, 2).unwrap().unwrap();
    catalog.finish_derived(2, &scope, claim.attempt, 9).unwrap();
    assert_eq!(catalog.derived_job(2, &scope).unwrap().unwrap().status, "complete");
    catalog.cancel_derived(2, &scope).unwrap();
    assert_eq!(catalog.derived_job(2, &scope).unwrap().unwrap().status, "complete");
    catalog.enqueue_derived(2, &scope, 10).unwrap();
    catalog.cancel_derived(2, &scope).unwrap();
    assert!(catalog.claim_derived(2, &scope, 500, 100, 2).unwrap().is_none());
    assert_eq!(catalog.derived_job(2, &scope).unwrap().unwrap().status, "cancelled");
}

#[test]
fn a_segment_day_index_follows_seal_and_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(
        dir.path(),
        true,
        3,
        std::time::Duration::from_secs(7 * 86400),
    )
    .unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    for (trace, span_id) in [([9u8; 16], [4u8; 8]), ([8u8; 16], [5u8; 8])] {
        catalog
            .accept(
                &scope,
                "demo",
                "",
                vec![sample_span_ids(trace, span_id).record],
                vec![],
                now(),
            )
            .unwrap();
        assert_eq!(catalog.seal_local().unwrap(), 1);
    }
    let sealed = catalog.segment_day_index(1).unwrap();
    assert_eq!(sealed.len(), 2);
    assert_eq!(sealed[0].0, sealed[1].0);
    assert_eq!(catalog.compact_l1(2).unwrap(), 1);
    let compacted = catalog.segment_day_index(1).unwrap();
    assert_eq!(compacted.len(), 1);
    assert_eq!(compacted[0].0, sealed[0].0);
    assert!(sealed.iter().all(|(_, id)| *id != compacted[0].1));
}

#[test]
fn a_sequence_reserve_is_committed_before_it_is_reused() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let store = object_store::memory::InMemory::new();
    catalog.set_segment_cache(0, Some((Arc::new(store.clone()), "shard-a".into())));
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    catalog
        .accept(&scope, "demo", "", vec![sample_span().record], vec![], now())
        .unwrap();
    let reserved = catalog.read_u64_meta("seq_reserved_until").unwrap();
    assert!(reserved >= 1_000_000, "{reserved}");
    let head = runtime_get(&store, "shard=shard-a/journal/HEAD.json").unwrap();
    let head = String::from_utf8(head).unwrap();
    assert!(head.contains("operation_id"), "{head}");
    let fresh_dir = tempfile::tempdir().unwrap();
    let fresh = Catalog::open(
        fresh_dir.path(),
        true,
        3,
        std::time::Duration::from_secs(7 * 86400),
    )
    .unwrap();
    assert!(fresh.replay_control_journal(dir.path()).unwrap() >= 1);
    assert_eq!(fresh.read_u64_meta("seq_reserved_until").unwrap(), reserved);
    assert_eq!(fresh.read_u64_meta("next_seq").unwrap(), reserved);
    assert_eq!(fresh.replay_control_journal(dir.path()).unwrap(), 0);
}

#[test]
fn restore_rejects_a_symlink_in_the_backup() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let backup = tempfile::tempdir().unwrap();
    catalog.backup_catalog(backup.path()).unwrap();
    let cache = backup.path().join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    std::os::unix::fs::symlink("/etc/hostname", cache.join("escape")).unwrap();
    let dest = tempfile::tempdir().unwrap();
    let err = match Catalog::restore_from(
        backup.path(),
        dest.path(),
        3,
        std::time::Duration::from_secs(7 * 86400),
    ) {
        Ok(_) => panic!("symlink backup restored"),
        Err(err) => err,
    };
    assert!(matches!(err, StoreError::Other(_)), "{err}");
    assert!(!dest.path().join("catalog.redb").exists());
}

#[test]
fn a_deletion_stays_on_the_committed_journal() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(7 * 86400)).unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    catalog
        .accept(&scope, "demo", "", vec![sample_span().record], vec![], now())
        .unwrap();
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    let epoch = catalog.delete_case(ids[0].0, [9u8; 16], "idem-replay").unwrap();
    assert_eq!(catalog.delete_case(ids[0].0, [9u8; 16], "idem-replay").unwrap(), epoch);
    assert!(catalog.delete_case(ids[0].0, [9u8; 16], "").is_err());
    assert!(catalog.case_deleted(&ids[0].0, &[9u8; 16]).unwrap());
    assert!(catalog.snapshot(&[ids[0].0]).unwrap().spans.is_empty());
    let fresh_dir = tempfile::tempdir().unwrap();
    let fresh = Catalog::open(
        fresh_dir.path(),
        true,
        3,
        std::time::Duration::from_secs(7 * 86400),
    )
    .unwrap();
    assert!(fresh.replay_control_journal(dir.path()).unwrap() >= 1);
    assert!(fresh.case_deleted(&ids[0].0, &[9u8; 16]).unwrap());
    assert_eq!(fresh.read_u64_meta("deletion_epoch").unwrap(), epoch);
    assert_eq!(fresh.replay_control_journal(dir.path()).unwrap(), 0);
}

#[test]
fn a_checksum_mismatch_is_quarantined_and_the_snapshot_fails() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(
        dir.path(),
        true,
        3,
        std::time::Duration::from_secs(7 * 86400),
    )
    .unwrap();
    let (token, _) = catalog
        .provision_key(1, [1u8; 16], [2u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&token).unwrap();
    catalog
        .accept(&scope, "demo", "", vec![sample_span().record], vec![], now())
        .unwrap();
    assert_eq!(catalog.seal_local().unwrap(), 1);
    let first = catalog.scrub_segments(1, 4, 0).unwrap();
    assert_eq!(first.checked, 1);
    assert_eq!(first.quarantined, 0);
    let quiet = catalog.scrub_segments(2, 4, u64::MAX).unwrap();
    assert_eq!(quiet.checked, 0);
    let file = walk_parquet(dir.path());
    let mut bytes = std::fs::read(&file).unwrap();
    bytes[0] ^= 0xff;
    std::fs::write(&file, bytes).unwrap();
    let failed = catalog.scrub_segments(3, 4, 0).unwrap();
    assert_eq!(failed.checked, 1);
    assert_eq!(failed.quarantined, 1);
    let ids = catalog.list_namespace_ids(&[1u8; 16]).unwrap();
    let err = catalog.snapshot(&[ids[0].0]).unwrap_err();
    assert!(matches!(err, infra_storage::StoreError::Integrity(_)), "{err}");
}

fn walk_parquet(root: &std::path::Path) -> std::path::PathBuf {
    for entry in walkdir_files(root) {
        if entry.extension().and_then(|ext| ext.to_str()) == Some("parquet") {
            return entry;
        }
    }
    panic!("sealed parquet file");
}

fn walkdir_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                out.push(path);
            }
        }
    }
    out
}

fn runtime_get(store: &object_store::memory::InMemory, key: &str) -> Result<Vec<u8>, String> {
    let path = object_store::path::Path::parse(key).map_err(|err| err.to_string())?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|err| err.to_string())?;
    runtime
        .block_on(async {
            use object_store::ObjectStoreExt;
            let got = store.get(&path).await.map_err(|err| err.to_string())?;
            got.bytes().await.map_err(|err| err.to_string())
        })
        .map(|bytes| bytes.to_vec())
}
