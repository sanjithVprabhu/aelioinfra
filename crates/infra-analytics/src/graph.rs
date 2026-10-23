use std::collections::{HashMap, HashSet};

use infra_model::SpanRecord;
use serde::Serialize;

pub const ALGORITHM_VERSION: &str = "evidence-graph/v2";

#[derive(Clone, Debug, Serialize)]
pub struct GraphNode {
    pub id: String,
    pub kind: String,
    pub label: String,
    pub span_id: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct GraphEdge {
    pub source: String,
    pub target: String,
    pub relation: String,
    pub provenance: String,
    pub confidence: f64,
    pub evidence: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ObservationGraph {
    pub nodes: Vec<GraphNode>,
    pub edges: Vec<GraphEdge>,
    pub roots: Vec<String>,
    pub unresolved: Vec<String>,
    pub cross_case_candidates: u64,
    pub omitted_nodes: u64,
    pub truncated: bool,
    pub algorithm_version: &'static str,
}

pub fn build_graph(spans: &[SpanRecord], max_nodes: usize) -> ObservationGraph {
    let mut order: Vec<usize> = (0..spans.len()).collect();
    order.sort_by_key(|&index| {
        let span = &spans[index];
        (
            span.namespace_id,
            span.trace_id,
            span.start_ns,
            span.span_id,
            span.span_record_id,
        )
    });
    let included: Vec<usize> = order.into_iter().take(max_nodes).collect();
    let included_ids: HashSet<[u8; 16]> = included.iter().map(|&index| spans[index].span_record_id).collect();
    let mut by_case_span: HashMap<([u8; 16], [u8; 16], [u8; 8]), Vec<usize>> = HashMap::new();
    let mut by_namespace_span: HashMap<([u8; 16], [u8; 8]), Vec<usize>> = HashMap::new();
    for index in 0..spans.len() {
        let span = &spans[index];
        by_case_span
            .entry((span.namespace_id, span.trace_id, span.span_id))
            .or_default()
            .push(index);
        by_namespace_span
            .entry((span.namespace_id, span.span_id))
            .or_default()
            .push(index);
    }

    let mut nodes = Vec::with_capacity(included.len());
    for index in &included {
        let span = &spans[*index];
        nodes.push(GraphNode {
            id: hex_encode(&span.span_record_id),
            kind: span.span_kind.clone(),
            label: label_of(span),
            span_id: hex_encode(&span.span_id),
        });
    }

    let mut edges = Vec::new();
    let mut unresolved = Vec::new();
    let mut cross_case_candidates = 0u64;
    for index in &included {
        let span = &spans[*index];
        let Some(tool) = &span.tool else { continue };
        if tool.requested_by_span_id == [0u8; 8] {
            infer_predecessor(
                spans,
                *index,
                &included_ids,
                &by_case_span,
                &mut edges,
                &mut unresolved,
            );
            continue;
        }
        let same_case = by_case_span
            .get(&(span.namespace_id, span.trace_id, tool.requested_by_span_id))
            .cloned()
            .unwrap_or_default();
        if !same_case.is_empty() {
            link_predecessors(
                spans,
                *index,
                &same_case,
                &included_ids,
                "declared",
                1.0,
                "ambiguous_requested_by",
                &mut edges,
                &mut unresolved,
            );
            continue;
        }
        let foreign = by_namespace_span
            .get(&(span.namespace_id, tool.requested_by_span_id))
            .map(|indexes| {
                indexes
                    .iter()
                    .filter(|candidate| spans[**candidate].trace_id != span.trace_id)
                    .count()
            })
            .unwrap_or(0);
        if foreign > 0 {
            cross_case_candidates += foreign as u64;
            unresolved.push("cross_case_candidate".into());
        } else {
            unresolved.push("missing_predecessor".into());
        }
    }

    for index in &included {
        let span = &spans[*index];
        let Some(llm) = &span.llm else { continue };
        let mut seen = HashSet::new();
        for hash in &llm.input_hashes {
            if !seen.insert(*hash) {
                continue;
            }
            for producer in spans.iter().filter(|candidate| {
                candidate.namespace_id == span.namespace_id
                    && candidate.trace_id == span.trace_id
                    && included_ids.contains(&candidate.span_record_id)
                    && candidate
                        .tool
                        .as_ref()
                        .and_then(|tool| tool.result_message_hash)
                        == Some(*hash)
            }) {
                edges.push(edge(
                    &producer.span_record_id,
                    &span.span_record_id,
                    "observed_result_in_input",
                    "observed",
                    1.0,
                    vec![hex_encode(hash)],
                ));
            }
        }
    }

    let mut cases: HashMap<([u8; 16], [u8; 16]), Vec<usize>> = HashMap::new();
    for index in &included {
        let span = &spans[*index];
        if span.timing_source == "measured" {
            cases
                .entry((span.namespace_id, span.trace_id))
                .or_default()
                .push(*index);
        }
    }
    for indexes in cases.values_mut() {
        indexes.sort_by_key(|&index| (spans[index].start_ns, spans[index].span_id));
        for pair in indexes.windows(2) {
            let earlier = &spans[pair[0]];
            let later = &spans[pair[1]];
            if earlier.end_ns <= later.start_ns {
                edges.push(edge(
                    &earlier.span_record_id,
                    &later.span_record_id,
                    "observed_before",
                    "observed",
                    1.0,
                    vec![],
                ));
            }
        }
    }

    edges.sort_by(|left, right| {
        (
            &left.relation,
            &left.source,
            &left.target,
            &left.provenance,
        )
            .cmp(&(
                &right.relation,
                &right.source,
                &right.target,
                &right.provenance,
            ))
    });
    edges.dedup_by(|left, right| {
        left.relation == right.relation
            && left.source == right.source
            && left.target == right.target
            && left.provenance == right.provenance
    });
    unresolved.sort();
    unresolved.dedup();

    let linked: HashSet<&str> = edges
        .iter()
        .filter(|item| item.relation == "requested_by" && item.provenance != "candidate")
        .map(|item| item.target.as_str())
        .collect();
    let mut roots: Vec<String> = nodes
        .iter()
        .filter(|node| !linked.contains(node.id.as_str()))
        .map(|node| node.id.clone())
        .collect();
    roots.sort();

    ObservationGraph {
        nodes,
        edges,
        roots,
        unresolved,
        cross_case_candidates,
        omitted_nodes: spans.len().saturating_sub(included.len()) as u64,
        truncated: spans.len() > max_nodes,
        algorithm_version: ALGORITHM_VERSION,
    }
}

fn infer_predecessor(
    spans: &[SpanRecord],
    tool_index: usize,
    included_ids: &HashSet<[u8; 16]>,
    by_case_span: &HashMap<([u8; 16], [u8; 16], [u8; 8]), Vec<usize>>,
    edges: &mut Vec<GraphEdge>,
    unresolved: &mut Vec<String>,
) {
    let tool = &spans[tool_index];
    if tool.timing_source != "measured" {
        unresolved.push("reconstructed_timing".into());
        return;
    }
    let mut candidates = Vec::new();
    for indexes in by_case_span.values() {
        for index in indexes {
            let span = &spans[*index];
            if span.namespace_id != tool.namespace_id || span.trace_id != tool.trace_id {
                continue;
            }
            if span.span_kind != "llm" || span.timing_source != "measured" {
                continue;
            }
            if span.end_ns <= tool.start_ns {
                candidates.push(*index);
            }
        }
    }
    if candidates.is_empty() {
        unresolved.push("missing_predecessor".into());
        return;
    }
    let provenance = if candidates.len() == 1 { "inferred" } else { "candidate" };
    if candidates.len() > 1 {
        unresolved.push("ambiguous_continuation".into());
    }
    link_predecessors(
        spans,
        tool_index,
        &candidates,
        included_ids,
        provenance,
        if candidates.len() == 1 { 0.5 } else { 0.4 },
        "ambiguous_continuation",
        edges,
        unresolved,
    );
}

fn link_predecessors(
    spans: &[SpanRecord],
    tool_index: usize,
    parents: &[usize],
    included_ids: &HashSet<[u8; 16]>,
    provenance: &str,
    confidence: f64,
    ambiguous: &str,
    edges: &mut Vec<GraphEdge>,
    unresolved: &mut Vec<String>,
) {
    let tool = &spans[tool_index];
    if !included_ids.contains(&tool.span_record_id) {
        return;
    }
    let visible: Vec<usize> = parents
        .iter()
        .copied()
        .filter(|index| included_ids.contains(&spans[*index].span_record_id))
        .collect();
    if visible.len() != parents.len() {
        unresolved.push("collapsed_predecessor".into());
        return;
    }
    if visible.len() > 1 && provenance == "declared" {
        unresolved.push(ambiguous.into());
    }
    let provenance = if visible.len() > 1 && provenance == "declared" {
        "candidate"
    } else {
        provenance
    };
    let confidence = if visible.len() > 1 && confidence == 1.0 {
        0.4
    } else {
        confidence
    };
    for parent in visible {
        edges.push(edge(
            &spans[parent].span_record_id,
            &tool.span_record_id,
            "requested_by",
            provenance,
            confidence,
            vec![hex_encode(&tool.span_record_id)],
        ));
    }
}

fn edge(
    source: &[u8; 16],
    target: &[u8; 16],
    relation: &str,
    provenance: &str,
    confidence: f64,
    evidence: Vec<String>,
) -> GraphEdge {
    GraphEdge {
        source: hex_encode(source),
        target: hex_encode(target),
        relation: relation.into(),
        provenance: provenance.into(),
        confidence,
        evidence,
    }
}

fn label_of(span: &SpanRecord) -> String {
    if let Some(tool) = &span.tool {
        if !tool.name.is_empty() {
            return tool.name.clone();
        }
    }
    if let Some(llm) = &span.llm {
        if !llm.request_model.is_empty() {
            return llm.request_model.clone();
        }
    }
    span.span_name.clone()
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
mod tests {
    use super::*;
    use infra_model::{LlmFields, ToolFields};

    fn span(trace: [u8; 16], span_id: [u8; 8], record: [u8; 16], kind: &str) -> SpanRecord {
        SpanRecord {
            namespace_id: [1; 16],
            span_record_id: record,
            accepted_seq: 1,
            received_ns: 1,
            source_digest: [3; 32],
            wire_schema_version: "0.2".into(),
            normalizer_version: 1,
            service_name: "demo".into(),
            service_version: None,
            environment: String::new(),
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
            span_name: kind.into(),
            otel_kind: 1,
            status_code: 0,
            status_message: None,
            start_ns: 10,
            end_ns: 20,
            span_kind: kind.into(),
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

    fn llm(trace: [u8; 16], span_id: [u8; 8], record: [u8; 16]) -> SpanRecord {
        let mut row = span(trace, span_id, record, "llm");
        row.llm = Some(LlmFields {
            provider: "openai".into(),
            api: "openai.chat_completions".into(),
            request_model: "gpt".into(),
            response_model: None,
            response_id: None,
            previous_response_id: None,
            request_stream: false,
            temperature: None,
            top_p: None,
            max_tokens: None,
            tool_choice: None,
            prompt_id: None,
            prompt_version: None,
            finish_reason: None,
            finish_reason_raw: None,
            response_status: None,
            ttft_ms: None,
            tool_calls_count: None,
            input_hashes: vec![],
            output_hashes: None,
            tool_defs_hash: None,
            chain_parent: None,
            chain_self: None,
            chain_alternatives: None,
            retry_attempt: None,
            retry_source: None,
            usage_status: "reported".into(),
            input_tokens: None,
            output_tokens: None,
            cache_read_tokens: None,
            cache_write_tokens: None,
            reasoning_tokens: None,
            usage_raw: None,
        });
        row
    }

    fn tool(trace: [u8; 16], span_id: [u8; 8], record: [u8; 16], requested_by: [u8; 8]) -> SpanRecord {
        let mut row = span(trace, span_id, record, "tool");
        row.start_ns = 30;
        row.end_ns = 40;
        row.tool = Some(ToolFields {
            name: "lookup".into(),
            call_id: "shared".into(),
            requested_by_span_id: requested_by,
            call_message_hash: [5; 16],
            result_status: "ok".into(),
            result_message_hash: None,
            result_is_error: None,
            result_reason: None,
        });
        row
    }

    #[test]
    fn requested_by_stays_inside_the_case() {
        let parent = llm([1; 16], [4; 8], [8; 16]);
        let child = tool([1; 16], [5; 8], [9; 16], [4; 8]);
        let other = llm([2; 16], [4; 8], [7; 16]);
        let graph = build_graph(&[parent, child, other], 20);
        let declared: Vec<_> = graph
            .edges
            .iter()
            .filter(|edge| edge.relation == "requested_by")
            .collect();
        assert_eq!(declared.len(), 1);
        assert_eq!(declared[0].source, hex_encode(&[8; 16]));
        assert_eq!(declared[0].target, hex_encode(&[9; 16]));
        assert_eq!(declared[0].provenance, "declared");
        assert_eq!(graph.cross_case_candidates, 0);
    }

    #[test]
    fn the_same_tool_id_in_another_case_does_not_link() {
        let left = tool([1; 16], [5; 8], [9; 16], [0; 8]);
        let right = tool([2; 16], [6; 8], [8; 16], [0; 8]);
        let graph = build_graph(&[left, right], 20);
        assert!(graph.edges.iter().all(|edge| edge.relation != "requested_by"));
        assert_eq!(graph.cross_case_candidates, 0);
        assert_eq!(graph.roots.len(), 2);
    }

    #[test]
    fn a_foreign_span_id_is_a_candidate_not_an_edge() {
        let foreign = llm([2; 16], [4; 8], [7; 16]);
        let child = tool([1; 16], [5; 8], [9; 16], [4; 8]);
        let graph = build_graph(&[foreign, child], 20);
        assert!(graph.edges.iter().all(|edge| edge.relation != "requested_by"));
        assert_eq!(graph.cross_case_candidates, 1);
        assert!(graph.unresolved.iter().any(|item| item == "cross_case_candidate"));
    }

    #[test]
    fn a_missing_predecessor_stays_unresolved() {
        let child = tool([1; 16], [5; 8], [9; 16], [4; 8]);
        let graph = build_graph(&[child], 20);
        assert!(graph.edges.is_empty());
        assert_eq!(graph.unresolved, vec!["missing_predecessor".to_string()]);
        assert_eq!(graph.roots, vec![hex_encode(&[9; 16])]);
    }

    #[test]
    fn two_measured_predecessors_stay_ambiguous() {
        let mut first = llm([1; 16], [4; 8], [8; 16]);
        first.end_ns = 20;
        let mut second = llm([1; 16], [3; 8], [7; 16]);
        second.start_ns = 1;
        second.end_ns = 15;
        let child = tool([1; 16], [5; 8], [9; 16], [0; 8]);
        let graph = build_graph(&[first, second, child], 20);
        let candidates: Vec<_> = graph
            .edges
            .iter()
            .filter(|edge| edge.relation == "requested_by")
            .collect();
        assert_eq!(candidates.len(), 2);
        assert!(candidates.iter().all(|edge| edge.provenance == "candidate"));
        assert!(graph.unresolved.iter().any(|item| item == "ambiguous_continuation"));
        assert!(graph.roots.iter().any(|id| id == &hex_encode(&[9; 16])));
    }

    #[test]
    fn reconstructed_clocks_do_not_order_spans() {
        let mut earlier = llm([1; 16], [4; 8], [8; 16]);
        earlier.timing_source = "reconstructed".into();
        earlier.end_ns = 20;
        let mut later = tool([1; 16], [5; 8], [9; 16], [4; 8]);
        later.timing_source = "reconstructed".into();
        later.start_ns = 30;
        let graph = build_graph(&[earlier, later], 20);
        assert!(graph.edges.iter().all(|edge| edge.relation != "observed_before"));
        let declared = graph
            .edges
            .iter()
            .find(|edge| edge.relation == "requested_by")
            .unwrap();
        assert_eq!(declared.provenance, "declared");
    }
}
