//! Bounded observation-variant identity.
//!
//! Canonical form follows Fable's labelled multigraph search: colour refinement,
//! then individualisation, keeping the lexicographically smallest serialisation.
//! Opaque ids, prompt text, token counts and timestamps are not part of the label.
//! An unresolved identity is scoped to the case and is never a shared bucket.

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

use infra_model::SpanRecord;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::graph::build_graph;

pub const ALGORITHM_VERSION: &str = "observation_variant/v1";
const STATE_LIMIT: u64 = 50_000;
const SIZE_BOUND: usize = 2_000;

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct ObservationVariant {
    pub id: String,
    pub status: String,
    pub reason: Option<String>,
    pub algorithm_version: &'static str,
    pub evidence_state: String,
    pub case_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CanonicalForm {
    pub status: String,
    pub reason: Option<String>,
    pub form: Option<String>,
    pub states: u64,
}

pub fn observation_variant(spans: &[SpanRecord]) -> ObservationVariant {
    let case_id = spans
        .first()
        .map(|span| hex_encode(&span.trace_id))
        .unwrap_or_default();
    if spans.is_empty() {
        return unresolved(&case_id, "empty", "partial");
    }
    if spans.len() > SIZE_BOUND {
        return unresolved(&case_id, "more than 2000 operations", "partial");
    }
    let graph = build_graph(spans, SIZE_BOUND);
    let evidence_state = if graph.unresolved.is_empty() && !graph.truncated {
        "complete"
    } else {
        "partial"
    };
    let mut labels = BTreeMap::new();
    for span in spans {
        labels.insert(hex_encode(&span.span_record_id), structural_label(span));
    }
    let mut edges = Vec::new();
    for edge in &graph.edges {
        if edge.provenance == "declared" && edge.relation == "requested_by" {
            edges.push((
                edge.source.clone(),
                edge.target.clone(),
                "requested_tool".into(),
            ));
        }
    }
    match canonical_form(&labels, &edges, STATE_LIMIT, Duration::from_secs(5)) {
        CanonicalForm {
            status,
            form: Some(form),
            ..
        } if status == "resolved" => {
            let digest = hash_parts(&[ALGORITHM_VERSION, &form]);
            ObservationVariant {
                id: format!("ov1_{}", &digest[..16]),
                status: "resolved".into(),
                reason: None,
                algorithm_version: ALGORITHM_VERSION,
                evidence_state: evidence_state.into(),
                case_id,
            }
        }
        other => unresolved(
            &case_id,
            other.reason.as_deref().unwrap_or("unresolved"),
            evidence_state,
        ),
    }
}

pub fn canonical_form(
    labels: &BTreeMap<String, String>,
    edges: &[(String, String, String)],
    state_limit: u64,
    deadline: Duration,
) -> CanonicalForm {
    let nodes: Vec<String> = labels.keys().cloned().collect();
    let mut outs: HashMap<String, Vec<(String, String)>> = HashMap::new();
    let mut ins: HashMap<String, Vec<(String, String)>> = HashMap::new();
    for node in &nodes {
        outs.insert(node.clone(), Vec::new());
        ins.insert(node.clone(), Vec::new());
    }
    for (source, target, kind) in edges {
        if outs.contains_key(source) && ins.contains_key(target) {
            outs.get_mut(source)
                .unwrap()
                .push((kind.clone(), target.clone()));
            ins.get_mut(target)
                .unwrap()
                .push((kind.clone(), source.clone()));
        }
    }
    let stop_at = Instant::now() + deadline;
    let mut states = 0u64;
    let mut best = None;
    let initial = nodes
        .iter()
        .map(|node| {
            (
                node.clone(),
                hash_parts(&["label", labels[node].as_str()])[..32].to_string(),
            )
        })
        .collect();
    let result = explore(
        &nodes,
        initial,
        0,
        &outs,
        &ins,
        labels,
        edges,
        &mut states,
        state_limit,
        stop_at,
        &mut best,
    );
    match result {
        Err(reason) => CanonicalForm {
            status: "unresolved".into(),
            reason: Some(reason),
            form: None,
            states,
        },
        Ok(()) => CanonicalForm {
            status: "resolved".into(),
            reason: None,
            form: best,
            states,
        },
    }
}

fn explore(
    nodes: &[String],
    colors: HashMap<String, String>,
    depth: u64,
    outs: &HashMap<String, Vec<(String, String)>>,
    ins: &HashMap<String, Vec<(String, String)>>,
    labels: &BTreeMap<String, String>,
    edges: &[(String, String, String)],
    states: &mut u64,
    state_limit: u64,
    stop_at: Instant,
    best: &mut Option<String>,
) -> Result<(), String> {
    *states += 1;
    if *states > state_limit {
        return Err(format!("canonical search exceeded {state_limit} states"));
    }
    if Instant::now() > stop_at {
        return Err("canonical search exceeded the deadline".into());
    }
    let colors = refine(nodes, colors, outs, ins);
    let mut cells: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for node in nodes {
        cells
            .entry(colors[node].clone())
            .or_default()
            .push(node.clone());
    }
    let mut tied: Vec<(usize, String, Vec<String>)> = cells
        .into_iter()
        .filter(|(_, members)| members.len() > 1)
        .map(|(color, members)| (members.len(), color, members))
        .collect();
    if tied.is_empty() {
        let mut order = nodes.to_vec();
        order.sort_by(|left, right| colors[left].cmp(&colors[right]));
        let refs: Vec<&str> = order.iter().map(String::as_str).collect();
        let form = serialise(labels, edges, &refs);
        if best.as_ref().is_none_or(|current| form < *current) {
            *best = Some(form);
        }
        return Ok(());
    }
    tied.sort();
    let (_, colour, members) = tied.remove(0);
    let mut seen = Vec::new();
    for member in members {
        let signature = neighbourhood(outs, ins, &member);
        if seen.contains(&signature) {
            continue;
        }
        seen.push(signature);
        let mut next = colors.clone();
        let mixed = hash_parts(&[&colour, "individualised", &depth.to_string()]);
        next.insert(member, mixed[..32].to_string());
        explore(
            nodes,
            next,
            depth + 1,
            outs,
            ins,
            labels,
            edges,
            states,
            state_limit,
            stop_at,
            best,
        )?;
    }
    Ok(())
}

fn refine(
    nodes: &[String],
    mut colors: HashMap<String, String>,
    outs: &HashMap<String, Vec<(String, String)>>,
    ins: &HashMap<String, Vec<(String, String)>>,
) -> HashMap<String, String> {
    let mut classes = colors
        .values()
        .collect::<std::collections::BTreeSet<_>>()
        .len();
    loop {
        let mut next = HashMap::new();
        for node in nodes {
            let mut forward: Vec<String> = outs[node]
                .iter()
                .map(|(kind, dest)| format!("{kind}>{}", colors[dest]))
                .collect();
            let mut backward: Vec<String> = ins[node]
                .iter()
                .map(|(kind, source)| format!("{kind}<{}", colors[source]))
                .collect();
            forward.sort();
            backward.sort();
            let mixed = hash_parts(&[
                colors[node].as_str(),
                &forward.join("|"),
                &backward.join("|"),
            ]);
            next.insert(node.clone(), mixed[..32].to_string());
        }
        let next_classes = next
            .values()
            .collect::<std::collections::BTreeSet<_>>()
            .len();
        if next_classes == classes {
            return colors;
        }
        colors = next;
        classes = next_classes;
    }
}

fn neighbourhood(
    outs: &HashMap<String, Vec<(String, String)>>,
    ins: &HashMap<String, Vec<(String, String)>>,
    node: &str,
) -> (Vec<(String, String)>, Vec<(String, String)>) {
    let mut out = outs[node].clone();
    let mut inn = ins[node].clone();
    out.sort();
    inn.sort();
    (out, inn)
}

fn serialise(
    labels: &BTreeMap<String, String>,
    edges: &[(String, String, String)],
    order: &[&str],
) -> String {
    let index: HashMap<&str, usize> = order
        .iter()
        .enumerate()
        .map(|(at, node)| (*node, at))
        .collect();
    let names: Vec<&str> = order.iter().map(|node| labels[*node].as_str()).collect();
    let mut encoded: Vec<(usize, &str, usize)> = edges
        .iter()
        .filter_map(|(source, target, kind)| {
            Some((
                *index.get(source.as_str())?,
                kind.as_str(),
                *index.get(target.as_str())?,
            ))
        })
        .collect();
    encoded.sort_unstable();
    let edge_json: Vec<String> = encoded
        .into_iter()
        .map(|(source, kind, target)| {
            let kind = json_string(kind);
            format!("[{source},{kind},{target}]")
        })
        .collect();
    let name_json: Vec<String> = names.into_iter().map(json_string).collect();
    format!("[[{}],[{}]]", name_json.join(","), edge_json.join(","))
}

fn json_string(value: &str) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "\"\"".into())
}

fn structural_label(span: &SpanRecord) -> String {
    let name = span
        .tool
        .as_ref()
        .map(|tool| tool.name.as_str())
        .or_else(|| span.llm.as_ref().map(|llm| llm.request_model.as_str()))
        .unwrap_or(span.span_kind.as_str());
    format!("{}|{name}", span.span_kind)
}

fn unresolved(case_id: &str, reason: &str, evidence_state: &str) -> ObservationVariant {
    let digest = hash_parts(&["unresolved", ALGORITHM_VERSION, case_id]);
    ObservationVariant {
        id: format!("ov1u_{}", &digest[..16]),
        status: "unresolved".into(),
        reason: Some(reason.into()),
        algorithm_version: ALGORITHM_VERSION,
        evidence_state: evidence_state.into(),
        case_id: case_id.into(),
    }
}

fn hash_parts(parts: &[&str]) -> String {
    let mut hasher = Sha256::new();
    for (index, part) in parts.iter().enumerate() {
        if index > 0 {
            hasher.update([0x1f]);
        }
        hasher.update(part.as_bytes());
    }
    hex_encode(&hasher.finalize())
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
    use infra_model::{LlmFields, SpanRecord, ToolFields};

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            self.0
        }

        fn below(&mut self, bound: usize) -> usize {
            (self.next() as usize) % bound
        }
    }

    fn oracle_equal(
        left_labels: &BTreeMap<String, String>,
        left_edges: &[(String, String, String)],
        right_labels: &BTreeMap<String, String>,
        right_edges: &[(String, String, String)],
    ) -> bool {
        if left_labels.len() != right_labels.len() {
            return false;
        }
        let mut left_values: Vec<_> = left_labels.values().cloned().collect();
        let mut right_values: Vec<_> = right_labels.values().cloned().collect();
        left_values.sort();
        right_values.sort();
        if left_values != right_values {
            return false;
        }
        let left_nodes: Vec<_> = left_labels.keys().cloned().collect();
        let right_nodes: Vec<_> = right_labels.keys().cloned().collect();
        let mut permutation = right_nodes.clone();
        let mut matched = false;
        permute(&mut permutation, 0, &mut |order| {
            if matched {
                return;
            }
            let map: HashMap<_, _> = left_nodes
                .iter()
                .cloned()
                .zip(order.iter().cloned())
                .collect();
            let labels_match = left_nodes
                .iter()
                .all(|node| left_labels[node] == right_labels[&map[node]]);
            if !labels_match {
                return;
            }
            let mut mapped: Vec<_> = left_edges
                .iter()
                .map(|(source, target, kind)| {
                    (map[source].clone(), map[target].clone(), kind.clone())
                })
                .collect();
            let mut target = right_edges.to_vec();
            mapped.sort();
            target.sort();
            matched = mapped == target;
        });
        matched
    }

    fn permute<F>(items: &mut [String], index: usize, visit: &mut F)
    where
        F: FnMut(&[String]),
    {
        if index == items.len() {
            visit(items);
            return;
        }
        for swap in index..items.len() {
            items.swap(index, swap);
            permute(items, index + 1, visit);
            items.swap(index, swap);
        }
    }

    #[test]
    fn canonical_form_matches_the_brute_force_oracle() {
        let mut rng = Rng(20261002);
        for _ in 0..80 {
            let count = 1 + rng.below(5);
            let mut labels = BTreeMap::new();
            for index in 0..count {
                let label = ["A", "A", "B"][rng.below(3)];
                labels.insert(format!("n{index}"), label.to_string());
            }
            let edge_count = rng.below(count * 2 + 1);
            let mut edges = Vec::new();
            for _ in 0..edge_count {
                let kind = if rng.below(2) == 0 { "c" } else { "d" };
                edges.push((
                    format!("n{}", rng.below(count)),
                    format!("n{}", rng.below(count)),
                    kind.to_string(),
                ));
            }
            let mut relabel: Vec<_> = labels.keys().cloned().collect();
            for index in 0..relabel.len() {
                let swap = index + rng.below(relabel.len() - index);
                relabel.swap(index, swap);
            }
            let (labels_b, edges_b) = if rng.below(2) == 0 {
                let map: HashMap<_, _> = labels.keys().cloned().zip(relabel).collect();
                let renamed = labels
                    .iter()
                    .map(|(key, value)| (map[key].clone(), value.clone()))
                    .collect();
                let renamed_edges = edges
                    .iter()
                    .map(|(source, target, kind)| {
                        (map[source].clone(), map[target].clone(), kind.clone())
                    })
                    .collect();
                (renamed, renamed_edges)
            } else {
                let mut other = BTreeMap::new();
                for index in 0..count {
                    other.insert(
                        format!("n{index}"),
                        ["A", "A", "B"][rng.below(3)].to_string(),
                    );
                }
                let mut other_edges = Vec::new();
                for _ in 0..edges.len() {
                    let kind = if rng.below(2) == 0 { "c" } else { "d" };
                    other_edges.push((
                        format!("n{}", rng.below(count)),
                        format!("n{}", rng.below(count)),
                        kind.to_string(),
                    ));
                }
                (other, other_edges)
            };
            let left = canonical_form(&labels, &edges, STATE_LIMIT, Duration::from_secs(5));
            let right = canonical_form(&labels_b, &edges_b, STATE_LIMIT, Duration::from_secs(5));
            assert_eq!(left.status, "resolved", "{:?}", left.reason);
            assert_eq!(right.status, "resolved", "{:?}", right.reason);
            assert_eq!(
                left.form == right.form,
                oracle_equal(&labels, &edges, &labels_b, &edges_b)
            );
        }
    }

    #[test]
    fn a_state_limit_is_scoped_to_the_case() {
        let mut labels = BTreeMap::new();
        for index in 0..4 {
            labels.insert(format!("s{index}"), "tool:source".into());
            labels.insert(format!("t{index}"), "tool:target".into());
        }
        let mut edges = Vec::new();
        for index in 0..4 {
            edges.push((format!("s{index}"), format!("t{index}"), "c".into()));
            edges.push((
                format!("s{index}"),
                format!("t{}", (index + 1) % 4),
                "c".into(),
            ));
        }
        let limited = canonical_form(&labels, &edges, 1, Duration::from_secs(5));
        assert_eq!(limited.status, "unresolved");
        assert!(limited.reason.unwrap_or_default().contains("states"));
    }

    #[test]
    fn ids_and_timestamps_do_not_change_the_observation_variant() {
        let first = observation_variant(&[
            llm([1; 16], [4; 8], [8; 16], 10),
            tool([1; 16], [5; 8], [9; 16], [4; 8], 30),
        ]);
        let second = observation_variant(&[
            llm([1; 16], [7; 8], [2; 16], 900),
            tool([1; 16], [6; 8], [3; 16], [7; 8], 950),
        ]);
        assert_eq!(first.status, "resolved");
        assert_eq!(first.id, second.id);
        assert_ne!(first.case_id, "");
    }

    #[test]
    fn two_unresolved_cases_do_not_share_an_id() {
        let mut spans = Vec::new();
        for index in 0..6 {
            spans.push(llm([1; 16], [index; 8], [index; 16], 1));
        }
        let mut other = spans.clone();
        for span in &mut other {
            span.trace_id = [2; 16];
        }
        let left = crate::variant::unresolved(&hex_encode(&[1; 16]), "states", "partial");
        let right = crate::variant::unresolved(&hex_encode(&[2; 16]), "states", "partial");
        assert_eq!(left.status, "unresolved");
        assert_ne!(left.id, right.id);
    }

    fn llm(trace: [u8; 16], span_id: [u8; 8], record: [u8; 16], start: u64) -> SpanRecord {
        let mut row = blank(trace, span_id, record, "llm", start);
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
            usage_status: "absent".into(),
            input_tokens: None,
            output_tokens: Some(99),
            cache_read_tokens: None,
            cache_write_tokens: None,
            reasoning_tokens: None,
            usage_raw: None,
        });
        row
    }

    fn tool(
        trace: [u8; 16],
        span_id: [u8; 8],
        record: [u8; 16],
        requested_by: [u8; 8],
        start: u64,
    ) -> SpanRecord {
        let mut row = blank(trace, span_id, record, "tool", start);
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

    fn blank(
        trace: [u8; 16],
        span_id: [u8; 8],
        record: [u8; 16],
        kind: &str,
        start: u64,
    ) -> SpanRecord {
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
            start_ns: start,
            end_ns: start + 10,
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
}
