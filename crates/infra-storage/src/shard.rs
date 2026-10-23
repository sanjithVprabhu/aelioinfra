//! Tenant directory and a verified copy onto another shard catalog.
//! The source refuses further accepts after the destination's span identities match.

use infra_model::SpanRecord;

use crate::{AuthScope, Catalog, StoreError};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardRoute {
    Local,
    Remote { shard_id: String },
}

pub fn route_tenant(
    directory: &[([u8; 16], String)],
    local_shard: &str,
    tenant: &[u8; 16],
) -> ShardRoute {
    match directory.iter().find(|(id, _)| id == tenant) {
        Some((_, shard)) if shard == local_shard => ShardRoute::Local,
        Some((_, shard)) => ShardRoute::Remote {
            shard_id: shard.clone(),
        },
        None => ShardRoute::Local,
    }
}

pub fn cutover(
    source: &Catalog,
    destination: &Catalog,
    source_tenant: &[u8; 16],
    destination_scope: &AuthScope,
    destination_shard: &str,
    now: u64,
) -> Result<usize, StoreError> {
    let listed = source.list_namespace_ids(source_tenant)?;
    let ids: Vec<[u8; 16]> = listed.iter().map(|(id, _)| *id).collect();
    let snap = if ids.is_empty() {
        None
    } else {
        Some(source.snapshot(&ids)?)
    };
    let mut expected = Vec::new();
    if let Some(snap) = &snap {
        for (id, rec) in &listed {
            let spans: Vec<SpanRecord> = snap
                .spans
                .iter()
                .filter(|span| span.namespace_id == *id)
                .cloned()
                .collect();
            expected.extend(spans.iter().map(identity));
            if !spans.is_empty() {
                destination.accept(
                    destination_scope,
                    &rec.service,
                    &rec.environment,
                    spans,
                    Vec::new(),
                    now,
                )?;
            }
        }
    }
    expected.sort();
    let dest_ids: Vec<[u8; 16]> = destination
        .list_namespace_ids(&destination_scope.tenant)?
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    let mut copied = if dest_ids.is_empty() {
        Vec::new()
    } else {
        destination
            .snapshot(&dest_ids)?
            .spans
            .iter()
            .map(identity)
            .collect()
    };
    copied.sort();
    if copied != expected {
        return Err(StoreError::Integrity(
            "copied spans do not match the source".into(),
        ));
    }
    source.fence_tenant(source_tenant, destination_shard)?;
    Ok(expected.len())
}

fn identity(span: &SpanRecord) -> ([u8; 16], [u8; 8], [u8; 32]) {
    (span.trace_id, span.span_id, span.source_digest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshots::sample_span;
    use std::time::Duration;

    #[test]
    fn a_verified_copy_fences_the_source() {
        let left = tempfile::tempdir().unwrap();
        let right = tempfile::tempdir().unwrap();
        let source = Catalog::open(left.path(), true, 3, Duration::from_secs(86_400)).unwrap();
        let destination =
            Catalog::open(right.path(), true, 3, Duration::from_secs(86_400)).unwrap();
        let (token, _) = source
            .provision_key(1, [7; 16], [8; 16], vec!["ingest".into()])
            .unwrap();
        let scope = source.authenticate(&token).unwrap();
        let now = crate::snapshots::wall_ns();
        source
            .accept(
                &scope,
                "demo",
                "dev",
                vec![sample_span([9; 16], [1; 8])],
                vec![],
                now,
            )
            .unwrap();
        let (dest_token, _) = destination
            .provision_key(1, [7; 16], [8; 16], vec!["ingest".into()])
            .unwrap();
        let dest_scope = destination.authenticate(&dest_token).unwrap();
        let moved = cutover(
            &source,
            &destination,
            &scope.tenant,
            &dest_scope,
            "shard-b",
            now + 1,
        )
        .unwrap();
        assert_eq!(moved, 1);
        let refused = source.accept(
            &scope,
            "demo",
            "dev",
            vec![sample_span([9; 16], [2; 8])],
            vec![],
            now + 2,
        );
        assert!(refused.unwrap_err().to_string().contains("moved"));
        assert_eq!(
            route_tenant(&[([7; 16], "shard-b".into())], "shard-a", &[7; 16]),
            ShardRoute::Remote {
                shard_id: "shard-b".into()
            }
        );
    }
}
