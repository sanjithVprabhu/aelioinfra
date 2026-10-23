//! Object-store publication. Local mode does not use this path.

use std::future::Future;

use bytes::Bytes;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion};
use sha2::{Digest, Sha256};

use crate::error::StoreError;
use crate::journal::{JournalHead, PreparedJournal};
use crate::segment::{
    WrittenSegment, TABLE_CONTENTS, TABLE_OBSERVATIONS, TABLE_SPANS,
};

pub fn open_s3(
    url: &str,
    region: Option<&str>,
) -> Result<std::sync::Arc<dyn ObjectStore>, StoreError> {
    let rest = url
        .strip_prefix("s3://")
        .or_else(|| url.strip_prefix("s3a://"))
        .ok_or_else(|| StoreError::Other("object store url must be s3://bucket/prefix".into()))?;
    let (bucket, prefix) = match rest.split_once('/') {
        Some((bucket, prefix)) => (bucket, prefix.trim_matches('/')),
        None => (rest, ""),
    };
    if bucket.is_empty() || bucket.contains('/') {
        return Err(StoreError::Other("object store url is missing a bucket".into()));
    }
    let mut builder = object_store::aws::AmazonS3Builder::from_env().with_bucket_name(bucket);
    if let Some(region) = region.filter(|region| !region.is_empty()) {
        builder = builder.with_region(region);
    }
    let store = builder
        .build()
        .map_err(|err| StoreError::Unavailable(err.to_string()))?;
    if prefix.is_empty() {
        Ok(std::sync::Arc::new(store))
    } else {
        Ok(std::sync::Arc::new(object_store::prefix::PrefixStore::new(
            store, prefix,
        )))
    }
}

pub(crate) fn drive<F>(future: F) -> F::Output
where
    F: Future,
{
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("object-store runtime")
        .block_on(future)
}

pub(crate) fn segment_key(shard: &str, file: &WrittenSegment) -> String {
    object_key(shard, file.rec.table, file.rec.day, &file.id)
}

pub(crate) fn object_key(shard: &str, table_id: u8, day: u32, id: &[u8; 16]) -> String {
    let table = match table_id {
        TABLE_SPANS => "spans_v1",
        TABLE_CONTENTS => "contents_v1",
        TABLE_OBSERVATIONS => "content_observations_v1",
        _ => "unknown",
    };
    format!(
        "shard={shard}/{table}/day={}/{}.parquet",
        crate::segment::ymd(day),
        hex::encode(id)
    )
}

pub(crate) fn upload_segment(
    store: &dyn ObjectStore,
    key: &str,
    body: &[u8],
    expected_sha256: &[u8; 32],
) -> Result<(), StoreError> {
    let digest: [u8; 32] = Sha256::digest(body).into();
    if &digest != expected_sha256 {
        return Err(StoreError::Integrity(
            "segment bytes do not match the sealed digest".into(),
        ));
    }
    drive(put_create_or_same(store, key, body))
}

pub(crate) fn upload_commit(
    store: &dyn ObjectStore,
    shard: &str,
    root: &std::path::Path,
    prepared: &PreparedJournal,
) -> Result<(), StoreError> {
    let op_path = root
        .join("journal")
        .join("operations")
        .join(format!("{}.json", prepared.operation_id));
    let op_bytes = std::fs::read(&op_path)?;
    let op_digest: [u8; 32] = Sha256::digest(&op_bytes).into();
    if op_digest != prepared.digest {
        return Err(StoreError::Integrity(
            "prepared operation digest changed before upload".into(),
        ));
    }
    let op_key = format!(
        "shard={shard}/journal/operations/{}.json",
        prepared.operation_id
    );
    drive(put_create_or_same(store, &op_key, &op_bytes))?;
    let head = JournalHead {
        operation_id: prepared.operation_id.clone(),
        digest: hex::encode(prepared.digest),
        recovery_seq: prepared.recovery_seq,
    };
    let head_bytes = serde_json::to_vec(&head).map_err(|err| StoreError::Other(err.to_string()))?;
    let head_key = format!("shard={shard}/journal/HEAD.json");
    drive(cas_head(store, &head_key, &head_bytes))
}

pub(crate) async fn put_create_or_same(
    store: &dyn ObjectStore,
    key: &str,
    body: &[u8],
) -> Result<(), StoreError> {
    let path = parse_key(key)?;
    let payload = PutPayload::from(Bytes::copy_from_slice(body));
    let opts = PutOptions {
        mode: PutMode::Create,
        ..PutOptions::default()
    };
    match store.put_opts(&path, payload, opts).await {
        Ok(_) => read_exact(store, &path, body).await,
        Err(object_store::Error::AlreadyExists { .. }) => read_exact(store, &path, body).await,
        Err(err) => Err(StoreError::Unavailable(err.to_string())),
    }
}

pub(crate) async fn cas_head(
    store: &dyn ObjectStore,
    key: &str,
    body: &[u8],
) -> Result<(), StoreError> {
    let path = parse_key(key)?;
    let expected = match store.head(&path).await {
        Ok(meta) => Some(UpdateVersion {
            e_tag: meta.e_tag,
            version: meta.version,
        }),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(err) => return Err(StoreError::Unavailable(err.to_string())),
    };
    compare_and_swap(store, key, body, expected).await
}

pub(crate) async fn compare_and_swap(
    store: &dyn ObjectStore,
    key: &str,
    body: &[u8],
    expected: Option<UpdateVersion>,
) -> Result<(), StoreError> {
    let path = parse_key(key)?;
    let mode = match expected {
        None => PutMode::Create,
        Some(version) => PutMode::Update(version),
    };
    let opts = PutOptions {
        mode,
        ..PutOptions::default()
    };
    let payload = PutPayload::from(Bytes::copy_from_slice(body));
    match store.put_opts(&path, payload, opts).await {
        Ok(_) => read_exact(store, &path, body).await,
        Err(object_store::Error::AlreadyExists { .. })
        | Err(object_store::Error::Precondition { .. }) => match read_exact(store, &path, body).await
        {
            Ok(()) => Ok(()),
            Err(StoreError::Integrity(_)) => Err(StoreError::Conflict),
            Err(err) => Err(err),
        },
        Err(err) => Err(StoreError::Unavailable(err.to_string())),
    }
}

pub(crate) async fn get_bytes(
    store: &dyn ObjectStore,
    key: &str,
) -> Result<Option<Vec<u8>>, StoreError> {
    let path = parse_key(key)?;
    match store.get(&path).await {
        Ok(got) => {
            let bytes = got
                .bytes()
                .await
                .map_err(|err| StoreError::Unavailable(err.to_string()))?;
            Ok(Some(bytes.to_vec()))
        }
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(err) => Err(StoreError::Unavailable(err.to_string())),
    }
}

async fn read_exact(store: &dyn ObjectStore, path: &ObjectPath, body: &[u8]) -> Result<(), StoreError> {
    let got = store
        .get(path)
        .await
        .map_err(|err| StoreError::Unavailable(err.to_string()))?
        .bytes()
        .await
        .map_err(|err| StoreError::Unavailable(err.to_string()))?;
    if got.as_ref() != body {
        return Err(StoreError::Integrity(
            "object contents do not match the uploaded bytes".into(),
        ));
    }
    Ok(())
}

fn parse_key(key: &str) -> Result<ObjectPath, StoreError> {
    ObjectPath::parse(key).map_err(|err| StoreError::Other(err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::ObjectStoreExt;

    #[tokio::test]
    async fn create_is_idempotent_for_the_same_bytes_and_rejects_a_different_body() {
        let store = InMemory::new();
        put_create_or_same(&store, "shard=a/spans_v1/day=2026-01-01/one.parquet", b"same").await.unwrap();
        put_create_or_same(&store, "shard=a/spans_v1/day=2026-01-01/one.parquet", b"same").await.unwrap();
        let err = put_create_or_same(&store, "shard=a/spans_v1/day=2026-01-01/one.parquet", b"other")
            .await
            .unwrap_err();
        assert!(matches!(err, StoreError::Integrity(_)), "{err}");
    }

    #[tokio::test]
    async fn stale_head_etag_is_a_conflict_unless_the_body_already_matches() {
        let store = InMemory::new();
        let key = "shard=a/journal/HEAD.json";
        cas_head(&store, key, br#"{"operation_id":"a","digest":"aa","recovery_seq":1}"#).await.unwrap();
        let path = ObjectPath::parse(key).unwrap();
        let meta = store.head(&path).await.unwrap();
        let stale = UpdateVersion {
            e_tag: meta.e_tag,
            version: meta.version,
        };
        let next = br#"{"operation_id":"b","digest":"bb","recovery_seq":2}"#;
        cas_head(&store, key, next).await.unwrap();
        let conflict = compare_and_swap(&store, key, br#"{"operation_id":"c","digest":"cc","recovery_seq":3}"#, Some(stale.clone()))
            .await
            .unwrap_err();
        assert!(matches!(conflict, StoreError::Conflict), "{conflict}");
        compare_and_swap(&store, key, next, Some(stale)).await.unwrap();
    }

    #[test]
    fn a_non_s3_url_is_rejected_before_credentials_are_read() {
        let err = open_s3("file:///tmp/bucket", None).unwrap_err();
        assert!(matches!(err, StoreError::Other(_)), "{err}");
    }
}
