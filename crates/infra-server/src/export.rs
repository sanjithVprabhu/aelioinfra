use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use arrow::array::{StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
#[cfg(test)]
use arrow::ipc::reader::FileReader;
use arrow::ipc::writer::FileWriter;
use arrow::record_batch::RecordBatch;
use infra_model::{BodyState, ContentRecord, SpanRecord};
use infra_storage::SnapshotData;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

const TTL_NS: u64 = 5 * 60 * 1_000_000_000;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExportJob {
    pub job_id: String,
    pub tenant: String,
    pub state: String,
    pub format: String,
    pub include_content: bool,
    pub deletion_epoch: u64,
    pub rows: u64,
    pub bytes: u64,
    pub checksum_sha256: String,
    pub wire_schema_versions: Vec<String>,
    pub normalizer_versions: Vec<u16>,
    pub expires_at_ns: u64,
    pub idempotency_key: String,
    pub request_digest: String,
    pub safe_error: Option<String>,
}

pub struct ExportRequest {
    pub tenant: [u8; 16],
    pub format: String,
    pub include_content: bool,
    pub namespaces: Vec<[u8; 16]>,
    pub window: Option<(u64, u64)>,
    pub idempotency_key: String,
    pub max_bytes: u64,
    pub now_ns: u64,
}

pub enum Existing {
    Fresh,
    Same(ExportJob),
    Conflict,
}

pub fn request_digest(request: &ExportRequest) -> String {
    let mut namespaces: Vec<String> = request.namespaces.iter().map(hex::encode).collect();
    namespaces.sort();
    let window = match request.window {
        Some((from_ns, to_ns)) => format!("{from_ns}:{to_ns}"),
        None => String::new(),
    };
    let raw = format!(
        "{}|{}|{}|{window}",
        request.format,
        request.include_content,
        namespaces.join(",")
    );
    hex::encode(Sha256::digest(raw.as_bytes()))
}

pub fn lookup_idempotency(dir: &Path, request: &ExportRequest) -> Existing {
    let digest = request_digest(request);
    let tenant = hex::encode(request.tenant);
    for job in list_jobs(dir) {
        if job.tenant == tenant && job.idempotency_key == request.idempotency_key {
            return if job.request_digest == digest {
                Existing::Same(job)
            } else {
                Existing::Conflict
            };
        }
    }
    Existing::Fresh
}

#[cfg(test)]
pub fn finish_export(
    dir: &Path,
    request: &ExportRequest,
    snapshot: &SnapshotData,
) -> Result<ExportJob, String> {
    finish_export_until(
        dir,
        request,
        snapshot,
        std::time::Instant::now() + std::time::Duration::from_secs(300),
    )
}

pub fn finish_export_until(
    dir: &Path,
    request: &ExportRequest,
    snapshot: &SnapshotData,
    deadline: std::time::Instant,
) -> Result<ExportJob, String> {
    fs::create_dir_all(dir).map_err(|err| err.to_string())?;
    if std::time::Instant::now() >= deadline {
        return fail_budget(dir, request, snapshot);
    }
    let rows = selected_rows(request, snapshot);
    if std::time::Instant::now() >= deadline {
        return fail_budget(dir, request, snapshot);
    }
    let encoded = match request.format.as_str() {
        "jsonl" => encode_jsonl(&rows, request.include_content),
        "arrow" => encode_arrow(&rows, request.include_content).map_err(|err| err.to_string())?,
        _ => return Err("invalid format".into()),
    };
    if std::time::Instant::now() >= deadline || encoded.len() as u64 > request.max_bytes {
        return fail_budget(dir, request, snapshot);
    }
    let job_id = hex::encode(*Uuid::now_v7().as_bytes());
    let ext = if request.format == "arrow" {
        "arrow"
    } else {
        "jsonl"
    };
    if !encoded.is_empty() || request.format == "jsonl" || request.format == "arrow" {
        write_atomic(&dir.join(format!("{job_id}.{ext}")), &encoded)?;
    }
    let mut schemas: Vec<String> = rows.iter().map(|row| row.schema.clone()).collect();
    schemas.sort();
    schemas.dedup();
    let mut normalizers: Vec<u16> = rows.iter().map(|row| row.normalizer).collect();
    normalizers.sort_unstable();
    normalizers.dedup();
    let job = ExportJob {
        job_id,
        tenant: hex::encode(request.tenant),
        state: "complete".into(),
        format: request.format.clone(),
        include_content: request.include_content,
        deletion_epoch: snapshot.deletion_epoch,
        rows: rows.len() as u64,
        bytes: encoded.len() as u64,
        checksum_sha256: hex::encode(Sha256::digest(&encoded)),
        wire_schema_versions: schemas,
        normalizer_versions: normalizers,
        expires_at_ns: request.now_ns.saturating_add(TTL_NS),
        idempotency_key: request.idempotency_key.clone(),
        request_digest: request_digest(request),
        safe_error: None,
    };
    write_job(dir, &job)?;
    Ok(job)
}

fn fail_budget(
    dir: &Path,
    request: &ExportRequest,
    snapshot: &SnapshotData,
) -> Result<ExportJob, String> {
    let job = ExportJob {
        job_id: hex::encode(*Uuid::now_v7().as_bytes()),
        tenant: hex::encode(request.tenant),
        state: "failed".into(),
        format: request.format.clone(),
        include_content: request.include_content,
        deletion_epoch: snapshot.deletion_epoch,
        rows: 0,
        bytes: 0,
        checksum_sha256: String::new(),
        wire_schema_versions: Vec::new(),
        normalizer_versions: Vec::new(),
        expires_at_ns: request.now_ns.saturating_add(TTL_NS),
        idempotency_key: request.idempotency_key.clone(),
        request_digest: request_digest(request),
        safe_error: Some("query_budget_exceeded".into()),
    };
    write_job(dir, &job)?;
    Ok(job)
}

pub fn load_owned(dir: &Path, job_id: &str, tenant: &[u8; 16]) -> Option<ExportJob> {
    let job = read_job(&dir.join(format!("{job_id}.json")))?;
    if job.tenant == hex::encode(tenant) {
        Some(job)
    } else {
        None
    }
}

pub fn refresh(dir: &Path, mut job: ExportJob, now_ns: u64, deletion_epoch: u64) -> ExportJob {
    if job.state != "complete" {
        return job;
    }
    if now_ns >= job.expires_at_ns {
        remove_artifact(dir, &job);
        job.state = "expired".into();
        job.bytes = 0;
        let _ = write_job(dir, &job);
    } else if deletion_epoch != job.deletion_epoch {
        remove_artifact(dir, &job);
        job.state = "invalidated".into();
        job.bytes = 0;
        let _ = write_job(dir, &job);
    }
    job
}

pub fn cancel(dir: &Path, job_id: &str, tenant: &[u8; 16]) -> Option<ExportJob> {
    let mut job = load_owned(dir, job_id, tenant)?;
    remove_artifact(dir, &job);
    job.state = "cancelled".into();
    job.bytes = 0;
    write_job(dir, &job).ok()?;
    Some(job)
}

pub fn artifact_chunks(
    dir: &Path,
    job: &ExportJob,
    deletion_epoch: impl Fn() -> u64,
) -> Option<Vec<Vec<u8>>> {
    if job.state != "complete" {
        return None;
    }
    let path = artifact_path(dir, job);
    let bytes = fs::read(&path).ok()?;
    if hex::encode(Sha256::digest(&bytes)) != job.checksum_sha256 {
        return None;
    }
    let mut chunks = Vec::new();
    let mut offset = 0;
    while offset < bytes.len() {
        if deletion_epoch() != job.deletion_epoch {
            remove_artifact(dir, job);
            return None;
        }
        let end = (offset + 65_536).min(bytes.len());
        chunks.push(bytes[offset..end].to_vec());
        offset = end;
    }
    if bytes.is_empty() {
        if deletion_epoch() != job.deletion_epoch {
            remove_artifact(dir, job);
            return None;
        }
        chunks.push(Vec::new());
    }
    Some(chunks)
}

struct ExportRow {
    namespace_id: String,
    trace_id: String,
    span_id: String,
    start_ns: u64,
    schema: String,
    normalizer: u16,
    availability: String,
    body: Option<String>,
}

fn selected_rows(request: &ExportRequest, snapshot: &SnapshotData) -> Vec<ExportRow> {
    let allowed: HashSet<[u8; 16]> = request.namespaces.iter().copied().collect();
    let contents = content_index(&snapshot.contents);
    let now = request.now_ns;
    snapshot
        .spans
        .iter()
        .filter(|span| allowed.is_empty() || allowed.contains(&span.namespace_id))
        .filter(|span| match request.window {
            Some((from_ns, to_ns)) => span.start_ns >= from_ns && span.start_ns < to_ns,
            None => true,
        })
        .map(|span| row_for(span, &contents, now, request.include_content))
        .collect()
}

fn row_for(
    span: &SpanRecord,
    contents: &HashMap<([u8; 16], [u8; 16], String, String), &ContentRecord>,
    now_ns: u64,
    include_content: bool,
) -> ExportRow {
    let mut availability = Vec::new();
    let mut bodies = Vec::new();
    for hash in span_refs(span) {
        let key = (
            span.namespace_id,
            hash,
            span.wire_schema_version.clone(),
            span.redaction_policy.clone(),
        );
        match contents.get(&key) {
            None => availability.push("missing"),
            Some(content) if content.body_state == BodyState::Suppressed => {
                availability.push("suppressed")
            }
            Some(content) if content.expires_ns <= now_ns || content.body.is_none() => {
                availability.push("expired")
            }
            Some(content) => {
                availability.push("available");
                if include_content {
                    if let Some(body) = &content.body {
                        bodies.push(body.clone());
                    }
                }
            }
        }
    }
    if availability.is_empty() {
        availability.push("none");
    }
    ExportRow {
        namespace_id: hex::encode(span.namespace_id),
        trace_id: hex::encode(span.trace_id),
        span_id: hex::encode(span.span_id),
        start_ns: span.start_ns,
        schema: span.wire_schema_version.clone(),
        normalizer: span.normalizer_version,
        availability: availability.join(","),
        body: if include_content {
            Some(bodies.join("\n"))
        } else {
            None
        },
    }
}

fn span_refs(span: &SpanRecord) -> Vec<[u8; 16]> {
    let mut refs = Vec::new();
    if let Some(llm) = &span.llm {
        refs.extend(llm.input_hashes.iter().copied());
        if let Some(hashes) = &llm.output_hashes {
            refs.extend(hashes.iter().copied());
        }
        if let Some(hash) = llm.tool_defs_hash {
            refs.push(hash);
        }
    }
    if let Some(tool) = &span.tool {
        refs.push(tool.call_message_hash);
        if let Some(hash) = tool.result_message_hash {
            refs.push(hash);
        }
    }
    refs
}

fn content_index(
    contents: &[ContentRecord],
) -> HashMap<([u8; 16], [u8; 16], String, String), &ContentRecord> {
    contents
        .iter()
        .map(|content| {
            (
                (
                    content.namespace_id,
                    content.hash,
                    content.wire_schema_version.clone(),
                    content.redaction_policy.clone(),
                ),
                content,
            )
        })
        .collect()
}

fn encode_jsonl(rows: &[ExportRow], include_content: bool) -> Vec<u8> {
    let mut out = Vec::new();
    for row in rows {
        let mut value = serde_json::json!({
            "namespace_id": row.namespace_id,
            "trace_id": row.trace_id,
            "span_id": row.span_id,
            "start_ns": row.start_ns.to_string(),
            "wire_schema_version": row.schema,
            "normalizer_version": row.normalizer,
            "content_availability": row.availability,
        });
        if include_content {
            value["body"] = serde_json::Value::String(row.body.clone().unwrap_or_default());
        }
        if let Ok(mut line) = serde_json::to_vec(&value) {
            line.push(b'\n');
            out.extend(line);
        }
    }
    out
}

fn encode_arrow(
    rows: &[ExportRow],
    include_content: bool,
) -> Result<Vec<u8>, arrow::error::ArrowError> {
    let schema = Schema::new(vec![
        Field::new("namespace_id", DataType::Utf8, false),
        Field::new("trace_id", DataType::Utf8, false),
        Field::new("span_id", DataType::Utf8, false),
        Field::new("start_ns", DataType::UInt64, false),
        Field::new("wire_schema_version", DataType::Utf8, false),
        Field::new("normalizer_version", DataType::UInt64, false),
        Field::new("content_availability", DataType::Utf8, false),
        Field::new("body", DataType::Utf8, true),
    ]);
    let bodies: Vec<Option<String>> = rows
        .iter()
        .map(|row| {
            if include_content {
                row.body.clone()
            } else {
                None
            }
        })
        .collect();
    let batch = RecordBatch::try_new(
        std::sync::Arc::new(schema.clone()),
        vec![
            std::sync::Arc::new(StringArray::from(
                rows.iter()
                    .map(|row| row.namespace_id.as_str())
                    .collect::<Vec<_>>(),
            )),
            std::sync::Arc::new(StringArray::from(
                rows.iter()
                    .map(|row| row.trace_id.as_str())
                    .collect::<Vec<_>>(),
            )),
            std::sync::Arc::new(StringArray::from(
                rows.iter()
                    .map(|row| row.span_id.as_str())
                    .collect::<Vec<_>>(),
            )),
            std::sync::Arc::new(UInt64Array::from(
                rows.iter().map(|row| row.start_ns).collect::<Vec<_>>(),
            )),
            std::sync::Arc::new(StringArray::from(
                rows.iter()
                    .map(|row| row.schema.as_str())
                    .collect::<Vec<_>>(),
            )),
            std::sync::Arc::new(UInt64Array::from(
                rows.iter()
                    .map(|row| u64::from(row.normalizer))
                    .collect::<Vec<_>>(),
            )),
            std::sync::Arc::new(StringArray::from(
                rows.iter()
                    .map(|row| row.availability.as_str())
                    .collect::<Vec<_>>(),
            )),
            std::sync::Arc::new(StringArray::from(bodies)),
        ],
    )?;
    let mut bytes = Vec::new();
    let mut writer = FileWriter::try_new(&mut bytes, &schema)?;
    if !rows.is_empty() {
        writer.write(&batch)?;
    }
    writer.finish()?;
    drop(writer);
    Ok(bytes)
}

fn list_jobs(dir: &Path) -> Vec<ExportJob> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.path().extension().and_then(|ext| ext.to_str()) == Some("json"))
        .filter_map(|entry| read_job(&entry.path()))
        .collect()
}

fn read_job(path: &Path) -> Option<ExportJob> {
    let bytes = fs::read(path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn write_job(dir: &Path, job: &ExportJob) -> Result<(), String> {
    let bytes = serde_json::to_vec(job).map_err(|err| err.to_string())?;
    write_atomic(&dir.join(format!("{}.json", job.job_id)), &bytes)
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|err| err.to_string())?;
    }
    let partial = PathBuf::from(format!("{}.partial", path.display()));
    {
        let mut file = File::create(&partial).map_err(|err| err.to_string())?;
        file.write_all(bytes).map_err(|err| err.to_string())?;
        file.sync_all().map_err(|err| err.to_string())?;
    }
    fs::rename(&partial, path).map_err(|err| err.to_string())?;
    if let Some(parent) = path.parent() {
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_all();
        }
    }
    Ok(())
}

fn artifact_path(dir: &Path, job: &ExportJob) -> PathBuf {
    let ext = if job.format == "arrow" {
        "arrow"
    } else {
        "jsonl"
    };
    dir.join(format!("{}.{ext}", job.job_id))
}

fn remove_artifact(dir: &Path, job: &ExportJob) {
    let _ = fs::remove_file(artifact_path(dir, job));
}

#[cfg(test)]
fn arrow_rows(bytes: &[u8]) -> Result<usize, String> {
    let reader =
        FileReader::try_new(std::io::Cursor::new(bytes), None).map_err(|err| err.to_string())?;
    let mut rows = 0;
    for batch in reader {
        rows += batch.map_err(|err| err.to_string())?.num_rows();
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use infra_model::{BodyState, ContentRecord, LlmFields, SpanRecord};

    fn span(start_ns: u64) -> SpanRecord {
        SpanRecord {
            namespace_id: [1; 16],
            span_record_id: [2; 16],
            accepted_seq: 1,
            received_ns: start_ns,
            source_digest: [0; 32],
            wire_schema_version: "0.2".into(),
            normalizer_version: 3,
            service_name: "demo".into(),
            service_version: None,
            environment: String::new(),
            service_instance_id: "i1".into(),
            sdk_name: "aelio-python".into(),
            sdk_version: "0.2.0".into(),
            sdk_language: "python".into(),
            content_capture: true,
            redaction_policy: "default-v1".into(),
            scope_name: "aelio".into(),
            scope_version: None,
            trace_id: [9; 16],
            span_id: [4; 8],
            span_name: "chat".into(),
            otel_kind: 1,
            status_code: 0,
            status_message: None,
            start_ns,
            end_ns: start_ns + 1,
            span_kind: "llm".into(),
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
            llm: Some(LlmFields {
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
                input_hashes: vec![[3; 16]],
                output_hashes: None,
                tool_defs_hash: None,
                chain_parent: None,
                chain_self: None,
                chain_alternatives: None,
                retry_attempt: None,
                retry_source: None,
                usage_status: "absent".into(),
                input_tokens: None,
                output_tokens: None,
                cache_read_tokens: None,
                cache_write_tokens: None,
                reasoning_tokens: None,
                usage_raw: None,
            }),
            tool: None,
            extra_attributes: Vec::new(),
            source_metadata: Vec::new(),
        }
    }

    fn content() -> ContentRecord {
        ContentRecord {
            namespace_id: [1; 16],
            content_id: [3; 16],
            hash: [3; 16],
            sha256: [4; 32],
            wire_schema_version: "0.2".into(),
            redaction_policy: "default-v1".into(),
            kind: "message".into(),
            byte_len: 11,
            body: Some("secret-body".into()),
            body_state: BodyState::Retained,
            first_accepted_seq: 1,
            first_accepted_ns: 1,
            expires_ns: u64::MAX,
        }
    }

    fn request(format: &str, include_content: bool, max_bytes: u64) -> ExportRequest {
        ExportRequest {
            tenant: [7; 16],
            format: format.into(),
            include_content,
            namespaces: vec![[1; 16]],
            window: Some((50, 200)),
            idempotency_key: "export-1".into(),
            max_bytes,
            now_ns: 1_000,
        }
    }

    fn snapshot() -> SnapshotData {
        SnapshotData {
            generation: 1,
            accepted_seq: 1,
            deletion_epoch: 4,
            spans: vec![span(10), span(100)],
            contents: vec![content()],
            observations: Vec::new(),
        }
    }

    #[test]
    fn metadata_jsonl_keeps_availability_and_omits_the_body() {
        let dir = tempfile::tempdir().unwrap();
        let job =
            finish_export(dir.path(), &request("jsonl", false, 1_000_000), &snapshot()).unwrap();
        assert_eq!(job.state, "complete");
        assert_eq!(job.rows, 1);
        assert_eq!(job.wire_schema_versions, vec!["0.2".to_string()]);
        assert_eq!(job.normalizer_versions, vec![3]);
        let bytes = fs::read(dir.path().join(format!("{}.jsonl", job.job_id))).unwrap();
        let text = String::from_utf8(bytes).unwrap();
        assert!(text.contains("\"content_availability\":\"available\""));
        assert!(!text.contains("secret-body"));
        assert!(!text.contains("\"body\""));
    }

    #[test]
    fn arrow_roundtrip_includes_a_body_only_when_requested() {
        let dir = tempfile::tempdir().unwrap();
        let job =
            finish_export(dir.path(), &request("arrow", true, 1_000_000), &snapshot()).unwrap();
        let bytes = fs::read(dir.path().join(format!("{}.arrow", job.job_id))).unwrap();
        assert_eq!(arrow_rows(&bytes).unwrap(), 1);
        assert!(bytes.windows(11).any(|window| window == b"secret-body"));
        let again = lookup_idempotency(dir.path(), &request("arrow", true, 1_000_000));
        match again {
            Existing::Same(found) => assert_eq!(found.job_id, job.job_id),
            _ => panic!("idempotent export was not reused"),
        }
    }

    #[test]
    fn a_budget_failure_has_no_artifact_and_deletion_hides_a_finished_one() {
        let dir = tempfile::tempdir().unwrap();
        let failed = finish_export(dir.path(), &request("jsonl", true, 1), &snapshot()).unwrap();
        assert_eq!(failed.state, "failed");
        assert!(failed.safe_error.as_deref() == Some("query_budget_exceeded"));
        assert!(!dir.path().join(format!("{}.jsonl", failed.job_id)).exists());
        let job = finish_export(
            dir.path(),
            &ExportRequest {
                idempotency_key: "other".into(),
                max_bytes: 1_000_000,
                ..request("jsonl", false, 1_000_000)
            },
            &snapshot(),
        )
        .unwrap();
        let hidden = refresh(dir.path(), job, 1_000, 5);
        assert_eq!(hidden.state, "invalidated");
        assert!(artifact_chunks(dir.path(), &hidden, || 5).is_none());
    }

    #[test]
    fn a_passed_deadline_fails_before_an_artifact_is_written() {
        let dir = tempfile::tempdir().unwrap();
        let job = finish_export_until(
            dir.path(),
            &request("jsonl", false, 1_000_000),
            &snapshot(),
            std::time::Instant::now(),
        )
        .unwrap();
        assert_eq!(job.state, "failed");
        assert_eq!(job.safe_error.as_deref(), Some("query_budget_exceeded"));
        assert!(!dir.path().join(format!("{}.jsonl", job.job_id)).exists());
    }

    #[test]
    fn cancel_and_expiry_remove_the_download() {
        let dir = tempfile::tempdir().unwrap();
        let job =
            finish_export(dir.path(), &request("jsonl", false, 1_000_000), &snapshot()).unwrap();
        let chunks = artifact_chunks(dir.path(), &job, || 4).unwrap();
        assert!(!chunks.is_empty());
        let cancelled = cancel(dir.path(), &job.job_id, &[7; 16]).unwrap();
        assert_eq!(cancelled.state, "cancelled");
        assert!(artifact_chunks(dir.path(), &cancelled, || 4).is_none());
        let replacement = finish_export(
            dir.path(),
            &ExportRequest {
                idempotency_key: "later".into(),
                ..request("jsonl", false, 1_000_000)
            },
            &snapshot(),
        )
        .unwrap();
        let expires_at_ns = replacement.expires_at_ns;
        let expired = refresh(dir.path(), replacement, expires_at_ns, 4);
        assert_eq!(expired.state, "expired");
        assert!(load_owned(dir.path(), &expired.job_id, &[8; 16]).is_none());
    }
}
