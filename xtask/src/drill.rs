use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use infra_model::span_record_id;
use infra_storage::{Catalog, RecordOutcome};

use crate::span::{now_ns, validated_span};

const TENANT: [u8; 16] = [7; 16];
const PROJECT: [u8; 16] = [8; 16];
const OTHER_TENANT: [u8; 16] = [3; 16];
const OTHER_PROJECT: [u8; 16] = [4; 16];

pub fn crash_matrix() -> Result<(), String> {
    let root = temp_dir("crash")?;
    let data = root.0.join("data");
    let ledger = root.0.join("ledger");
    let status = root.0.join("status");

    let mut paused = run_child(&data, &ledger, &["--phase", "before"])?;
    if let Err(err) = wait_status(&status, "before", Duration::from_secs(20)) {
        return Err(finish_child(&mut paused, err));
    }
    kill_child(paused)?;
    let spans = open_spans(&data, TENANT)?;
    if !spans.is_empty() || !ledger_lines(&ledger)?.is_empty() {
        return Err("kill before accept recorded an acknowledgment".into());
    }

    let mut running = run_child(&data, &ledger, &["--phase", "after", "--count", "4"])?;
    if let Err(err) = wait_status(&status, "after", Duration::from_secs(20)) {
        return Err(finish_child(&mut running, err));
    }
    let acked = ledger_lines(&ledger)?;
    if acked.len() != 4 {
        kill_child(running)?;
        return Err(format!(
            "expected 4 acknowledged spans, saw {}",
            acked.len()
        ));
    }
    kill_child(running)?;
    assert_acked(&data, &acked)?;

    let existing = open_spans(&data, TENANT)?;
    let catalog = open_catalog(&data)?;
    let (token, _) = catalog
        .provision_key(1, TENANT, PROJECT, vec!["ingest".into()])
        .map_err(|err| err.to_string())?;
    let scope = catalog
        .authenticate(&token)
        .map_err(|err| err.to_string())?;
    let receipt = catalog
        .accept(
            &scope,
            "demo",
            "",
            vec![existing[0].clone()],
            vec![],
            now_ns(),
        )
        .map_err(|err| err.to_string())?;
    let stored = spans_of(&catalog, TENANT)?.len();
    if !matches!(receipt.spans.first(), Some(RecordOutcome::Duplicate)) {
        return Err(format!(
            "resend after kill was not a duplicate: {receipt:?}"
        ));
    }
    if stored != existing.len() {
        return Err("duplicate resend changed the stored span count".into());
    }
    println!(
        "crash-matrix ok acked={} kill_before_accept=0 duplicates_ignored=1",
        acked.len()
    );
    Ok(())
}

pub fn crash_child() -> Result<(), String> {
    let args: Vec<String> = std::env::args().skip(2).collect();
    let mut data = None;
    let mut ledger = None;
    let mut phase = "run".to_string();
    let mut count = 1u32;
    let mut index = 0usize;
    while index < args.len() {
        match args[index].as_str() {
            "--data" => data = args.get(index + 1).cloned(),
            "--ledger" => ledger = args.get(index + 1).cloned(),
            "--phase" => phase = args.get(index + 1).cloned().unwrap_or_default(),
            "--count" => {
                count = args
                    .get(index + 1)
                    .and_then(|value| value.parse().ok())
                    .ok_or("crash-child --count N")?
            }
            other => return Err(format!("unknown crash-child arg {other}")),
        }
        index += 2;
    }
    let data = data.ok_or("crash-child --data DIR")?;
    let ledger = ledger.ok_or("crash-child --ledger FILE")?;
    let status = Path::new(&data)
        .parent()
        .unwrap_or(Path::new("."))
        .join("status");
    let catalog = open_catalog(Path::new(&data))?;
    let (token, _) = catalog
        .provision_key(1, TENANT, PROJECT, vec!["ingest".into()])
        .map_err(|err| err.to_string())?;
    let scope = catalog
        .authenticate(&token)
        .map_err(|err| err.to_string())?;
    if phase == "before" {
        write_status(&status, "before")?;
        wait_for_go(&status)?;
    }
    for n in 0..count {
        let mut trace = [9u8; 16];
        let mut span_id = [4u8; 8];
        trace[12..].copy_from_slice(&n.to_be_bytes());
        span_id[4..].copy_from_slice(&n.to_be_bytes());
        let record = validated_span(trace, span_id);
        let receipt = catalog
            .accept(&scope, "demo", "", vec![record], vec![], now_ns())
            .map_err(|err| err.to_string())?;
        if !matches!(receipt.spans.first(), Some(RecordOutcome::Accepted)) {
            return Err(format!("accept {n} was not acknowledged: {receipt:?}"));
        }
        let namespaces = catalog
            .list_namespace_ids(&TENANT)
            .map_err(|err| err.to_string())?;
        let namespace = namespaces
            .first()
            .map(|(id, _)| *id)
            .ok_or("accepted span has no namespace")?;
        let id = span_record_id(&namespace, &trace, &span_id);
        append_ledger(Path::new(&ledger), &hex::encode(id))?;
    }
    if phase == "after" {
        write_status(&status, "after")?;
        wait_for_go(&status)?;
    }
    Ok(())
}

pub fn restore_drill() -> Result<(), String> {
    let root = temp_dir("restore")?;
    let source = root.0.join("source");
    let backup = root.0.join("backup");
    let dest = root.0.join("dest");
    let catalog = open_catalog(&source)?;
    let (token, _) = catalog
        .provision_key(1, TENANT, PROJECT, vec!["ingest".into()])
        .map_err(|err| err.to_string())?;
    let scope = catalog
        .authenticate(&token)
        .map_err(|err| err.to_string())?;
    catalog
        .accept(
            &scope,
            "demo",
            "",
            vec![validated_span([9; 16], [4; 8])],
            vec![],
            now_ns(),
        )
        .map_err(|err| err.to_string())?;
    catalog.seal_local().map_err(|err| err.to_string())?;
    let before_next = catalog
        .read_u64_meta("next_seq")
        .map_err(|err| err.to_string())?;
    let reserved = catalog
        .read_u64_meta("seq_reserved_until")
        .map_err(|err| err.to_string())?;
    let source_spans = spans_of(&catalog, TENANT)?;
    catalog
        .backup_catalog(&backup)
        .map_err(|err| err.to_string())?;
    let plan = infra_storage::reconstruct_dry_run(&backup).map_err(|err| err.to_string())?;
    if plan.replay.iter().any(|op| op.kind == "reserve") {
        return Err(
            "dry-run replayed a sequence reserve already inside the backup checkpoint".into(),
        );
    }
    drop(catalog);
    let restored = Catalog::restore_from(&backup, &dest, 3, Duration::from_secs(7 * 86_400))
        .map_err(|err| err.to_string())?;
    let next = restored
        .read_u64_meta("next_seq")
        .map_err(|err| err.to_string())?;
    let restored_reserved = restored
        .read_u64_meta("seq_reserved_until")
        .map_err(|err| err.to_string())?;
    if next != restored_reserved || next < reserved || next <= before_next {
        return Err(format!(
            "restore did not skip the reserved block: next={next} reserved={restored_reserved} source_next={before_next} source_reserved={reserved}"
        ));
    }
    let spans = spans_of(&restored, TENANT)?;
    if spans.len() != source_spans.len()
        || spans
            .iter()
            .map(|span| span.span_record_id)
            .collect::<Vec<_>>()
            != source_spans
                .iter()
                .map(|span| span.span_record_id)
                .collect::<Vec<_>>()
    {
        return Err("restored spans do not match the backup".into());
    }
    let (token, _) = restored
        .provision_key(1, TENANT, PROJECT, vec!["ingest".into()])
        .map_err(|err| err.to_string())?;
    let scope = restored
        .authenticate(&token)
        .map_err(|err| err.to_string())?;
    let receipt = restored
        .accept(
            &scope,
            "demo",
            "",
            vec![validated_span([6; 16], [2; 8])],
            vec![],
            now_ns(),
        )
        .map_err(|err| err.to_string())?;
    if !matches!(receipt.spans.first(), Some(RecordOutcome::Accepted)) {
        return Err(format!("accept after restore failed: {receipt:?}"));
    }
    if receipt.accepted_watermark < reserved {
        return Err(format!(
            "accept after restore reused a reserved sequence {}",
            receipt.accepted_watermark
        ));
    }
    println!(
        "restore-drill ok spans={} next_seq={next} skipped_until={reserved}",
        spans.len()
    );
    Ok(())
}

pub fn isolation() -> Result<(), String> {
    let root = temp_dir("isolation")?;
    let catalog = open_catalog(&root.0)?;
    let (token_a, _) = catalog
        .provision_key(1, TENANT, PROJECT, vec!["ingest".into()])
        .map_err(|err| err.to_string())?;
    let (token_b, _) = catalog
        .provision_key(1, OTHER_TENANT, OTHER_PROJECT, vec!["ingest".into()])
        .map_err(|err| err.to_string())?;
    let scope_a = catalog
        .authenticate(&token_a)
        .map_err(|err| err.to_string())?;
    let scope_b = catalog
        .authenticate(&token_b)
        .map_err(|err| err.to_string())?;
    catalog
        .accept(
            &scope_a,
            "alpha",
            "",
            vec![validated_span([9; 16], [1; 8])],
            vec![],
            now_ns(),
        )
        .map_err(|err| err.to_string())?;
    catalog
        .accept(
            &scope_b,
            "beta",
            "",
            vec![validated_span([8; 16], [2; 8])],
            vec![],
            now_ns(),
        )
        .map_err(|err| err.to_string())?;
    let spans_a = spans_of(&catalog, TENANT)?;
    let spans_b = spans_of(&catalog, OTHER_TENANT)?;
    if spans_a.len() != 1 || spans_b.len() != 1 {
        return Err(format!(
            "expected one span per tenant, got {} and {}",
            spans_a.len(),
            spans_b.len()
        ));
    }
    if spans_a[0].trace_id == spans_b[0].trace_id
        || spans_a[0].namespace_id == spans_b[0].namespace_id
    {
        return Err("tenants share a trace or namespace".into());
    }
    if spans_a
        .iter()
        .any(|span| span.trace_id == spans_b[0].trace_id)
        || spans_b
            .iter()
            .any(|span| span.trace_id == spans_a[0].trace_id)
    {
        return Err("snapshot included another tenant's span".into());
    }
    println!("isolation ok namespaces=2");
    Ok(())
}

pub fn restart_drill() -> Result<(), String> {
    let root = temp_dir("restart")?;
    let data = root.0.join("data");
    {
        let catalog = open_catalog(&data)?;
        let (token, _) = catalog
            .provision_key(1, TENANT, PROJECT, vec!["ingest".into()])
            .map_err(|err| err.to_string())?;
        let scope = catalog
            .authenticate(&token)
            .map_err(|err| err.to_string())?;
        catalog
            .accept(
                &scope,
                "demo",
                "",
                vec![validated_span([9; 16], [4; 8])],
                vec![],
                now_ns(),
            )
            .map_err(|err| err.to_string())?;
    }
    let before = open_spans(&data, TENANT)?;
    let port = free_port()?;
    let config = root.0.join("aelioinfra.toml");
    fs::write(&config, config_text(&data, port)).map_err(|err| err.to_string())?;
    let bin = server_bin()?;
    let mut first = spawn_server(&bin, &config, &root.0.join("server-1.log"))?;
    if !wait_ready(port, Duration::from_secs(5)) {
        let _ = first.kill();
        return Err(format!(
            "server was not ready within 5s\n{}",
            tail(&root.0.join("server-1.log"))
        ));
    }
    terminate(&first)?;
    wait_exit(&mut first, Duration::from_secs(10))?;
    let started = Instant::now();
    let mut second = spawn_server(&bin, &config, &root.0.join("server-2.log"))?;
    if !wait_ready(port, Duration::from_secs(5)) {
        let _ = second.kill();
        return Err(format!(
            "restart was not ready within 5s after {}ms\n{}",
            started.elapsed().as_millis(),
            tail(&root.0.join("server-2.log"))
        ));
    }
    let ready_ms = started.elapsed().as_millis();
    let _ = second.kill();
    let _ = second.wait();
    let after = open_spans(&data, TENANT)?;
    if after.len() != before.len() || after[0].span_record_id != before[0].span_record_id {
        return Err("restart changed the acknowledged span".into());
    }
    check_systemd_units()?;
    println!("restart-drill ok ready_ms={ready_ms} spans={}", after.len());
    Ok(())
}

fn run_child(data: &Path, ledger: &Path, extra: &[&str]) -> Result<Child, String> {
    let exe = std::env::current_exe().map_err(|err| err.to_string())?;
    let mut command = Command::new(exe);
    command
        .arg("crash-child")
        .arg("--data")
        .arg(data)
        .arg("--ledger")
        .arg(ledger);
    command.args(extra);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| err.to_string())
}

fn kill_child(mut child: Child) -> Result<(), String> {
    let _ = child.kill();
    let _ = child.wait();
    Ok(())
}

fn finish_child(child: &mut Child, err: String) -> String {
    let _ = child.kill();
    let mut stderr = String::new();
    if let Some(mut pipe) = child.stderr.take() {
        let _ = pipe.read_to_string(&mut stderr);
    }
    let _ = child.wait();
    format!("{err}\n{stderr}")
}

fn wait_status(path: &Path, expected: &str, limit: Duration) -> Result<(), String> {
    let started = Instant::now();
    while started.elapsed() < limit {
        if fs::read_to_string(path).ok().as_deref() == Some(expected) {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(20));
    }
    Err(format!("timed out waiting for status {expected}"))
}

fn wait_for_go(status: &Path) -> Result<(), String> {
    let go = status.with_file_name("go");
    loop {
        if go.is_file() {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn write_status(path: &Path, value: &str) -> Result<(), String> {
    let mut file = File::create(path).map_err(|err| err.to_string())?;
    file.write_all(value.as_bytes())
        .map_err(|err| err.to_string())?;
    file.sync_all().map_err(|err| err.to_string())
}

fn append_ledger(path: &Path, line: &str) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|err| err.to_string())?;
    writeln!(file, "{line}").map_err(|err| err.to_string())?;
    file.sync_all().map_err(|err| err.to_string())
}

fn ledger_lines(path: &Path) -> Result<Vec<String>, String> {
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err.to_string()),
    };
    Ok(text
        .lines()
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect())
}

fn assert_acked(data: &Path, acked: &[String]) -> Result<(), String> {
    let spans = open_spans(data, TENANT)?;
    let ids: Vec<String> = spans
        .iter()
        .map(|span| hex::encode(span.span_record_id))
        .collect();
    for id in acked {
        if !ids.iter().any(|stored| stored == id) {
            return Err(format!("acknowledged span {id} is missing after SIGKILL"));
        }
    }
    Ok(())
}

fn open_catalog(dir: &Path) -> Result<Catalog, String> {
    Catalog::open(dir, true, 3, Duration::from_secs(7 * 86_400)).map_err(|err| err.to_string())
}

fn open_spans(dir: &Path, tenant: [u8; 16]) -> Result<Vec<infra_model::SpanRecord>, String> {
    let catalog = open_catalog(dir)?;
    spans_of(&catalog, tenant)
}

fn spans_of(catalog: &Catalog, tenant: [u8; 16]) -> Result<Vec<infra_model::SpanRecord>, String> {
    let namespaces = catalog
        .list_namespace_ids(&tenant)
        .map_err(|err| err.to_string())?;
    let Some((namespace, _)) = namespaces.first() else {
        return Ok(Vec::new());
    };
    let snapshot = catalog
        .snapshot(&[*namespace])
        .map_err(|err| err.to_string())?;
    Ok(snapshot.spans)
}

fn free_port() -> Result<u16, String> {
    let listener = TcpListener::bind("127.0.0.1:0").map_err(|err| err.to_string())?;
    let port = listener.local_addr().map_err(|err| err.to_string())?.port();
    drop(listener);
    Ok(port)
}

fn config_text(data: &Path, port: u16) -> String {
    format!(
        r#"[server]
listen = "127.0.0.1:{port}"
base_path = ""
dev_insecure_http = true
trusted_proxies = []
cors_allowed_origins = []
shutdown_drain_s = 1

[storage]
data_dir = "{data}"
mode = "local"
shard_id = "shard-drill"
quick_repair = true
disk_reserve_stop_pct = 20
disk_reserve_alert_pct = 30
cache_max_bytes = "64MiB"

[ingest]
max_wire_bytes = "16MiB"
max_expanded_bytes = "32MiB"
max_records = 8192
admission_past_window = "24h"
admission_future_skew = "10m"
identity_window_days = 3
accept_unknown_aelio_attributes = true
supported_schema_versions = ["0.2"]
writer_group_max_ms = 5
writer_group_max_bytes = "4MiB"

[segments]
seal_max_age = "30s"
seal_max_bytes = "128MiB"
seal_max_rows = 500000
l1_min_files = 32
l1_max_age = "15m"

[query]
interactive_timeout = "15s"
export_timeout = "5m"
memory_global = "8GiB"
memory_per_query = "1GiB"
max_concurrent = 10
max_concurrent_per_tenant = 2
max_scan_bytes = "2GiB"
max_result_rows = 10000

[retention]
facts_days = 30
content_days = 7

[backup]
catalog_interval = "5m"
keep = 288
"#,
        data = data.display(),
    )
}

fn server_bin() -> Result<PathBuf, String> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("..");
    let status = Command::new("cargo")
        .args(["build", "-p", "infra-cli", "--offline", "--locked"])
        .current_dir(&root)
        .status()
        .map_err(|err| err.to_string())?;
    if !status.success() {
        return Err("cargo build -p infra-cli failed".into());
    }
    let bin = root.join("target/debug/aelioinfra");
    if !bin.is_file() {
        return Err(format!("missing server binary {}", bin.display()));
    }
    Ok(bin)
}

fn spawn_server(bin: &Path, config: &Path, log_path: &Path) -> Result<Child, String> {
    let log = File::create(log_path).map_err(|err| err.to_string())?;
    let err = log.try_clone().map_err(|err| err.to_string())?;
    Command::new(bin)
        .args(["serve", "--config"])
        .arg(config)
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err))
        .spawn()
        .map_err(|err| err.to_string())
}

fn wait_ready(port: u16, limit: Duration) -> bool {
    let started = Instant::now();
    let addr = format!("127.0.0.1:{port}");
    while started.elapsed() < limit {
        let Ok(parsed) = addr.parse() else {
            return false;
        };
        if let Ok(mut stream) = TcpStream::connect_timeout(&parsed, Duration::from_millis(200)) {
            let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
            let _ = stream.write_all(
                format!("GET /health/ready HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            );
            let mut body = String::new();
            let _ = stream.read_to_string(&mut body);
            if body.starts_with("HTTP/1.1 200") || body.starts_with("HTTP/1.0 200") {
                return true;
            }
        }
        thread::sleep(Duration::from_millis(30));
    }
    false
}

fn terminate(child: &Child) -> Result<(), String> {
    let rc = unsafe { libc::kill(child.id() as i32, libc::SIGTERM) };
    if rc != 0 {
        return Err(format!(
            "SIGTERM failed: {}",
            std::io::Error::last_os_error()
        ));
    }
    Ok(())
}

fn wait_exit(child: &mut Child, limit: Duration) -> Result<(), String> {
    let started = Instant::now();
    while started.elapsed() < limit {
        if child.try_wait().map_err(|err| err.to_string())?.is_some() {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(30));
    }
    let _ = child.kill();
    Err("server did not exit after SIGTERM".into())
}

fn check_systemd_units() -> Result<(), String> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../deploy/systemd");
    let service =
        fs::read_to_string(root.join("aelioinfra.service")).map_err(|err| err.to_string())?;
    let socket =
        fs::read_to_string(root.join("aelioinfra.socket")).map_err(|err| err.to_string())?;
    if !service.contains("Requires=aelioinfra.socket") || !socket.contains("ListenStream=") {
        return Err("systemd units do not keep the listening socket across restart".into());
    }
    Ok(())
}

fn tail(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_default()
}

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn temp_dir(name: &str) -> Result<TempDir, String> {
    let path = std::env::temp_dir().join(format!("aelioinfra-{name}-{}", now_ns()));
    fs::create_dir_all(&path).map_err(|err| err.to_string())?;
    Ok(TempDir(path))
}

const PYTHON_EXPORT: &str = r#"
import sys, time
from aelio.exporter import HttpTransport, encode_spans
from opentelemetry.proto.collector.trace.v1 import trace_service_pb2 as trace_svc

endpoint, token, language = sys.argv[1:4]
now = time.time_ns()
resource = {
    "service.name": "demo",
    "service.instance.id": "sdk-e2e",
    "deployment.environment.name": "dev",
    "aelio.schema_version": "0.2",
    "aelio.sdk.name": "aelio-python",
    "aelio.sdk.version": "0.2.0",
    "aelio.sdk.language": language,
    "aelio.content.capture": False,
    "aelio.redaction.policy": "default-v1",
}
apis = [
    ("openai", "openai.chat_completions", False),
    ("openai", "openai.chat_completions", True),
    ("openai", "openai.responses", False),
    ("openai", "openai.responses", True),
    ("anthropic", "anthropic.messages", False),
    ("anthropic", "anthropic.messages", True),
]
spans = []
for index, (provider, api, stream) in enumerate(apis):
    trace_id = "11" * 15 + f"{index:02x}"
    span_id = "01" * 7 + f"{index:02x}"
    spans.append({
        "trace_id": trace_id,
        "span_id": span_id,
        "name": "chat",
        "kind": 1,
        "start_ns": now - 1_000_000,
        "end_ns": now,
        "status": "UNSET",
        "attributes": {
            "aelio.span.kind": "llm",
            "aelio.capture.layer": "wire",
            "aelio.timing.source": "measured",
            "aelio.case.id": trace_id,
            "aelio.case.source": "new",
            "aelio.case.confidence": 1.0,
            "aelio.capture.partial": False,
            "aelio.llm.provider": provider,
            "aelio.llm.api": api,
            "aelio.llm.request.model": "gpt-test",
            "aelio.llm.request.stream": stream,
            "aelio.llm.input.messages": [],
            "aelio.llm.output.messages": [],
            "aelio.usage.status": "absent",
        },
    })
body = encode_spans(resource, spans)
result = HttpTransport(endpoint, token, 30).send("traces", body)
rejected = -1
message = ""
if result.body:
    msg = trace_svc.ExportTraceServiceResponse()
    msg.ParseFromString(result.body)
    if msg.HasField("partial_success"):
        rejected = msg.partial_success.rejected_spans
        message = msg.partial_success.error_message
    else:
        rejected = 0
elif result.status is not None and 200 <= result.status < 300:
    rejected = 0
print(f"status={result.status} rejected={rejected} error={result.error or ''} message={message}")
sys.exit(0 if result.status == 200 and rejected == 0 else 1)
"#;

pub fn sdk_e2e() -> Result<(), String> {
    let checkout = aelioscope_root()?;
    let python_src = checkout.join("packages/python/src");
    let node_internal = checkout.join("packages/node/dist/internal.mjs");
    if !python_src.join("aelio/exporter.py").is_file() || !node_internal.is_file() {
        return Err(format!(
            "sdk-e2e not_run: Aelioscope exporters were not found under {}",
            checkout.display()
        ));
    }
    probe_python(&python_src)?;
    probe_node(&node_internal)?;

    let root = temp_dir("sdk")?;
    let data = root.0.join("data");
    let token = {
        let catalog = open_catalog(&data)?;
        let (token, _) = catalog
            .provision_key(1, TENANT, PROJECT, vec!["ingest".into()])
            .map_err(|err| err.to_string())?;
        token
    };
    let port = free_port()?;
    let config = root.0.join("aelioinfra.toml");
    fs::write(&config, config_text(&data, port)).map_err(|err| err.to_string())?;
    let bin = server_bin()?;
    let mut server = spawn_server(&bin, &config, &root.0.join("server.log"))?;
    if !wait_ready(port, Duration::from_secs(15)) {
        let _ = server.kill();
        let _ = server.wait();
        return Err(format!(
            "sdk-e2e fail: receiver was not ready\n{}",
            tail(&root.0.join("server.log"))
        ));
    }
    let endpoint = format!("http://127.0.0.1:{port}");
    let log = root.0.join("server.log");
    let python = export_python(&python_src, &endpoint, &token);
    let node = if python.is_ok() {
        export_node(&root.0, &node_internal, &endpoint, &token)
    } else {
        Err("sdk-e2e fail: node was not started".into())
    };
    let _ = server.kill();
    let _ = server.wait();
    if let Err(err) = python {
        return Err(format!("{err}\n{}", tail(&log)));
    }
    if let Err(err) = node {
        return Err(format!("{err}\n{}", tail(&log)));
    }
    let spans = open_spans(&data, TENANT)?;
    let mut traces: Vec<String> = spans
        .iter()
        .map(|span| hex::encode(span.trace_id))
        .collect();
    traces.sort();
    let mut expected = Vec::new();
    for index in 0..6 {
        expected.push(format!("{}{index:02x}", "11".repeat(15)));
        expected.push(format!("{}{index:02x}", "22".repeat(15)));
    }
    expected.sort();
    if traces != expected {
        return Err(format!(
            "sdk-e2e fail: stored traces {traces:?}, expected {expected:?}"
        ));
    }
    println!(
        "sdk-e2e partial languages=python,node spans=12 apis=openai.chat_completions,openai.responses,anthropic.messages stream=true,false"
    );
    Ok(())
}

pub fn benchmark() -> Result<(), String> {
    let root = temp_dir("bench")?;
    let catalog = open_catalog(&root.0)?;
    let (token, _) = catalog
        .provision_key(1, TENANT, PROJECT, vec!["ingest".into()])
        .map_err(|err| err.to_string())?;
    let scope = catalog
        .authenticate(&token)
        .map_err(|err| err.to_string())?;
    let count = 32u32;
    let started = Instant::now();
    for index in 0..count {
        let mut trace = [0x41; 16];
        trace[14] = (index >> 8) as u8;
        trace[15] = index as u8;
        let mut span_id = [0x42; 8];
        span_id[6] = (index >> 8) as u8;
        span_id[7] = index as u8;
        let now = now_ns();
        catalog
            .accept(
                &scope,
                "demo",
                "dev",
                vec![validated_span(trace, span_id)],
                vec![],
                now,
            )
            .map_err(|err| err.to_string())?;
    }
    let elapsed_ms = started.elapsed().as_millis();
    let rate = if elapsed_ms == 0 {
        u128::from(count)
    } else {
        u128::from(count) * 1000 / elapsed_ms
    };
    println!(
        "benchmark partial spans={count} elapsed_ms={elapsed_ms} accepts_per_s={rate} host=shared-developer gap=not-a-launch-profile"
    );
    Ok(())
}

fn aelioscope_root() -> Result<PathBuf, String> {
    if let Some(path) = std::env::var_os("AELIOSCOPE_ROOT") {
        return Ok(PathBuf::from(path));
    }
    Ok(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../Aelioscope"))
}

fn probe_python(python_src: &Path) -> Result<(), String> {
    let output = Command::new("python3")
        .arg("-c")
        .arg("from aelio.exporter import encode_spans, HttpTransport")
        .env("PYTHONPATH", python_src)
        .output()
        .map_err(|err| format!("sdk-e2e not_run: python3: {err}"))?;
    if output.status.success() {
        Ok(())
    } else {
        Err(format!(
            "sdk-e2e not_run: python exporter import failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}

fn probe_node(internal: &Path) -> Result<(), String> {
    let script = format!(
        "import {{ HttpTransport, protobuf }} from '{}';\n",
        file_url(internal)
    );
    let output = Command::new("node")
        .arg("--input-type=module")
        .arg("--eval")
        .arg(&script)
        .output()
        .map_err(|err| format!("sdk-e2e not_run: node: {err}"))?;
    if output.status.success() {
        Ok(())
    } else {
        Err(format!(
            "sdk-e2e not_run: node exporter import failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}

fn export_python(python_src: &Path, endpoint: &str, token: &str) -> Result<(), String> {
    let mut child = Command::new("python3")
        .arg("-")
        .arg(endpoint)
        .arg(token)
        .arg("python")
        .env("PYTHONPATH", python_src)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| format!("sdk-e2e fail: python3: {err}"))?;
    child
        .stdin
        .take()
        .ok_or_else(|| "sdk-e2e fail: python stdin".to_string())?
        .write_all(PYTHON_EXPORT.as_bytes())
        .map_err(|err| format!("sdk-e2e fail: python stdin: {err}"))?;
    let output = child
        .wait_with_output()
        .map_err(|err| format!("sdk-e2e fail: python: {err}"))?;
    if output.status.success() {
        Ok(())
    } else {
        Err(format!(
            "sdk-e2e fail: python export was rejected\n{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ))
    }
}

fn export_node(dir: &Path, internal: &Path, endpoint: &str, token: &str) -> Result<(), String> {
    let script_path = dir.join("export.mjs");
    let script = format!(
        r#"import {{ HttpTransport, protobuf }} from "{url}";
const [endpoint, token] = process.argv.slice(2);
const now = BigInt(Date.now()) * 1000000n;
const resource = {{
  "service.name": "demo",
  "service.instance.id": "sdk-e2e",
  "deployment.environment.name": "dev",
  "aelio.schema_version": "0.2",
  "aelio.sdk.name": "aelio-node",
  "aelio.sdk.version": "0.2.0",
  "aelio.sdk.language": "javascript",
  "aelio.content.capture": false,
  "aelio.redaction.policy": "default-v1",
}};
const apis = [
  ["openai", "openai.chat_completions", false],
  ["openai", "openai.chat_completions", true],
  ["openai", "openai.responses", false],
  ["openai", "openai.responses", true],
  ["anthropic", "anthropic.messages", false],
  ["anthropic", "anthropic.messages", true],
];
const spans = apis.map(([provider, api, stream], index) => {{
  const traceId = "22".repeat(15) + index.toString(16).padStart(2, "0");
  const spanId = "02".repeat(7) + index.toString(16).padStart(2, "0");
  return {{
    trace_id: traceId,
    span_id: spanId,
    name: "chat",
    kind: 1,
    start_ns: now - 1000000n,
    end_ns: now,
    status: "UNSET",
    attributes: {{
      "aelio.span.kind": "llm",
      "aelio.capture.layer": "wire",
      "aelio.timing.source": "measured",
      "aelio.case.id": traceId,
      "aelio.case.source": "new",
      "aelio.case.confidence": 1,
      "aelio.capture.partial": false,
      "aelio.llm.provider": provider,
      "aelio.llm.api": api,
      "aelio.llm.request.model": "gpt-test",
      "aelio.llm.request.stream": stream,
      "aelio.llm.input.messages": [],
      "aelio.llm.output.messages": [],
      "aelio.usage.status": "absent",
    }},
  }};
}});
const body = protobuf.encodeSpans(resource, spans, "0.2.0");
const transport = new HttpTransport(endpoint, token, 30000, "0.2.0");
const result = await transport.send("traces", body);
transport.close();
const rejected = protobuf.rejectedCount(result.body);
const text = new TextDecoder().decode(result.body);
console.log(`status=${{result.status}} rejected=${{rejected}} error=${{result.error ?? ""}} body=${{text}}`);
if (result.status !== 200 || rejected !== 0) process.exit(1);
"#,
        url = file_url(internal),
    );
    fs::write(&script_path, script).map_err(|err| format!("sdk-e2e fail: {err}"))?;
    let output = Command::new("node")
        .arg(&script_path)
        .arg(endpoint)
        .arg(token)
        .output()
        .map_err(|err| format!("sdk-e2e fail: node: {err}"))?;
    if output.status.success() {
        Ok(())
    } else {
        Err(format!(
            "sdk-e2e fail: node export was rejected\n{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ))
    }
}

fn file_url(path: &Path) -> String {
    format!("file://{}", path.display())
}
