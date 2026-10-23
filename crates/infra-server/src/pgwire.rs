//! Postgres protocol v3 simple query, loopback only.
//!
//! The password is an `ark_`, `ack_`, or `adk_` API token. The socket refuses
//! any non-loopback bind or peer, and it answers SSLRequest with `N`, so this
//! cleartext exchange does not leave the machine. Statements go through
//! `run_spans_sql_within`, the same guard as `POST /api/v1/query`.

use std::sync::Arc;

use infra_query::{ExecBudget, QueryError, SqlTable, run_spans_sql_within};
use infra_storage::Catalog;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const MAX_MESSAGE: usize = 8 * 1024 * 1024;
const PROTOCOL_3: i32 = 196608;
const SSL_REQUEST: i32 = 80877103;

pub async fn serve_sql(
    listen: &str,
    catalog: Arc<Catalog>,
    max_rows: usize,
) -> Result<(std::net::SocketAddr, tokio::task::JoinHandle<()>), String> {
    let addr: std::net::SocketAddr = listen
        .parse()
        .map_err(|_| format!("sql listen {listen} is not a socket address"))?;
    if !addr.ip().is_loopback() {
        return Err("sql listen must be a loopback address".into());
    }
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|err| format!("sql bind {listen}: {err}"))?;
    let bound = listener
        .local_addr()
        .map_err(|err| format!("sql listen: {err}"))?;
    if !bound.ip().is_loopback() {
        return Err("sql listen must be a loopback address".into());
    }
    let task = tokio::spawn(async move {
        loop {
            let Ok((socket, peer)) = listener.accept().await else {
                break;
            };
            if !peer.ip().is_loopback() {
                continue;
            }
            let catalog = Arc::clone(&catalog);
            tokio::spawn(async move {
                let _ = session(socket, catalog, max_rows).await;
            });
        }
    });
    Ok((bound, task))
}

async fn session(mut socket: TcpStream, catalog: Arc<Catalog>, max_rows: usize) -> Result<(), ()> {
    let startup = read_startup(&mut socket).await?;
    if i32::from_be_bytes(startup[4..8].try_into().map_err(|_| ())?) != PROTOCOL_3 {
        return Err(());
    }
    write_auth_request(&mut socket).await?;
    let (tag, payload) = read_message(&mut socket).await?;
    if tag != b'p' {
        return Err(());
    }
    let password = cstr(&payload);
    let scope = match catalog.authenticate(&password) {
        Ok(scope)
            if password.starts_with("ark_")
                || password.starts_with("ack_")
                || password.starts_with("adk_") =>
        {
            scope
        }
        _ => {
            write_error(&mut socket, "28000", "authentication failed").await?;
            return Err(());
        }
    };
    write_auth_ok(&mut socket).await?;
    write_parameter(&mut socket, "server_version", "14.0").await?;
    write_parameter(&mut socket, "client_encoding", "UTF8").await?;
    write_ready(&mut socket).await?;
    loop {
        let (tag, payload) = read_message(&mut socket).await?;
        if tag == b'X' {
            return Ok(());
        }
        if tag != b'Q' {
            write_error(&mut socket, "42601", "only simple queries are accepted").await?;
            write_ready(&mut socket).await?;
            continue;
        }
        let sql = cstr(&payload);
        match run_query(&catalog, &scope.tenant, &sql, max_rows).await {
            Ok(table) => {
                write_description(&mut socket, &table.columns).await?;
                for row in &table.rows {
                    write_row(&mut socket, row).await?;
                }
                write_complete(&mut socket, table.rows.len()).await?;
            }
            Err(message) => write_error(&mut socket, "42601", &message).await?,
        }
        write_ready(&mut socket).await?;
    }
}

async fn run_query(
    catalog: &Catalog,
    tenant: &[u8; 16],
    sql: &str,
    max_rows: usize,
) -> Result<SqlTable, String> {
    if sql.trim().is_empty() {
        return Err("empty query".into());
    }
    let ids = catalog
        .list_namespace_ids(tenant)
        .map_err(|_| "namespace lookup failed".to_string())?;
    let ids: Vec<[u8; 16]> = ids.into_iter().map(|(id, _)| id).collect();
    let snapshot = catalog
        .snapshot(&ids)
        .map_err(|_| "snapshot failed".to_string())?;
    let mut budget = ExecBudget::standard();
    budget.max_rows = max_rows.max(1);
    match run_spans_sql_within(&snapshot.spans, sql, budget).await {
        Ok(table) => Ok(table),
        Err(QueryError::BudgetExceeded) => Err("query budget exceeded".into()),
        Err(QueryError::Invalid | QueryError::CursorInvalid | QueryError::CursorExpired) => {
            Err("query rejected".into())
        }
    }
}

async fn read_startup(socket: &mut TcpStream) -> Result<Vec<u8>, ()> {
    let mut buf = Vec::new();
    read_until(socket, &mut buf, 8).await?;
    let len = be_usize(&buf[0..4])?;
    read_until(socket, &mut buf, len).await?;
    if len == 8 && i32::from_be_bytes(buf[4..8].try_into().map_err(|_| ())?) == SSL_REQUEST {
        socket.write_all(b"N").await.map_err(|_| ())?;
        buf.clear();
        read_until(socket, &mut buf, 8).await?;
        let len = be_usize(&buf[0..4])?;
        read_until(socket, &mut buf, len).await?;
    }
    Ok(buf)
}

async fn read_until(socket: &mut TcpStream, buf: &mut Vec<u8>, len: usize) -> Result<(), ()> {
    if len > MAX_MESSAGE {
        return Err(());
    }
    while buf.len() < len {
        let mut tmp = [0u8; 4096];
        let n = socket.read(&mut tmp).await.map_err(|_| ())?;
        if n == 0 {
            return Err(());
        }
        let room = MAX_MESSAGE.saturating_sub(buf.len());
        if n > room {
            return Err(());
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    Ok(())
}

async fn read_message(socket: &mut TcpStream) -> Result<(u8, Vec<u8>), ()> {
    let mut head = [0u8; 5];
    socket.read_exact(&mut head).await.map_err(|_| ())?;
    let len = be_usize(&head[1..5])?;
    if len < 4 {
        return Err(());
    }
    let mut payload = vec![0u8; len - 4];
    socket.read_exact(&mut payload).await.map_err(|_| ())?;
    Ok((head[0], payload))
}

fn be_usize(bytes: &[u8]) -> Result<usize, ()> {
    let raw = u32::from_be_bytes(bytes.try_into().map_err(|_| ())?) as usize;
    if raw > MAX_MESSAGE { Err(()) } else { Ok(raw) }
}

fn cstr(bytes: &[u8]) -> String {
    let end = bytes
        .iter()
        .position(|byte| *byte == 0)
        .unwrap_or(bytes.len());
    String::from_utf8_lossy(&bytes[..end]).into_owned()
}

async fn write_auth_request(socket: &mut TcpStream) -> Result<(), ()> {
    let mut msg = vec![b'R'];
    msg.extend_from_slice(&8i32.to_be_bytes());
    msg.extend_from_slice(&3i32.to_be_bytes());
    socket.write_all(&msg).await.map_err(|_| ())
}

async fn write_auth_ok(socket: &mut TcpStream) -> Result<(), ()> {
    let mut msg = vec![b'R'];
    msg.extend_from_slice(&8i32.to_be_bytes());
    msg.extend_from_slice(&0i32.to_be_bytes());
    socket.write_all(&msg).await.map_err(|_| ())
}

async fn write_parameter(socket: &mut TcpStream, name: &str, value: &str) -> Result<(), ()> {
    let mut body = Vec::new();
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body.extend_from_slice(value.as_bytes());
    body.push(0);
    let mut msg = vec![b'S'];
    msg.extend_from_slice(&(body.len() as i32 + 4).to_be_bytes());
    msg.extend_from_slice(&body);
    socket.write_all(&msg).await.map_err(|_| ())
}

async fn write_ready(socket: &mut TcpStream) -> Result<(), ()> {
    socket
        .write_all(b"Z\x00\x00\x00\x05I")
        .await
        .map_err(|_| ())
}

async fn write_description(socket: &mut TcpStream, columns: &[String]) -> Result<(), ()> {
    let mut body = Vec::new();
    body.extend_from_slice(&(columns.len() as i16).to_be_bytes());
    for name in columns {
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(&0i32.to_be_bytes());
        body.extend_from_slice(&0i16.to_be_bytes());
        body.extend_from_slice(&25i32.to_be_bytes());
        body.extend_from_slice(&(-1i16).to_be_bytes());
        body.extend_from_slice(&(-1i32).to_be_bytes());
        body.extend_from_slice(&0i16.to_be_bytes());
    }
    let mut msg = vec![b'T'];
    msg.extend_from_slice(&(body.len() as i32 + 4).to_be_bytes());
    msg.extend_from_slice(&body);
    socket.write_all(&msg).await.map_err(|_| ())
}

async fn write_row(socket: &mut TcpStream, row: &[String]) -> Result<(), ()> {
    let mut body = Vec::new();
    body.extend_from_slice(&(row.len() as i16).to_be_bytes());
    for field in row {
        let bytes = field.as_bytes();
        body.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
        body.extend_from_slice(bytes);
    }
    let mut msg = vec![b'D'];
    msg.extend_from_slice(&(body.len() as i32 + 4).to_be_bytes());
    msg.extend_from_slice(&body);
    socket.write_all(&msg).await.map_err(|_| ())
}

async fn write_complete(socket: &mut TcpStream, rows: usize) -> Result<(), ()> {
    let text = format!("SELECT {rows}\0");
    let mut msg = vec![b'C'];
    msg.extend_from_slice(&(text.len() as i32 + 4).to_be_bytes());
    msg.extend_from_slice(text.as_bytes());
    socket.write_all(&msg).await.map_err(|_| ())
}

async fn write_error(socket: &mut TcpStream, code: &str, message: &str) -> Result<(), ()> {
    let mut body = Vec::new();
    for (field, value) in [(b'S', "ERROR"), (b'C', code), (b'M', message)] {
        body.push(field);
        body.extend_from_slice(value.as_bytes());
        body.push(0);
    }
    body.push(0);
    let mut msg = vec![b'E'];
    msg.extend_from_slice(&(body.len() as i32 + 4).to_be_bytes());
    msg.extend_from_slice(&body);
    socket.write_all(&msg).await.map_err(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use infra_model::SpanRecord;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    fn sample(span_id: [u8; 8]) -> SpanRecord {
        SpanRecord {
            namespace_id: [0; 16],
            span_record_id: [0; 16],
            accepted_seq: 0,
            received_ns: 0,
            source_digest: [span_id[0]; 32],
            wire_schema_version: "0.2".into(),
            normalizer_version: 1,
            service_name: "demo".into(),
            service_version: None,
            environment: "dev".into(),
            service_instance_id: "i1".into(),
            sdk_name: "aelio-python".into(),
            sdk_version: "0.2.0".into(),
            sdk_language: "python".into(),
            content_capture: false,
            redaction_policy: "default-v1".into(),
            scope_name: "aelio".into(),
            scope_version: None,
            trace_id: [9; 16],
            span_id,
            span_name: "chat".into(),
            otel_kind: 1,
            status_code: 0,
            status_message: None,
            start_ns: 10,
            end_ns: 20,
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
            llm: None,
            tool: None,
            extra_attributes: vec![],
            source_metadata: vec![],
        }
    }

    fn startup() -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&PROTOCOL_3.to_be_bytes());
        body.extend_from_slice(b"user\0aelio\0\0");
        let mut msg = Vec::new();
        msg.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        msg.extend(body);
        msg
    }

    fn password(token: &str) -> Vec<u8> {
        let mut msg = vec![b'p'];
        msg.extend_from_slice(&((token.len() + 5) as i32).to_be_bytes());
        msg.extend_from_slice(token.as_bytes());
        msg.push(0);
        msg
    }

    fn query(sql: &str) -> Vec<u8> {
        let mut msg = vec![b'Q'];
        msg.extend_from_slice(&((sql.len() + 5) as i32).to_be_bytes());
        msg.extend_from_slice(sql.as_bytes());
        msg.push(0);
        msg
    }

    async fn read_backend(socket: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
        let mut head = [0u8; 5];
        if socket.read_exact(&mut head).await.is_err() {
            return None;
        }
        let len = u32::from_be_bytes(head[1..5].try_into().ok()?) as usize;
        if len < 4 || len > MAX_MESSAGE {
            return None;
        }
        let mut payload = vec![0u8; len - 4];
        socket.read_exact(&mut payload).await.ok()?;
        Some((head[0], payload))
    }

    async fn collect(socket: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        for _ in 0..20 {
            let message =
                tokio::time::timeout(std::time::Duration::from_secs(30), read_backend(socket))
                    .await;
            let Ok(Some(message)) = message else { break };
            let tag = message.0;
            out.push(message);
            if tag == b'Z' {
                break;
            }
        }
        out
    }

    fn fields(payload: &[u8]) -> Vec<String> {
        if payload.len() < 2 {
            return Vec::new();
        }
        let count = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        let mut at = 2;
        let mut fields = Vec::new();
        for _ in 0..count {
            if at + 4 > payload.len() {
                break;
            }
            let len = i32::from_be_bytes(payload[at..at + 4].try_into().unwrap());
            at += 4;
            if len < 0 {
                fields.push(String::new());
                continue;
            }
            let len = len as usize;
            if at + len > payload.len() {
                break;
            }
            fields.push(String::from_utf8_lossy(&payload[at..at + len]).into_owned());
            at += len;
        }
        fields
    }

    #[tokio::test]
    async fn a_loopback_query_counts_the_span_and_a_bad_token_returns_no_row() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(
            Catalog::open(dir.path(), true, 3, std::time::Duration::from_secs(86_400)).unwrap(),
        );
        let (ingest, _) = catalog
            .provision_key(1, [7; 16], [8; 16], vec!["ingest".into()])
            .unwrap();
        let (reader, _) = catalog
            .provision_key(2, [7; 16], [8; 16], vec!["read".into()])
            .unwrap();
        let scope = catalog.authenticate(&ingest).unwrap();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64;
        catalog
            .accept(&scope, "demo", "dev", vec![sample([1; 8])], vec![], now)
            .unwrap();
        let (addr, task) = serve_sql("127.0.0.1:0", Arc::clone(&catalog), 100)
            .await
            .unwrap();
        assert!(addr.ip().is_loopback());

        let mut socket = TcpStream::connect(addr).await.unwrap();
        let mut ssl = Vec::new();
        ssl.extend_from_slice(&8i32.to_be_bytes());
        ssl.extend_from_slice(&SSL_REQUEST.to_be_bytes());
        socket.write_all(&ssl).await.unwrap();
        let mut answer = [0u8; 1];
        socket.read_exact(&mut answer).await.unwrap();
        assert_eq!(answer, *b"N");
        socket.write_all(&startup()).await.unwrap();
        let auth = read_backend(&mut socket).await.unwrap();
        assert_eq!(auth.0, b'R');
        assert_eq!(i32::from_be_bytes(auth.1[0..4].try_into().unwrap()), 3);
        socket.write_all(&password("not-a-token")).await.unwrap();
        let denied = collect(&mut socket).await;
        assert!(denied.iter().any(|(tag, _)| *tag == b'E'));
        assert!(denied.iter().all(|(tag, _)| *tag != b'D'));

        let mut socket = TcpStream::connect(addr).await.unwrap();
        socket.write_all(&startup()).await.unwrap();
        let _ = read_backend(&mut socket).await.unwrap();
        socket.write_all(&password(&ingest)).await.unwrap();
        let denied = collect(&mut socket).await;
        assert!(denied.iter().any(|(tag, _)| *tag == b'E'));
        assert!(denied.iter().all(|(tag, _)| *tag != b'D'));

        let mut socket = TcpStream::connect(addr).await.unwrap();
        socket.write_all(&startup()).await.unwrap();
        let _ = read_backend(&mut socket).await.unwrap();
        socket.write_all(&password(&reader)).await.unwrap();
        let ready = collect(&mut socket).await;
        assert_eq!(ready.last().map(|(tag, _)| *tag), Some(b'Z'));
        socket.write_all(&query("drop table spans")).await.unwrap();
        let rejected = collect(&mut socket).await;
        assert!(rejected.iter().any(|(tag, _)| *tag == b'E'));
        assert!(rejected.iter().all(|(tag, _)| *tag != b'D'));
        socket
            .write_all(&query("select count(*) as n from spans"))
            .await
            .unwrap();
        let counted = collect(&mut socket).await;
        let row = counted.iter().find(|(tag, _)| *tag == b'D').unwrap();
        assert_eq!(fields(&row.1), vec!["1".to_string()]);
        assert!(counted.iter().any(|(tag, _)| *tag == b'Z'));
        task.abort();
    }
}
