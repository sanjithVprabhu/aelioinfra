use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use http::Request;
use http_body_util::BodyExt;
use infra_contract::{AdmitWindow, AttrVal, RawResource, RawScope, RawSpan, validate_span};
use infra_model::Config;
use infra_server::{router, state};
use infra_storage::Catalog;
use tower::ServiceExt;

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}

fn config_text(dir: &std::path::Path) -> String {
    format!(
        r#"
[server]
listen = "127.0.0.1:0"
base_path = ""
dev_insecure_http = true
trusted_proxies = []
cors_allowed_origins = []
shutdown_drain_s = 3

[storage]
data_dir = "{}"
mode = "local"
shard_id = "shard-test"
quick_repair = true
disk_reserve_stop_pct = 20
disk_reserve_alert_pct = 30
cache_max_bytes = "1GiB"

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
        dir.display()
    )
}

#[tokio::test]
async fn overview_reads_sealed_span() {
    let dir = tempfile::tempdir().unwrap();
    let config = Config::from_toml(&config_text(dir.path())).unwrap();
    let catalog = Catalog::open(
        dir.path(),
        true,
        config.identity_window_days,
        std::time::Duration::from_secs(u64::from(config.content_days) * 86_400),
    )
    .unwrap();
    let (ingest, _) = catalog
        .provision_key(1, [7u8; 16], [8u8; 16], vec!["ingest".into()])
        .unwrap();
    let scope = catalog.authenticate(&ingest).unwrap();
    let trace = [3u8; 16];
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
            ("service.name".into(), AttrVal::String("demo".into())),
            ("service.instance.id".into(), AttrVal::String("i1".into())),
            ("aelio.schema_version".into(), AttrVal::String("0.2".into())),
            (
                "aelio.sdk.name".into(),
                AttrVal::String("aelio-python".into()),
            ),
            ("aelio.sdk.version".into(), AttrVal::String("0.2.0".into())),
            (
                "aelio.sdk.language".into(),
                AttrVal::String("python".into()),
            ),
            ("aelio.content.capture".into(), AttrVal::Bool(false)),
            (
                "aelio.redaction.policy".into(),
                AttrVal::String("default-v1".into()),
            ),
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
        span_id: [4u8; 8],
        parent_span_id: [0; 8],
        name: "chat".into(),
        kind: 1,
        start_ns: now() - 1_000_000,
        end_ns: now(),
        status_code: 0,
        status_message: None,
        attributes: vec![
            ("aelio.span.kind".into(), AttrVal::String("llm".into())),
            ("aelio.capture.layer".into(), AttrVal::String("wire".into())),
            (
                "aelio.timing.source".into(),
                AttrVal::String("measured".into()),
            ),
            ("aelio.case.id".into(), AttrVal::String(hex::encode(trace))),
            ("aelio.case.source".into(), AttrVal::String("new".into())),
            ("aelio.case.confidence".into(), AttrVal::Double(1.0)),
            ("aelio.capture.partial".into(), AttrVal::Bool(false)),
            (
                "aelio.llm.provider".into(),
                AttrVal::String("openai".into()),
            ),
            (
                "aelio.llm.api".into(),
                AttrVal::String("openai.chat_completions".into()),
            ),
            (
                "aelio.llm.request.model".into(),
                AttrVal::String("gpt-test".into()),
            ),
            ("aelio.llm.request.stream".into(), AttrVal::Bool(false)),
            (
                "aelio.llm.input.messages".into(),
                AttrVal::Json("[]".into()),
            ),
            (
                "aelio.llm.output.messages".into(),
                AttrVal::Json("[]".into()),
            ),
            (
                "aelio.usage.status".into(),
                AttrVal::String("absent".into()),
            ),
        ],
        trace_state: None,
        flags: 0,
        dropped_attributes_count: 0,
    };
    let validated = validate_span([0; 16], &resource, &scope_meta, &span, &window).unwrap();
    catalog
        .accept(&scope, "demo", "", vec![validated.record], vec![], now())
        .unwrap();
    assert_eq!(catalog.seal_local().unwrap(), 1);
    let (read_key, _) = catalog
        .provision_key(2, [7u8; 16], [8u8; 16], vec!["read".into()])
        .unwrap();
    let app = router(state(config, Arc::new(catalog)));

    let ready = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready.status(), http::StatusCode::OK);

    let anonymous = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/console")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(anonymous.status(), http::StatusCode::OK);
    let anonymous_html = anonymous.into_body().collect().await.unwrap().to_bytes();
    let anonymous_html = String::from_utf8(anonymous_html.to_vec()).unwrap();
    assert!(anonymous_html.contains("Sign in"), "{anonymous_html}");
    assert!(
        !anonymous_html.contains("Accepted watermark"),
        "{anonymous_html}"
    );

    let issued = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/console/sessions")
                .header("authorization", format!("Bearer {read_key}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(issued.status(), http::StatusCode::OK);
    let issued_body = issued.into_body().collect().await.unwrap().to_bytes();
    let issued_json: serde_json::Value = serde_json::from_slice(&issued_body).unwrap();
    let login_token = issued_json["data"]["token"].as_str().unwrap();
    let login = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/console/login")
                .header("content-type", "application/x-www-form-urlencoded")
                .body(Body::from(format!("token={login_token}")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(login.status(), http::StatusCode::SEE_OTHER);
    let set_cookie = login
        .headers()
        .get(http::header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(login.headers().get("content-security-policy").is_some());
    let reused = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/console/login")
                .header("content-type", "application/x-www-form-urlencoded")
                .body(Body::from(format!("token={login_token}")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reused.status(), http::StatusCode::UNAUTHORIZED);

    let console = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/console")
                .header(http::header::COOKIE, &set_cookie)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(console.status(), http::StatusCode::OK);
    assert!(console.headers().get("content-security-policy").is_some());
    let html = console.into_body().collect().await.unwrap().to_bytes();
    let html = String::from_utf8(html.to_vec()).unwrap();
    assert!(html.contains("Overview"), "{html}");
    assert!(html.contains("Accepted watermark"), "{html}");
    let csrf = html
        .split("name=\"csrf\" value=\"")
        .nth(1)
        .unwrap()
        .split('"')
        .next()
        .unwrap();
    let denied = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/console/logout")
                .header(http::header::COOKIE, &set_cookie)
                .header("content-type", "application/x-www-form-urlencoded")
                .body(Body::from("csrf=00"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(denied.status(), http::StatusCode::FORBIDDEN);

    let health = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/console/health")
                .header(http::header::COOKIE, &set_cookie)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), http::StatusCode::OK);
    let health_html = health.into_body().collect().await.unwrap().to_bytes();
    let health_html = String::from_utf8(health_html.to_vec()).unwrap();
    assert!(health_html.contains("Recovery sequence 3"), "{health_html}");

    let signed_out = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/console/logout")
                .header(http::header::COOKIE, &set_cookie)
                .header("content-type", "application/x-www-form-urlencoded")
                .body(Body::from(format!("csrf={csrf}")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(signed_out.status(), http::StatusCode::SEE_OTHER);

    let overview = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/overview")
                .header("authorization", format!("Bearer {read_key}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(overview.status(), http::StatusCode::OK);
    let body = overview.into_body().collect().await.unwrap().to_bytes();
    let body = String::from_utf8(body.to_vec()).unwrap();
    assert!(body.contains("\"numerator\":\"1\""), "{body}");
    assert!(body.contains("llm_calls/v1"), "{body}");

    let spec = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/openapi.json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(spec.status(), http::StatusCode::OK);
    let spec_body = spec.into_body().collect().await.unwrap().to_bytes();
    let spec_json: serde_json::Value = serde_json::from_slice(&spec_body).unwrap();
    let committed: serde_json::Value =
        serde_json::from_str(include_str!("../../../docs/openapi/v1.json")).unwrap();
    assert_eq!(spec_json, committed);
    assert!(spec_json["paths"]["/api/v1/overview"]["get"]["summary"].is_string());
}

#[tokio::test]
async fn oidc_form_post_issues_a_session_for_a_bound_subject() {
    let dir = tempfile::tempdir().unwrap();
    let jwks =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/jwks.json");
    let text = format!(
        "{}\n[oidc]\nissuer = \"https://idp.example\"\nclient_id = \"aelio-console\"\naudience = \"aelio-console\"\nclient_secret = \"secret\"\njwks_path = \"{}\"\n",
        config_text(dir.path()),
        jwks.display()
    );
    let config = Config::from_toml(&text).unwrap();
    let catalog = Catalog::open(
        dir.path(),
        true,
        config.identity_window_days,
        std::time::Duration::from_secs(u64::from(config.content_days) * 86_400),
    )
    .unwrap();
    let (admin, _) = catalog
        .provision_key(4, [7u8; 16], [8u8; 16], vec!["admin".into()])
        .unwrap();
    let app = router(state(config, Arc::new(catalog)));

    let start = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/console/oidc/start")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(start.status(), http::StatusCode::SEE_OTHER);
    let location = start
        .headers()
        .get(http::header::LOCATION)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let nonce = query_param(&location, "state").unwrap();
    let sealed = start
        .headers()
        .get(http::header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .strip_prefix("aelio_oidc=")
        .unwrap()
        .to_string();
    let token = sign_id_token(&nonce, "user-1");
    let unbound = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/console/oidc/callback")
                .header("cookie", format!("aelio_oidc={sealed}"))
                .body(Body::from(format!("id_token={token}&state={nonce}")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unbound.status(), http::StatusCode::FORBIDDEN);

    let bound = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/admin/oidc-bindings")
                .header("authorization", format!("Bearer {admin}"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"subject":"user-1","roles":["read"]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bound.status(), http::StatusCode::OK);

    let session = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/console/oidc/callback")
                .header("cookie", format!("aelio_oidc={sealed}"))
                .body(Body::from(format!("id_token={token}&state={nonce}")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(session.status(), http::StatusCode::SEE_OTHER);
    let cookie = session
        .headers()
        .get(http::header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(cookie.starts_with("aelio_session="), "{cookie}");
}

fn query_param(url: &str, key: &str) -> Option<String> {
    let query = url.split_once('?')?.1;
    for pair in query.split('&') {
        let (name, value) = pair.split_once('=')?;
        if name == key {
            return Some(value.to_string());
        }
    }
    None
}

fn sign_id_token(nonce: &str, subject: &str) -> String {
    sign_id_token_for("https://idp.example", nonce, subject)
}

fn sign_id_token_for(issuer: &str, nonce: &str, subject: &str) -> String {
    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use ring::rand::SystemRandom;
    use ring::signature::{RSA_PKCS1_SHA256, RsaKeyPair};

    let key = RsaKeyPair::from_pkcs8(include_bytes!("fixtures/oidc-pkcs8.der")).unwrap();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","kid":"test-1","typ":"JWT"}"#);
    let exp = now() / 1_000_000_000 + 300;
    let payload = URL_SAFE_NO_PAD.encode(
        format!(
            r#"{{"iss":"{issuer}","aud":"aelio-console","sub":"{subject}","exp":{exp},"nonce":"{nonce}"}}"#
        )
        .as_bytes(),
    );
    let message = format!("{header}.{payload}");
    let mut signature = vec![0u8; key.public().modulus_len()];
    key.sign(
        &RSA_PKCS1_SHA256,
        &SystemRandom::new(),
        message.as_bytes(),
        &mut signature,
    )
    .unwrap();
    format!("{message}.{}", URL_SAFE_NO_PAD.encode(signature))
}

#[tokio::test]
async fn oidc_code_exchange_issues_a_session_for_a_bound_subject() {
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let issuer = format!("http://127.0.0.1:{port}");
    let issued = Arc::new(Mutex::new(String::new()));
    let seen = Arc::new(Mutex::new(String::new()));
    let issued_task = Arc::clone(&issued);
    let seen_task = Arc::clone(&seen);
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else { break };
            let mut buf = Vec::new();
            let mut tmp = [0u8; 2048];
            loop {
                let Ok(n) = tokio::time::timeout(std::time::Duration::from_secs(2), socket.read(&mut tmp)).await else {
                    break;
                };
                let Ok(n) = n else { break };
                if n == 0 { break; }
                buf.extend_from_slice(&tmp[..n]);
                if let Some(header_end) = buf.windows(4).position(|window| window == b"\r\n\r\n") {
                    let header = String::from_utf8_lossy(&buf[..header_end]);
                    let length = header.lines().find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        if name.eq_ignore_ascii_case("content-length") {
                            value.trim().parse::<usize>().ok()
                        } else {
                            None
                        }
                    });
                    if buf.len() >= header_end + 4 + length.unwrap_or(0) {
                        break;
                    }
                }
            }
            let request = String::from_utf8_lossy(&buf).into_owned();
            *seen_task.lock().unwrap() = request.clone();
            let token = issued_task.lock().unwrap().clone();
            let (status, body) = if request.contains("grant_type=authorization_code")
                && request.contains("code=code-1")
                && request.contains("redirect_uri=http%3A%2F%2F127.0.0.1%2Fconsole%2Foidc%2Fcallback")
                && !token.is_empty()
            {
                ("200 OK", format!(r#"{{"id_token":"{token}"}}"#))
            } else {
                ("400 Bad Request", r#"{"error":"bad_grant"}"#.into())
            };
            let payload = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(payload.as_bytes()).await;
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let jwks = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/jwks.json");
    let text = format!(
        "{}\n[oidc]\nissuer = \"{issuer}\"\nclient_id = \"aelio-console\"\naudience = \"aelio-console\"\nclient_secret = \"secret\"\njwks_path = \"{}\"\n",
        config_text(dir.path()),
        jwks.display()
    );
    let config = Config::from_toml(&text).unwrap();
    let catalog = Catalog::open(
        dir.path(),
        true,
        config.identity_window_days,
        std::time::Duration::from_secs(u64::from(config.content_days) * 86_400),
    )
    .unwrap();
    let (admin, _) = catalog
        .provision_key(4, [7u8; 16], [8u8; 16], vec!["admin".into()])
        .unwrap();
    let app = router(state(config, Arc::new(catalog)));
    let start = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/console/oidc/start?flow=code")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(start.status(), http::StatusCode::SEE_OTHER);
    let location = start.headers().get(http::header::LOCATION).unwrap().to_str().unwrap().to_string();
    assert!(location.contains("response_type=code"), "{location}");
    let nonce = query_param(&location, "state").unwrap();
    let sealed = start
        .headers()
        .get(http::header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .strip_prefix("aelio_oidc=")
        .unwrap()
        .to_string();
    *issued.lock().unwrap() = sign_id_token_for(&issuer, &nonce, "user-1");

    let unbound = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/console/oidc/callback")
                .header("cookie", format!("aelio_oidc={sealed}"))
                .body(Body::from(format!("code=code-1&state={nonce}")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unbound.status(), http::StatusCode::FORBIDDEN);
    assert!(seen.lock().unwrap().contains("grant_type=authorization_code"));

    let bound = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/admin/oidc-bindings")
                .header("authorization", format!("Bearer {admin}"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"subject":"user-1","roles":["read"]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bound.status(), http::StatusCode::OK);

    let session = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/console/oidc/callback")
                .header("cookie", format!("aelio_oidc={sealed}"))
                .body(Body::from(format!("code=code-1&state={nonce}")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(session.status(), http::StatusCode::SEE_OTHER, "{}", seen.lock().unwrap());
    let cookie = session.headers().get(http::header::SET_COOKIE).unwrap().to_str().unwrap();
    assert!(cookie.starts_with("aelio_session="), "{cookie}");
}
