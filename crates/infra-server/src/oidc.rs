//! OIDC checks for the console. The operator configures a JWKS document.
//! Login can post an `id_token`, or post an authorization `code` that this
//! process exchanges at `{issuer}/token`. The token URL is derived from the
//! configured issuer. Redirects from that endpoint are refused.

use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit, Mac};
use infra_model::OidcConfig;
use ring::signature::{RSA_PKCS1_2048_8192_SHA256, RsaPublicKeyComponents};
use serde::Deserialize;
use sha2::Sha256;
use subtle::ConstantTimeEq;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

type HmacSha256 = Hmac<Sha256>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OidcIdentity {
    pub subject: String,
    pub nonce: String,
}

pub fn seal_state(secret: &str, nonce: &str, expires_at: u64) -> String {
    let body = format!("{nonce}.{expires_at}");
    format!("{body}.{}", hex_encode(&sign(secret, &body)))
}

pub fn open_state(secret: &str, token: &str, now: u64) -> Result<String, String> {
    let (body, mac) = token.rsplit_once('.').ok_or("bad state")?;
    let (nonce, exp) = body.rsplit_once('.').ok_or("bad state")?;
    let expires_at: u64 = exp.parse().map_err(|_| "bad state")?;
    if now >= expires_at {
        return Err("state expired".into());
    }
    let expected = sign(secret, body);
    let presented = decode_hex(mac).map_err(|_| "bad state")?;
    if expected.len() != presented.len() || expected.ct_eq(&presented).unwrap_u8() != 1 {
        return Err("bad state".into());
    }
    Ok(nonce.to_string())
}

pub fn verify_id_token(
    token: &str,
    jwks_json: &str,
    issuer: &str,
    audience: &str,
    now: u64,
) -> Result<OidcIdentity, String> {
    let mut parts = token.split('.');
    let header_b64 = parts.next().ok_or("malformed id_token")?;
    let payload_b64 = parts.next().ok_or("malformed id_token")?;
    let signature_b64 = parts.next().ok_or("malformed id_token")?;
    if parts.next().is_some() {
        return Err("malformed id_token".into());
    }
    let header: Header =
        serde_json::from_slice(&b64(header_b64)?).map_err(|_| "malformed id_token")?;
    if header.alg != "RS256" {
        return Err("unsupported id_token alg".into());
    }
    let payload: serde_json::Value =
        serde_json::from_slice(&b64(payload_b64)?).map_err(|_| "malformed id_token")?;
    let iss = payload
        .get("iss")
        .and_then(|v| v.as_str())
        .ok_or("id_token missing iss")?;
    let aud = payload
        .get("aud")
        .and_then(|v| v.as_str())
        .ok_or("id_token missing aud")?;
    let sub = payload
        .get("sub")
        .and_then(|v| v.as_str())
        .ok_or("id_token missing sub")?;
    let exp = payload
        .get("exp")
        .and_then(|v| v.as_u64())
        .ok_or("id_token missing exp")?;
    let nonce = payload
        .get("nonce")
        .and_then(|v| v.as_str())
        .ok_or("id_token missing nonce")?;
    if iss != issuer || aud != audience || now >= exp || sub.is_empty() {
        return Err("id_token claims rejected".into());
    }
    let jwks: Jwks = serde_json::from_str(jwks_json).map_err(|_| "jwks rejected")?;
    let key = jwks
        .keys
        .iter()
        .find(|key| key.kty == "RSA" && key.kid.as_deref() == header.kid.as_deref())
        .ok_or("jwks has no matching key")?;
    let n = b64(&key.n)?;
    let e = b64(&key.e)?;
    let signature = b64(signature_b64)?;
    let message = format!("{header_b64}.{payload_b64}");
    RsaPublicKeyComponents { n: &n, e: &e }
        .verify(&RSA_PKCS1_2048_8192_SHA256, message.as_bytes(), &signature)
        .map_err(|_| "id_token signature rejected")?;
    Ok(OidcIdentity {
        subject: sub.to_string(),
        nonce: nonce.to_string(),
    })
}

pub async fn exchange_code(
    oidc: &OidcConfig,
    redirect_uri: &str,
    code: &str,
) -> Result<String, String> {
    if code.is_empty() || code.len() > 2_048 || code.chars().any(|ch| ch.is_control()) {
        return Err("bad code".into());
    }
    let endpoint = format!("{}/token", oidc.issuer.trim_end_matches('/'));
    let form = format!(
        "grant_type=authorization_code&code={}&redirect_uri={}&client_id={}&client_secret={}",
        form_encode(code),
        form_encode(redirect_uri),
        form_encode(&oidc.client_id),
        form_encode(&oidc.client_secret),
    );
    let (status, body) = tokio::time::timeout(Duration::from_secs(10), post_form(&endpoint, &form))
        .await
        .map_err(|_| "token endpoint timed out".to_string())??;
    if (300..400).contains(&status) {
        return Err("token endpoint redirect refused".into());
    }
    if status != 200 {
        return Err(format!("token endpoint status {status}"));
    }
    let value: serde_json::Value =
        serde_json::from_str(&body).map_err(|_| "token response was not json")?;
    let token = value
        .get("id_token")
        .and_then(|item| item.as_str())
        .filter(|token| !token.is_empty())
        .ok_or("token response missing id_token")?;
    Ok(token.to_string())
}

fn form_encode(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

async fn post_form(url: &str, form: &str) -> Result<(u16, String), String> {
    let (https, host, port, path) = split_url(url)?;
    let tcp = TcpStream::connect((host.as_str(), port))
        .await
        .map_err(|err| err.to_string())?;
    if https {
        let connector = tls_connector()?;
        let name = rustls::pki_types::ServerName::try_from(host.clone())
            .map_err(|_| "bad token host".to_string())?;
        let mut stream = connector
            .connect(name, tcp)
            .await
            .map_err(|err| err.to_string())?;
        http_exchange(&mut stream, &host, port, &path, form).await
    } else {
        let mut stream = tcp;
        http_exchange(&mut stream, &host, port, &path, form).await
    }
}

fn tls_connector() -> Result<tokio_rustls::TlsConnector, String> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let loaded = rustls_native_certs::load_native_certs();
    let mut roots = rustls::RootCertStore::empty();
    for cert in loaded.certs {
        let _ = roots.add(cert);
    }
    if roots.is_empty() {
        return Err("no platform tls roots".into());
    }
    let config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(tokio_rustls::TlsConnector::from(std::sync::Arc::new(
        config,
    )))
}

fn split_url(url: &str) -> Result<(bool, String, u16, String), String> {
    let (scheme, rest) = url.split_once("://").ok_or("bad token url")?;
    let https = match scheme {
        "https" => true,
        "http" => false,
        _ => return Err("bad token url".into()),
    };
    if rest.contains('@') {
        return Err("bad token url".into());
    }
    let (hostport, path) = match rest.split_once('/') {
        Some((hostport, path)) => (hostport, format!("/{path}")),
        None => (rest, "/".into()),
    };
    if hostport.is_empty() {
        return Err("bad token url".into());
    }
    let (host, port) = if let Some(host) = hostport.strip_prefix('[') {
        let (host, rest) = host.split_once(']').ok_or("bad token url")?;
        let port = if let Some(port) = rest.strip_prefix(':') {
            port.parse().map_err(|_| "bad token url".to_string())?
        } else if rest.is_empty() {
            if https { 443 } else { 80 }
        } else {
            return Err("bad token url".into());
        };
        (host.to_string(), port)
    } else if let Some((host, port)) = hostport.rsplit_once(':') {
        (
            host.to_string(),
            port.parse().map_err(|_| "bad token url".to_string())?,
        )
    } else {
        (hostport.to_string(), if https { 443 } else { 80 })
    };
    if host.is_empty() {
        return Err("bad token url".into());
    }
    Ok((https, host, port, path))
}

async fn http_exchange<S>(
    stream: &mut S,
    host: &str,
    port: u16,
    path: &str,
    form: &str,
) -> Result<(u16, String), String>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {host}:{port}\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\nConnection: close\r\nAccept: application/json\r\n\r\n{form}",
        form.len()
    );
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|err| err.to_string())?;
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        let n = stream.read(&mut tmp).await.map_err(|err| err.to_string())?;
        if n == 0 {
            break;
        }
        if buf.len() + n > 1024 * 1024 {
            return Err("token response is too large".into());
        }
        buf.extend_from_slice(&tmp[..n]);
        if response_complete(&buf) {
            break;
        }
    }
    parse_http(&buf)
}

fn response_complete(buf: &[u8]) -> bool {
    let Some(header_end) = find_header_end(buf) else {
        return false;
    };
    let header = String::from_utf8_lossy(&buf[..header_end]);
    if header
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        return buf.windows(5).any(|window| window == b"0\r\n\r\n")
            || buf.windows(7).any(|window| window == b"\r\n0\r\n\r\n");
    }
    if let Some(len) = content_length(&header) {
        return buf.len() >= header_end + 4 + len;
    }
    false
}

fn parse_http(buf: &[u8]) -> Result<(u16, String), String> {
    let header_end = find_header_end(buf).ok_or("token response had no header")?;
    let header = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let status = header
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or("token response had no status")?;
    let raw = &buf[header_end + 4..];
    let body = if header
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        decode_chunks(raw)?
    } else if let Some(len) = content_length(&header) {
        let end = len.min(raw.len());
        String::from_utf8_lossy(&raw[..end]).into_owned()
    } else {
        String::from_utf8_lossy(raw).into_owned()
    };
    Ok((status, body))
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|window| window == b"\r\n\r\n")
}

fn content_length(header: &str) -> Option<usize> {
    header.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        if name.eq_ignore_ascii_case("content-length") {
            value.trim().parse().ok()
        } else {
            None
        }
    })
}

fn decode_chunks(mut raw: &[u8]) -> Result<String, String> {
    let mut out = Vec::new();
    loop {
        let line_end = raw
            .windows(2)
            .position(|window| window == b"\r\n")
            .ok_or("truncated chunk")?;
        let line = std::str::from_utf8(&raw[..line_end]).map_err(|_| "bad chunk")?;
        let size = usize::from_str_radix(line.split(';').next().unwrap_or("").trim(), 16)
            .map_err(|_| "bad chunk")?;
        raw = &raw[line_end + 2..];
        if size == 0 {
            break;
        }
        if raw.len() < size + 2 {
            return Err("truncated chunk".into());
        }
        out.extend_from_slice(&raw[..size]);
        raw = &raw[size + 2..];
        if out.len() > 1024 * 1024 {
            return Err("token response is too large".into());
        }
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

fn sign(secret: &str, body: &str) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).expect("hmac key");
    mac.update(body.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

fn b64(value: &str) -> Result<Vec<u8>, String> {
    URL_SAFE_NO_PAD
        .decode(value)
        .map_err(|_| "bad base64".into())
}

fn decode_hex(value: &str) -> Result<Vec<u8>, ()> {
    if !value.len().is_multiple_of(2) || !value.chars().all(|ch| ch.is_ascii_hexdigit()) {
        return Err(());
    }
    (0..value.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&value[at..at + 2], 16).map_err(|_| ()))
        .collect()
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

#[derive(Deserialize)]
struct Header {
    alg: String,
    #[serde(default)]
    kid: Option<String>,
}

#[derive(Deserialize)]
struct Jwks {
    keys: Vec<Jwk>,
}

#[derive(Deserialize)]
struct Jwk {
    kty: String,
    #[serde(default)]
    kid: Option<String>,
    n: String,
    e: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::rand::SystemRandom;
    use ring::signature::{RSA_PKCS1_SHA256, RsaKeyPair};

    #[test]
    fn an_rs256_id_token_verifies_and_a_changed_claim_does_not() {
        let jwks = include_str!("../tests/fixtures/jwks.json");
        let key =
            RsaKeyPair::from_pkcs8(include_bytes!("../tests/fixtures/oidc-pkcs8.der")).unwrap();
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","kid":"test-1","typ":"JWT"}"#);
        let payload = URL_SAFE_NO_PAD.encode(
            br#"{"iss":"https://idp.example","aud":"aelio-console","sub":"user-1","exp":200,"nonce":"n1"}"#,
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
        let token = format!("{message}.{}", URL_SAFE_NO_PAD.encode(signature));
        let identity =
            verify_id_token(&token, jwks, "https://idp.example", "aelio-console", 100).unwrap();
        assert_eq!(identity.subject, "user-1");
        assert_eq!(identity.nonce, "n1");
        assert!(
            verify_id_token(&token, jwks, "https://idp.example", "aelio-console", 200).is_err()
        );
        let sealed = seal_state("secret", "n1", 300);
        assert_eq!(open_state("secret", &sealed, 100).unwrap(), "n1");
        assert!(open_state("other", &sealed, 100).is_err());
    }

    fn oidc(issuer: &str) -> OidcConfig {
        OidcConfig {
            issuer: issuer.into(),
            client_id: "aelio-console".into(),
            audience: "aelio-console".into(),
            client_secret: "secret".into(),
            jwks: String::new(),
        }
    }

    async fn serve_once(status: &str, body: &str) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let body = body.to_string();
        let status = status.to_string();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let _ = socket.read(&mut buf).await;
            let payload = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(payload.as_bytes()).await;
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn a_code_is_exchanged_for_the_id_token() {
        let issuer = serve_once("200 OK", r#"{"id_token":"header.payload.sig"}"#).await;
        let token = exchange_code(
            &oidc(&issuer),
            "http://127.0.0.1/console/oidc/callback",
            "code-1",
        )
        .await
        .unwrap();
        assert_eq!(token, "header.payload.sig");
    }

    #[tokio::test]
    async fn a_token_redirect_is_refused() {
        let issuer = serve_once("302 Found", "").await;
        let err = exchange_code(
            &oidc(&issuer),
            "http://127.0.0.1/console/oidc/callback",
            "code-1",
        )
        .await
        .unwrap_err();
        assert!(err.contains("redirect"), "{err}");
    }
}
