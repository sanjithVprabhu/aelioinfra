use serde::Deserialize;
use thiserror::Error;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StorageMode {
    ObjectStore,
    Local,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub listen: String,
    pub base_path: String,
    pub tls_cert: Option<String>,
    pub tls_key: Option<String>,
    pub trusted_proxies: Vec<String>,
    pub cors_allowed_origins: Vec<String>,
    pub shutdown_drain_s: u64,
    pub data_dir: String,
    pub mode: StorageMode,
    pub shard_id: String,
    pub quick_repair: bool,
    pub disk_reserve_stop_pct: u8,
    pub disk_reserve_alert_pct: u8,
    pub cache_max_bytes: u64,
    pub object_store_url: Option<String>,
    pub object_store_region: Option<String>,
    pub max_wire_bytes: u64,
    pub max_expanded_bytes: u64,
    pub max_records: u32,
    pub admission_past: std::time::Duration,
    pub admission_future: std::time::Duration,
    pub identity_window_days: u32,
    pub accept_unknown_aelio_attributes: bool,
    pub supported_schema_versions: Vec<String>,
    pub writer_group_max: std::time::Duration,
    pub writer_group_max_bytes: u64,
    pub seal_max_age: std::time::Duration,
    pub seal_max_bytes: u64,
    pub seal_max_rows: u64,
    pub l1_min_files: u32,
    pub l1_max_age: std::time::Duration,
    pub interactive_timeout: std::time::Duration,
    pub export_timeout: std::time::Duration,
    pub memory_global: u64,
    pub memory_per_query: u64,
    pub max_concurrent: u32,
    pub max_concurrent_per_tenant: u32,
    pub max_scan_bytes: u64,
    pub max_result_rows: u32,
    pub facts_days: u32,
    pub content_days: u32,
    pub catalog_backup_interval: std::time::Duration,
    pub backup_keep: u32,
    pub dev_insecure_http: bool,
    pub backfill_past: std::time::Duration,
    pub backfill_quota: u32,
    pub oidc: Option<OidcConfig>,
    pub sql_listen: Option<String>,
}

#[derive(Clone, Debug)]
pub struct OidcConfig {
    pub issuer: String,
    pub client_id: String,
    pub audience: String,
    pub client_secret: String,
    pub jwks: String,
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("config parse: {0}")]
    Parse(String),
    #[error("{0}")]
    Invalid(String),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFile {
    server: RawServer,
    storage: RawStorage,
    #[serde(default)]
    object_store: Option<RawObjectStore>,
    ingest: RawIngest,
    segments: RawSegments,
    query: RawQuery,
    retention: RawRetention,
    backup: RawBackup,
    #[serde(default)]
    oidc: Option<RawOidc>,
    #[serde(default)]
    sql: Option<RawSql>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawServer {
    listen: String,
    #[serde(default)]
    base_path: String,
    #[serde(default)]
    tls_cert: Option<String>,
    #[serde(default)]
    tls_key: Option<String>,
    #[serde(default)]
    trusted_proxies: Vec<String>,
    #[serde(default)]
    cors_allowed_origins: Vec<String>,
    #[serde(default = "default_drain")]
    shutdown_drain_s: u64,
    #[serde(default)]
    dev_insecure_http: bool,
}

fn default_drain() -> u64 {
    3
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawStorage {
    data_dir: String,
    mode: String,
    shard_id: String,
    #[serde(default = "default_true")]
    quick_repair: bool,
    #[serde(default = "default_stop")]
    disk_reserve_stop_pct: u8,
    #[serde(default = "default_alert")]
    disk_reserve_alert_pct: u8,
    cache_max_bytes: String,
}

fn default_true() -> bool {
    true
}
fn default_stop() -> u8 {
    20
}
fn default_alert() -> u8 {
    30
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawObjectStore {
    url: String,
    #[serde(default)]
    region: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawIngest {
    max_wire_bytes: String,
    max_expanded_bytes: String,
    max_records: u32,
    admission_past_window: String,
    admission_future_skew: String,
    identity_window_days: u32,
    accept_unknown_aelio_attributes: bool,
    supported_schema_versions: Vec<String>,
    writer_group_max_ms: u64,
    writer_group_max_bytes: String,
    #[serde(default = "default_backfill_window")]
    backfill_past_window: String,
    #[serde(default = "default_backfill_quota")]
    backfill_quota: u32,
}

fn default_backfill_window() -> String {
    "720h".into()
}

fn default_backfill_quota() -> u32 {
    1_000
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawOidc {
    issuer: String,
    client_id: String,
    audience: String,
    client_secret: String,
    jwks_path: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSql {
    #[serde(default)]
    listen: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSegments {
    seal_max_age: String,
    seal_max_bytes: String,
    seal_max_rows: u64,
    l1_min_files: u32,
    l1_max_age: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawQuery {
    interactive_timeout: String,
    export_timeout: String,
    memory_global: String,
    memory_per_query: String,
    max_concurrent: u32,
    max_concurrent_per_tenant: u32,
    max_scan_bytes: String,
    max_result_rows: u32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRetention {
    facts_days: u32,
    content_days: u32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawBackup {
    catalog_interval: String,
    keep: u32,
}

pub fn parse_size(raw: &str) -> Result<u64, ConfigError> {
    let s = raw.trim();
    let (num, mult) = if let Some(n) = s.strip_suffix("GiB") {
        (n, 1024u64 * 1024 * 1024)
    } else if let Some(n) = s.strip_suffix("MiB") {
        (n, 1024 * 1024)
    } else if let Some(n) = s.strip_suffix("KiB") {
        (n, 1024)
    } else if let Some(n) = s.strip_suffix("B") {
        (n, 1)
    } else {
        (s, 1)
    };
    let n: u64 = num
        .trim()
        .parse()
        .map_err(|_| ConfigError::Invalid(format!("bad size {raw}")))?;
    Ok(n.saturating_mul(mult))
}

pub fn parse_duration(raw: &str) -> Result<std::time::Duration, ConfigError> {
    let s = raw.trim();
    let (num, unit) = s
        .find(|c: char| c.is_ascii_alphabetic())
        .map(|i| s.split_at(i))
        .ok_or_else(|| ConfigError::Invalid(format!("bad duration {raw}")))?;
    let n: u64 = num
        .trim()
        .parse()
        .map_err(|_| ConfigError::Invalid(format!("bad duration {raw}")))?;
    let secs = match unit {
        "ms" => return Ok(std::time::Duration::from_millis(n)),
        "s" => n,
        "m" => n.saturating_mul(60),
        "h" => n.saturating_mul(3600),
        "d" => n.saturating_mul(86400),
        _ => return Err(ConfigError::Invalid(format!("bad duration {raw}"))),
    };
    Ok(std::time::Duration::from_secs(secs))
}

impl Config {
    pub fn from_toml(text: &str) -> Result<Self, ConfigError> {
        let raw: RawFile = toml::from_str(text).map_err(|e| ConfigError::Parse(e.to_string()))?;
        let mode = match raw.storage.mode.as_str() {
            "local" => StorageMode::Local,
            "object_store" => StorageMode::ObjectStore,
            other => {
                return Err(ConfigError::Invalid(format!(
                    "unknown storage mode {other}"
                )));
            }
        };
        if raw.server.base_path.ends_with('/') && raw.server.base_path != "/" {
            return Err(ConfigError::Invalid("base_path must not end with /".into()));
        }
        let past = parse_duration(&raw.ingest.admission_past_window)?;
        let future = parse_duration(&raw.ingest.admission_future_skew)?;
        let days = raw.ingest.identity_window_days;
        if days < 2 {
            return Err(ConfigError::Invalid(
                "identity_window_days must be at least 2".into(),
            ));
        }
        let cover = (u64::from(days - 1)).saturating_mul(24 * 3600);
        let need = past.as_secs().saturating_add(future.as_secs());
        if cover <= need {
            return Err(ConfigError::Invalid(format!(
                "identity window {days} days does not cover admission past+future ({need}s); increase identity_window_days"
            )));
        }
        if raw.storage.disk_reserve_alert_pct <= raw.storage.disk_reserve_stop_pct {
            return Err(ConfigError::Invalid(
                "disk_reserve_alert_pct must be greater than disk_reserve_stop_pct".into(),
            ));
        }
        let tls_pair = raw.server.tls_cert.is_some() == raw.server.tls_key.is_some();
        if !tls_pair {
            return Err(ConfigError::Invalid(
                "tls_cert and tls_key must both be set".into(),
            ));
        }
        if mode == StorageMode::ObjectStore && raw.object_store.is_none() {
            return Err(ConfigError::Invalid(
                "object_store.url is required when mode = object_store".into(),
            ));
        }
        if raw.server.cors_allowed_origins.iter().any(|o| o == "*") {
            return Err(ConfigError::Invalid("wildcard CORS is not allowed".into()));
        }
        Ok(Self {
            listen: raw.server.listen,
            base_path: raw.server.base_path,
            tls_cert: raw.server.tls_cert,
            tls_key: raw.server.tls_key,
            trusted_proxies: raw.server.trusted_proxies,
            cors_allowed_origins: raw.server.cors_allowed_origins,
            shutdown_drain_s: raw.server.shutdown_drain_s,
            data_dir: raw.storage.data_dir,
            mode,
            shard_id: raw.storage.shard_id,
            quick_repair: raw.storage.quick_repair,
            disk_reserve_stop_pct: raw.storage.disk_reserve_stop_pct,
            disk_reserve_alert_pct: raw.storage.disk_reserve_alert_pct,
            cache_max_bytes: parse_size(&raw.storage.cache_max_bytes)?,
            object_store_url: raw.object_store.as_ref().map(|o| o.url.clone()),
            object_store_region: raw.object_store.and_then(|o| o.region),
            max_wire_bytes: parse_size(&raw.ingest.max_wire_bytes)?,
            max_expanded_bytes: parse_size(&raw.ingest.max_expanded_bytes)?,
            max_records: raw.ingest.max_records,
            admission_past: past,
            admission_future: future,
            identity_window_days: days,
            accept_unknown_aelio_attributes: raw.ingest.accept_unknown_aelio_attributes,
            supported_schema_versions: raw.ingest.supported_schema_versions,
            writer_group_max: std::time::Duration::from_millis(raw.ingest.writer_group_max_ms),
            writer_group_max_bytes: parse_size(&raw.ingest.writer_group_max_bytes)?,
            seal_max_age: parse_duration(&raw.segments.seal_max_age)?,
            seal_max_bytes: parse_size(&raw.segments.seal_max_bytes)?,
            seal_max_rows: raw.segments.seal_max_rows,
            l1_min_files: raw.segments.l1_min_files,
            l1_max_age: parse_duration(&raw.segments.l1_max_age)?,
            interactive_timeout: parse_duration(&raw.query.interactive_timeout)?,
            export_timeout: parse_duration(&raw.query.export_timeout)?,
            memory_global: parse_size(&raw.query.memory_global)?,
            memory_per_query: parse_size(&raw.query.memory_per_query)?,
            max_concurrent: raw.query.max_concurrent,
            max_concurrent_per_tenant: raw.query.max_concurrent_per_tenant,
            max_scan_bytes: parse_size(&raw.query.max_scan_bytes)?,
            max_result_rows: raw.query.max_result_rows,
            facts_days: raw.retention.facts_days,
            content_days: raw.retention.content_days,
            catalog_backup_interval: parse_duration(&raw.backup.catalog_interval)?,
            backup_keep: raw.backup.keep,
            dev_insecure_http: raw.server.dev_insecure_http,
            backfill_past: parse_duration(&raw.ingest.backfill_past_window)?,
            backfill_quota: raw.ingest.backfill_quota,
            oidc: match raw.oidc {
                None => None,
                Some(oidc) => {
                    if oidc.issuer.is_empty()
                        || oidc.client_id.is_empty()
                        || oidc.audience.is_empty()
                        || oidc.client_secret.is_empty()
                    {
                        return Err(ConfigError::Invalid(
                            "oidc issuer, client, audience and secret are required".into(),
                        ));
                    }
                    let jwks = std::fs::read_to_string(&oidc.jwks_path)
                        .map_err(|err| ConfigError::Invalid(format!("oidc jwks_path: {err}")))?;
                    Some(OidcConfig {
                        issuer: oidc.issuer,
                        client_id: oidc.client_id,
                        audience: oidc.audience,
                        client_secret: oidc.client_secret,
                        jwks,
                    })
                }
            },
            sql_listen: match raw.sql {
                Some(sql) if !sql.listen.trim().is_empty() => {
                    Some(loopback_listen(sql.listen.trim())?)
                }
                _ => None,
            },
        })
    }
}

fn loopback_listen(raw: &str) -> Result<String, ConfigError> {
    let addr: std::net::SocketAddr = raw
        .parse()
        .map_err(|_| ConfigError::Invalid(format!("sql listen {raw} is not a socket address")))?;
    if !addr.ip().is_loopback() {
        return Err(ConfigError::Invalid(
            "sql listen must be a loopback address".into(),
        ));
    }
    Ok(raw.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unknown_key_and_short_window() {
        let text = r#"
[server]
listen = "127.0.0.1:4318"
dev_insecure_http = true
[storage]
data_dir = "/tmp/aelio"
mode = "local"
shard_id = "shard-0001"
cache_max_bytes = "1GiB"
[ingest]
max_wire_bytes = "16MiB"
max_expanded_bytes = "32MiB"
max_records = 8192
admission_past_window = "48h"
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
"#;
        let err = Config::from_toml(text).unwrap_err();
        assert!(err.to_string().contains("identity window"));
    }

    #[test]
    fn sql_listen_must_be_loopback() {
        let base = r#"
[server]
listen = "127.0.0.1:4318"
dev_insecure_http = true
[storage]
data_dir = "/tmp/aelio"
mode = "local"
shard_id = "shard-0001"
cache_max_bytes = "1GiB"
[ingest]
max_wire_bytes = "16MiB"
max_expanded_bytes = "32MiB"
max_records = 8192
admission_past_window = "48h"
admission_future_skew = "10m"
identity_window_days = 14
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
"#;
        let open =
            Config::from_toml(&format!("{base}\n[sql]\nlisten = \"127.0.0.1:5433\"\n")).unwrap();
        assert_eq!(open.sql_listen.as_deref(), Some("127.0.0.1:5433"));
        let err =
            Config::from_toml(&format!("{base}\n[sql]\nlisten = \"0.0.0.0:5433\"\n")).unwrap_err();
        assert!(err.to_string().contains("loopback"));
        assert!(Config::from_toml(base).unwrap().sql_listen.is_none());
    }

    #[test]
    fn the_shipped_example_parses_with_sql_and_oidc_off() {
        let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../config/aelioinfra.example.toml");
        let text = std::fs::read_to_string(path).expect("example config");
        let cfg = Config::from_toml(&text).expect("example config parses");
        assert!(cfg.sql_listen.is_none());
        assert!(cfg.oidc.is_none());
        assert_eq!(cfg.backfill_quota, 1_000);
        assert_eq!(
            cfg.backfill_past,
            std::time::Duration::from_secs(720 * 3_600)
        );
    }
}
