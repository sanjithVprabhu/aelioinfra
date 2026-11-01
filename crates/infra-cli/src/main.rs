use std::path::PathBuf;
use std::sync::Arc;

use infra_model::Config;
use infra_server::serve;
use infra_storage::Catalog;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("--version") | Some("version") => {
            println!("aelioinfra {}", env!("CARGO_PKG_VERSION"));
        }
        Some("check-config") => {
            let path = args.next().expect("config path");
            let text = std::fs::read_to_string(path).expect("read config");
            match Config::from_toml(&text) {
                Ok(cfg) => println!("ok mode={:?}", cfg.mode),
                Err(err) => {
                    eprintln!("{err}");
                    std::process::exit(2);
                }
            }
        }
        Some("serve") => {
            let (path, _) = take_config(args.collect());
            run_server(path).await;
        }
        Some("admin") => admin(args.collect()),
        Some("inspect") => inspect(args.collect()),
        Some("catalog") => catalog_cmd(args),
        _ => {
            eprintln!(
                "usage: aelioinfra [--version|check-config FILE|serve --config FILE|admin --config FILE|inspect --config FILE|catalog reconstruct --dry-run --backup DIR]"
            );
            std::process::exit(2);
        }
    }
}

fn take_config(mut args: Vec<String>) -> (PathBuf, Vec<String>) {
    let mut path = None;
    let mut rest = Vec::with_capacity(args.len());
    let mut iter = args.drain(..);
    while let Some(arg) = iter.next() {
        if arg == "--config" {
            path = iter.next().map(PathBuf::from);
        } else {
            rest.push(arg);
        }
    }
    (path.expect("--config"), rest)
}

async fn run_server(path: PathBuf) {
    let text = std::fs::read_to_string(&path).expect("read config");
    let config = Config::from_toml(&text).unwrap_or_else(|err| {
        eprintln!("{err}");
        std::process::exit(2);
    });
    let catalog = Arc::new(
        Catalog::open(
            PathBuf::from(&config.data_dir).as_path(),
            config.quick_repair,
            config.identity_window_days,
            std::time::Duration::from_secs(u64::from(config.content_days) * 86_400),
        )
        .unwrap_or_else(|err| {
            eprintln!("catalog: {err}");
            std::process::exit(1);
        }),
    );
    if let Err(err) = serve(config, catalog).await {
        eprintln!("{err}");
        std::process::exit(1);
    }
}

fn admin(args: Vec<String>) {
    let (path, rest) = take_config(args);
    let mut args = rest.into_iter();
    let cmd = args.next().unwrap_or_else(|| "help".into());
    let text = std::fs::read_to_string(path).expect("config");
    let config = Config::from_toml(&text).expect("config");
    let catalog = Catalog::open(
        PathBuf::from(&config.data_dir).as_path(),
        config.quick_repair,
        config.identity_window_days,
        std::time::Duration::from_secs(u64::from(config.content_days) * 86_400),
    )
    .expect("catalog");
    match cmd.as_str() {
        "create-key" => {
            let kind = match args.next().as_deref() {
                Some("ingest") => 1u8,
                Some("read") => 2,
                Some("content") => 3,
                Some("admin") => 4,
                _ => {
                    eprintln!("create-key ingest|read|content|admin");
                    std::process::exit(2);
                }
            };
            let issued = catalog.provision_host_key(kind).expect("key");
            println!("key_id={}", hex::encode(issued.key_id));
            println!("tenant={}", hex::encode(issued.tenant));
            println!("project={}", hex::encode(issued.project));
            println!("token={}", issued.token);
            println!("store this token now; it is not shown again");
        }
        "revoke-key" => {
            let raw = args.next().unwrap_or_default();
            let bytes = hex::decode(raw.trim()).unwrap_or_default();
            if bytes.len() != 16 {
                eprintln!("revoke-key KEY_ID");
                std::process::exit(2);
            }
            let mut key_id = [0u8; 16];
            key_id.copy_from_slice(&bytes);
            catalog.revoke_key_id(&key_id).expect("revoke");
            println!("revoked={}", hex::encode(key_id));
        }
        "seal" => {
            let files = catalog.seal_local().expect("seal");
            println!("sealed_files={files}");
        }
        "compact" => {
            let min = args.next().and_then(|v| v.parse().ok()).unwrap_or(32);
            let files = catalog.compact_l1(min).expect("compact");
            println!("compacted_files={files}");
        }
        "backup" => {
            let dest = args.next().expect("dest dir");
            let path = catalog.backup_catalog(std::path::Path::new(&dest)).expect("backup");
            println!("{}", path.display());
        }
        "scrub" => {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|elapsed| elapsed.as_nanos() as u64)
                .unwrap_or(0);
            let report = catalog.scrub_segments(now, 32, 0).expect("scrub");
            println!("checked={} quarantined={}", report.checked, report.quarantined);
        }
        _ => {
            eprintln!("admin create-key|revoke-key|seal|compact|backup|scrub");
            std::process::exit(2);
        }
    }
}

fn catalog_cmd(mut args: impl Iterator<Item = String>) {
    let Some(cmd) = args.next() else {
        eprintln!("catalog reconstruct --dry-run --backup DIR");
        std::process::exit(2);
    };
    if cmd != "reconstruct" {
        eprintln!("catalog reconstruct --dry-run --backup DIR");
        std::process::exit(2);
    }
    let mut dry_run = false;
    let mut backup = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--dry-run" => dry_run = true,
            "--backup" => backup = args.next(),
            _ => {
                eprintln!("catalog reconstruct --dry-run --backup DIR");
                std::process::exit(2);
            }
        }
    }
    if !dry_run {
        eprintln!("catalog reconstruct --dry-run --backup DIR");
        std::process::exit(2);
    }
    let Some(backup) = backup else {
        eprintln!("catalog reconstruct --dry-run --backup DIR");
        std::process::exit(2);
    };
    match infra_storage::reconstruct_dry_run(std::path::Path::new(&backup)) {
        Ok(plan) => {
            println!("dry_run=true");
            println!("checkpoint_seq={}", plan.checkpoint_seq);
            println!("head_seq={}", plan.head_seq);
            println!("replay={}", plan.replay.len());
            println!("excluded={}", plan.excluded.len());
            for op in &plan.replay {
                println!(
                    "replay seq={} kind={} outputs={}",
                    op.recovery_seq, op.kind, op.outputs
                );
            }
            for id in &plan.excluded {
                println!("excluded id={id}");
            }
        }
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(1);
        }
    }
}

fn inspect(args: Vec<String>) {
    let (path, _) = take_config(args);
    let text = std::fs::read_to_string(path).expect("config");
    let config = Config::from_toml(&text).expect("config");
    let catalog = Catalog::open(
        PathBuf::from(&config.data_dir).as_path(),
        config.quick_repair,
        config.identity_window_days,
        std::time::Duration::from_secs(u64::from(config.content_days) * 86_400),
    )
    .expect("catalog");
    println!(
        "accepted_seq={} generation={} deletion_epoch={}",
        catalog.read_u64_meta("accepted_seq").unwrap_or(0),
        catalog.read_u64_meta("catalog_generation").unwrap_or(0),
        catalog.read_u64_meta("deletion_epoch").unwrap_or(0)
    );
}
