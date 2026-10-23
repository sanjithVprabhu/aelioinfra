use std::fs;
use std::path::PathBuf;
use std::process::Command;

use serde_json::Value;
use sha2::{Digest, Sha256};

mod drill;
mod qualify;
mod span;

fn main() {
    let cmd = std::env::args().nth(1).unwrap_or_else(|| "help".into());
    let result = match cmd.as_str() {
        "contract" => {
            contract();
            Ok(())
        }
        "fixtures" => {
            fixtures();
            Ok(())
        }
        "crash-matrix" => drill::crash_matrix(),
        "crash-child" => drill::crash_child(),
        "restore-drill" => drill::restore_drill(),
        "isolation" => drill::isolation(),
        "restart-drill" => drill::restart_drill(),
        "qualify" => qualify::qualify(),
        "sdk-e2e" => drill::sdk_e2e(),
        "benchmark" => drill::benchmark(),
        _ => Err(
            "xtask contract|fixtures|crash-matrix|restore-drill|isolation|restart-drill|qualify|sdk-e2e|benchmark"
                .into(),
        ),
    };
    if let Err(err) = result {
        eprintln!("{err}");
        std::process::exit(1);
    }
}

fn contract() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../contracts/aelioscope-0.2");
    let mut files = Vec::new();
    walk(&root, &mut files);
    files.sort();
    for path in files {
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let bytes = fs::read(&path).expect("read");
        let digest = hex_of(&Sha256::digest(&bytes));
        println!("{digest}  {}", path.display());
    }
}

fn fixtures() {
    let manifest = fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../docs/evidence/source-manifest.json"),
    )
    .expect("manifest");
    let doc: Value = serde_json::from_str(&manifest).expect("json");
    let mut checked = 0;
    if let Some(files) = doc["files"].as_array() {
        for file in files {
            let rel = file["path"].as_str().unwrap_or("");
            if !rel.contains("contracts/") {
                continue;
            }
            let name = rel.rsplit('/').next().unwrap_or(rel);
            let local = find_fixture(name);
            if let Some(local) = local {
                let bytes = fs::read(&local).unwrap();
                let digest = hex_of(&Sha256::digest(&bytes));
                let expect = file["sha256"].as_str().unwrap_or("");
                if digest != expect {
                    eprintln!("digest mismatch {name}");
                    std::process::exit(1);
                }
                checked += 1;
            }
        }
    }
    println!("checked {checked} fixture digests");
    let status = Command::new("cargo")
        .args([
            "test",
            "-p",
            "infra-contract",
            "--offline",
            "--",
            "pinned_jcs",
        ])
        .status()
        .expect("cargo");
    if !status.success() {
        std::process::exit(status.code().unwrap_or(1));
    }
}

fn find_fixture(name: &str) -> Option<PathBuf> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../contracts/aelioscope-0.2");
    let mut files = Vec::new();
    walk(&root, &mut files);
    files
        .into_iter()
        .find(|p| p.file_name().and_then(|s| s.to_str()) == Some(name))
}

fn walk(dir: &std::path::Path, out: &mut Vec<PathBuf>) {
    let Ok(rd) = fs::read_dir(dir) else { return };
    for entry in rd.flatten() {
        let path = entry.path();
        if path.is_dir() {
            walk(&path, out);
        } else {
            out.push(path);
        }
    }
}

fn hex_of(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
