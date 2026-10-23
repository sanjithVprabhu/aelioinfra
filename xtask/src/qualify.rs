use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use crate::drill;

struct Check {
    id: &'static str,
    status: &'static str,
    command: &'static str,
    assertion: &'static str,
    gaps: &'static [&'static str],
}

pub fn qualify() -> Result<(), String> {
    let mut results = Vec::new();
    for (name, run) in [
        (
            "crash-matrix",
            drill::crash_matrix as fn() -> Result<(), String>,
        ),
        ("restore-drill", drill::restore_drill),
        ("isolation", drill::isolation),
        ("restart-drill", drill::restart_drill),
    ] {
        let result = run();
        if let Err(err) = &result {
            eprintln!("{name} failed: {err}");
        }
        results.push((name, result.is_ok()));
    }
    let sdk = drill::sdk_e2e();
    let bench = drill::benchmark();
    let bench_ok = bench.is_ok();
    if let Err(err) = &bench {
        eprintln!("benchmark failed: {err}");
    }
    let sdk_status = match &sdk {
        Ok(()) => "partial",
        Err(err) if err.starts_with("sdk-e2e not_run") => {
            eprintln!("{err}");
            "not_run"
        }
        Err(err) => {
            eprintln!("sdk-e2e failed: {err}");
            "fail"
        }
    };
    let ok = |name: &str| {
        results
            .iter()
            .any(|(item, passed)| *item == name && *passed)
    };
    let records = records(
        ok("crash-matrix"),
        ok("restore-drill"),
        ok("isolation"),
        ok("restart-drill"),
        sdk_status,
        bench_ok,
    );
    let mut failures: Vec<&str> = results
        .iter()
        .filter(|(_, passed)| !passed)
        .map(|(name, _)| *name)
        .collect();
    if sdk_status == "fail" {
        failures.push("sdk-e2e");
    }
    if !bench_ok {
        failures.push("benchmark");
    }
    let document = json!({
        "generated_at_unix_s": SystemTime::now().duration_since(UNIX_EPOCH).map(|elapsed| elapsed.as_secs()).unwrap_or(0),
        "rustc": command_text("rustc", &["--version"]),
        "gates": {
            "P": "not_passed",
            "L": "not_passed",
            "reason": "Postgres simple query on loopback, the VSS1 projection, a Tantivy 0.27 sidecar checked against the exact scan, indexed trigram search, observation variants, frozen snapshots, HTTP analyst SQL, in-process shard cutover, brute-force vector search, the backfill importer, and console OIDC form_post plus a local authorization-code exchange are implemented. Gate P and Gate L stay unpassed. The 24-hour soak, power-loss drill, cross-host restore, dedicated-host capacity run, and the VSS 100k/1M recall experiment were not executed. A passing local drill is not a launch certificate."
        },
        "phase_c_landed": [
            "rebuildable trigram content index checked against the exact scan",
            "Tantivy 0.27 in-memory sidecar checked against the exact scan; the exact scan stays the result",
            "observation variants",
            "frozen snapshots",
            "analyst SQL over POST /api/v1/query",
            "Postgres v3 simple query on a loopback socket, using the same SQL guard",
            "in-process tenant directory and verified cutover",
            "tenant-scoped brute-force vector search",
            "VSS1 projection writer and tenant-scoped cosine candidate search",
            "backfill importer"
        ],
        "phase_c_not_done": [
            "VSS 100k/1M recall experiment",
            "24-hour file-count soak"
        ],
        "console_oidc": "form_post RS256 id_token and an authorization-code exchange at the configured issuer /token endpoint. The exchange was tested against a local token server, not a production identity provider. Unknown subjects stay forbidden.",
        "drill_failures": failures,
        "records": records,
    });
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../docs/evidence/qualification.json");
    std::fs::write(
        &path,
        serde_json::to_string_pretty(&document).expect("json"),
    )
    .map_err(|err| err.to_string())?;
    println!("wrote {}", path.display());
    if failures.is_empty() {
        println!("local drills passed; Gate P and Gate L are not passed");
        Ok(())
    } else {
        Err(format!("drills failed: {}", failures.join(", ")))
    }
}

fn records(
    crash_ok: bool,
    restore_ok: bool,
    isolation_ok: bool,
    restart_ok: bool,
    sdk_status: &'static str,
    bench_ok: bool,
) -> Vec<Value> {
    let state = |passed: bool| if passed { "pass" } else { "fail" };
    let checks = [
        Check {
            id: "DUR-01",
            status: state(crash_ok),
            command: "cargo run -p xtask -- crash-matrix",
            assertion: "SIGKILL before accept records no ledger line. SIGKILL after four fsynced acknowledgements keeps every acknowledged span. A resend is a duplicate.",
            gaps: &[
                "one process is both client and store",
                "not a power-loss or lying-fsync drill",
            ],
        },
        Check {
            id: "BAK-01",
            status: state(restore_ok),
            command: "cargo run -p xtask -- restore-drill",
            assertion: "Fresh-path restore keeps sealed span identities. Sequence numbers inside the reserved block are not reused. Dry-run does not replay the checkpointed reserve as a new operation.",
            gaps: &[
                "single host",
                "no kill during the backup copy",
                "no cross-host disk loss",
            ],
        },
        Check {
            id: "SEC-01",
            status: state(isolation_ok),
            command: "cargo run -p xtask -- isolation",
            assertion: "Two tenants accept one span each. Each snapshot contains only that tenant namespace and trace.",
            gaps: &["catalog snapshot scope, not every HTTP/export/cache probe"],
        },
        Check {
            id: "REL-02",
            status: if restart_ok { "partial" } else { "fail" },
            command: "cargo run -p xtask -- restart-drill",
            assertion: "Seeded span survives SIGTERM and a second process is ready within 5s. SIGKILL after ready leaves the span in place. systemd units require the listening socket.",
            gaps: &[
                "no Python or Node SDK",
                "not repeated 50 times under load",
                "no version upgrade",
                "socket activation was checked from the unit files, not from systemd",
            ],
        },
        Check {
            id: "CON-01",
            status: sdk_status,
            command: "cargo run -p xtask -- sdk-e2e",
            assertion: "Python and Node each post openai.chat_completions, openai.responses, and anthropic.messages, with stream true and false, through their own encoders. This is not the in-process recorder.",
            gaps: &[
                "encoder plus HTTP, not the in-process recorder",
                "not the producer batch envelopes",
                "producer checkout is outside this workspace",
            ],
        },
        Check {
            id: "ING-04",
            status: sdk_status,
            command: "cargo run -p xtask -- sdk-e2e",
            assertion: "Each producer language posted six spans in one envelope when the exporters ran. Pilot and full batch envelopes were not run.",
            gaps: &[
                "not a multi-record pilot batch",
                "content logs were not exported",
                "backfill HTTP was not part of this drill",
            ],
        },
        Check {
            id: "ST-07",
            status: "not_run",
            command: "24h soak",
            assertion: "Launch-envelope file-count soak was not started.",
            gaps: &["24 hours at 1,000 namespaces was not executed"],
        },
        Check {
            id: "PERF-01",
            status: if bench_ok { "partial" } else { "fail" },
            command: "cargo run -p xtask -- benchmark",
            assertion: "A short local accept loop was timed on this machine. It is not a launch-profile capacity result.",
            gaps: &["shared developer machine, not a launch profile"],
        },
        Check {
            id: "REL-01",
            status: "partial",
            command: "cargo test --workspace --locked",
            assertion: "Locked workspace build is the local check. License audit, container, and upgrade/restore release artifacts were not published.",
            gaps: &["no release manifest", "no nonroot container drill"],
        },
    ];
    checks
        .into_iter()
        .map(|check| {
            json!({
                "id": check.id,
                "status": check.status,
                "command": check.command,
                "assertion": check.assertion,
                "gaps": check.gaps,
            })
        })
        .collect()
}

fn command_text(program: &str, args: &[&str]) -> String {
    Command::new(program)
        .args(args)
        .output()
        .ok()
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map(|text| text.trim().to_string())
        .filter(|text| !text.is_empty())
        .unwrap_or_else(|| "unavailable".into())
}
