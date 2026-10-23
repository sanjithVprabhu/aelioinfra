# Implementation plan for a coding agent

This repository contains design, pinned producer fixtures and review evidence. There is no running receiver/database yet. Implement the tasks below in order; do not describe proposed commands or empty scaffolding as shipped capability. Every task must leave a reviewable vertical slice, execution evidence and a next-task handoff.

Read [02](02-ingestion-contract.md), [03](03-storage-architecture.md), [04](04-data-model.md), [07](07-validation.md) and **[11 — Specifications](11-specifications.md)** before modifying the durability/query core. 11 contains the concrete schemas, key layouts, DTOs and configuration to implement. Resolve contradictions in writing rather than choosing the easiest behavior. The final review checklist is [12](12-implementation-readiness.md); it records the fixes and the boundary between implementation readiness and launch qualification.

## Phases

| Phase | Goal | Audience | Gate |
|---|---|---|---|
| **A — Pilot** (T00–T07) | Your own Aelioscope traffic stored durably, queryable via `/api/v1`, visible in the built-in console; your separate frontend can integrate | Internal / design partners on agreed SDK config | Gate P |
| **B — First customer launch** (T08–T12) | Evidence graphs, content search, retention/deletion, backup/restore, qualification | First paying tenant | Gate L |
| **C — Post-launch** (T13–T19) | Variants, analyst SQL and wire protocols, frozen snapshots, Tantivy, multi-shard routing, backfill, VSS | As demand requires | Per-feature ADR |

Estimates are focused engineer-weeks for one experienced Rust engineer working with coding agents. They are planning ranges, not commitments; the T00 spikes can move them. Phase A ≈ 14–18 weeks sequentially; T06 and T07 can overlap with T05 once the snapshot interface is stable.

## Target workspace

```text
Cargo.toml / Cargo.lock / rust-toolchain.toml
crates/
  infra-contract/       # pinned registry, typed OTLP decode, validation, JCS/hash
  infra-model/          # IDs, source records, Arrow schemas, key/record codecs
  infra-storage/        # catalog.redb/index.redb, inbox, identity, segments, object store, jobs, GC, backup
  infra-query/          # scoped providers, snapshots, structured query, (Phase C) SQL policy
  infra-analytics/      # usage/cost, cases, rollups, graphs, (Phase C) variants
  infra-search/         # text extraction, exact scan, (Phase C) Tantivy
  infra-server/         # Axum auth/OTLP/JSON API, OpenAPI, metrics, console (maud)
  infra-cli/            # serve, admin, inspect, index rebuild, backup/restore/migrate
  xtask/                # fixture runner, loadgen, crash harness, qualification
contracts/aelioscope-0.2/
fixtures/infra/
tests/e2e/
deploy/ config/ docs/
```

Dependency direction: model at bottom; contract depends on model; storage depends on model/Arrow/Parquet/redb/object_store; query depends on storage snapshot interfaces; analytics/search read snapshots and publish via storage job interfaces; server calls those facades; CLI and xtask compose them. Storage must not depend on HTTP handlers, analytics must not bypass scope checks, and query must not infer tenant identity. The console uses the same facades as `/api/v1`, never a private data path.

Dependencies and versions: [11 §1](11-specifications.md). Do not copy OpenWit's workspace manifest or use sibling repositories as path dependencies.

## Stable internal interfaces

```rust
// Design signatures, not existing implementations.
struct AuthScope { /* tenant, project, namespaces, roles, policy_epoch */ }
struct ValidatedBatch { /* bounded source records + permanent rejections */ }
struct IngestReceipt { /* new, duplicate, rejected (by code), accepted_watermark */ }
struct ReadSnapshot { /* generation, accepted_seq, deletion_epoch, namespaces, pinned segments */ }

trait DurableIngest {
    // Returns only after immediate commit; retries are record-idempotent.
    async fn accept(&self, scope: &AuthScope, batch: ValidatedBatch)
        -> Result<IngestReceipt, IngestError>;
}

trait SnapshotSource {
    // Registers the snapshot; dropping the handle releases segment pins and inbox reclamation holds.
    fn snapshot(&self, scope: &AuthScope, request: SnapshotRequest)
        -> Result<SnapshotHandle, QueryError>;
}

trait SegmentStore {
    // Object-store or local implementation; put is create-only and verified.
    async fn put_new(&self, key: &SegmentKey, staged: &StagedFile) -> Result<StoredObject, StoreError>;
    async fn open(&self, rec: &SegmentRec) -> Result<CachedSegment, StoreError>;
}
```

Do not expose a tenantless `get_record(id)` outside storage internals. Error types distinguish permanent input faults, transient unavailable/capacity, conflicts, corruption and version incompatibility. No blocking transaction runs on the Tokio executor.

## Dependency graph

```mermaid
flowchart TD
    T00[T00 Bootstrap + spikes] --> T01[T01 Contract / typed model]
    T01 --> T02[T02 Catalog / inbox / identity]
    T02 --> T03[T03 OTLP slice + restart continuity]
    T03 --> T04[T04 Segments / object store / compaction]
    T04 --> T05[T05 Scoped queries / snapshots]
    T05 --> T06[T06 Usage / cases / rollups]
    T05 --> T07[T07 API v1 + console]
    T06 --> T07
    T07 --> GP{{Gate P: pilot}}
    GP --> T08[T08 Evidence graph]
    GP --> T09[T09 Content search]
    GP --> T10[T10 Retention / backup / restore / migrations]
    T08 --> T11[T11 Qualification]
    T09 --> T11
    T10 --> T11
    T11 --> T12[T12 Release / first tenant]
    T12 --> GL{{Gate L: launch}}
    GL --> C[Phase C: T13–T19]
```

Dependencies describe sequencing, not a request to deploy or delegate automatically.

# Phase A — Pilot

## T00 — Bootstrap, dependency lock and risk spikes (0.5–1 wk)

**Outputs:** root workspace, `rust-toolchain.toml` (1.94.0), lockfile, rustfmt/clippy config, `.gitignore`, minimal `infra-cli`/`infra-model`/`xtask`, `docs/provenance.json`, dependency/license/native-code inventory, CI (fmt, clippy `-D warnings`, `cargo test --locked`, release build).

1. Do not initialize or overwrite the special `.git` placeholder without the user's instruction. Verify copied fixture digests against the evidence manifest.
2. Lock the [11 §1](11-specifications.md) dependency set; prove Arrow→Parquet→DataFusion roundtrip and that `LogRecord.event_name` decodes.
3. **Spike benchmarks** (record results in `docs/evidence/spikes.md`; these decide whether the plan holds):
   - redb `Durability::Immediate` grouped commits: sustained commits/s and p99 latency with the launch mix (2 KiB spans, 4 KiB content, 8 MiB outliers), on the target filesystem.
   - Identity window: 51.8 M span identities at the peak three-day boundary, plus the launch content/provenance identities; measure bytes/row, lookup/rotation time and dictionary cardinality. Include the 10 GiB inbox in the total catalog budget.
   - Content point read from a `contents_v1` file with 1,024-row groups and page index: p50/p99 for 40 bodies.
   - Unclean-kill restart-to-ready at the measured full catalog size (10 GiB inbox plus identities/control state), with and without quick repair. Record high-cardinality dictionary and 8 MiB single-record behavior.
4. CLI `--version` and config validation. No endpoint returns fabricated success.

**Exit:** clean checkout builds without siblings; spikes recorded; REL-01 baseline. **Decision checkpoint:** if a spike misses its budget, stop and revise 03/11 with evidence before T02.

## T01 — Producer contract and typed schema (1.5–2 wk)

**Files:** `infra-contract/src/{decode,validate,canonical,hash,limits,compat}.rs`, `infra-model/src/{ids,span,content,schema,codec,keys}.rs`, mapping manifest, fixtures.

1. Bounded protobuf decoding and typed attribute extraction, with duplicate-key detection, traversing every resource/scope/record.
2. Exact schema-0.2 enums/invariants, generated from the pinned registry; compatibility policy from [02](02-ingestion-contract.md) (unknown additive `aelio.*` attributes preserved and counted; forbidden prefixes rejected).
3. First-party JCS canonicalization, content hash/length/shape/UTF-8 validation.
4. IDs, key encodings and `InboxSpanV1`/`InboxContentV1` codecs exactly per [11 §2–3, §9](11-specifications.md); semantic digest with excluded transport fields documented.
5. Arrow schemas and builders for `spans_v1`, `contents_v1`, `content_observations_v1` per [11 §7](11-specifications.md), including lists/nullability and timestamp range errors.

**Exit:** CON-02/03/04/06/07 and codec roundtrip tests, including multiple spans per envelope. **Handoff:** one example normalized LLM, tool and content record plus invalid diagnostics.

## T02 — Catalog, inbox and identity window (1.5–2 wk)

**Files:** `infra-storage/src/{catalog,inbox,identity,writer,jobs,errors,owner}.rs`.

1. Create/open `catalog.redb` explicitly; fail on existing corrupt or unknown-version catalogs. Acquire data-directory ownership.
2. Separate body/provenance inbox rows with stable provenance IDs; preserve content first acceptance/expiry on identity-cache misses ([11 §4/7](11-specifications.md)). Immediate-commit acceptance transaction per [03](03-storage-architecture.md): day-partitioned identity lookups, inbox rows, sequence, coalesced work items. No per-reference rows.
3. Byte/tenant admission reservations and bounded writer queue with request grouping.
4. Identity window rotation (`delete_table` of expired day tables) and rebuild-from-inbox routine.
5. Rust child-process crash harness and independent ACK ledger, before HTTP integration.

**Exit:** ING-02, DUR-01/03/04 at the transaction boundary, JOB-01 basics. Kill after commit/before receipt tested.

## T03 — Real OTLP vertical slice and restart continuity (1–1.5 wk)

**Files:** `infra-server/src/{otlp,auth,admission,health,listen}.rs`, CLI `serve`, key administration, SDK integration harness, `deploy/systemd/`.

1. Protobuf routes and the status table from [02](02-ingestion-contract.md); TLS; base prefix without redirects.
2. Ingest keys scoped by server identity ([11 §2](11-specifications.md)); never accept SDK tenant selection.
3. Wire decode → reservation → accept → reply; partial success only for permanent record faults with [11 §12](11-specifications.md) codes.
4. **Restart continuity:** support systemd socket activation (`listenfd`) so the listening socket survives restarts and connections queue instead of being refused. Graceful shutdown: stop admission with 503 + `Retry-After`, drain commits, release lock. Ship the systemd units. Document that a deployment without socket activation must front the service with a proxy that answers 503 + `Retry-After` while the backend is unavailable.
5. Run both SDKs against the receiver: all APIs/stream modes, duplicates, retry, outage, capture-off. Prove the agreed pilot SDK configuration fits receiver limits (ING-04 pilot form).

**Exit:** CON-01/05, ING-01/03/04 (pilot form), REL-02, durable ACK through real sockets. **Demo:** SDK call → inbox → `infra-cli inspect` → kill → restart within 5 s → no SDK-side export failure.

## T04 — Segments, recovery journal and pilot backup/restore (3–4 wk)

**Files:** `infra-storage/src/{segment_writer,segment_store,manifest,flush,reclaim,recovery,compaction,gc,cache}.rs`.

1. Port the narrow OpenWit `ArrowWriter` pattern with attribution; enforce row-group caps in rows plus measured-byte flushes per [11 §5](11-specifications.md).
2. Cross-namespace seal per `(table, day)`, flush jobs, staging, verification, create-only upload (object store) and fsync publication (local mode), commit, cache, reclamation per [11 §6](11-specifications.md). Use MinIO or a local S3-compatible server in CI.
3. Self-describing metadata plus the committed recovery journal in [11 §11.1](11-specifications.md), including remote sequence reservation and namespace/admin replay. `infra-cli catalog reconstruct --dry-run` reconstructs from backup + committed chain, never raw listing alone.
4. Recover pending flush jobs, reconcile orphans, surface missing/corrupt referenced objects; never rebuild an empty manifest.
5. L1 compaction with content-row merge and span-uniqueness verification; snapshot-aware GC. L2 can follow in Phase B.
6. Content point-read path and byte-weighted content cache; run the case-detail content benchmark.
7. Pilot backup/restore baseline: consistent catalog export, pinned segment closure, manifest/COMPLETE, committed-journal replay, inbox overlap reconciliation and a fresh-path restore drill. This is required before Gate P; T10 hardens deletion/retention and cross-host operational drills.

**Exit:** DUR-02/03/04, ST-01/02/03/04/06/07 (L0 form)/08/09, BAK-01 pilot form with killed-process tests at every publication boundary. **Demo:** concurrent ingest/flush/compaction/restart yields identical IDs, token sums and content hashes; delete the local cache and `index.redb` and queries still answer correctly.

## T05 — Scoped queries and snapshots (2–3 wk)

**Files:** `infra-query/src/{scope,provider,inbox_exec,planner,budget,cursor,snapshot}.rs`, `infra-storage/src/index_db.rs`.

1. Snapshot capture/registration atomic with reclamation, with pinned segments and inbox reclamation holds; short-transaction chunked inbox scans.
2. Authorized inbox+Parquet providers; mandatory namespace predicate; projection, time/namespace pruning, bloom-filter lookups for `trace_id` and content hash; results must match an unoptimized reference scan.
3. `index.redb`: `case_segments`, `content_locator`, populated by publication jobs, with fallback when stale ([11 §8](11-specifications.md)).
4. Structured filters and parameterized templates only; no analyst SQL in Phase A.
5. Memory/spill/scan/result/deadline budgets and real cancellation; instrument bytes/files scanned and snapshot age. Signed keyset cursors.

**Exit:** QRY-02/03/05, QRY-04 (cursor form), SEC-01 baseline, ST-02 concurrent flush exactness.

## T06 — Usage, case summaries and rollups (1.5–2 wk)

**Files:** `infra-analytics/src/{metrics,usage,pricing,cases,rollups,worker}.rs`.

1. Port Fable's metric object and support-threshold semantics with units/reasons/counts.
2. Provider-normalized usage semantics as emitted; never renormalize uncached input as total input.
3. Rate cards (effective-dated, exact decimal, partial/unknown); repricing jobs can wait for Phase B.
4. Case summaries, `cases_by_last_seen`, activity state; acceptance-triggered idempotent recomputation. Publish each projection with its `(generation, accepted_seq)` coverage atomically; new inbox data must meet freshness without waiting for the 30 s seal.
5. Minute rollups with coverage counts; query raw observations for windows without complete rollup coverage, never double-adding.

**Exit:** ANA-01, ANA-02 read-path form (if costs are exposed), ANA-05, JOB-01 full.

## T07 — API v1 and built-in console (2 wk)

**Files:** `infra-server/src/api/`, `infra-server/src/console/`, `infra-server/static/console.css`, OpenAPI snapshot, UI acceptance harness.

1. Implement the [11 §12](11-specifications.md) endpoints needed for the pilot: namespaces, overview, cases, case detail, spans, content, query, data health, admin keys. Generate OpenAPI with `utoipa`; commit the snapshot; CI fails on breaking diffs (API-01).
2. Read/content/admin keys for API clients (your frontend's backend); CORS allowlist; browser sessions with one-time login token, CSRF and CSP for the console.
3. Pilot console screens per [11 §13](11-specifications.md), with timeline/references now and graph in T08: server-rendered with `maud`, vanilla CSS, inline SVG, no JavaScript required. Keep it minimal and clear; polish belongs to the separate frontend.
4. Unknown/empty/error/stale states and freshness metadata on every screen and response.
5. HTTP journeys over deterministic Rust fixtures plus actual SDK-produced data; assert values and navigation.

**Exit:** API-01, UI-01 (pilot screens), SEC-01/02 for API and console.

## Gate P — pilot readiness

Pass: CON-01–07, ING-01–04 (ING-04 pilot form), DUR-01–04, ST-01/02/03/04/06/07 (L0 form)/08/09, BAK-01 pilot form, QRY-02/03/05, QRY-04 cursor form, JOB-01, ANA-01, ANA-02 read-path form if costs are exposed, ANA-05, SEC-01/02, API-01, REL-01 baseline, REL-02, UI-01 pilot screens, plus a 24-hour soak at the launch envelope on the target host with zero ACK-ledger mismatches. The pilot runs with object-store mode, committed recovery journal and tested catalog backup/restore from T04. ST-07 post-L2 assertions wait for T10; pilot qualification does not claim long-term retention or erasure is already implemented. Use only internal/design-partner data whose policy permits that boundary.

# Phase B — First customer launch

## T08 — Evidence graph (1–1.5 wk)

Exact `requested_by` linkage (namespace **and** case scoped), typed observed/candidate relations with provenance and algorithm version, ambiguity retained, reconstructed timing kept out of concurrency claims, pagination/collapse metadata. Variants are Phase C. **Exit:** ANA-03. **Demo:** repeated tool IDs across cases never link; ambiguous continuation remains visible.

## T09 — Content lookup and lexical search (1 wk)

Permission-checked lookup with all availability states; deterministic text extraction; bounded exact scan over `contents_v1` with literal/token modes and escaped snippets; referencing cases via all five reference columns (input bloom filters prune only the input branch); explicit `exhaustive` flag; tombstone/ACL recheck. **Exit:** SEC-01/02 search cases, RET-01 search cases, scan bounds.

## T10 — Retention, deletion, backup, restore, migrations (2–3 wk)

1. Admission-time retention, segment-level TTL drop by day, logical deletion via tombstones, physical rewrite of affected segments, identity-window and index cleanup.
2. Extend the T04 committed recovery journal with deletion/retention and zero-output retirement operations; local hiding remains active while remote recording is pending.
3. Harden the T04 backup baseline: bounded duration/space, retained backup pins, encryption/access, verified checkpoints and RPO-age reporting; bucket versioning is not a substitute for committed membership.
4. Cross-host restore: catalog backup → committed recovery replay → exact inbox/segment overlap reconciliation → identity rebuild → background index rebuild → readiness. Fence old ownership and invalidate browser sessions/cursors.
5. L2 compaction, schema inspection, dry-run migration, backup-before-migration, rollback rules, quarantine tools.
6. API-02 export jobs/downloads with scoped snapshots, bounded JSONL/Arrow output, deletion/ACL rechecks, expiry/cancellation and authenticated downloads. Finish rate-card/repricing, policy and backup-status DTOs/console controls; ANA-02 full must pass.

**Exit:** RET-01, BAK-01, API-02, SCH-01, ST-03/05/07 full; disk-loss drill on a different host with measured RPO/RTO.

## T11 — Dedicated production qualification (2 wk)

Run every Gate L acceptance requirement (skips/partial = blocking for that gate; Phase C-only forms are not launch prerequisites); mixed ingest/query/compaction/backup load at realistic sizes with byte-heavy and tenant-skew cases; power-loss-equivalent drill on the nominated filesystem; disk exhaustion; key rotation; deploy-under-load drill (REL-02); dependency advisory/license audit. Publish measured ceiling, failure model, supported retention, RPO/RTO and known limitations. If capacity misses, reduce the declared shard envelope or optimize the measured bottleneck; do not lower correctness requirements.

**Exit:** PERF-01, REL-01, REL-02 under load; the producer change in [02](02-ingestion-contract.md) shipped for unrestricted public launch. A named-tenant configuration exception is a restricted release and must pass its full ING-04/REL-02 workload; it is not public SDK compatibility.

## T12 — Release and first-tenant rollout (1 wk)

Versioned binary/container, systemd units, config examples, upgrade/restore instructions, release manifest, evidence digest, rollback plan. Canary a dedicated namespace with synthetic traffic; compare ACK ledger, raw queries and dashboards. Onboard a small real tenant under its data/retention/access policy and monitor refusal/lag/backup health.

## Gate L — public launch

Gate P plus ANA-02 full, ANA-03, ST-05, ST-07 post-L2 form, RET-01, BAK-01 full, API-02, SCH-01, PERF-01, REL-01 full, ING-04 full form, UI-01/API-01 for all Phase B surfaces, and REL-02 under load. Unrestricted public launch additionally requires the producer changes in [02](02-ingestion-contract.md).

# Phase C — Post-launch backlog

Each item gets its own short ADR and acceptance IDs before work starts.

| Task | Scope | Notes |
|---|---|---|
| T13 Observation variants | Port Fable's bounded canonical graph identity and brute-force oracle | ANA-04 |
| T14 Analyst SQL + wire protocols | Restricted SQL endpoint with recursive AST/plan validation ([05](05-queries-and-dashboards.md)); Arrow Flight SQL and/or Postgres wire (`datafusion-postgres`/`pgwire`) for Grafana/Metabase/psql, both over the same scoped providers | QRY-01 |
| T15 Frozen snapshots | Materialized bounded dashboard snapshots, stable pagination across ingestion | QRY-04 full |
| T16 Tantivy acceleration | Only if T09 scan latency misses on qualified data | Rebuildable sidecar |
| T17 Multi-shard routing | Tenant→shard directory, ingest routing, tenant move via verified copy/cutover | Separate design doc |
| T18 VSS experiment | [09](09-vss-decision.md) | Optional, never blocks facts |
| T19 Backfill importer | Separate role/window/quota, dedup against segments | |

## Agent handoff and definition of done

For each task record: source SHA/digest, files changed, completed acceptance IDs, exact commands/exit status, measured results, remaining gaps, migration/compatibility effects and the next concrete task. Link extracted source paths and retained licenses. Keep the evidence ledger machine-generated from assertions.

Suggested command surface (implement before advertising it):

```text
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo run -p xtask -- contract
cargo run -p xtask -- sdk-e2e
cargo run -p xtask -- crash-matrix
cargo run -p xtask -- restart-drill
cargo run -p xtask -- isolation
cargo run -p xtask -- benchmark --profile launch
cargo run -p xtask -- restore-drill
cargo run -p xtask -- qualify
```

These commands do not exist yet. Avoid tests that just repeat implementation code; prioritize independent oracles, invariants and user-facing behavior. Do not silently edit source repositories, change producer semantics, deploy customer data, or claim optional features are implemented because interfaces exist.
