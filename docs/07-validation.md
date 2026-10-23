# Validation and release gates

Tests must establish database properties, producer compatibility and user-visible correctness. Inherited test counts and repository claims are useful context, not a release certificate. Pilot forms: ST-07 checks L0/file-growth only until L2 lands; BAK-01 requires the T04 consistent backup and fresh-path replay/overlap drill, with deletion/cross-host hardening in T10. API/UI forms cover only implemented phase surfaces. Current review execution evidence is in [evidence/README.md](evidence/README.md); the tests below are **requirements for the future implementation**.

## Acceptance matrix

| ID | Required assertion | Test form / failure condition |
|---|---|---|
| CON-01 | Both real SDKs export traces/content to Rust receiver and parse its responses | Python/Node × 3 APIs × stream/nonstream; protobuf responses, auth, path prefix; no mock-only success |
| CON-02 | Registry/JCS/hash corpus parity | Every pinned valid/mutated envelope and canonical fixture; UTF-16 key order, -0, duplicate keys, Unicode, unsafe numbers |
| CON-03 | Exact types and all nested groups preserved | Multiple resources/scopes/spans/logs; list order; bool versus int; timestamps >2^53; event_name roundtrip |
| CON-04 | Cross-field rules and forbidden scopes enforced | Partial/usage/tool/retry/TTFT/status combinations; forbidden attrs in every scope |
| CON-05 | Reordered signals and missing content remain honest | Logs first/traces first/logs fail/capture disabled/expiry; late resolution without count changes |
| CON-06 | All fields mapped without semantic loss | Registry coverage, typed row/Arrow/Parquet/export equality; unknown versus zero/empty |
| CON-07 | Schema compatibility policy | Unknown additive `aelio.*` attrs preserved/counted, bounds enforced, forbidden prefixes and unsupported versions rejected; additive compatible fields within a supported schema version lose no otherwise-valid spans; new unsupported schema versions remain rejected |
| ING-01 | Authenticated namespace is authority | Forged tenant attrs, duplicate service/case/hash across tenants, revoked keys |
| ING-02 | Record idempotency survives races and restart | Concurrent overlapping batches, reordered attrs, lost ACK, duplicate log timestamps, UTC rotation, clock rollback, configurable 48 h window; counts/tokens unchanged; content retries after day-window expiry cannot renew TTL |
| ING-03 | Finite resources and correct refusal | Bytes/records/depth/attribute/list limits, gzip bomb, tenant fairness, cancel/timeout releases reservations |
| ING-04 | Producer batches fit receiver contract | 256 heavy envelopes, long histories, huge tool schemas, single oversized body; split/drop diagnostics verified |
| DUR-01 | Every success is durable | Kill subprocess after each acceptance boundary; reopen and compare accepted identities to client ACK ledger |
| DUR-02 | Atomic publication | Crash before/after file sync, rename, directory sync, manifest commit, inbox removal; each record visible exactly once |
| DUR-03 | Storage faults cannot become success | Inject ENOSPC, EIO, short write, fsync failure, rename failure, corrupt/missing referenced file |
| DUR-04 | Recovery fails closed | Damaged catalog/header/schema/version; no empty-catalog fallback; restore path exercised |
| ST-01 | Parquet roundtrip correct | All schema fields, optional lists, large bodies, schema metadata and checksum |
| ST-02 | Query concurrent with flush sees one copy | Repeated barriers at snapshot/publication; exact count/sum baseline |
| ST-03 | Compaction equivalent | Concurrent ingest, late timestamps, deletes, snapshots; same rows and aggregates before/after |
| ST-04 | Orphan cleanup is safe | Staging/final orphan, held query file, backup pin; never delete referenced file |
| ST-05 | Retention cannot erase unmaterialized accepted data prematurely | Block publication past grace, maintenance runs; data retained/refusal visible |
| ST-06 | File naming and bounds | Concurrent flush jobs, same millisecond, giant rows, namespace cardinality; no overwrite/unbounded buffers |
| ST-07 | File-count budget | Launch envelope with 1,000 namespaces for 24 h: L0 files/day ≤ 2× (tables × 86,400 / seal age); post-L2 files per table-day ≤ 64; no per-namespace file growth |
| ST-08 | Object-store publication and reconstruction | Upload failure/timeout/duplicate put, bucket outage within inbox cap, orphan objects; rebuild from complete backup + committed journal equals catalog manifest; orphan compaction outputs never replace inputs; delete `index.redb` and cache, results unchanged |
| ST-09 | Recovery chain is authoritative and complete | Crash at upload/operation-create/HEAD-CAS/local-apply; lost CAS response; multi-output and zero-output replacements; new namespace after backup; reserved sequences never reused; restored inbox/segment overlap counted once; retained-backup GC safe |
| QRY-01 | Authorized SQL/structured API only | Nested CTE/JOIN/UNION/subqueries, catalog enumeration, table functions, external URLs/files, comments, encoded paths |
| QRY-02 | Exact query results | Seeded independent Rust reference oracle; joins/filters/nulls/sums/distinct counts on inbox+Parquet |
| QRY-03 | Pruning works without dropping rows | Boundary timestamps, late data; explain/stats prove irrelevant files skipped; optimized = full scan |
| QRY-04 | Snapshot/cache/cursor isolation | Tenant/filter/sort changes, ACL revocation, inserts/deletes, expiry, restart, equal sort ties across namespaces; snapshot registration versus reclaim; inbox changes without generation change; stale summary cannot prune late data |
| QRY-05 | Cancellation and budgets enforced | High-cardinality GROUP BY, cross joins, regex, large result, client disconnect; memory/spill/worker cleanup |
| ANA-01 | Unknown and denominator semantics | All missing usage, mixed known/unknown, zero counts, low n; no inferred zero/success |
| ANA-02 | Cost arithmetic/versioning | Uncached/cache-read/cache-write/output, reasoning subset, unknown tier/model, overrides, repricing, decimals |
| ANA-03 | Graph evidence truthful | All roots, requested_by, duplicate tool IDs in distinct cases, missing predecessor, ambiguous chain, reconstructed timing |
| ANA-04 | Variant identity bounded and stable | Port Fable brute-force oracle, permute IDs/order; repeated labels, cycles, state-budget exhaustion |
| ANA-05 | Late data revises once | Duplicate/replayed jobs, revised projection, rollup rebuild, immutable old snapshot; no double increment |
| JOB-01 | Durable jobs recover | Crash at claim/output/commit/release, expired lease, cancellation, retry saturation; watermark never outruns output |
| SEC-01 | No tenant/content leakage | APIs/SQL/caches/indexes/export/snapshot/error/timing probes and unauthenticated admin access |
| SEC-02 | No payload injection/exfiltration | HTML/SVG/script content, SQL file reads, malicious imported paths, secrets in logs/metrics |
| RET-01 | Deletion overrides everything | Active query, frozen snapshot, stale index, old backup restore, duplicate resend, shared content references, bodyless expiry markers and all five reference columns |
| BAK-01 | Backup restores actual accepted data | Kill during backup/upload, moved directory, inbox-only rows, restore hashes/totals/current erasure watermark |
| SCH-01 | Version migration/rollback explicit | Older segments, nullable addition, rejected incompatible types/newer catalog, copy migration and rollback drill |
| API-01 | API contract stable for the external frontend | Generated OpenAPI matches committed snapshot; breaking diff fails CI; every endpoint has a contract test with real stored data; unknown/partial values serialize per schema |
| API-02 | Export is a real scoped product surface | JSONL/Arrow roundtrip, versions/unknowns, owner-scoped status/download, cancellation/limits/expiry, interrupted job, ACL revocation and deletion during streaming; no public object URL |
| UI-01 | All screens work on real stored data | Auth/filter/pagination/drilldown/unknown/error/empty states, mobile/keyboard, unsafe content escaped |
| PERF-01 | Declared workload meets budgets | Dedicated-runner workload below; raw measurements and system config retained |
| REL-01 | Reproducible release artifacts | Locked Rust build, dependency/license audit, clean install, nonroot container, upgrade/restore, no sibling paths |
| REL-02 | Restarts and deploys lose no SDK data | Real Python and Node SDKs at launch load; SIGKILL and graceful restart repeated 50×, plus a version upgrade; kill-to-ready ≤ 5 s at qualified catalog size; zero SDK `export_failures` and zero ACK-ledger gaps; repeat behind the documented proxy for non-socket-activated deployments |

## Test corpus

Start with `contracts/aelioscope-0.2/` exactly as pinned. Extend in `fixtures/infra/` with explicit valid/invalid expected outcomes; never change copied fixture expectations to make Rust tests pass. Generate binary protobuf fixtures with the actual producer or a pinned standard protobuf implementation and record source/contract digests. The Rust receiver test must consume real serialized fixtures, not only constructed Rust structs.

Include Python→Node handoff with separate local case IDs; explicit-key same case across instances; repeated generic history with ambiguous chains; tools expiring then appearing later in input; HTTP 200 streaming provider failure; valid empty output; missing cached-input breakdown; raw total input smaller than cached input; content capture off with valid hash refs; 128-bit short-hash collision simulated by injected hash function; same content differing emission redaction flags.

Use real SDK exporters in integration CI. Running existing Python/Node clients as test tools does not add those languages to the production service. Rust is required for the database, workload generator, migration tools and primary acceptance runner.

## Durability testing method

An exception inside the same process is insufficient. Launch a child server with failpoints; the client records every acknowledged record identity in an independent durable ledger. Kill without graceful shutdown at scheduled barriers, reopen, and compare surviving rows and exact metrics. Also test an acknowledgment whose network response was dropped, then resend. No acknowledged record may be missing; duplicates may not affect results.

Subprocess kills still do not emulate power loss or a filesystem that lies about fsync. Add a storage abstraction that injects writes/flush failures and a VM/block-device crash drill on the nominated filesystem before claiming machine-crash durability. Record the failure model beside every result.

Model-based tests generate deterministic sequences of accept/duplicate/conflict/flush/query/compact/delete/snapshot/crash/recover operations against a simple in-memory oracle and ACK ledger. Run many seeds and retain a minimized counterexample on mismatch. Astrolobe's simulation is a pattern to adapt, not proof of this different engine's correctness.

## Performance qualification

On the host profile in [00](00-recommendation.md), record CPU/OS/filesystem/kernel/Rust/Cargo/lockfile digest, disk benchmark, dataset seed/size, cache state and competing load. Never declare a shared-machine developer run a production capacity guarantee.

Generate a reproducible 100-tenant dataset with skewed traffic, high-cardinality cases, ordered history hashes, content dedup ratios 0/50/95%, typical and 8 MiB content records, 1% partial capture, unknown usage, 10% duplicate exports and late arrivals. Preload 1/10/100 million spans, then the actual retained-data target. If the target cannot fit, report the qualified ceiling; do not extrapolate from tiny vectors or one day's data.

Initial target gates (all provisional until measured):

- Sustain 100 LLM + 100 tool spans/s and declared content mix for two hours with zero server-side loss of acknowledged records, steady inbox drain and memory within a 24 GiB service budget on the 32 GiB host.
- Durable ACK p95 ≤100 ms and p99 ≤500 ms for ordinary requests; report large-record class separately. Five-times burst for 60 s can return retryable overload, with bounded queues and recovery to steady state within five minutes.
- Accepted spans queryable p95 ≤1 s through the inbox path; derived dashboard freshness p95 ≤5 s. Report search-index lag separately.
- At ten concurrent users: 24 h overview p95 ≤1 s, 7 d filtered case list ≤2 s, case detail ≤500 ms, bounded lexical search ≤2 s on the declared dataset/cache conditions.
- Kill/recover with inbox at its limit; process-crash ACK loss = 0. Disk-loss drill on a fresh host: zero loss of published segments, measured inbox loss ≤ seal interval + publication latency in steady state; ≤ 5 min only with verified recovery-point age ≤ 5 min; prolonged remote outage must expose degraded RPO, ingest resumed ≤ 15 min.
- Content point reads for case detail (40 typical 4 KiB bodies, cold cache) within the case-detail budget; large-body cases page within result-byte limits and report latency separately.
- Report disk bytes/span, bytes/unique content, identity index bytes/row, ingest write amplification, compaction CPU/I/O, cache hit rate, files/bytes scanned and P50/P95/P99, not only throughput.

An ingestion load test must also execute queries, compaction, retention and backups. A growing durable inbox is not sustained throughput. Test one hot tenant cannot consume all writer/query capacity. Percentile correctness uses raw ground truth; optimized approximations must publish their error and labels.

## Release evidence

The future Rust `xtask qualify` writes machine-readable records: acceptance ID, source/lock/config digests, command, runtime, start/end, seed, dataset counts, exit status, artifact paths, actual assertions and gaps. Statuses: pass, fail, partial, not_run. Skipped or incomplete required tests do not become pass. Gate the pilot and public launch on the ID sets listed for Gate P and Gate L in [08](08-implementation-plan.md), plus producer batch compatibility and the declared durability profile. Phase C IDs (QRY-01 analyst SQL, ANA-04, QRY-04 frozen-snapshot form) gate only their own features. Optional VSS/embedding experiments remain separate and cannot block the factual datastore release.
