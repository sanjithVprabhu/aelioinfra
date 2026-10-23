# Implementation readiness review

Review date: 2026-10-21. **Verdict: ready to begin implementation at T00, with the documented evidence checkpoints.** This approves the design handoff; it does not certify a running service or permit skipping pilot/launch gates. No AelioInfra runtime exists yet.

The Rust service, redb inbox/catalog, immutable Parquet in object storage, scoped DataFusion providers and API-first product boundary remain the recommended direction. Optional VSS, distributed execution and variants remain outside the initial critical path.

## Corrections made before handoff

| Issue found | Required behavior now specified | Owner / gate |
|---|---|---|
| Bucket listing could adopt unfinished compaction or miss a zero-output retirement | A committed recovery chain establishes membership; all outputs commit together, with verified hashes and replay after remote/local crashes | T04; ST-08/09, DUR-02–04 |
| Restoring a catalog backup plus newer segments could count the same inbox rows twice | Reconcile exact table/sequence membership and stable IDs; reserve sequences remotely so disk loss cannot cause reuse | T04/T10; ST-09, BAK-01 |
| New namespace/control state and stable content IDs were not fully recoverable | Journal control changes before use; content IDs hash canonical schema/policy strings rather than catalog-local dictionary IDs | T01/T04; CON-06, ST-09 |
| Content retries after the three-day cache could renew TTL; provenance had no independent inbox | Consult retained metadata, preserve original expiry, retain bodyless expiry evidence while referenced; separate stable provenance rows | T01/T02/T10; ING-02, CON-05, RET-01 |
| Identity sizing omitted part of the day boundary and content; a 48 h window could outlive three day tables | Validate the strict admission/retention inequality and clock handling; benchmark the whole catalog, not only 35 M span keys | T00/T02; ING-02, PERF-01 |
| Snapshot registration, generation-only caches and stale case ranges could omit new rows | Atomic capture/registration; include accepted watermark in cache identity; scan uncovered authorized facts or fail visibly | T05; ST-02, QRY-02–05 |
| The concrete model lost accepted metadata and used narrow types for extensible values | Typed source-metadata preservation, explicit empty-parent reconstruction, wider dictionary keys and UInt64 registry counters | T01; CON-03/06, ST-01 |
| Content API/hash lookup and reverse search were under-scoped | Require namespace/schema/policy/hash; include every reference column, explicit span-based search time semantics and namespace cursor tie-breaks | T05/T07/T09; API-01, SEC-01, RET-01 |
| Pilot expected backups before their implementation task, and launch exports had no owner/test | T04 delivers a tested pilot backup/restore baseline; T10 owns full lifecycle/restore and API-02 exports; phase forms are explicit | Gate P / Gate L in [08](08-implementation-plan.md) |
| Freshness, restart, RPO and dependency statements could be mistaken for guarantees | Trigger projections on acceptance; qualify actual SDK behavior, full dependency build and recoverable-point age; distinguish restricted tenant qualification from public compatibility | T00/T06/T11; JOB-01, REL-02, PERF-01 |

The authoritative details are in [02](02-ingestion-contract.md)–[08](08-implementation-plan.md) and [11](11-specifications.md), with ADRs 021–023 in [10](10-decisions.md). Cursor notes are navigation aids and now point to those rules instead of maintaining another full recovery/build specification.

## What remains to prove during implementation

- **T00:** resolve and compile the complete dependency feature set; commit the lockfile; measure full catalog size, grouped commits, restart repair and cold content reads. If a spike misses its budget, revise the design with evidence before T02. The cached crate manifests are not a successful workspace build.
- **Before Gate P:** implement the corrected recovery protocol and verify it under crashes, prove exact queries and isolation, exercise real SDKs and perform the pilot backup/restore drill and soak. A pilot does not imply that Phase B erasure/retention is implemented.
- **Before unrestricted public Gate L:** complete the producer byte-splitting/retry/diagnostic changes in a separately authorized SDK task, plus full restore/deletion/export/performance qualification. A named-tenant configuration exception must be explicitly labeled restricted.
- **Before customer capacity or availability promises:** confirm customer volume, content sizes, retention, hosting and tolerated loss. Current numbers are qualification assumptions. Remote outages can extend disk-loss exposure; published data durability is not replicated inbox durability.

These are implementation and qualification milestones, not missing product decisions that prevent starting T00. Start with [08](08-implementation-plan.md), read [11](11-specifications.md), preserve the pinned fixtures, and report actual evidence at each task boundary. No producer repository, deployment or runtime implementation was changed by this review.

## Review evidence and limits

Reviewed README, all design documents, Cursor notes, the pinned registry/fixture inventory and existing evidence. Inspected cached Cargo manifests for DataFusion 55.2.0, Arrow/Parquet 59.3.1, redb 4.4.0, object_store 0.14.2 and opentelemetry-proto 0.33.1; checked the producer export retry/partial-success path. The [OTLP specification](https://opentelemetry.io/docs/specs/otlp/) and [object_store API documentation](https://docs.rs/object_store/0.14.2/object_store/) were consulted for protocol and conditional-operation context; neither proves this proposed implementation correct.

Mechanical validation results are recorded in [the documentation check artifact](evidence/documentation-review.json): local Markdown links, fenced JSON/TOML examples, acceptance-ID references and all nine pinned JSON file digests. Historical source test logs remain historical evidence; they were not rerun or relabeled as AelioInfra tests. No throughput, deployment, power-loss or full dependency build was performed in this documentation review.
