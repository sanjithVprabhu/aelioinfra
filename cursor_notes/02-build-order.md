# Build order

Use [08 — Implementation plan](../docs/08-implementation-plan.md) as the task and exit-gate authority. [12 — Final review](../docs/12-implementation-readiness.md) records why implementation can begin at T00. No runtime has been implemented or qualified.

| Task | Deliverable | Review-sensitive requirement |
|---|---|---|
| T00 | Workspace, lockfile, CI, provenance and risk spikes | Compile the whole proposed feature set; measure peak identities plus content/provenance and full inbox; do not modify the special `.git` placeholder |
| T01 | Producer decoder, typed schemas, codecs, canonical hashing | Preserve accepted OTLP metadata/types; stable IDs independent of dictionaries; do not edit goldens |
| T02 | Catalog/inbox/identity and crash harness | Separate content provenance inbox; window inequality and expiry-preserving content lookup; 8 MiB records can exceed a grouping target |
| T03 | Authenticated OTLP and restart continuity | Real Python/Node exporters; TLS/socket activation; explicit pilot SDK batch envelope |
| T04 | Segments, committed recovery journal, compaction, pilot backup/restore | Remote/local replay, exact restored inbox overlap, multi-output atomicity, GC pins, cold content reads; ST-09 and BAK-01 pilot |
| T05 | Scoped providers, snapshots and indexes | Atomic snapshot registration; cache accepted watermark; complete stale-index fallback |
| T06 | Usage/cost/cases/rollups | Acceptance-triggered jobs; atomic projection plus coverage; cost read-path assertions before exposing money |
| T07 | API v1/OpenAPI and Rust SSR console | Pilot screens only, real auth/CSRF/content isolation; graph arrives in T08 |
| Gate P | Qualified pilot | Exact ID set in doc 08; includes tested backup/restore, compaction equivalence and API/console security |
| T08 | Evidence graph | Namespace/case-scoped links, ambiguity, no invented tool execution timing |
| T09 | Lexical search | Full content identity and all reference columns; span-based time window; explicit exhaustive flag |
| T10 | Retention/deletion, hardened restore/migrations, export | L2, bodyless expiry metadata, ordered retirement/deletion, API-02 downloads, rate-card/policy/admin DTOs |
| T11 | Dedicated qualification | All Gate L forms; Phase C forms do not block launch; measured ceilings and failure model |
| T12 | Release/canary artifacts | No rollout before authorization and the applicable gates |
| Gate L | First customer/public qualification | Full phase-B API/UI/export coverage; producer changes needed for unrestricted public compatibility |
| T13–T19 | Variants, SQL/protocols, snapshots, Tantivy, routing, VSS, backfill | Separate feature ADRs and tests after launch |

T00–T07 remain the pilot dependency chain; T06 and T07 may overlap once interfaces stabilize. T08/T09/T10 depend on Gate P, then T11 and T12. This sequencing is not an instruction to delegate or deploy.

Every handoff records source/lock/config digests, changed files, acceptance IDs, commands and exits, measurements, limitations, migration impact and next task. Do not claim scaffolding or proposed commands are implemented. Rust is the first-party runtime and acceptance-harness language; existing Python/Node SDKs are integration clients.

The planned `cargo`/`xtask` commands are listed in [08](../docs/08-implementation-plan.md) and do not exist yet. Use independent oracles and killed-process boundaries rather than tests that mirror the implementation.
