# AelioInfra

Design and implementation handoff for a Rust observability datastore receiving Aelioscope schema 0.2. Prepared 2026-10-21 from the four local repositories; **the service is not implemented yet**.

The recommended first release is one Rust service with a **redb transactional inbox/catalog, Arrow/Parquet segments in object storage, DataFusion queries, a versioned `/api/v1` for the separate product frontend, and a minimal built-in Rust-rendered console**. Reuse selected OpenWit patterns and Rust code, port Aeliofable's analytics semantics and tests, and reserve Astrolobe `.vss` for an optional, rebuildable hybrid-search index. Do not fork any of the three products wholesale.

Start with [the recommendation](docs/00-recommendation.md), then [the source audit](docs/01-source-audit.md). A coding agent should follow [the implementation plan](docs/08-implementation-plan.md) in dependency order, using [the specifications](docs/11-specifications.md) for concrete layouts.

**Implementation review: ready to start at T00.** [The final review](docs/12-implementation-readiness.md) records the corrections and remaining qualification gates; this is not a production-readiness claim.

| Document | Purpose |
|---|---|
| [00 — Recommendation](docs/00-recommendation.md) | Product scope, Rust choice, launch boundary, sizing assumptions |
| [01 — Source audit](docs/01-source-audit.md) | What exists, what to extract, incompatible assumptions, evidence |
| [02 — Ingestion contract](docs/02-ingestion-contract.md) | Exact Aelioscope semantics, validation, HTTP behavior, deduplication |
| [03 — Storage architecture](docs/03-storage-architecture.md) | Acknowledgment, atomic publication, snapshots, recovery, compaction |
| [04 — Data model](docs/04-data-model.md) | Keys, types, tables, mappings, indexes and retention |
| [05 — Queries and dashboards](docs/05-queries-and-dashboards.md) | APIs, analytics formulas, case graphs, dashboard acceptance |
| [06 — Production operations](docs/06-production-operations.md) | Isolation, deployment, quotas, backups, deletion, operational runbooks |
| [07 — Validation](docs/07-validation.md) | Acceptance IDs, failure injection, load qualification and release gates |
| [08 — Implementation plan](docs/08-implementation-plan.md) | Crates, tasks, dependencies, interfaces, deliverables and handoff rules |
| [09 — VSS decision](docs/09-vss-decision.md) | Implemented format versus specification; useful future role and experiment |
| [10 — Decisions and open questions](docs/10-decisions.md) | Decision log, alternatives, uncertainties and external references |
| [11 — Specifications](docs/11-specifications.md) | Pinned dependencies, IDs, redb tables, Arrow schemas, segment/object layout, API DTOs, config, metrics |
| [12 — Implementation readiness](docs/12-implementation-readiness.md) | Final review, corrected gaps, implementation green signal and qualification boundaries |
| [Evidence](docs/evidence/README.md) | Commands actually run, results and their limitations |
| [Pinned SDK fixtures](contracts/aelioscope-0.2/README.md) | Local copy of the producer registry and conformance fixtures |

“Required” in these documents defines the proposed implementation contract. “Observed” refers to inspected code or recorded local test output. Performance goals are qualification targets, not measured AelioInfra capability. Repository README claims are not treated as test results.
