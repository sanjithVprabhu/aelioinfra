# Cursor implementation notes

Working notes for implementing AelioInfra end to end. The authority is still `docs/` and `contracts/aelioscope-0.2/`. These files are a build map so the implementation does not drift from that contract.

Status: design read (2026-10-21). No runtime exists. Do not start coding until the user says to begin. First code task is T00 in `docs/08-implementation-plan.md`.

Final review: [ready to begin T00 when instructed](../docs/12-implementation-readiness.md). The review corrected recovery, content lifetime, snapshot/index consistency and phase dependencies. Read it before relying on earlier handoff notes.

| Note | Use it for |
|---|---|
| [00-what-we-are-building.md](00-what-we-are-building.md) | Product, workload, launch boundary, what is out of scope |
| [01-architecture.md](01-architecture.md) | Crates, data flow, durability invariants, internal traits |
| [02-build-order.md](02-build-order.md) | T00–T19 in dependency order, files, exit tests, gates |
| [03-ingestion.md](03-ingestion.md) | OTLP HTTP, validation, schema policy, dedup, joins |
| [04-storage.md](04-storage.md) | redb roles, publication, snapshots, compaction, recovery |
| [05-query-api-console.md](05-query-api-console.md) | Queries, metrics, graphs, `/api/v1`, console |
| [06-ops-and-gates.md](06-ops-and-gates.md) | Security, backup, budgets, acceptance IDs, release gates |
| [07-spec-index.md](07-spec-index.md) | Where the byte layouts live; do not invent alternatives |

Byte layouts, Arrow columns, redb keys, DTOs and `aelioinfra.toml` are specified in `docs/11-specifications.md`. Implement those exactly. If `docs/11` disagrees with the pinned registry `contracts/aelioscope-0.2/schema/0.2/fields.json`, the registry wins and the spec is corrected in writing.
