# Decisions, alternatives and unresolved inputs

Status: recommended design for implementation, dated 2026-10-21. The source inspection and selected tests are complete as described in the evidence record; all AelioInfra runtime behavior remains proposed.

| ADR | Decision | Alternatives / reason / revisit trigger |
|---|---|---|
| 001 | Rust first-party runtime, CLI, migrations and test harness | Good fit for Arrow/DataFusion and predictable resource ownership. Existing SDKs remain Python/Node. Rust alone does not fix protocol/correctness bugs. |
| 002 | Aelioscope 0.2 first | Generic OTLP adapters would enlarge normalization scope and blur semantics. Add separately versioned adapters when real emitters require them. |
| 003 | Single service, one fenced writer/shard | Distributed OpenWit copy adds control-plane/Kafka/Flight/metadata dependencies before needed. Revisit on measured capacity/availability requirements. |
| 004 | redb durable inbox + catalog, **bounded role** | Reusing a custom WAL plus separate catalog introduces a difficult dual-write protocol. PostgreSQL is operationally mature but not an all-Rust embedded product; RocksDB brings native C++ and different operations. Revised 2026-10-21: `catalog.redb` holds only authoritative, bounded state; rebuildable indexes go to `index.redb`; no per-reference rows. T00 spikes decide. |
| 005 | Arrow/Parquet/DataFusion | Reuse OpenWit's applicable architecture while retaining standard analytical storage. DataFusion is an engine library; we still implement correct catalogs and isolation. |
| 006 | Immutable source observations; derived revisions separate | Fable-style replacement of a span under the same ID conflicts with schema 0.2's lack of correction events. Preserve original, report conflict. |
| 007 | Content separately scoped and stored | Repeated history is a major amplification factor; content hashes allow dedup. No cross-tenant dedup and no prompt bodies in default analytical scans. |
| 008 | Local case identity; cross-runtime candidates only | Shared prompts/ambiguous histories cannot safely imply global identity. Automatic stitcher needs labeled evaluation and a versioned merge/split design. |
| 009 | Evidence-aware analytics, no task-success invention | SDK does not send business outcome/intent/terminal facts. Fable demo evaluators and workflow state cannot supply them for arbitrary customers. |
| 010 | VSS optional rebuildable search projection | Strong possible hybrid-search fit, insufficient reason to replace proven analytical formats on launch critical path. Benchmark gate in 09. |
| 011 | API-first; minimal built-in console in Rust SSR (`maud`) with vanilla HTML/CSS/SVG | Revised 2026-10-21: the user is building a separate product frontend that consumes `/api/v1`. The console stays minimal, needs no JavaScript and has no build step; the OpenAPI contract (API-01) is the stability boundary. |
| 012 | Object storage is the segment durability tier from the pilot | Revised 2026-10-21 (was "backup only"). Immutable segments fit object storage naturally; uploading before publication removes the 1 TB local-disk ceiling and reduces disk-loss exposure to the unpublished inbox. Local mode stays for development. Replicated ACKs remain out of scope. |
| 013 | Exact baseline before advanced indexes | Catalog lookup and Parquet pruning are sufficient foundations. Tantivy/VSS must not silently change completeness or authoritative totals. |
| 014 | Single-node process-crash durability is explicit | Disk/node loss needs backup or synchronous replication. No implied HA; RPO=0 across disk loss changes the launch architecture. |
| 015 | Required gates before public launch | “ASAP” favors reducing scope, not omitting acknowledgment, tenant isolation, recovery or restore tests. Phased as Pilot (Gate P) → Launch (Gate L) → Post-launch in [08](08-implementation-plan.md). |
| 016 | Bounded span dedup window, three acceptance-day tables by default | Exact for admissible retries retaining event time. Validate `(days − 1) × 24 h > past + future`; 48 h past needs four tables. Content TTL lookup continues beyond the retry cache. Backfill uses a separate importer. |
| 017 | Content references as list columns, availability computed when data is read | Full input history per span makes per-reference rows quadratic (≈700 M/day). Reverse lookups use bloom filters plus scans. |
| 018 | Cross-namespace segments per shard, 30 s seal, L1/L2 compaction | Per-namespace 5 s seals would produce millions of tiny files per day. Isolation is enforced by providers and the manifest, not by paths. Consequence: tenant deletion and tenant moves rewrite or extract from shared files. |
| 019 | Restart continuity is a release gate (REL-02) | SDK retries end within ~1 s on refused connections; socket activation or a 503-answering proxy plus ≤ 5 s ready time is required. |
| 020 | Lenient additive schema compatibility | SDKs drop rejected records, so unknown additive `aelio.*` attributes are preserved and counted rather than rejected; versions and forbidden prefixes stay strict. |
| 021 | Ordered committed remote catalog recovery journal | Uploaded file metadata cannot distinguish abandoned compaction from committed output. HEAD CAS plus replayable operations, backup pins and exact inbox reconciliation preserve committed membership. Required in T04; not replicated ingestion. |
| 022 | Content expiry metadata and explicit provenance inbox | Retry-cache expiry must not renew body TTL; retain bodyless markers while referenced. Separate stable provenance IDs preserve different resources without counting retries as messages. |
| 023 | Pilot includes tested backup/restore; exports have a launch owner | T04 supplies the pilot recovery baseline; T10 hardens lifecycle/restore and implements API-02 exports. Phase-specific gate forms prevent an impossible dependency on post-pilot work. |

## Inputs still needed before capacity/deployment promises

Volume, tenant count, retention and hosting are not supplied in the current implementation handoff. Accordingly, [00](00-recommendation.md) states provisional assumptions. These do not block implementation of the core.

| Input | Current assumption | Dependent decision |
|---|---|---|
| Calls/s, span ratio and unique content byte distribution | 100 calls + 100 tool observations/s | Per-shard capacity, body limits, disk/index size |
| Tenants/namespaces and traffic skew | 100 / 1,000 | Writer fairness and partition/index budgets |
| Fact/content retention | 30 d / 7 d | Storage budget, content-expiry UX and erasure |
| Cloud/on-prem region and storage filesystem | Linux persistent SSD, encrypted versioned object storage with qualified conditional operations | Deployment/restore/durability qualification |
| Availability and loss tolerance | Single-node crash recovery; segments in object storage, 5-min catalog backups, remote journals | Whether replication becomes a launch prerequisite |
| Content sensitivity/egress | Redacted content allowed only under project policy; external embeddings off | Access controls, retention, embedding option |
| Browser identity provider | Local scoped sessions initially | OIDC/SSO launch requirement |
| Production pricing source | Tenant-supplied/versioned verified rate cards | Cost completeness; no hardcoded current-price claims |
| Exact OpenWit production source revision | Supplied checkout audited | Whether additional mature modules exist elsewhere |

Do not search unrelated directories for a supposedly better OpenWit implementation without a reason. If the production branch differs, compare its concrete modules and tests before revising the extraction map.

## Risks and mitigations

| Risk | Practical mitigation / blocking test |
|---|---|
| SDK requests exceed receiver caps; no byte splitting | ING-04; required producer integration before launch |
| SDK queues drop during long outage | Document acceptance boundary; optional durable collector later, no server promise to recover never-received data |
| redb catalog grows with retained data | Bounded identity window, rebuildable `index.redb`, no per-reference rows; T00 spikes measure size and commit latency |
| Restarts/deploys drop SDK batches | Socket activation, ≤ 5 s ready, REL-02 drill; longer SDK retry window in the producer change request |
| SDK upgrade ahead of server drops spans | Additive compatibility policy (CON-07); server-first release order for new schema versions |
| Small-file explosion | Cross-namespace seals, compaction tiers, ST-07 file-count budget |
| Object store unavailable | Inbox absorbs up to its cap, readiness fails beyond it; ST-08 |
| Dual hot/cold query duplicates | One catalog snapshot with disjoint ownership and ST-02 barriers |
| False case merges | Candidate-only stitcher; ambiguity retained |
| Missing content after expiry despite recent span | Explicit expired status; future resend protocol if required |
| Content hash leaks mistaken for anonymity | Tenant scoping, encryption/access policy, no sensitive diagnostic labels |
| Same graph labels imply wrong variant | Exact bounded canonicalization and brute-force oracle; unresolved case-scoped IDs |
| Prototype durability imported as production proof | Failpoint/killed-process/filesystem tests on extracted paths |
| Retention/backup resurrects deleted content | Durable tombstone journal and mandatory restore overlay |
| Dashboard totals drift with repricing/late data | Versioned derivations and frozen projected snapshots |
| Overengineered launch | Keep distributed SQL, workflows, generic metrics and mandatory vectors out of first release |

## Primary external references checked

These verify library/protocol capabilities, not the correctness of the proposed service. Pin versions and recheck APIs when T00 resolves dependencies. The final readiness review verified core cached crate metadata, not a full build; see [12](12-implementation-readiness.md). Current online documentation can differ from OpenWit's historical dependency versions.

- [OTLP specification](https://opentelemetry.io/docs/specs/otlp/): HTTP protobuf response, partial success and retry rules.
- [RFC 8785](https://www.rfc-editor.org/info/rfc8785/): interoperable JSON canonicalization; used with the producer's stricter fixtures.
- [redb crate](https://docs.rs/redb/latest/redb/): Rust embedded transactional storage and concurrent-reader model.
- [redb durability](https://docs.rs/redb/latest/redb/enum.Durability.html): explicit immediate commit persistence semantics.
- [DataFusion custom providers](https://datafusion.apache.org/library-user-guide/custom-table-providers.html): integration boundary for catalog-scoped data and inbox streaming.
- [DataFusion configuration](https://github.com/apache/datafusion/blob/main/docs/source/user-guide/configs.md): query memory/spill/execution configuration; validate behavior under the chosen version.
- [Parquet metadata](https://parquet.apache.org/docs/file-format/metadata/): physical file metadata and navigation structure.

No external benchmark result was used to claim AelioInfra performance. No live customer payloads, paid provider calls or production endpoints were needed for this design review.
