# Production operations and security

## Deployment contract

Start with one Linux process per shard on a VM, a persistent data directory on a tested local/block filesystem, and an encrypted, versioned S3-compatible bucket. No NFS/shared-writer deployment. Bind public ingress only through configured TLS; Rustls can terminate TLS directly. Trust proxy headers only from an allowlisted proxy. Expose readiness separately from liveness; readiness fails for corrupt catalog, unsupported schema, missing ownership, unreachable bucket beyond the inbox budget, or exhausted write reserve.

**Restart and deploy continuity (REL-02).** The SDKs drop a batch after about a second of refused connections ([02](02-ingestion-contract.md)). Run under systemd with socket activation (`aelioinfra.socket` + `aelioinfra.service`, `listenfd` in the server) so the listening socket outlives the process. During a restart, connections wait in the kernel backlog instead of being refused. Graceful stop: stop admission (new requests get 503 + `Retry-After: 2`), drain committed replies, release the owner lock, exit. The new process must be ready within 5 s. A single-replica Kubernetes Service has no endpoint during a pod restart; Kubernetes deployments must therefore use a fronting proxy configured to answer 503 + `Retry-After` while the backend is down, and must pass the same drill. Deploy only one shard at a time.

Proposed layout:

```text
/var/lib/aelioinfra/
  owner.lock
  catalog.redb                     # authoritative, backed up
  index.redb                       # rebuildable, never backed up
  staging/<job-id>/
  cache/segments/<table>/<utc-day>/<uuid>.parquet   # byte-bounded LRU of bucket objects
  spill/<query-id>/
  backups/staging/<backup-id>/
s3://<bucket>/<prefix>/shard=<id>/... # segments, catalog backups, journals (11 §11)
```

All stored paths are relative, validated and resolved below an opened data root. Deny traversal/symlink escapes in import/restore. Segment IDs and paths are server-generated. Run as a dedicated unprivileged account with restrictive permissions, read-only application image and separately bounded writable volumes. Set file-descriptor limits and graceful termination timeout; Docker/Kubernetes artifacts are packaging, not a substitute for storage ownership or persistence testing.

## Initial budgets

These are tunable starting values, to be reconciled with the dedicated load test. Do not multiply every per-tenant maximum into an unbounded global allocation.

| Resource | Initial cap / action |
|---|---|
| Request body | 16 MiB wire / 32 MiB expanded; stream enforcement |
| Admission | 32 in-flight requests global, 4/tenant, with byte reservation before decode |
| Decode/validation memory | 1 GiB global measured reservations; reject when exhausted |
| Durable writer queue | 128 MiB global; tenant weighted fairness; 429 before commit |
| Inbox on disk | 10 GiB/shard soft stop; emit lag alarm; no age-based data discard |
| Arrow segment buffers | 512 MiB global; one cross-namespace buffer per `(table, day)`; seal at 30 s / 128 MiB / 500k rows |
| Bucket outage | Keep accepting while inbox stays under its cap; publication retries with backoff; readiness fails at the inbox cap |
| Segment cache | `storage.cache_max_bytes`, byte-weighted LRU; misses fetch from the bucket |
| redb cache | Initial 2 GiB; monitor resident memory and long-reader amplification |
| Query workers | 10 global, 2/tenant; bounded queue and explicit overload |
| Query memory | 8 GiB global, ≤1 GiB/query; allowance covers application buffers too |
| Query wall time | 15 s interactive; 5 min export job with separate admission |
| Result size | 10,000 rows or 16 MiB interactive; paginated cases default 50, max 500 |
| Scan allowance | 2 GiB/interactive request initially; explicit error if exceeded |
| Spill | 20 GiB global, 2 GiB/query; remove on cancellation/restart |
| Text index/cache | 2 GiB total initially; count bytes, not assumed entry size |
| Frozen snapshots | 100k projected rows / 64 MiB each, 1 GiB global, 15 min default TTL |
| Disk reserve | Stop admission before <20% free or configured compaction/restore reserve; alert at 30% |

Unknown/oversized workloads are refused visibly. Once accepted, data is retained until publication and policy retention/deletion. Retention checks apply during every read, including before T10 physical cleanup; the pilot must not expose expired bodies merely because the purge worker is later. Backpressure is unavoidable with finite disk and volatile SDK queues: server durability starts at successful acceptance, not when a customer first creates a model call. Longer outage tolerance requires a durable producer/collector buffer, which is outside the present SDK contract.

## Isolation and access

Issue high-entropy service credentials with key IDs and stored digests; show a secret once. Tenant/project/namespace permissions come from server configuration. Support overlap during rotation, expiry/revocation and audit events. Because current SDKs latch 401/403, document that fixing a key requires client reinitialization/restart; avoid transient authorization failures during rolling key rotation.

Separate roles: ingest, metadata reader, content reader, query analyst, tenant admin and operator. Content-read permission gates content tables, snippets, graph labels derived from text, exports and text search. Resource/namespace names themselves can be sensitive. All public catalog providers, caches and sidecars are scoped. An admin path must not bypass read scoping accidentally.

Require browser authentication independent of ingestion keys. First launch can use an operator-issued expiring one-time login token exchanged for a Secure/HttpOnly/SameSite session stored by the server. Hash login tokens, invalidate after use and expire sessions; no keys in URL query logs. All modifying browser requests require CSRF/origin protection. Enterprise OIDC is a follow-up unless required by the launch customer; do not ship an unauthenticated admin console.

Escape all content in HTML/SVG, set a restrictive CSP, prevent script/link injection and never fetch a user-supplied content URL. Authenticate exports/downloads and disable public object-storage listing. Internal self-observability excludes prompts, SQL literals, credentials, case keys and content hashes in high-cardinality metric labels. Audit content reads and administrative mutations with scoped opaque IDs and safe reasons.

## Retention, deletion and policy

Default fact TTL is 30 days; content TTL is 7 days from first acceptance. Admission rejects spans older than the authorized retention/import window; use 10 min future skew by default and validate any change against the identity-window inequality in [11 §4](11-specifications.md). Bound timestamps before partition creation. Explicit backfills use a separate importer role, window and quota.

Deletion protocol:

1. Authenticate scope and idempotency key; commit a tombstone and increment deletion epoch. All future reads hide matching rows immediately after that boundary. Cancel or recheck concurrent content/query responses before writing response bodies; already delivered bytes cannot be recalled.
2. Commit the deletion operation through the ordered recovery journal ([11 §11.1](11-specifications.md)) before reporting the deletion job fully durable against disk loss. If remote persistence fails, keep local hiding active and show `pending_remote_record` rather than completed.
3. Invalidate cached results/search entries/snapshot body references; schedule case/rollup revisions and physical rewrites.
4. Rewrite affected Parquet/content/index files and retire old files after reader pins end. Rebuild/compact redb to remove stale freed-page copies when required; merely deleting a key is logical removal, not physical media erasure.
5. Track backup copies and their expiry/purge. Restore always reapplies the latest available deletion journal before opening for reads. If it cannot obtain the required deletion watermark, restore remains non-serving.

Project-wide deletion covers all source/derived indexes, exports and snapshots. Deleting one case removes its references and facts; a shared content body may remain if another retained case requires it under policy. An explicit content-hash erase affects all references in that namespace. Legal holds, if enabled, need separate visible policy and roles; no silent exemption. Immutable backups cannot promise immediate physical removal without supporting storage/key design. Publish actual purge deadlines and progress.

Use encryption at rest through encrypted volumes and encrypted remote backups, with keys managed separately. Content hashes are identifiers, not encryption/anonymization. Do not claim per-record cryptographic erasure unless keys and copies are actually scoped to those records.

## Consistent backup and restore

Do not hot-copy an actively written redb file with filesystem `cp`.

What needs backing up, and how:

| Data | Protection |
|---|---|
| Published segments | Already in the bucket before they become visible; enable bucket versioning, and optionally object lock or replication across regions |
| `catalog.redb` (inbox, manifest, keys, policy, jobs, tombstones) | Every 5 min: open one consistent read transaction, copy every authoritative table into a fresh redb file (identity day tables excluded; they are rebuilt), upload with a manifest (schema/tool versions, generation, accepted/deletion watermarks, committed recovery head/digest, SHA-256) and publish `COMPLETE` last. Enforce a duration/space budget; on failure keep the previous complete backup |
| Deletions, admin changes, namespace creation, publication and retirement | Ordered committed recovery journal (§11.1); publication/admin operations become complete only after remote commit and idempotent local apply |
| `index.redb`, local segment cache | Not backed up; rebuilt |

An incomplete upload is never selectable as the latest backup. Credentials in backups require encryption and controlled restore access.

Restore into an empty isolated directory under its owner lock: fence the previous shard writer, validate the backup and checksums, replay only the committed recovery chain, reconcile backed-up inbox rows against exact published membership, advance sequence reservation, rebuild identities and compare namespace counts/content hashes/query fixtures before readiness. Follow [11 §10–11.1](11-specifications.md); bucket listing and `aelio.replaces` alone cannot commit a segment. Invalidate restored browser sessions and cursors. `index.redb` rebuilds in the background while queries report `index_watermark`. Test restoring on a different host and path. RPO/RTO are measured against the oldest missing accepted sequence and actual clock time, not a successful backup command exit.

Local-filesystem mode (no bucket) instead needs segment files copied incrementally to backup storage with the same manifest/`COMPLETE` discipline; it is not the recommended production mode.

The ≤5 min disk-loss RPO is a qualification target while the latest recoverable point is ≤5 min old, not a guarantee during failed uploads/backups. A backup every five minutes plus upload duration can exceed five minutes: measure its snapshot age at completion and schedule early enough if that target is promised. Track `remote_recovery_point_age_seconds` separately from backup completion age. During prolonged remote failure, expose degraded durability; a deployment that requires a hard maximum must fence ingestion and recover service rather than continue advertising that objective. Already accepted local-only rows remain exposed until copied remotely.

## Operational signals and actions

| Signal | Initial alert / response |
|---|---|
| Any acknowledged-data mismatch after recovery | Stop rollout, preserve copies, investigate durability invariant |
| Ingest 5xx or quota refusals | Separate permanent producer faults from pressure; report tenant impact |
| Durable commit p99 >1 s for 5 min | Inspect disk latency, writer contention, transaction sizes |
| Oldest inbox >60 s | Inspect flush failures/namespace explosion; keep data and apply admission control |
| Projection/index lag >60 s | Expose stale dashboard/search watermark; restart/retry idempotent jobs |
| Content hash/span conflicts | Count safe identity diagnostics; inspect SDK/source versions |
| Catalog backup age >15 min or checksum failure | Page operator; do not advertise RPO target met |
| Oldest unpublished inbox row >2 min | Bucket or publication problem; disk-loss exposure is growing |
| Restart-to-ready >5 s | Investigate catalog size/repair time; SDK batches are at risk on the next deploy |
| Low free space | Throttle writes, pause nonessential index builds; no manual inbox deletion |
| Oldest read >15 s / excessive redb growth | Cancel runaway query; verify reader cleanup |
| Cross-tenant probe returns data | Disable affected API, preserve audit evidence, block release |

Metrics use bounded tenant/shard dimensions where affordable; case/span/content IDs go to access-controlled diagnostics, not Prometheus labels. Expose build, schema, provider and projection versions so an incident can be reproduced.

## Runbooks to implement

- **Disk full:** readiness/write admission disabled; inspect accepted inbox and failed jobs; expand storage or restore capacity; retry publication; verify totals before resuming. Never delete unprocessed inbox for convenience.
- **Corrupt segment:** quarantine affected partition, fail affected queries visibly, restore exact segment by checksum or reconstruct from surviving authoritative backup. Do not count an index copy as a backup.
- **Upgrade:** backup, run migrations/fixtures on a copy, canary one shard, restart through the socket-activated unit (never stop the socket), verify zero SDK export failures in the canary, counts and acceptance latencies, then roll one shard at a time. Rollback must understand written schemas; otherwise restore/forward-fix, not launch an old binary against unknown data.
- **Restore:** isolated verified restore, latest erasure journal, checksum/count reconciliation, ownership fencing, then traffic cutover. Revoke stale writers before moving a shard.
- **Hot tenant:** enforce tenant limits, identify namespace/cardinality pressure, move a whole tenant to another fenced shard through a verified copy/cutover. Cross-shard SQL is not part of this operation.
- **Graceful shutdown:** stop admission, drain already-admitted commits, persist job state, stop query/index work, release owner lock. Do not require flushing all inbox rows to Parquet to preserve accepted data.
