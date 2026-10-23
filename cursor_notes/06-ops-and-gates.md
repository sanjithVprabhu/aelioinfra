# Operations, security, and release gates

## Isolation

Roles: ingest, metadata reader, content reader, query analyst, tenant admin, operator.

Content-read gates bodies, snippets, text-derived graph labels, exports and search. Metadata readers see hashes and availability, not bytes. `forbidden` does not reveal whether a body exists.

Browser auth is separate from ingest keys. First launch: operator-issued one-time login token, hashed, single use, exchanged for a server-side session (Secure, HttpOnly, SameSite) with a CSRF secret. Modifying browser requests check origin/CSRF. No keys in URL logs. Unauthenticated admin console is forbidden (SEC-01). OIDC is a follow-up unless a launch customer requires it.

Audit content reads and admin mutations with opaque ids and safe reasons. Metrics never use prompts, SQL literals, credentials, case keys, or content hashes as labels.

## Deletion (T10)

1. Auth scope + idempotency key. Commit tombstone and bump `deletion_epoch`. Reads after that boundary hide the rows. Recheck in-flight responses before writing bodies. Bytes already sent cannot be recalled.
2. Persist the deletion journal to the bucket before reporting the job durable against disk loss. Remote failure → `pending_remote_record`, local hide stays on.
3. Invalidate caches, search entries and snapshot body refs. Schedule case/rollup revisions and physical rewrites.
4. Rewrite affected Parquet and indexes. Retire old files after pins drop. Logical redb delete is not media erasure; compact when physical purge is required.
5. Track backup copies and purge deadlines. Restore reapplies the latest deletion journal before serving. Cannot obtain the watermark → do not serve.

Project delete covers source, derived, exports and snapshots. Deleting one case removes its facts; a shared body remains if another retained case needs it. An explicit content-hash erase covers every reference in that namespace. Legal holds need a visible policy and role. Do not claim cryptographic per-record erasure unless keys are actually scoped that way.

Retention: facts 30 days by event time, content 7 days from first acceptance. Admission rejects spans outside the window (past 24 h default, future skew 10 min, past window configurable up to 48 h only with enough identity-day coverage per doc 11 §4). Orphan content gets an explicit grace, not a permanent reference count that leaks bodies. Referential retention that extends TTL from observed references is opt-in, bounded, and not the default.

## Backup and restore drills

RPO/RTO are measured from the oldest missing accepted sequence and wall clock, not from a backup command’s exit code.

Restore into an empty directory on a different path (and, for Gate L, a different host): validate manifest and checksums, restore catalog, hold the destination owner lock, fence the old writer, replay the committed recovery chain, reconcile exact inbox/segment overlap, advance sequence reservation, rebuild identity, invalidate sessions/cursors and run fixture queries before readiness. Index rebuilds in the background.

Runbooks to implement as operator docs and as tested procedures: disk full (never delete unprocessed inbox), corrupt segment, upgrade through the socket unit (never stop the socket), restore, hot tenant move of a whole tenant by verified copy (no cross-shard SQL), graceful shutdown (do not require a full Parquet flush to keep accepted data).

## Resource caps that cause 429 before commit

Request 16/32 MiB, 32 in-flight global / 4 per tenant, 1 GiB decode budget, 128 MiB writer queue, inbox soft stop 10 GiB (no age-based discard), Arrow buffers 512 MiB, cache `storage.cache_max_bytes` (config example 400 GiB; reconcile with the 1 TB SSD and T00), redb cache initial 2 GiB, disk stop below 20% free and alert at 30%.

Bucket outage: keep accepting while the inbox is under cap; publication retries; readiness fails at the cap. Server durability starts at acceptance, not when the customer creates a model call. Data the SDK never delivered cannot be recovered.

## Durability test method

Launch a child server with `fail` points (test builds only). The client writes every acknowledged identity to an independent ledger. SIGKILL at each boundary, reopen, compare. Also drop an ACK on the network and resend.

Subprocess kill is not power loss. Add a storage fault injector (ENOSPC, EIO, short write, fsync failure, rename failure) and a block-device crash drill on the nominated filesystem before claiming machine-crash durability. Record the failure model next to every result.

Model tests: deterministic sequences of accept, duplicate, conflict, flush, query, compact, delete, snapshot, crash, recover against an in-memory oracle. Keep a minimized counterexample.

## Acceptance IDs by phase

Use the exact [Gate P and Gate L ID sets in doc 08](../docs/08-implementation-plan.md); do not maintain a divergent checklist here. Pilot now includes T04 backup/restore, ST-09 recovery-chain tests, compaction equivalence and SEC-02. ST-07 L2 assertions and full cross-host/deletion restore wait for T10. API-02 exports are a Gate L requirement. Phase C-only SQL, variants and frozen-snapshot tests gate their own features.

## Performance gates (provisional until measured on the profile host)

- 100 LLM + 100 tool spans/s and the declared content mix for two hours. Zero loss of acknowledged records. Inbox drains. Service RSS inside 24 GiB on the 32 GiB host.
- ACK p95 ≤ 100 ms, p99 ≤ 500 ms for ordinary requests. Large records reported separately. 5× burst for 60 s may 429, then recover within 5 min.
- Accepted spans queryable p95 ≤ 1 s via inbox. Dashboard freshness p95 ≤ 5 s.
- 10 users: 24 h overview p95 ≤ 1 s, 7-day filtered case list ≤ 2 s, case detail ≤ 500 ms, bounded lexical search ≤ 2 s.
- Kill at inbox limit: process-crash ACK loss = 0. Disk-loss drill: zero loss of published segments, inbox loss ≤ seal interval + publication latency (≤ 5 min only with verified recovery-point age ≤ 5 min; report degraded RPO during prolonged remote outage), ingest resumed ≤ 15 min.
- Case detail content point reads: 40 bodies, cold cache, inside the 500 ms case-detail budget.
- Report bytes/span, bytes/content, identity bytes/row, write amplification, compaction CPU/IO, cache hit rate, files and bytes scanned, P50/P95/P99.
- One hot tenant must not take all writer or query capacity.
- The load test runs queries, compaction, retention and backups at the same time. A growing inbox is not “sustained throughput”.

## Provenance

Before copying any OpenWit, Fable, or Astrolobe code: inventory copyright, license and NOTICE for that path and its dependencies. Record source SHA, path, digest, destination, adaptations and ported tests in `docs/provenance.json`. Do not import secrets, local data, `target/`, or historical artifacts.

OpenWit declares MIT. Astrolobe declares Apache-2.0. Aeliofable has a LICENSE. Manifest declarations are not a complete provenance record. The pinned SDK fixtures stay byte-identical; their license stays with Aelioscope.

## Inputs that do not block core implementation

Customer volume, cloud, retention overrides, OIDC, and a production price list were not supplied. Use the provisional envelope in doc 00. Do not advertise those numbers as a sales commitment or as measured AelioInfra performance.

Do not search unrelated trees for another OpenWit. The audited checkout is the extraction map.
