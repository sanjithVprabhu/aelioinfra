# Storage, publication and recovery

Authority: [03](../docs/03-storage-architecture.md), [04](../docs/04-data-model.md) and [11 §4–11.1](../docs/11-specifications.md). Read [the final review](../docs/12-implementation-readiness.md) before T02/T04. This note intentionally links the detailed protocol rather than maintaining another copy.

## Authoritative and rebuildable state

- `catalog.redb`: bounded inbox, span/content/provenance retry identities, dictionaries, namespaces/policy/keys, manifests/jobs, tombstones, recovery checkpoint and sequence reservations. Immediate durable commit before ACK.
- `index.redb`: case segments/summaries, content locators and rollups; deletable/rebuildable. Stale or missing indexes must fall back to authorized facts or fail visibly within budgets.
- Immutable Parquet: spans, contents (including bodyless expiry metadata), distinct content provenance. Cross-namespace per table/day; namespace predicates enforce access.
- Committed remote recovery journal: establishes publication/replacement/retirement and control-plane replay after disk loss. Object presence alone proves no commit.

## Acceptance

Validate outside the writer; recheck scope/quotas/identities in the immediate transaction. Body and provenance have separate inbox rows and sequences; commit both atomically for a new body. Stable provenance IDs distinguish resources without treating transport retries as new messages. Window misses for content consult retained authoritative metadata, then revalidate generation/policy/concurrent inbox state before commit. A retry must never renew first acceptance or expiry.

Three span acceptance-day tables are the default. Enforce `(identity_window_days − 1) × 24 h > past_window + future_skew`; four tables are required for a 48 h past window with positive skew. Clock rollback pauses unsafe admission/rotation. At 200 spans/s, the three tables peak at 51.8 M span identities, plus content/provenance; T00 measures the complete catalog including the inbox.

Accepted sequences are monotonic and unique, not gap-free or row counts. Object mode reserves blocks remotely before use; disk-loss restore skips the lost reserved range. See [11 §11.1](../docs/11-specifications.md).

## Publication and compaction

One active flush per table. Immutable membership and bounded short reads; write/sort/verify outside transactions. Seal at 30 s / 128 MiB / 500k rows. Snappy, page indexes and measured row-group limits per [11 §5](../docs/11-specifications.md). Three active tables at 30 s mean about 8,640 L0 files/day before extra day/byte splits.

Upload create-only and verify full SHA-256 and length; size/ETag alone is insufficient. The serialized metadata coordinator commits an immutable operation through conditional remote HEAD update, then applies its full output set in one local transaction. Multi-output compaction and zero-output retention are single operations. Remote-committed work must be replayed after a crash, not abandoned. No redb transaction spans a network request.

GC excludes active jobs, committed journal references, query pins, retained backup closures and replay dependencies. Never adopt an orphan or honor its `aelio.replaces` just because it appears in a bucket listing. Local mode instead uses the first-party file/directory fsync protocol and complete segment backups.

## Reads

Capture generation, accepted watermark and segment set in one catalog view; register pins under the same lock used by reclamation. Inbox chunks select rows unpublished at the snapshot generation. This closes capture/register/reclaim races and gives disjoint inbox/segment visibility.

Cache keys include accepted watermark, generation, namespace/ACL/policy/deletion epochs and algorithm versions. A new inbox row can change answers without changing generation. Recheck ACL/deletion before response chunks. A stale case summary must never bound the search for new/late rows; scan the unindexed authorized segment tail plus inbox.

Full content identity is namespace + wire schema + redaction policy + hash. Reverse lookup checks input, output, tool definitions, call and result; an input-only bloom filter cannot eliminate the other branches. Expired bodies become bodyless metadata markers while retained references exist. Marker GC and reacceptance semantics are in [11 §7](../docs/11-specifications.md).

## Recovery and backup

T04 implements the pilot backup baseline; T10 hardens it. Never `cp` live redb. Export authoritative tables consistently to a fresh file, pin the restore closure, upload checksums/schema/watermarks/recovery checkpoint and publish COMPLETE last. Exclude rebuildable identity tables/indexes. A failed/incomplete backup is not selectable.

Restore under a destination owner lock, fence the old writer, validate backup, replay only the verified committed chain, reconcile exact inbox/segment overlap, advance reserved sequences, rebuild identities, verify counts/hashes, invalidate browser sessions/cursors, then become ready. Dictionary interning is reconstructible; stable external IDs cannot depend on interned IDs. Indexes rebuild in the background.

Normal restart must resolve pending remote operations safely. Missing/corrupt catalog fails closed; missing referenced segment is `integrity_error`, never empty results. Bucket outage is bounded by inbox/sequence budgets and exposes increased RPO; ≤5 min is conditional on a sufficiently recent verified recovery point.

## Gates

T04: DUR-02–04, ST-01/02/03/04/06/07 L0/08/09, BAK-01 pilot. T05: snapshot/cache/index races under QRY-02–05 and SEC-01. T10: full BAK-01, RET-01, ST-05/07 post-L2, migrations and API-02 exports. Exact phase sets live in [08](../docs/08-implementation-plan.md).
