# Metadata store and the abstraction layer

> Part of the Cairn reference docs. The section numbers below are stable identifiers used throughout the code and docs; see the index in [`AGENTS.md`](./AGENTS.md) and [`../AGENTS.md`](../AGENTS.md).

## 11. Metadata store: topology, schema, and behaviour

### 11.1 Role and engine

The metadata store is the source of truth for every fact about the system that is not carried by the object files themselves: users and credentials, buckets and their configuration, object versions and their attributes, multipart sessions, tags, the replication queue, and the activity log. It is an embedded SQLite database in write-ahead-log mode. SQLite is chosen because it is a single file with no separate process to operate, because its WAL concurrency model maps exactly onto Cairn's one-writer-many-readers design, and because the relational query surface is genuinely useful for the access patterns here, particularly ordered prefix-range listing, which is awkward over a bare key-value store. The operator's interest in a Rust-native SQLite is honoured by keeping the entire store behind the metadata interface of Section 12; the engine underneath is already swappable, with `sqlite` (the default, bundled-C `rusqlite`), `libsql` (an async embedded engine), and `turso` (the pure-Rust SQLite rewrite) all backing the same `MetadataStore` interface and chosen by `CAIRN_META_BACKEND`, without any change to protocol or control code.

### 11.2 Connection topology

The store opens one write connection, owned by the single group-committing writer task (Section 7.2), and a pool of read-only connections for concurrent snapshot reads (Section 7.3). On open, each connection is configured for write-ahead logging, foreign-key enforcement, the chosen synchronous level, a busy timeout as defense in depth even though the single-writer design makes contention rare, and memory-mapping and cache sizing tuned to the working set so that reads touch the kernel as little as possible. Migrations run on the write connection at startup, before any request is served, and are recorded so they apply exactly once and in order. The WAL checkpointer (Section 8.4) runs against the write connection on its schedule.

The SQLite Writer chooses the barrier once per batch, before the first savepoint.
In the default FULL mode, only batches consisting entirely of rebuildable object
publications, abandonments, storage-journal mutations and cleanup claims may use
NORMAL. In explicit NORMAL mode, any `SetArchive` forces FULL for the entire batch.
The next batch is classified independently. A failure to set the requested barrier
fails the batch before `BEGIN`.

Before changing connection PRAGMAs or performing application mutations, startup validates the
highest applied schema and storage-protocol state. Migrations beyond this binary's ceiling are
rejected. Schema v35 introduced reader/writer protocol 1; v36 raises both floors to 2 while
retaining `write_layout='flat'` and `recovery_mode='full-scan'`. Inconsistent, missing or unsupported state fails closed. Both async
backends mirror this preflight, including direct migration calls. Sharded SQLite checks all
existing database files before migrating any shard. The snapshot validator uses the same read-only
SQLite guard before target staging. Compatibility floors change only through append-only
migrations. Released binaries without the
check remain unsafe downgrade targets; see `upgrade-rollback.md` for verified snapshot rollback.

The writer measures channel admission, admitted queue residence, transaction stages, and checkpoint execution using bounded per-stage sample rings (Section 26.2). Queue depth counts only admitted mutations not yet collected into a batch; cancellation while waiting for admission cannot inflate it. Checkpoint busy-wait prevention and batching policy remain unchanged.

### 11.3 Entities

The schema is specified field by field in Appendix 34.1; this section describes the entities and the design intent behind them.

**Physical storage ownership (v36; multipart alias ownership v37).** A singleton records the
current process generation and incomplete legacy coverage. Unfinished write intents retain their
routing bucket, exact publication target and at most three canonical paths. The normalized path
index and multipart upload/reservation identity must agree with the stored plan. Exact cleanup
rows retain independent claim tokens, generations and leases, plus optional links to v26 quota
debts and the final part path that owns an unfinished temporary alias. These rows survive
bucket/session deletion; published live objects need no permanent journal entry.

Admission, exact publication, cancellation, quiescence resolution and bounded cleanup claims run
through the canonical Writer in SQLite, libSQL, Turso, the in-memory double and shard routing
(Section 11.6). An outstanding intent blocks cleanup regardless of its age or cancellation flag.
Storage remains flat and startup recovery remains `full-scan`; coverage remains `incomplete`.
The journal does not authorize a shorter startup scan. Remaining Phase 3C gates and the separate
Phase 3D coverage work remain tracked in `storage-evolution-plan.md`.

**Users** hold an identity, a display name, a role that is administrator or member, an active flag, the Bearer access-key identifier and a hash of its secret, and optionally a SigV4 access-key identifier and its secret stored as ciphertext plus a nonce under envelope encryption (Section 27). The two credential schemes coexist per user.

**Temporary session credentials** hold a public access-key id, parent user, token hash, inline
least-privilege policy, expiry, and a master-key-sealed signing secret. The sealed secret remains a
key-retirement concern for exactly as long as the row exists; expiry affects authentication, while
the expiry sweep physically removes the row.

**Buckets** hold a name as primary key, an owner, a creation time, the versioning state which is unversioned or enabled or suspended, the object-ownership mode which governs whether ACLs are in force, and a region label returned by the location operation. A bucket's richer configuration is held in associated records, one logical document each, for its policy, its access-control list, its CORS rules, its lifecycle rules, its replication rules, its stored replication targets (the remote destination descriptors, with credentials sealed under the master key), its default-encryption setting, its tag set, its public-access-block settings, and Object Lock. These documents arrive from the S3 API as XML or JSON, are validated and stored, and are read back both by the corresponding get operations and by the request pipeline during authorization and CORS and lifecycle and replication processing. Object Lock is exceptional: creating a locked bucket inserts the `Enabled` bucket and canonical enabled configuration in one writer mutation; thereafter the configuration row's presence is immutable enablement, the generic configuration mutation cannot set or remove it, and only the specialized writer mutation may replace its validated default retention. While that row exists, versioning must remain `Enabled`. Account-wide public-access-block settings exist as a singleton alongside the per-bucket ones.

**Object versions** are the core of the store. Each row represents one version of one key in one bucket and holds its immutable internal row identifier, version identifier, flags for whether it is the latest version and whether it is a delete marker, the logical size, the physical on-disk size, the ETag, the content type and the other system response headers it round-trips (content-encoding, cache-control, content-disposition, content-language, expires), the storage path, the compression descriptor recording algorithm and block size or indicating that the blob is uncompressed, the storage class, the owner, any client-supplied checksums, the set of user metadata entries that S3 carries as user-defined headers, the per-object access-control list where ownership mode permits object ACLs, the replication status for buckets with replication enabled, and timestamps. Bucket, key, and version identifier uniquely name the logical version slot; a sentinel version identifier represents the single slot of an object in an unversioned or suspended bucket. Replacing that sentinel creates a new row identifier even when the timestamps coincide, so maintenance can distinguish the replacement from a stale listing. The row identifier is internal and omitted from serialized listing responses. The latest-version flag and an index over bucket and key and version ordering let a plain GET find the current version efficiently and let version listing enumerate in the order S3 specifies.

**Object tags** are held as a small set of key-value pairs associated with an object version, stored so they can be both returned by the tagging operations and matched by lifecycle filters and policy conditions. Initial tags are replaced exactly in the same writer savepoint that commits a PUT, Copy, or multipart result; an empty initial set therefore clears any side rows belonging to a replaced sentinel version.

**Object Lock state** is a side row associated with an exact object version: an optional retention mode and retain-until time plus an independent legal-hold flag. Reads are strict: unknown modes, partial retention pairs, invalid legal-hold encodings, and malformed/disabled bucket configuration are errors rather than unlocked defaults. Every object commit inspects any existing side row before replacing the same version identity, resolves explicit retention or the then-current bucket default from the new row's creation time, and replaces the tags and lock state together with the version and replication outbox. Permanent deletion, sentinel replacement, retention changes, and legal-hold changes likewise read and decide inside their writer savepoint. Active COMPLIANCE retention and legal hold cannot be bypassed; active GOVERNANCE retention requires an explicitly pre-authorized bypass capability for deletion or weakening. A missing delete target remains idempotent at the protocol boundary, but the writer distinguishes it from a committed deletion: `DeleteNotApplied` means the row was absent or an `expected_row_id`, `expected_updated_at`, lifecycle current-version, or sole-marker guard was stale and no metadata or outbox changed, while `DeleteMarker` or `Deleted` means the corresponding row change actually committed.

**Multipart uploads and their parts** hold the session's bucket and key and content type and status and owner and intended ACL and user metadata, and for each part its number, plaintext size, plaintext MD5 used for the eventual ETag, storage path, and any checksum, with the part identified by the session and the part number. The session separately records the initiating principal because multipart staging quota follows the identity that creates and uploads it, not an object owner that policy or ownership controls may later select. A reservation table owns every pre-stage `(upload, part-number, attempt-id, declared-bytes)` token, and a cleanup-debt table owns superseded paths and terminal session bytes until filesystem deletion succeeds. Per-bucket and per-principal multipart counters make session, distinct-part, and staged-byte admission an O(1) check inside the writer transaction. Migration v26 adds these rows and counters; migration v27 adds the initiation-time tag set, explicit Object Lock retention/legal-hold intent, and an internal proof that the intent was recorded, and removes orphaned legacy lock side rows; migration v29 adds exact-token completion ownership and resets pre-upgrade transient claims. The nullable `multipart_uploads.replica_intent` JSON pins authenticated source identity, response headers and expected full-object checksums; a missing value denotes an ordinary or legacy session, and malformed JSON fails closed. Completion copies the ordered part numbers and plaintext sizes onto the assembled object version (`object_versions.multipart_parts`, migration v41) before the session rows retire, so `GET`/`HEAD ?partNumber=N` remains available after the upload is gone. The assembled object also writes a v3 per-object metadata sidecar carrying the same ordered part layout and the BLAKE3 baseline, so startup rebuild restores the row, `?partNumber` and the baseline after index loss. A v1 or v2 sidecar from an earlier version restores the row (and v2's layout) with its legacy SHA-256 baseline; a v1 sidecar has no layout, and part-number reads then fail closed rather than serve the wrong bytes. The async backends and in-memory double mirror these semantics.

The status is also the writer-owned Abort/Complete arbiter: Complete alone may claim `active` as `completing` under a fresh persisted attempt token, Abort may remove only `active`, a failed completion may release only its exact token, and the final object upsert is accepted only while both `completing` and that token still match. A terminal transaction moves still-charged part and reservation bytes into cleanup debt before deleting the session, so a foreign-key cascade cannot prematurely forgive bytes still on disk. The session pins its initial tags and explicit Object Lock intent at initiation, but deliberately does not resolve a bucket default then; completion reloads the session and resolves the current default from the assembled row's creation time before committing version, tags, lock, outbox, session retirement, and staging accounting in one savepoint. Explicit retention must still be future at that commit point. A session migrated from before v27 has no trustworthy record of whether explicit lock headers were supplied: it may complete with empty intent only on a bucket with no Object Lock row. On an Object-Lock bucket completion fails closed and preserves the session, which the client or operator must abort and restart. The session also pins, at initiate, its server-side-encryption intent: whether its parts are staged encrypted, and — where an explicit `aws:kms` request was accepted — the requested key-id label and bucket-key flag to advertise on the assembled object. A part staged encrypted additionally holds its own per-part data key sealed under the master-key ring; current envelopes have a `crnb3:` prefix that pins the authenticated container version, while unprefixed legacy envelopes select v2. The key and marker are consumed and discarded at completion.

**Object-version key lookup** uses the `UNIQUE(bucket_name, key, version_id)` auto-index. Migration v43 drops the explicit `idx_object_versions_bkv` index, which had exactly the same columns; it was maintained on every version write and delete for no additional lookup or ordering coverage. Schema tests assert that both the exact-row lookup and the version-ordered range seek still plan through the auto-index.

**Object integrity** adds a nullable internal hex BLAKE3 baseline (`object_versions.internal_blake3`, schema v42) to each object-version row; legacy rows keep their nullable hex SHA-256 (`internal_sha256`, schema v32) and leave the BLAKE3 column NULL. New ingest/assembly records BLAKE3 atomically with the blob reference; existing rows are never backfilled by a scrub. The algorithm is selected by which column is populated, never by guessing from the digest value, and a malformed digest fails closed. Both columns are distinct from the client checksum JSON and excluded from serialized object responses.

**The replication outbox** is the durable queue that drives asynchronous replication: each entry records the bucket, key, and version it concerns, the operation, the destination rule, the number of attempts, the next attempt time, the status, and the last error, so that replication survives restarts and retries with backoff (Section 20).

**Import jobs** hold source coordinates, resumable per-bucket cursors and counters, lifecycle state,
and the remote source credential sealed under the master key. Terminal history still contains that
ciphertext until retention pruning deletes the row, so every state participates in master-key
re-wrap rather than only pending/running jobs.

**SQLite master-key rotation state** permanently binds each observed key id to the full 64-hex
SHA-256 hash of its original key and records the active-key completion marker for each durable
sealed-secret stream. Before any binding write, startup successfully reads every physical shard,
refuses a configured hash that differs from an existing binding, and applies the already-validated
ring through the one writer. A matching legacy eight-hex row is upgraded to the full hash in that
Writer transaction; retries accept a mix of already-upgraded and still-legacy shards, while every
comparison after upgrade is exact. The status API abbreviates the hash for display only. The
exhaustive stream registry covers object-version DEKs, user SigV4 secrets, replication targets,
notifications, temporary sessions, and import jobs; retirement requires a failure-free completion
marker for every stream on every shard.

**The activity and audit log** records mutating actions with the actor, the resource, and the salient attributes, for the management activity view and for security audit (Section 26).

### 11.4 Query shapes that matter

Two query patterns are performance-critical and are designed explicitly. Listing the current objects of a bucket under a prefix is expressed as a half-open range over the indexed key column, seeking directly to the greater of the continuation point and the prefix and stopping at the computed upper bound of the prefix, with the latest-version and not-a-delete-marker conditions applied, and a limit one larger than the page size to detect truncation; this lets the index seek and stop early rather than scanning and filtering (F-11). Migration v44 clusters `object_versions` `WITHOUT ROWID` on `(bucket_name, key, version_id)`, so the table itself serves the ordered current listing with no per-row fetch and no separate `UNIQUE` key index; the internal immutable row identifier remains a uniquely indexed plain column for lifecycle compare-and-delete. Migration v45 adds the slim partial `idx_object_versions_current` on `(bucket_name, key) WHERE is_latest = 1`: single-key current-version lookups, conditional-write checks and the PUT demote name it with `INDEXED BY`, and a current listing of a bucket that is or was versioned seeks it, so deep version history never turns a current read into a scan of a key's versions; an unversioned bucket's listing keeps the clustered scan, where the index would only add a lookup. The libSQL backend keeps the rowid layout and the partial latest-row covering index (migration v28), because its engine rejects `WITHOUT ROWID` as experimental; current listings there remain index-only through that cover. Migration v46 (SQLite) and v43 (libSQL) add the sharded per-user quota projection, the `import_jobs.run_token` claim fence, and the bucket-scoped multipart listing index; migration v47 (SQLite) and v44 (libSQL) add the shared replication/webhook outbox indexes: `idx_outbox_predecessor` covers a key's per-target predecessor check and the two claim-order indexes `idx_outbox_claim_due`/`idx_events_outbox_claim_due` serve due claims in `status`, `priority DESC`, `next_attempt_at`, `lease_until` order without sorting the due set. Listing object versions is the same range seek without the latest-only condition, ordered by key and then by version recency as S3 requires. A page that ends within one key returns a paired key and version-id marker; the next query applies that ordered-pair predicate in SQL before its internal limit, so even a single key with thousands of versions advances monotonically without gaps, duplicates, or a batch-sized memory spike. Reconciliation and empty-bucket enumerate storage paths in bounded pages over the same index, never materialising a whole bucket (F-8). Readiness checks out a real WAL read-pool connection and executes a constant-row `SELECT 1`; it never reuses a cached success or lists application rows, so probe cost is independent of bucket and object counts. A sharded deployment probes every configured read pool, whose count is a validated deployment bound. The helpers that compute an exclusive successor of a continuation key and the upper bound of a prefix operate on the byte representation of keys and are unit-tested against empty, maximal, and multibyte inputs, because their correctness is the correctness of listing and of pagination.

Import history follows the same bounded rule. Management reads at most 1,000 secret-free rows
ordered by `(created_at DESC, id DESC)` and resumes through that exact keyset. The scheduler selects
only one oldest pending/running id through `(state, created_at, id)` and therefore never selects or
decodes terminal jobs' `buckets_json`. Terminal retention seeks `(state, updated_at)` rather than
scanning history on every heartbeat (migration v24), and deletes at most 1,000 rows per writer
transaction under a fixed per-heartbeat transaction budget.

Migration v34 adds `bucket_stats.objects`, the exact number of current non-delete-marker keys.
Startup backfills it once from existing versions. Version upsert and deletion capture indexed
key visibility before and after their change and apply a delta in the same writer savepoint;
this includes sentinel replacement, replica ordering, marker creation, and predecessor promotion.
A failed multipart or object commit rolls back its count delta too. Both SQL backends use these
roll-ups for aggregate and per-bucket counts: overview work scales with buckets, not objects or
historical versions. Empty buckets still return zeros. Version and byte totals retain their
all-version semantics. Sharded reads sum the corresponding per-shard results.

### 11.5 The metadata cache


A concurrent, sharded, size-bounded cache fronts the store for hot reads of bucket metadata and of the small configuration documents consulted on every request, such as a bucket's policy and ACL and CORS and public-access-block settings, plus the bucket/user quota-presence lookups used by the ordinary-write overlay decision (invalidated on every quota or user-row mutation). Object-version metadata is intentionally not cached; current-version, version, and listing reads go straight through to the read-connection pool. The cache holds reference-counted values, so a hit returns a cheap shared handle rather than copying the record, which removes both the global-lock contention and the per-hit allocation churn of a naive global cache (F-10). Hot security configuration (bucket policy, ACL, and public-access-block) is cached in its parsed typed form alongside the raw document, parsed lazily on first use and invalidated together with the configuration aspect, so request authorization does not clone and re-parse JSON on every request. It is sized by an approximate byte budget and can be disabled. After any write transaction commits, the writer invalidates the specific entries the transaction affected, and bucket-configuration changes invalidate the relevant configuration entries so the next request sees the new policy or ACL immediately; because the cache holds only hot entries rather than the whole keyspace, even invalidating all object entries of a deleted bucket is bounded work. The cache is a decorator over the store interface, so it composes with any metadata backend and can be tested independently. Metadata connections (the writer and every WAL read-pool connection) each keep a 64-statement prepared-statement cache, and hot point reads and claim queries use `prepare_cached` so repeated lookups reuse compiled statements instead of recompiling under the rusqlite default 16-statement LRU.

### 11.6 Transactions, group commit, and conditional logic

Every commit-point operation uses one Writer savepoint. Group commit batches these operations
into one physical transaction (Section 7.2); a precondition, constraint, tag, lock or outbox failure
rolls back that operation while its batch-mates may commit. Conditional writes read and check the
current version in the same savepoint as their upsert. Lifecycle guards likewise require the
listed immutable row identity, timestamp and any current-version or sole-marker predicate before
changing rows, counters or outboxes. A lost predicate returns `DeleteNotApplied`. Object Lock
parsing, replacement/deletion protection, retention rules, versioning transitions and exact initial
tag/lock installation remain Writer-authoritative.

Protocol 2 requires a bounded, file-free plan before physical creation. Multipart
`AdmitStorageWrite` combines its reservation with the original quota reservation or exact-token
completion claim in one savepoint; a losing reserve/claim grants no creation authority, and only an
acknowledged matching admission and a live I/O lease can produce the move-only creation permit
consumed by the blob layer (Section 12.1).

An ordinary PUT/Copy plan is not journaled. It is consumed as an `ObjectCreationPermit` and fenced
by `PublishObjectWrite`, which in one savepoint checks the current generation, the authorized
bucket incarnation (the exact immutable `incarnation_id` for new plans; the conservative
owner+creation-time snapshot only for a legacy serialized plan without it), that no intent exists
for the attempt, and that every planned path
is free of object/part references, intent ownership and cleanup debt before applying the object
upsert. The same savepoint records exact cleanup debt for every planned path that remains
unreferenced. An abandoned plan is resolved only after proven I/O quiescence through
`AbandonObjectWrite`; its cleanup debt makes a later publication of the same attempt impossible.
The Writer's FIFO ordering is the proof: a publication is either already enqueued before the
abandonment or can never be enqueued afterwards, so cleanup cannot race a visible row.

Protocol 3 takes the object index off the acknowledgement path. An ordinary unconditional write
publishes its durable object file first — the payload with its inline trailer, or the data file with
its `.meta` sidecar — and acknowledges after that barrier; the index row folds afterwards. The
initially staged trailer/sidecar is marked uncommitted (`"staged":true`); the committed record omits
the marker, so committed JSON stays byte-identical and legacy records missing the field default to
committed (STO-03). Every precondition/authorization/bucket-incarnation/quota/Object-Lock decision
runs before that record becomes committed. An overlay-fast write reserves its fold-queue slot before
finalizing the committed record, then acknowledges synchronously, so an acknowledgement cannot fail
after commit; synchronous writes commit the Writer row first, disarm cleanup, and finalize committed
metadata before ACK, leaving the live row and a staged record (never an abandoned file) if
finalization fails. The fold is a bounded in-memory overlay keyed by object, with per-key stripes
serializing every mutation of that key and a FIFO fold task submitting rows through the Writer. When
the overlay is full the request falls back to the synchronous path. Conditional, quota-governed,
Object-Lock, TTL, replica and replicated writes keep the synchronous Writer publication, so their
preconditions, counters and lock decisions remain inseparable from the row they guard. Multipart
keeps durable admission: `AdmitStorageWrite` joins the reservation or exact-token completion claim in
one savepoint, and a matching admission plus a live I/O lease is still required before any file is
created. The deterministic `<uuid>.meta` names are derived from the attempt instead of adding
`storage_intent_paths` roles, so schema v39 and all four metadata backends keep their current
mutation and savepoint semantics. A successful publication owes no cleanup debt for a consumed
staging alias: a plaintext object's plan owns three journal names — the staging alias, the final
data file and the index spool — not five. Legacy protocol-2 plans remain decodable so pre-upgrade
intents can still be recovered. Section 8.2 defines the ordering.

An acknowledged row is visible immediately: GET/HEAD read the newest row from a bounded in-memory
overlay keyed by (bucket, key) before the index. The empty-overlay shortcut bypasses the map lock,
so each map change publishes the pending count under its write lock. Publishing a detached length
after unlocking could let a previous fold hide a later acknowledgement. The overlay carries the
acknowledged version's initial tag set too: all current and named-version lookups (copy/UploadPartCopy sources, tag and
ACL reads, and tag-conditioned authorization) observe it rather than stale index rows. Every key
mutation takes that key's stripe and waits for its pending fold; tag/ACL mutations serialize behind
that fold so they target the exact authoritative row, and both listings and the bucket-emptiness
check drain the whole overlay.
`DeleteObject` and each distinct key in `DeleteObjects` use the per-key wait, so an unrelated key's
slow fold no longer stalls a delete. The fold task submits rows in FIFO order through the
Writer and retries a failed row a bounded number of times. Each fold entry holds one
`Arc<Mutation>` and submits it through `MetadataStore::submit_shared`; the initial attempt and every
retry clone only the `Arc`, never the full mutation (PERF-16). `submit(Mutation)` remains the owned
entry point for other callers, while the SQLite, libSQL/Turso, cache/shard decorators and in-memory
double override `submit_shared` to apply the borrowed mutation directly; the trait default clones
only for unmodified implementations. A multi-shard publication with a global activity row
reconstructs the per-bucket mutation without its activity on the split path; single-shard and
direct per-bucket routes forward the same `Arc` unchanged. An entry belongs to the bucket
incarnation that acknowledged it: the overlay compares the bucket's immutable `incarnation_id`,
a durable unique 32-hex UUID minted at bucket creation and never rewritten (migration v48 in
SQLite, v45 in libSQL/Turso; existing rows are backfilled uniquely). A bucket deleted and
re-created under the same name, owner, or millisecond therefore never serves the previous
incarnation's row, and a fold that can no longer apply is forgotten instead of retried forever.
Object publication and admission compare the same exact id; storage plans serialized before the
field existed recover through the conservative owner+creation-time fallback, while new plans
always carry and require the exact id. A barrier reports failure if a fold failed while it was
draining. Startup runs the index rebuild after migrations and before readiness.

Migration v49 (SQLite; v46 in libSQL/Turso) adds account-global control-plane tables for OIDC
console sign-in: singleton `oidc_config` with a revision CAS counter and sealed client-secret
envelope, `oidc_identities` links keyed by `(issuer, subject)` and referencing users with cascade
delete, and `oidc_sessions` rows keyed by a domain-separated SHA-256 token hash with user id and
expiry. Every config save deletes all OIDC sessions in the same Writer savepoint; first-login
provisioning inserts the user and identity link atomically; session lookups require an unexpired
row whose user is an active administrator. The three tables live on the account-global shard and
are mirrored through the cache/shard wrappers and in-memory double.

Migration v50 (SQLite; v47 in libSQL/Turso) adds `archive_receipts` on the bucket shard.
The Writer compares the bucket incarnation, key, version, row identity and prior locator in
one transaction. Transition additionally checks the lifecycle document and source eligibility.
Expiry reclamation carries the worker's observation time and the exact previous receipt;
the Writer accepts only a due `Ready` grant or a retry of `Expired`. It rechecks versioning,
TTL, replication state, replication outbox, Object Lock and bucket protections at the same
savepoint. Unlike a lifecycle transition, reclamation may target a historical version after
the rule was removed. An unchanged receipt check at startup does not authorize reclamation.
`Pending` alone says nothing about whether the original payload was retained. Before
replacing a verified stub, persist `Restoring` with the same requested duration. Completion
then publishes `Temporary`, even when replay finds the full inode already installed.
`Ready` represents read access to a retained original; it cannot authorize reclamation.
Renewal preserves that distinction. No expiry of a retained original bypasses lifecycle
eligibility, and an archive reservation and replication backfill exclude one another in
the Writer.
The receipt survives loss of the rebuildable object row. Rebuild accepts a match only for the
original generation, storage path, size and digests. See [ARCH 19.5](s3-api.md#195-transition-to-a-remote-cold-tier).
SQLite v51 and libSQL/Turso v48 establish a schema compatibility floor so a pre-stub reader
cannot mistake `CRNA` for a local payload. Opt-in physical eviction is limited to a single
SQLite shard with full metadata synchronization.

Only an eviction-enabled store installs the 256 bucket stripes used to order configuration
changes against physical exchange. Changes to lifecycle, replication and lock eligibility
enter a shared stripe before Writer admission. The archive worker takes the exclusive side
without waiting, after remote verification and before its final local checks. It probes
the Writer to drain earlier submissions, including cancelled waiters, and defers a busy
stripe. The physical I/O lease retains exclusivity through directory sync, even if the
async caller is cancelled. Buckets hashing to the same stripe may delay each other's
eligibility changes. No SQLite transaction spans a network request or file exchange.

`PublishStorageWrite` validates the original mutation against that plan, then checks the current
generation, exact persisted intent and normalized ownership index, and the cancellation flag.
An absent, stale or cancelled owner returns `StoragePublicationNotApplied`. Direct physical
`PutObjectVersion`, `RecordPart` and `CompleteMultipart` mutations are rejected. The accepted
publication preserves the original preconditions, tags, Object Lock and outbox behavior; its
savepoint commits those effects, consumes the intent and records cleanup for unreferenced planned
paths, except an index-spool alias the caller reports it never opened. A successful publication may
also carry the operator activity row and event-notification outbox entries: both commit in the same
savepoint, duplicate activity ids are ignored because the audit intent is already satisfied, and any
other activity error fails the publication instead of acknowledging a transaction whose state is no
longer trustworthy. A multi-shard router submits the activity row to the global shard after
publication while webhook entries stay on the bucket shard; a bulk DeleteObjects accumulates all
matching webhook entries into one EnqueueWebhooks mutation instead of one per key. A single-object DELETE
uses the same rule through `DeleteWithActivity`: the inner `DeleteVersion` or `CreateDeleteMarker`
and its activity row commit in one savepoint, so a single-shard node needs one FULL commit and
never acknowledges a delete from a transaction whose activity insert failed; with more than one
shard the delete applies on the bucket shard first and the row is submitted to the global shard
after it applies (a protected delete records none). Replacement and deletion record cleanup debt in the same savepoint as
removing a live reference. Returned superseded paths are descriptive outcomes, not authority for
direct unlink. A late failure rolls back publication, intent consumption and cleanup changes
together.

**Ownership tokens are internal identities, not bearer credentials.** `StorageToken` values name
storage generations, write attempts, cleanup claims and completion claims. They are UUIDv7 so the
claim indexes append in insertion order, but the timestamp is not a secret and no client sees it;
possession of a token conveys no authentication or authorization authority. Object Lock authority
remains inside the version-publication savepoint, not in the token.

Cancellation closes further I/O lease admission and marks the intent, but cannot prove that a
blocking task, queued backend operation or prepared result has stopped. After the actual ownership
set drains, `Resolve` carries its unforgeable quiescence proof through the Writer FIFO. Resolution
checks exact live object/part references, retains referenced paths and converts unreferenced paths
to durable cleanup before retiring the intent. The legacy exact `ResolveObjectWrite` and
`ResolveMultipartPartWrite` probes remain ordering/identity checks; their misses alone do not
authorize physical deletion or quota release. Immutable row identity and attempt-derived part
paths prevent delayed recovery from confusing a replacement with its predecessor.

Multipart completion still claims `active -> completing` under a fresh persisted token, Abort
removes only `active`, and release/final completion require the exact token. Completion validates
cheaply before claiming, then re-reads the authoritative part rows under the claim before assembly;
a replacement that committed between the pre-claim check and the claim records cleanup debt for its
predecessor, and the claimed authoritative snapshot ensures cleanup cannot unlink an old part under
assembly or publish superseded part bytes. The final claim check,
Object Lock resolution, object upsert, session retirement and staging accounting share the
publication savepoint. Abort or claim release cannot remove storage ownership while its backend
I/O remains live. Terminal and superseded part bytes retain their v26 charge until every linked
protocol-2 cleanup path is durably absent. Migration v37's `quota_owner_path` transfers unfinished
temporary aliases to the same charge when the final part reference disappears; aliases do not
charge those bytes twice. Legacy cleanup release mutations cannot retire protocol-2 debt.

`ClaimStorageCleanup` is bounded and excludes every path referenced by an object, part or
outstanding intent. A worker deletes only its exact claimed path and establishes the directory
absence barrier before settlement. Settlement verifies the cleanup id, bucket, path, current
generation, claim token, unexpired exact lease and quota-debt identity inside the Writer. Rows
whose physical reclamation already succeeded are then retired in bounded `FinishCleanupBatch`
submissions of at most 64 claims, one submission per bucket chunk rather than one per file: the
batch validates its bucket and storage generation once (a mixed batch is rejected as a caller
defect, and a stale generation retires nothing), while every row is still checked against its own
exact claim, so a stale, re-claimed or expired row retires nothing and its siblings still settle.
The last linked cleanup may retire its sole quota charge only when no outstanding intent protects
the charged path; because that check runs per settled row, a batched refund happens exactly once
and a repeated submission of an already-retired row refunds nothing. A stale claim or failed
deletion preserves retryable debt.

Startup advances the process generation only under exclusive node ownership after prior backend
I/O has drained, invalidating old cleanup claims. Prior-generation intents are enumerated in
bounded batches and resolved through the recovered-quiescence path; full reconciliation remains
mandatory before serving requests. Sharding routes admission, publication and settlement by the
retained bucket, broadcasts generation changes to every physical shard, and bounds global intent
and cleanup batches across shards. SQLite, libSQL, Turso and the in-memory double preserve the
same savepoint and typed applied/not-applied outcomes.

Migration v38 adds the offline baseline identity, legacy-accounting hold and release authorization
to the recovery singleton. Begin/resume invalidates coverage and holds legacy charges before
classification; generation changes and restore invalidate release authorization while preserving
the hold. Ordinary multipart reservation/cleanup release helpers refuse held accounting. Shard
wrappers check every physical database before dispatching the first such release, so a partially
started baseline cannot release an earlier unheld shard's charges. Native exact cleanup remains
available, but physical write admission is refused while held.

Baseline classification rechecks exact ownership in the Writer before recording ownerless cleanup.
Path-owner queries are bounded and aligned, authoritative enumeration includes all historical
versions and active parts, and pending-state queries use unconditional existence checks rather
than eligible-claim pages. A generation/baseline-bound namespace proof authorizes bounded legacy
release only after every native intent, alias, exact cleanup and native quota debt is absent.
Each page repeats these predicates and counts actual releases. Completion clears the hold only
when all reservations and cleanup accounting are gone; committed active parts remain charged.
The SQL backends, double and shard routing preserve these semantics. Section 8.5.1 defines the
filesystem proof and operational recovery boundary; journal-only startup remains disabled.

The SQLite re-wrap worker's compare-and-swap updates and key-ring binding transaction also execute
on that same writer connection through its serialized control seam. It never opens an ad-hoc source
write connection: concurrent credential/config edits win their CAS, and an id→full-hash mismatch
rolls back before any binding, legacy-prefix upgrade, or active-flag change.

---


## 12. The internal abstraction layer

Cairn's protocol and control layers are written against a small set of internal interfaces and never against concrete storage, database, or cryptographic implementations. This is the structural decision that makes the engine testable with fast in-memory doubles and makes backends swappable, and it is specified here interface by interface, in terms of the operations each exposes and the semantics and invariants each guarantees. No code is given; an implementer realises these as the language's interface mechanism of the day.

### 12.1 The blob store interface

The blob store owns object bytes on some medium and knows nothing of S3 or identity. It exposes the ability to stage a single object by consuming a byte stream, during which it computes the plaintext MD5 that becomes the ETag and any additional checksum algorithms the caller requests, applies the bucket's compression policy producing the self-describing blob format when compression is selected, enforces a hard size ceiling by aborting if exceeded, and performs the durable commit prefix of fsyncing the file and its directory before returning; on return it guarantees the blob is durable and reports the storage path, the logical and physical sizes, and the computed hashes, but it writes the durable per-object metadata record — the inline trailer, or the `<uuid>.meta` sidecar for a compressed or encrypted blob — and does not itself verify against client-supplied checksums, which the caller does with the returned hashes. It exposes opening a committed blob through `open_raw(path, range, cipher, compression, expected_logical_len)`, whose `cipher` selector is `BlobCipher::KnownPlaintext`, `BlobCipher::LegacyV2(DEK)`, or `BlobCipher::AuthenticatedV3(DEK)`; it returns a handle that serves the whole object or a byte range, transparently decompressing each block and — for an encrypted declaration — decrypting each AES-256-GCM block. Cipher, compression, container generation, and full logical length come from authoritative metadata. A declared raw plaintext file must equal that trusted length; compressed layout is bound to its trusted block geometry; and the reader requires an encrypted on-disk version to match its declaration exactly, so body bytes cannot select their own parser. A DEK-free `probe(path)` inspects a blob's physical form without decrypting it. There is no DEK-less open. It exposes idempotent deletion of an exact path, including the durable absence barrier when the path is already missing; callers must hold the Writer cleanup claim described in Section 11.6. It exposes staging a multipart part, reporting the part's plaintext size and MD5 and storage path, and assembling ordered parts into a single committed blob through the same durable sequence with compression applied during assembly, and legacy session cleanup for exclusive full-scan recovery. Online protocol-2 reclamation uses exact claimed paths. Finally it exposes reconciliation, which must be bounded in memory and which is given batched membership oracles for live blobs and live upload sessions so it can stream the filesystem and reclaim orphans without materialising the keyspace. The default implementation is the local filesystem engine of Sections 7 through 10; an in-memory implementation backs unit tests; future implementations behind the same interface include an io_uring engine and a remote-S3-backed cold tier used by lifecycle transition.

`stage` consumes a move-only `ObjectCreationPermit`; `stage_part` and `assemble` consume a
`StorageCreationPermit` produced from a matching Writer admission. File-free plans and cloned plan DTOs cannot create files. Each actual
backend operation, including blocking work and prepared results, retains the storage I/O lease
and node-lock lifetime until completion. Errors and cancellation leave physical cleanup to exact
Writer claims; they do not make the request future's lifetime a reclamation barrier.

`BlobStore::read_memory_bound(compression, encrypted, logical_len)` reports the backend's
conservative allocation and maximum-frame bounds without opening a file or resolving a key.
Replication reserves that allowance before `open_raw_guarded`. The backend must retain its
`ReadBufferLease` through blocking work, any prepared-reader result, and streamed buffers,
including cancellation. Bounds belong to each implementation: the in-memory double emits a copied
range as one frame and must not borrow the filesystem decoder's assumptions.

### 12.2 The metadata store interface

The metadata store is the source-of-truth interface and exposes operations grouped by entity, all of whose enumerations are paged and bounded. It also exposes a constant-cost read probe that must exercise a real backend read connection without enumerating application rows or caching the result. For buckets it exposes ordinary creation, atomic Object-Lock-enabled creation, lookup, listing overall and by owner, deletion, and the get and set of each configuration aspect: versioning state, ownership mode, policy, ACL, CORS, lifecycle, replication rules, stored replication targets, default-encryption setting, tag set, and public-access-block settings, plus the account-wide public-access-block singleton. Object Lock default retention uses a dedicated update mutation because its enablement cannot be changed through the generic configuration seam. For object versions it exposes getting the current version of a key, getting a specific version, putting a new version together with its initial tags and explicit Object Lock intent through exact admitted publication that records any superseded blob's cleanup debt and enforces a supplied precondition atomically, creating a delete marker optionally guarded by the exact enumerated current version, permanently deleting a specific version with distinct deleted, not-applied, and protected outcomes and optional immutable-row, timestamp, and sole-marker guards, paged listing of current objects under a prefix with optional delimiter grouping — where an empty-but-present delimiter is treated as absent, i.e. no grouping, matching S3 and clients such as minio-go that send the parameter unconditionally — paged listing of all versions, and paged enumeration of storage paths for reconciliation and empty-bucket. Listing summaries carry their internal row identity in process but omit it from serde output. For object tags it exposes get, set, and delete; for Object Lock it exposes strict state reads plus serialized retention and legal-hold mutations. For multipart it exposes creating a session with pinned initial tags and explicit lock intent, querying its status, recording a part, listing parts, atomically claiming a session under a fresh completion token so a double completion is impossible, releasing only that exact failed claim, globally recovering process-orphaned completion claims, completing as a commit point that re-verifies both status and token while upserting the object version and removing the session in one transaction with a precondition, active-only abort with a typed winner result, and paged enumeration of stale and of all sessions for the sweeper. For replication it exposes enqueuing an outbox entry as part of a write, claiming a batch of due entries for a worker, marking entries done or failed with backoff, and querying an object's replication status. For users it exposes lookup by Bearer key returning the stored hash, lookup by SigV4 key returning the decrypted secret in a zeroizing container, counting, and the create, list, update, and deactivate operations the management API needs. For audit it exposes recording an action and listing recent actions. For metrics it exposes the aggregate counts. The guarantees are that commit-point operations are single transactions, that preconditions, lifecycle guards, and Object Lock policy are evaluated within them, and that no operation returns an unbounded result set. The default implementation is the SQLite store of Section 11; an in-memory implementation backs unit tests.

The physical-ownership surface additionally exposes generation advancement, exact admission and
publication, cancellation, quiescence resolution, bounded prior-generation intent enumeration,
and leased exact cleanup claims/settlement (Section 11.6). All use the Writer; an ordinary read or
an ownership-probe miss cannot authorize reclamation. Test fixtures initialize one generation
explicitly and admit physical publications through the same production mutations.

### 12.3 The authenticator interface

An authenticator examines a borrowed, library-neutral view of a request, comprising the method, path, query, headers, host, and a means to obtain the body hash where a signature requires it, and returns one of three outcomes: it does not apply, in which case the chain tries the next authenticator; it applies and succeeds, yielding a principal carrying the user identity, display name, access-key identifier, role, and the method by which authentication occurred; or it applies and fails, which denies the request and stops the chain. The implementations are a Bearer authenticator, a SigV4 header authenticator, a SigV4 presigned-query authenticator, and a development authenticator compiled only into development builds. They are composed into an ordered chain whose first applicable outcome decides. This three-valued contract is what lets several schemes coexist cleanly, and it isolates all wire-format and signing detail from the rest of the system.

### 12.4 The authorization engine interface

The authorization engine decides whether a given principal may perform a given action on a given resource in a given request context, returning an allow or a deny together with the reason, and it is a pure function over inputs that the request pipeline fetches for it: the account and bucket public-access-block settings, the bucket policy, the bucket and object ACLs, the bucket's ownership mode, and the request context comprising the source address, whether the transport was secure, the requested prefix or key, relevant object tags, and similar condition inputs. Keeping the engine pure and separate from fetching means its evaluation order and its policy-language semantics are tested in isolation with table-driven cases, which is essential because authorization correctness is both a security property and a conformance property. Section 15 specifies the evaluation order and the supported policy language; this interface is how the rest of the system consumes that logic.

### 12.5 The replication interfaces

Replication is expressed through two interfaces. A replication source is the outbox-consuming engine that the server runs as a worker pool, claiming due entries and driving them to completion. A replication sink abstracts a destination as an S3-compatible client capable of putting an object and its metadata, deleting an object or propagating a delete marker, and reporting success or a retryable or terminal failure. Separating the sink lets the destination be another Cairn, AWS S3, or any compatible endpoint, and lets tests substitute a fake sink that records what would have been replicated and can simulate failures. Section 20 specifies the engine's behaviour.

Replication claims carry exact attempt tokens from migration v30. Settlement and renewal return a
writer-confirmed applied/not-applied outcome and validate both token and lease before changing any
outbox or version-ledger state. Re-claim and startup recovery invalidate every prior token; shard
fan-out preserves the owning shard's applied result. See Section 20.4 for heartbeat cancellation.

`ReplicationMultipartJournal` is a writer-backed sink callback seam: begin before remote initiate,
record the receipt before parts, retire after confirmed completion/abort. `ReplicationUpload`
mutations route by the original source bucket; a bounded global cleanup claim fans out fairly
across shards and returns leased known receipts plus newly discovered unknown-receipt incidents.
Schema v33 adds `replication_uploads`, which deliberately survives both source bucket deletion and outbox pruning.

### 12.6 The cryptography, clock, and public-URL interfaces

A cryptography interface provides the envelope encryption and decryption of SigV4 secrets under the master key, the keyed hashing used for the public-read URL signatures, and the constant-time comparisons used throughout authentication, isolating key handling and algorithm choice. A clock interface provides the current time and is injected wherever time governs behaviour, namely signature skew validation, lifecycle expiry, multipart staleness, and replication backoff, so that those behaviours are tested deterministically with a controllable clock rather than by waiting. A public-URL interface provides the signing and verification of Cairn's signed public-read URLs, which are a Cairn extension rather than an S3 feature, computing a keyed signature over the method, the escaped path, and the expiry and verifying it in constant time with an expiry check. Each of these has a production implementation and a test implementation.

### 12.7 Why this layer is worth its cost

The abstraction layer adds indirection, and indirection has a cost in ceremony and sometimes in a virtual call. The cost is justified three times over. It makes the entire engine unit-testable without a disk or a database, so the protocol, authorization, versioning, lifecycle, and replication logic are tested in milliseconds against in-memory doubles, which is the difference between a test suite engineers run constantly and one they avoid. It makes backends swappable, so the io_uring blob engine, the remote cold tier, and a future pure-Rust metadata engine are drop-in rather than rewrites. And it forces clean seams that keep the protocol layer free of storage detail, which is the discipline that keeps the storage model's good instincts intact while everything around them is purpose-built for production. These are the same reasons the boundary is the single most important structural decision in the design (F-21).

---

### Bounded writer diagnostic

The opt-in ignored test `bounded_writer_queue_diagnostic` exercises a real in-memory Writer with
16 workers and 512 creates plus 512 deletes per leg. In the September 2026 development-host check,
a control leg took 67.546 ms (queue median 0.108 ms, maximum 1.599 ms; maximum COMMIT 0.011 ms).
With a controlled 50 ms writer blockage, the leg took 105.943 ms (queue median 0.098 ms, maximum
50.596 ms; maximum COMMIT 0.004 ms). All 2,048 mutations succeeded, with no stage-sample eviction.
This validates queue-versus-transaction attribution under a controlled delay; an in-memory COMMIT
has no disk durability barrier and these results do not identify the historical five-second stall.
The diagnostic finishes in under a second and creates no persistent data. Run explicitly with
`cargo test -p cairn-meta bounded_writer_queue_diagnostic -- --ignored --nocapture`.
