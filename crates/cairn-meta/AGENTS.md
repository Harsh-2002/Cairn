# cairn-meta

The default SQLite `MetadataStore` (the metadata trait's reference impl): one serialized,
**group-committing writer** + a pool of read-only WAL connections + a read-through cache. The
metadata commit is **the single linearization point of control-plane and multipart mutations**
(ARCH 11); an ordinary object publication folds its index row after the ACK.

## Layout (`src/`)
- `lib.rs` — `open`/`open_in_memory` + `OpenOptions`; the per-connection PRAGMAs and the
  `SqliteReconcileOracle` (blob GC's membership oracle). The write conn runs `wal_autocheckpoint=0`
  (the background loop is the *sole* checkpointer) and `synchronous` from `OpenOptions`.
- `writer.rs` — the single `Writer` thread: group-commit, **one savepoint per mutation**, one
  `COMMIT` = one durability barrier. ALL writes go through it; never open an ad-hoc write connection.
  `submit(Mutation)` wraps the owned value once; `submit_shared(Arc<Mutation>)` enqueues the shared
  `Arc` unchanged through the batch path, and `apply` consumes `&Mutation` rather than cloning it.
  A batch containing only object publications (and recoverable storage-journal mutations) commits at
  `synchronous=NORMAL`; control-plane and mixed batches keep `FULL`.
  Carries `Control::{Checkpoint,Probe,Exec}` on the same queue — `run_exec` runs the master-key
  re-wrap closure (#29) serialized with mutations. `run_checkpoint` drops the conn's `busy_timeout`
  for the TRUNCATE so a reader-contended checkpoint returns `busy` **immediately** (the background
  loop retries next tick) instead of busy-waiting up to 5s and freezing every PUT/DELETE/CompleteMPU.
- `store.rs` — `SqliteMetadataStore`: the `MetadataStore` trait impl. Writes → `Writer::submit`;
  reads → `with_read` on the blocking pool. Listing is a half-open range seek (`range.rs`);
  readiness uses `read_probe` (`SELECT 1` through that pool), never `list_buckets`. The SQLite-only
  master-key re-wrap CAS helpers and atomic `key_ring_apply_config` execute through
  `Writer::run_exec`; an existing id's full 64-hex `key_hash` is immutable and a mismatch rolls back
  before any write. A matching historical eight-hex prefix is upgraded atomically; new rows must be
  full width and every later comparison is exact. `vacuum_into_snapshot` uses that same writer seam
  for parameterized offline `VACUUM INTO`;
  never open a second source write connection for backup.
- `apply.rs` — `Mutation` → SQL. Preconditions are evaluated **here, inside the savepoint**, so
  check-and-upsert is atomic. Multipart Abort/Complete ownership is evaluated here too: active-only
  abort, exact-token claim release, and final `status='completing'` plus token verification must
  remain in the writer savepoint. **Mirror any change in `cairn-meta-async/src/apply.rs`**
  (4(+1)-site).
- `storage.rs` — protocol-2 Writer operations: exact admission/publication ownership, cancellation,
  quiescence resolution, bounded intent recovery and leased cleanup. Validate the normalized
  path/upload/reservation index against each persisted plan; mirror SQL and typed outcomes across
  both metadata crates and the in-memory double.
- `schema.rs` — migrations: **append-only**, monotonic `version` (latest is 51 — multipart SSE
  columns: `multipart_uploads.sse_requested` v15, `.encrypt_parts` + `multipart_parts.part_dek` v21,
  `.sse_kms_requested`/`sse_kms_key_id`/`sse_bucket_key_enabled` v22; `object_versions.replicated_at`
  + `idx_outbox_bucket_key` v23; bounded import scheduling/history/retention indexes v24; hash-only
  object-share capabilities and legacy-token sanitation v25; bounded multipart staging
  reservations, cleanup debt, and quota/cardinality counters v26; multipart initial tags/Object
  Lock intent, the legacy-intent proof marker, and orphan-lock cleanup v27; lifecycle row identity
  in the partial current-listing covering index v28; exact-token multipart completion ownership
  v29; multipart download filename metadata v39; object TTL expiry and its indexes v40; multipart
  completed-object part layout for `GET`/`HEAD ?partNumber` v41; BLAKE3 baseline v42; clustered
  object_versions v44 and slim current index v45; per-shard `user_quotas` projection,
  `import_jobs.run_token` claim fence, and `multipart_uploads (bucket_name,status,key,id)` index
  v46; replication/webhook outbox predecessor and claim-order indexes v47; immutable unique bucket
  `incarnation_id` with unique backfill for existing rows v48; OIDC provider config (sealed client
  secret), identity links, and hashed console sessions v49; archive receipts v50 and stub recovery v51); never edit an applied migration, never
  reorder — add a new one.
- `model.rs` — SQL row ↔ domain-type conversions; complex fields (compression, ACL, checksums,
  user-metadata) are JSON columns. `engine_err` maps constraint violations → `MetaError::Conflict`.
- `range.rs` — `successor`/`prefix_upper_bound` for the listing range seek (UTF-8 byte order);
  unit-tested against empty/maximal/multibyte — their correctness *is* listing's correctness.
  The scan guards an **empty delimiter** to no-delimiter (`.filter(|d| !d.is_empty())`): `"".find`
  is `Some(0)`, so an unguarded empty delimiter would collapse every key into one common prefix and
  return zero objects — the bug that made warp/minio-go's recursive list (always `delimiter=`) fail.
  Normalise it at the S3 handler too; keep both backends' scans identical (async `contract.rs`).
- `cache.rs` — `CachedMetadataStore`, a decorator that memoises the auth-path reads
  (`get_bucket`, `get_bucket_config`, `get_account_public_access_block`) plus bucket/user quota
  presence (`get_bucket_quota`, `get_user_quota`) used by the ordinary-write overlay decision
  (F-10), with hot bucket policy/ACL/BPA also cached in their parsed typed form. Sharded,
  byte-budgeted,
  caches negatives; `submit` precomputes the invalidation plan, invalidates affected entries (when
  unsure, the whole bucket), and moves the mutation into the inner store without cloning it. New
  import-job reads (such as `expired_running_import_job_ids`) must be mirrored through cache/shard/
  SQLite/libSQL/in-memory like any shared read.
- `shard.rs` — `ShardedMetadataStore`: bucket-partitioned routing (`CAIRN_META_SHARDS`, default `1`
  = byte-for-byte pass-through). Account-global tables (users, activity, metrics, shares) live on
  shard 0; per-bucket tables on `shard_for_bucket`. The global share table intentionally has no
  foreign key to shard-local `buckets`. Read the module header before touching it.

## Notes
- **Crypto fails closed, but this crate stores ciphertext only** — it never wraps/unwraps secrets;
  `sigv4_secret_ciphertext`/`_nonce` are opaque blobs sealed by `cairn-crypto`. Don't log row contents.
- **Object Lock fails closed in the writer.** Bucket configuration parsing, same-version
  replacement protection, delete/retention/legal-hold decisions, default resolution, exact initial
  tags/lock replacement, and outbox enqueue all belong to one `apply.rs` savepoint. Object Lock
  configuration row presence is immutable enablement; only its specialized mutation may update the
  default, and versioning must remain Enabled.
- Lifecycle freshness is writer-atomic. `CreateDeleteMarker.expected_current` requires the exact
  enumerated version/timestamp still to be current before marker/outbox writes. `DeleteVersion`
  returns `DeleteNotApplied` when its target is absent, its immutable `expected_row_id` or
  `expected_updated_at` is stale, or its optional sole/latest/delete-marker predicate is false.
  The row identity closes same-timestamp sentinel-replacement races and is projected from the v28
  covering index. Reserve `DeleteMarker`/`Deleted` for metadata the writer actually changed, so
  maintenance counters remain truthful while ordinary S3 DELETE stays unconditional and
  idempotent.
- Protocol-2 physical PUT, part and completion writes require `PublishStorageWrite` over their
  exact admitted plan. Ordinary admission precedes staging; multipart admission joins the original
  quota reserve or completion claim in one savepoint. Publication rechecks generation, intent,
  cancellation and target before the original preconditions/side effects. Reject bare physical
  publications; a missing owner returns `StoragePublicationNotApplied`.
- `ResolveObjectWrite` and `ResolveMultipartPartWrite` retain exact FIFO identity probes for
  acknowledgement ambiguity. A miss alone cannot authorize unlink or quota release. Actual
  quiescence must be proven before storage-intent resolution, and physical reclamation requires
  an exact leased Writer cleanup claim. Replacement/deletion records cleanup debt atomically with
  reference removal; a returned superseded path is not cleanup authority.
- The library `OpenOptions::default` is `synchronous=NORMAL` (benchmark/test posture); the **server
  overrides this to FULL** via `CAIRN_META_SYNCHRONOUS`, and publication-only batches drop back to
  NORMAL. NORMAL never corrupts the DB — on power loss it loses at most the last uncheckpointed txn,
  which blob-first ordering downgrades to a rebuildable index row or a GC'd orphan.
- `shard_for_bucket` uses a hand-rolled **FNV-1a**, not `std`'s `DefaultHasher` (whose internals may
  drift) — the mapping must be stable across processes/releases. Under sharding, user quota is
  **eventually-consistent** (it spans buckets on different shards) — a documented relaxation.
- The cache's generation re-check happens **inside the shard lock** to close the read-install TOCTOU;
  don't "optimize" it out of the lock.
- Spec: `docs/metadata.md` (11), durability `docs/storage-durability.md` (8), sharding `docs/testing-performance.md`
  (30). Tests: `tests/store.rs`, `tests/sharding.rs`, `tests/listing_oracle.rs`.
- See the root `../../AGENTS.md` for the gate, env-only config, and the 4(+1)-site mutation rule.

Replication outbox migration v30 adds exact attempt ownership. Done/fail/defer/renew validate the
claimed status, token, and lease inside the writer savepoint; every backend and shard fan-out must
preserve the typed applied result. Recovery invalidates tokens before new workers can claim.

Migration v31 adds nullable multipart `replica_intent` (source identity, response headers and expected
whole-object checksums). Decode it strictly and preserve it through claim/release/restart recovery;
ordinary and legacy uploads have no replica capability.

- The append-only v32 internal-integrity migration adds nullable `object_versions.internal_sha256`.
  Preserve it on every object read/write and snapshot; legacy NULL is intentionally not backfilled.
Schema v33 gives remote multipart uploads a separate durable journal with no bucket/outbox cascading foreign
keys. Persist before initiation and before parts; retain missing receipt incidents and accept late
receipts while rejecting further data I/O after ownership loss. Existing workers claim cleanup
independently using exact renewed leases; saved endpoint/bucket identity must match current routing.

Schema v34 adds writer-maintained current-visible `bucket_stats.objects`; overview counts read
these roll-ups without scanning object versions. Migration backfills existing databases once.

Schema v35 adds `storage_protocol` compatibility state (reader/writer 1, flat placement,
full-scan recovery). Startup validates schema/protocol support before PRAGMAs, migrations,
sanitation or Writer startup; direct migration calls repeat the guard. Older released binaries
without this check remain unsafe downgrade targets. Restore from a verified pre-upgrade snapshot.

Schema v36 adds exact storage intents/paths/cleanup and a process-generation/coverage singleton,
raises reader/writer protocol floors to 2, and preserves flat placement/full startup scans.
Schema v37 adds indexed upload/reservation identity and `quota_owner_path` so unfinished multipart
aliases follow their final part's sole v26 charge after replacement or terminal removal. All linked
cleanup rows must retire, and no intent may protect the charged path, before that charge is freed.
Attaching new quota ownership to a claimed alias invalidates its entire claim tuple immediately;
stale acknowledgements remain rejected without forcing retry to wait for the old lease. Repeating
the same quota attachment preserves its current claim. Mirror this in every implementation.
Legacy cleanup release mutations exclude protocol-2 debts; existing protocol-1 charges are not
forgiven by migration.

Cancellation never proves I/O quiescence. Cleanup claims exclude live objects/parts and outstanding
intents; settlement requires the exact id/path/bucket/token/generation/unexpired lease/debt identity
after durable physical absence. Per-bucket operations retain routing after bucket/session deletion;
generation changes reach every shard and global claims remain bounded. SQLite, libSQL, Turso and
the in-memory double preserve these savepoint and typed outcome semantics. Coverage remains
incomplete and startup retains full scans; phase gates remain tracked in
`docs/storage-evolution-plan.md`.

`PrepareStorageRestore` is an exclusive staged-image Writer operation. It requires
a fresh generation, atomically clears coverage identity/completion and cleanup claims, and
preserves old intent generations, authoritative references, cleanup debts and multipart charges.
Fan it out to every physical shard. It neither marks coverage complete nor enables journal
recovery. Restore clears release authorization and preserves a copied baseline HOLD and run id.

Schema v38 adds a global legacy-accounting HOLD with exact generation/run authorization. The
baseline first holds every physical shard; ordinary startup refuses any held shard before recovery.
The four legacy release helpers enforce HOLD internally, and shard routing checks every state
before its first release dispatch. Native exact cleanup remains valid; new storage admission does
not. Bounded classification records durable exact debt before deletion. Authorization checks all
intent/path/cleanup rows and all native quota debts with unconditional EXISTS; claimed or protected
work still blocks it. Only a completed blob proof authorizes bounded legacy release while HOLD
remains set. Completion requires all reservations and cleanup charges gone, while live part charges
remain intact. A generation change clears authorization; restore also clears coverage and claims.
Both preserve HOLD. Full startup scans and flat protocol-2 writes remain mandatory.
`storage_baseline_states`, pending work, exact path owners, and authority pages are uncached safety
reads. Authority pages cover every historical object row and live part, including orphan-parent
errors. Path-owner reads fan out across all shards and retain deleted bucket/upload attribution;
only genuinely ownerless staging paths use the stable `cairn-storage-orphans` route.

Schema v48 adds `buckets.incarnation_id`, an immutable unique 32-hex UUID (existing rows backfilled
uniquely, non-empty, fresh at every create). Bucket reads reject malformed/empty ids; bucket-row
admission, publication and overlay fold checks compare the exact id for new plans, while legacy
serialized plans without the field retain only the conservative owner+creation-time fallback.

Schema v49 adds account-global OIDC console sign-in tables (`oidc_config`, `oidc_identities`,
`oidc_sessions`; libSQL/Turso v46) and the mutations/reads in `oidc.rs`: revision-CAS config updates
that atomically revoke all OIDC sessions, sealed client-secret re-wrap preserving the singleton
revision, atomic first-login administrator provisioning/identity linking by `(issuer, subject)`, and
hashed opaque session lookup joined against active administrators.

Schema v50 adds `archive_receipts`, scoped to the bucket incarnation, key, version and immutable
row ID. The Writer updates it in the same savepoint as the placement projection, and a relaxed
startup rebuild replays it only for the exact source path, logical size and integrity baselines.
The offline SQLite restore validates the live projection and detaches receipts after the caller
has verified the local payloads in the backup. The receipt never authorizes eviction on its own.
Schema v51 fences incompatible readers and persists archive owner, ACL, visibility and
roll-up recovery generation. SetArchive forces FULL and a failed durability setting fails the batch.
Physical eviction is single-shard SQLite only. `SqliteMetadataStore` orders eligibility changes
against the physical I/O lease on eviction-enabled nodes. Both owned and shared submissions must
participate. Keep ordinary restore checks separate from expiry claims: a retry of `Expired` must
still check replication, lock, TTL and versioning inside the Writer.
