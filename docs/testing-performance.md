# Testing, conformance, and performance

> Part of the Cairn reference docs. The section numbers below are stable identifiers used throughout the code and docs; see the index in [`AGENTS.md`](./AGENTS.md) and [`../AGENTS.md`](../AGENTS.md).

## 29. Testing and S3 conformance

CI selects documentation-only or full validation and verifies matching PR results after merging.
The exact profiles, release gate and scheduled benchmark policy are specified in
[Section 31.7](delivery.md#317-ci-validation-and-result-reuse).

The testing strategy is built to prove three things: that the S3 contract holds for real clients across the whole expanded surface, that the storage invariant survives crashes, and that the subtle parsers and the authorization engine are correct on adversarial input. The layers below build up to that.

### 29.1 Unit tests

Each module is unit-tested against an in-memory double of its dependencies, so the tests are fast and deterministic. The pointed cases include the range-seek and prefix-upper-bound helpers against empty, maximal, and multibyte inputs, because they are the correctness of listing and pagination; the durable commit sequence, asserting through a seam that the destination directory is fsynced; multipart staging admission, proving session/part cardinality and byte quota are reserved before filesystem work and that replacement cleanup debt remains charged until deletion; path-exact multipart reconciliation inside a still-live session; the SigV4 canonicalisation and signing against the published test vectors; the totality of the error translator, enumerating every internal error and asserting a defined mapping; the authorization engine, table-driven across combinations of policy, ACL, ownership mode, and public-access-block settings with expected allow-or-deny outcomes; the ACL-to-action mapping and the canned-ACL expansion; and the chunked decoder against well-formed inputs. Protocol integration regressions additionally prove a missing exact UploadPart length and a quota rejection create no staging directory, while an actual-length mismatch leaves neither a file nor a reservation.

OIDC console sign-in has server integration tests against an in-process mock provider covering discovery/issuer/endpoint validation, sealed transaction cookie state/nonce/PKCE binding, ID-token signature/issuer/audience/authorized-party/time/nonce failures, group allow/deny and malformed claims, atomic identity provisioning/reuse and session revocation, local access-key regression, environment-versus-database precedence, secret redaction/sealing, and the console-only route/origin matrix; the metadata contract suites exercise the additive v49 (libSQL/Turso v46) tables across SQLite, sharded SQLite, libSQL/Turso and the in-memory double, including re-wrap coverage of the sealed OIDC client secret. Console helper tests cover SSO visibility, fixed error-code mapping, write-only secret semantics, draft validation, and environment/revision conflict classification.

Dependency security is a per-commit gate rather than a periodic manual check. CI runs the pinned
`cargo-audit` scanner against `Cargo.lock`, runs `npm audit --omit=dev --audit-level=moderate` for
the shipped console tree, and separately runs `npm audit --audit-level=high` across the full
build/lint tree. The XML unit suite includes large distinct-attribute and namespace-declaration
cases that pin the quick-xml denial-of-service remediations without weakening duplicate-attribute
checks. The console additionally has a live Chrome/axe harness (`web/scripts/console-e2e.mjs`) for a
disposable embedded-binary node: it signs in through the httpOnly-cookie endpoint, creates isolated
bucket/user fixtures, visits every top-level and nested route at desktop and mobile widths, and
requires valid landmarks and ARIA relationships, unique ids, correct titles/headings, no horizontal
overflow, no accessibility violations, and no browser exceptions before removing its fixtures.

The focused console scaling regression (`cd web && npm run test:performance`) runs the real
React components against mocked API responses in Chrome, at desktop and mobile widths. It covers
2,000 buckets with a 50-row DOM bound, page selection/deletion, refresh coalescing, stale responses,
unmount, and StrictMode. It creates no Cairn object data and runs in the web CI job. Set `CHROME_BIN`
when Chrome is not named `google-chrome`; temporary profiles and the Vite listener are removed on exit.

### 29.2 Property-based tests

Property tests assert invariants over randomised inputs. The key sanitiser never panics and never accepts a key that resolves outside the data root. Listing is correct: the concatenation of pages equals a single unbounded listing, results are sorted and free of duplicates, common-prefix grouping matches a simple reference oracle, and pagination is gap-free and repeat-free across boundaries, tested over randomised key sets, prefixes, delimiters, and page sizes. SigV4 canonicalisation matches a reference for randomised paths and queries including reserved and multibyte characters. The authorization engine satisfies its precedence properties, for instance that an explicit deny always overrides any allow and that enabling public-access blocking never broadens access.

### 29.3 Fuzzing

The chunked decoder is the foremost fuzz target, fed arbitrary bytes and arbitrary read-boundary splits and asserted never to panic, never to buffer without bound, and to emit exactly the concatenated payloads for well-formed inputs, including adversarial oversized declarations, missing separators, headers split across reads, and non-terminating streams. The XML request parsers and the policy JSON parser are also fuzzed, since they are the untrusted-input surface that motivates the choice of a memory-safe language. Two further targets harden the on-disk and identifier surfaces: the **block-compression reader** (`compress_reader`) is fed arbitrary bytes as a CRNB blob and asserted never to panic or allocate without bound on a corrupt trailer or index — it must reject a trailer whose claimed block count or index length the file cannot back, and whose `logical_len` the index does not cover, rather than over-allocating or indexing past the index on read (a regression after a fuzz-found `read_range` panic); deterministic mutation coverage additionally flips every byte of an encrypted v3 index, metadata tag, and trailer and requires corruption before any object bytes, while a legacy-v2 regression pins strict rejection of the historical compressed-flag confusion. The **name/key sanitisers** (`parse_ids`) drive `ObjectKey::parse` and `BucketName::parse` against arbitrary input, folding every bad identifier to a typed error. Each new feature with a failure mode lands with both a fuzz target (where the input is untrusted bytes) and deterministic regression tests that pin the specific corruption cases. A complementary resource regression asserts a PUT declaring a `content-length` above the object-size ceiling is refused on the header alone, before any body is staged.

### 29.4 Crash-consistency tests

A test-only fault seam injects a failure in the window between blob durability and metadata commit. The process-crash harness proves that a blob left after a true process exit is reclaimed on restart. The multi-point task-panic harness covers both ordinary PUT and multipart assembly and accepts only the two safe outcomes: the retained exact-path cancellation worker reclaims the blob before shutdown, or startup reconciliation reclaims the observable orphan. In either case no half-committed object or unreferenced final blob may remain; when an encrypted orphan is observable before reconciliation, the harness additionally proves it is a current authenticated CRNB container with no plaintext marker. Multipart regressions make `RecordPart` commit and then lose or withhold its acknowledgement for both UploadPart and UploadPartCopy, proving that error and request cancellation preserve the authoritative attempt. Exact resolver contract suites cover SQLite, libSQL/Turso, the in-memory double, and nonzero-shard routing; a delayed old recovery after a same-number retry deletes only the old artifact, and a capacity-one retained queue proves admission stays bounded until worker resolution. Reconciliation tests also create an unrecorded attempt beside an authoritative path in a live session and require deletion of only the former, after which orphaned accounting recovery is permitted. These tests make the durability claims real rather than asserted (F-4).

`conformance/goal_archive_crash.py` uses a failpoints build and disposable TLS
archive. In addition to SIGKILL around rename, it exits without graceful
shutdown at three boundaries. Inspect both receipt copies and quota **before**
restarting, so startup repair cannot hide a bad commit.

| Exit | Last completed step | Required recovery |
|---|---|---|
| 86 | Restored `CRNI` and both directory barriers | `Restoring`; a wrong remote version cannot authorize GET even with all local bytes present. |
| 87 | Writer published the temporary read grant | `Temporary`; full and ranged GET work offline with original version and ETag. The deadline survives restart. |
| 88 | Expired payload exchanged for a durable `CRNA` | `Expired`; cold metadata remains available offline, GET stays denied and another restore succeeds after rule removal. |

Expiry uses a backdated deadline in a stopped fixture. Revalidation,
reclamation and grant publication use the live server. These are process
failure tests, not a device power-loss test.

Offline recovery conformance exercises the canonical SQLite/one-shard snapshot with complete
metadata rows, encrypted history and multipart parts, tags/ACLs/Object Lock, and an interrupted
replication claim. An admitted partial UploadPart supplies non-empty staging reservations;
restore/startup must recover the accounting and permit completion. The failpoint arm pauses a
multipart Complete after durable assembly and SIGKILLs the process, then snapshots the still-owned
claim before startup recovery. Restored startup clears ownership, removes the assembled orphan,
and preserves authoritative parts for a successful retry. Missing referenced parts, a live node
lock, wrong master-key material, and unsupported shard topology are explicit rejection cases.
The remote multipart recovery drill adds successful initiation/part/abort response loss through a
bounded forwarding proxy and a real Cairn peer. It compares complete offline journal rows, asserts
exact origin-token binding, retains unknown-ID orphan incidents, reclaims known IDs, and verifies
startup invalidates abandoned cleanup claims before exact-version redelivery. Its third abort arm
uses no timing shortcut or production failpoint.

The same live recovery fixture holds active encrypted parts and protected history while exercising
the explicit offline baseline. A test-owned unknown root entry prevents coverage without deleting
classified bytes or releasing legacy quota. Startup/repair must refuse held state, held snapshots
must preserve charges across fresh-generation restore, and explicit resume must reclaim exact
orphans while retaining authoritative rows, part charges and successful S3 reads/completion.
Owning tests separately interrupt classification, namespace synchronization and authorized release,
and reject stale proof, missing/truncated references, unsupported links/mounts and partial shard
transitions. A command failure, task cancellation or deterministic publication seam is labeled
separately from process-kill and power-loss evidence.

### 29.5 Conformance against real clients and the standard suite

The decisive tests run real S3 clients against a running Cairn. The boto3 AWS SDK drives a matrix covering the object operations including plain, unsigned-payload, and streaming-chunked puts so that the chunked path and real SigV4 are exercised by a real client, ranged and conditional gets, heads, deletes, bulk deletes, copies, the full multipart cycle including abort and out-of-order completion, and presigned URLs, together with versioning behaviour and version listing, tagging, and copy. Independently, the MinIO warp macro benchmark drives the server as a second real client across get, put, and mixed profiles in strict mode with a zero-error gate, so a genuinely different client validates the wire under load. A separate manual harness (`conformance/bench_compare.sh`) can run that same matrix against a pinned MinIO server side by side for a local Cairn-versus-MinIO comparison; it is a reporting tool, not a CI gate. The boto3 conformance script runs as a CI gate covering the core object lifecycle, versioning, tagging, multipart, copy, and bulk delete, and it is joined by dedicated live-client gates for the surfaces it does not touch: `authz.sh` exercises policy and public-access-block, `buckets.sh` drives a real CORS preflight, `lifecycle.sh` drives expiry enforcement and transition-rule handling, and `mesh.sh`, `replication_chaos.sh`, and `soak.sh` exercise replication round-trips end to end — all CI gates alongside the boto3 script, and backed by the unit and integration suites. Replication is tested end to end between two Cairn instances and with a fake sink that can simulate failures to exercise retry and backoff; lifecycle is tested with a controllable clock so that expiry, transition, and abort timing are deterministic; and compression is tested for round-trip fidelity, for correct ranged reads against compressed blobs, for the incompressibility heuristic, and for ETag invariance between compressed and uncompressed storage of the same content.

The live `conformance/scrub.sh` gate isolates plaintext, at-rest encryption, client SSE-S3,
compression and multipart content on separate nodes. Its multipart arm disables optional SDK
checksums, verifies the intact assembled object first, and then proves byte corruption is detected
through the internal BLAKE3 baseline without a composite-ETag coverage skip. Legacy rows without a
content
baseline retain their explicit skip coverage in the server unit suite.

### 29.6 Benchmarks and load

The mixed-feature soak measures FD growth on a 20 ms monotonic schedule
inside the load driver. The one-second resource scrape can land repeatedly
on the cleanup sweep. Each sweep may briefly hold the root, parent and
unlinked inode for up to 64 concurrent claims while the directory barrier
is pending. The sparse FD measurements remain visible as `fd_scrape_*`.

Use the middle and final load thirds on the driver clock for the mean FD
comparison. Growth fails when it exceeds **both 25% and 32 descriptors**.
The higher peak across both samplers must stay within 4,096 descriptors.
Count every observation, including bursts. Never substitute observations
for missed slots. Missing data, an empty FD directory, less than 80% of
scheduled observations in any third, or a gap over one second fails the
run. The observer retains only counts, sums, maximum gap and peak, never
file names. The slower resource samples still govern RSS and WAL checks.

The bounded storage laboratory lives in `conformance/storage_lab/` (launcher, Python campaign
coordinator and separately locked Rust layer drivers). Its shared 3,600-second/100-GB ledger
includes preparation, verification, profiles, retained artifacts and cleanup. Missing profilers,
insufficient samples or exhausted allowances produce INCONCLUSIVE. Owned process groups cannot
exec before their identities are persisted; interrupted runs retain their reservation and block
admission until recovery establishes quiescence. CI tests these mechanisms with small fixed
fixtures, including real metadata/blob operations and signed S3; these tests do not establish
performance. See its README and `storage-evolution-plan.md` for commands, reservations, remaining
attribution gaps and the independent adoption gates. No laboratory dependency enters `cairn`.
The isolated packing driver also checks raw/CRNB record interpretation, exact immutable
locations, FULL SQLite publication, conditional/history/lock preservation, bounded builder
admission and retained reader/I/O ownership. `LAB_TEST_PACKING_DRIVER` enables its tiny real
coordinator fixture in CI. Collection, snapshot/restore and paired adoption remain separately
gated; see `storage-packing-2026-09.md`.
Phase 3B uses the actual BlobStore for reads/deletion/reconciliation and a raw publisher that
compiles the production directory-sync coordinator. Adoption requires the full predeclared
paired workload matrix; single-case runs cannot qualify. See `storage-fanout-2026-09.md`.
The offline recovery-cost screen in `storage-recovery-2026-09.md` records descriptive command
costs for backup, baseline, full-scan readiness and fresh restore, with complete source/restored
byte verification. It cannot activate journal-only startup or establish a large-store scaling law.
Profile decoding and reduction are separately admitted and charged. Timestamped load/idle phases,
executable-specific process samples and heap timelines distinguish application, client and profiler
memory. The [September attribution record](storage-attribution-2026-09.md) preserves eight baseline
cases and three heap traces; host permissions prevented CPU-stack attribution. Its results justify
no architecture change and do not establish a leak-free plateau or a large-store capacity limit.

A deferred post-merge million-object and mixed large-file capacity campaign is recorded in
[the implementation tracker](implementation-phases-2026-09.md#deferred-final-phase-capacity-sustained-load-and-regression-campaign).
It requires a separately scheduled run; existing CI and multi-GiB transfer checks do not establish
that capacity envelope.

Internal-integrity regressions cover all full-object supplementary checksum algorithms on
plaintext, compressed, and encrypted multipart content, legacy composite-only coverage skips,
malformed baselines, ingest/assembly digest persistence, and cancellable byte pacing. A manual
warm-page-cache contention measurement is available with
`cargo test -p cairn-server scrub_foreground_io_measurement -- --ignored --nocapture`: it compares
100 foreground 1-MiB reads with no scrub, an unthrottled 32-MiB scrub, and a 16-MiB/s paced scrub.
Record host load and cache state with results; this is not a cold-device or production benchmark
and is intentionally excluded from timing-sensitive CI acceptance.

Micro-benchmarks confirm that hashing, compression, and chunked decoding are not the bottleneck on the ingest path. Macro load tests drive concurrent puts and gets for both large-object bandwidth-bound and small-object rate-bound profiles using a standard object-storage load tool, report throughput and latency percentiles, and characterise the single-writer ceiling by observing the write-queue-depth metric as concurrency rises, which is how the group-commit benefit and its limit are quantified rather than assumed. Since protocol 3 the write-queue depth no longer reflects the object PUT limit: ordinary publications fold after the ACK, so a growing queue measures the conditional and control-plane paths, not bulk PUT.

---


## 30. Performance engineering and targets

### 30.1 The honest single-node model

Cairn's performance is the performance of one host's disks, network, and CPU, used efficiently. For large-object reads the limit is disk read bandwidth or the network link, whichever is lower, served from page cache at memory speed for hot objects, and the zero-copy path keeps the CPU out of the byte path so the limit is genuinely the hardware; the target is to saturate the device or the link. For large-object writes the limit is write bandwidth plus the two fsyncs of the durable commit, and the target is to be within a small constant of raw sequential write throughput. For small-object writes the limit is the data-file fsync and the directory barrier; the index fold is off the acknowledgement path. Group commit still governs the Writer-authoritative paths: by coalescing many mutations into one transaction and one durability barrier, the effective conditional and control-plane write rate rises with the batch factor up to the point where the writer becomes CPU-bound rather than fsync-bound, while preserving per-write durability. Reads of metadata and listings scale with the read-connection pool and the cores, independent of the write rate, because WAL readers do not block the writer. Compression trades CPU for I/O and space: for compressible data on fast CPUs it can raise effective throughput by moving fewer bytes, and for incompressible data the heuristic avoids paying the CPU for no gain.

### 30.2 The write-rate ceiling and how to see it

The writer is a real ceiling on the mutations that still publish synchronously: control-plane writes
and mixed batches, plus conditional, quota-governed, Object-Locked, TTL, replica and replicated
object writes. The write-queue-depth metric is the operator's window onto that ceiling: a depth that
grows under load means those paths are the binding constraint, at which point the operator can
accept the ceiling as the honest limit of a single node and scale by running more nodes with
replication. Plain publication batches leave the acknowledgement path: they commit at
`PRAGMA synchronous=NORMAL` and their rows fold after the ACK, so bulk PUT no longer queues behind
the writer. Control-plane and mixed batches keep `FULL` under WAL, where the group-commit linger
earns its keep by batching their per-commit fsyncs. On the sqlite backend `PRAGMA
wal_autocheckpoint=0` hands all checkpointing to the background truncating checkpointer so the
writer never stalls mid-commit to checkpoint inline; libSQL instead keeps SQLite's built-in
autocheckpoint enabled (it has no external loop), and Turso self-manages its WAL. An operator who needs a higher rate on the remaining synchronous paths opts into
`CAIRN_META_SYNCHRONOUS=normal` (`PRAGMA synchronous=NORMAL`); the earlier 1.7× figure measured for
that knob at 64 concurrent writers predates the protocol-3 split and needs re-measurement.

### 30.3 Tuning knobs and their effects

The metadata store is tuned entirely through the `CAIRN_META_*` environment surface (Section 28.2). The **synchronous level** (`CAIRN_META_SYNCHRONOUS`, default `full` — durable per-commit fsync) trades durability for small-write rate when set to the opt-in `normal`: `normal` under WAL never corrupts and loses at most the last uncheckpointed transaction on power loss, which the blob-first write ordering downgrades to a reconcile-collected orphan blob rather than a torn store. The **group-commit linger** (`CAIRN_META_GROUP_COMMIT_LINGER_MICROS`, default `0`, capped at 1 ms) trades latency for batching, and helps only under `synchronous=full` — under `normal` there is no per-commit fsync to amortize, so a linger only adds latency (this was measured, not assumed). The **read-pool size** (`CAIRN_META_READ_POOL_SIZE`, default `max(8, cores)`, capped 64) raises read concurrency over independent WAL snapshots that never block the writer. The **per-connection cache** (`CAIRN_META_CACHE_BYTES_PER_CONN`) keeps hot pages resident; a total-budget clamp (`CAIRN_META_CACHE_TOTAL_BUDGET_BYTES`) refuses at startup any pool-size × cache combination that would risk OOM. `temp_store=MEMORY`, `journal_size_limit`, `analysis_limit`, and memory-mapping (`CAIRN_META_MMAP_BYTES`) reduce scratch I/O, bound the WAL footprint, and cut read syscalls. Each knob has a defined effect, so tuning is reasoning rather than guessing.

### 30.4 Per-request hot-path optimizations

Beyond the writer tuning of Section 30.2, a sequence of optimizations removes per-request work from the hot paths so the metadata commit and the WAL read pool stop being the binding constraint for read- and mixed-heavy workloads:

- **Authentication cache.** Every authenticated request otherwise paid two metadata reads (credential lookup by access-key-id, identity-policy load by user-id) plus a JSON policy parse *before* its own work. A short-lived cache (`CAIRN_AUTH_CACHE_TTL_SECS`, default 30 s, 0 disables) memoizes the verified credential (the sealed secret and the user fields a principal needs — never the plaintext secret) and the parsed policy. Coherency is a shared *auth epoch* the metadata layer bumps on every user-identity mutation (create/update/patch/rotate/deactivate/set-policy), so a credential or policy change takes effect immediately by dropping every cached entry; the TTL is only a staleness backstop. The day-scoped SigV4 signing key is still re-derived per request from the sealed secret, so the signature-verification math is unchanged.
- **Prepared-statement caching.** The single writer re-runs a fixed set of hot statements (insert/demote/upsert/quota/enqueue/activity/metrics) on every mutation; these are compiled once and cached (rusqlite `prepare_cached`; the libSQL driver gains an equivalent per-connection statement cache).
- **Shared mutation folding (PERF-16).** An acknowledged write's fold item carries one `Arc<Mutation>` and submits through `MetadataStore::submit_shared`; the initial attempt and retries clone only the `Arc`, and production stores apply `&Mutation` by reference (the cache decorator computes invalidation without cloning and forwards the Arc; shard fan-out shares the same Arc). Overlay tests instrument the in-memory double to assert the owned `submit` path is never taken and that retries reuse one pointer address, and SQLite/libSQL contract tests exercise `submit_shared` reuse with `Arc::strong_count == 1` after each call. This is regression-tested allocation avoidance, not a rerun of broad throughput benchmarks.
- **Clustered versions / partial covering index.** Migration v44 rebuilds the default SQLite `object_versions` table `WITHOUT ROWID` on `(bucket_name, key, version_id)`, so the clustered table itself serves the ordered current listing with no per-row fetch and no separate unique-key index; the internal immutable row identifier stays a uniquely indexed plain column. Migration v45 adds the slim partial `idx_object_versions_current` (`(bucket_name, key) WHERE is_latest = 1`; on a `WITHOUT ROWID` table each entry carries only the primary key): current-version point lookups and the PUT demote name it with `INDEXED BY`, and current listings use it for buckets that are or were versioned, so a key with deep history costs one seek rather than a scan of its versions. The libSQL backend rejects `WITHOUT ROWID` and keeps the partial latest-row covering index over current rows only (`WHERE is_latest = 1`, migration v28), which makes its latest-only listing index-only at the cost of one more maintained index per write. Migration v46 adds the bucket-oriented `multipart_uploads (bucket_name, status, key, id)` index, the `import_jobs.run_token` claim fence, and the per-shard `user_quotas` projection; multipart listings/emptiness probes use the index, listing delimiter grouping consumes each prefetched batch linearly, and cached quota-presence reads avoid per-PUT SQLite lookups.
- **Maintained roll-up counters.** Per-bucket and per-user counters (object/version counts and logical/physical bytes), maintained inside the writer transaction on every row insert/delete, turn the overview aggregates from a scan of every version into an O(buckets) read, and turn byte-quota enforcement from a per-write `SUM` scan into an O(1) counter read.
- **Lock-free account-wide reads.** The account public-access-block (four booleans) is packed into a single atomic, so the very-hot account-wide authorization read takes no lock. The cached config reads carry a generation-epoch re-check so an invalidation that races a reader's database round-trip can never install a stale value.
- **Blob path.** Object durability uses `fdatasync` (data + size, not timestamps); concurrent same-bucket commits coalesce their directory fsync into one barrier; the GET path opens and stats the file once (reusing the descriptor for the kernel zero-copy send) and defers the streamed reader until it is actually polled; the copy permit is released before the fsync barrier so reads do not queue behind writers' barriers; and the plaintext `sendfile` fast path serves single-`Range` GETs, not only full-object GETs.
- **Runtime sizing.** The Tokio worker and blocking-thread counts are explicit and validated (`CAIRN_RUNTIME_WORKER_THREADS` / `_MAX_BLOCKING_THREADS`); the derived blocking-pool floor is `max(512, blob_io_pool_size + blob_io_read_pool_size + meta_read_pool_size × meta_shards + 64)`, covering the upper bounds of the WAL read pool(s) and both blob I/O pools. Metadata reads and blob transfers still share the Tokio blocking pool, so this is sizing headroom rather than hard pool separation; a burst of blocked metadata checkouts can consume spare blocking threads before they are released (Section 7.4). Metadata reads acquire an async read-pool permit before `spawn_blocking`, so queued reads do not occupy the shared blocking pool, and in-process SQLite checkouts skip r2d2's per-checkout `SELECT 1` validity probe.
- **Runtime sizing.** The Tokio worker and blocking-thread counts are explicit and validated (`CAIRN_RUNTIME_WORKER_THREADS` / `_MAX_BLOCKING_THREADS`); the blocking pool is floored at the combined concurrency the WAL read pool and blob I/O pool demand, so neither can starve the other. Metadata reads acquire an async read-pool permit before `spawn_blocking`, so queued reads do not occupy the shared blocking pool, and in-process SQLite checkouts skip r2d2's per-checkout `SELECT 1` validity probe.

One roadmap item remains unrealized and is documented here for honesty. Concurrent multi-writer execution via the Turso engine's `BEGIN CONCURRENT`/MVCC is blocked by the pinned Turso version, which parses the syntax but exposes no supported way to enable MVCC; it remains a future option gated on a Turso release that surfaces the feature. (A separate second metadata database for the high-churn best-effort tables was deprioritized: under the `synchronous=NORMAL` posture there is no per-commit fsync for a second stream to parallelize, and sharding already gives disjoint buckets independent writers.)

---

Phase 4C extends the isolated packing fixture through exact overwrite/delete, half-dead segment
collection, complete cleanup, survivor/range verification, offline snapshot and fresh restore.
The ordinary CI driver runs tiny versions of this whole pipeline. Only a separately admitted,
complete paired comparison with the predeclared controls may produce a packing threshold
proposal; production object placement and native backup remain unchanged. See
[the packing comparison](storage-packing-measurement-2026-09.md).

The standalone populated-metadata laboratory uses the real canonical FULL Writer and WAL pool.
Its fixed 100-row CLI fixture, including history, delete markers, multipart accounting and fresh
reopen, runs in CI alongside mutation-family and coordinator regressions. Capacity measurements
require a separately admitted 100,000-row hot/distributed comparison with complete Writer stage
and resource evidence; neither the tiny fixture nor raw KV throughput qualifies an engine. See
[the predeclared metadata capacity evaluation](storage-metadata-capacity-2026-09.md).

A qualifying canonical hot-bucket result permits the isolated transactional Fjall comparison.
Both engines use the same trace/runner with a persisted seed recipe, fresh-process arms, exact
quota checks and checked close. The ordinary CI suite includes failed-member rollback, native
journal I/O failure, commit-boundary SIGKILL and wrong-resume-identity fixtures. The adapter is
outside the production workspace and refuses unsupported operations. See
[the conditional comparison contract](storage-metadata-alternative-2026-09.md); no tiny fixture,
process-kill test or isolated gain establishes production migration/backup/power-loss parity.

The required `console-browser` validation job runs `conformance/api_console.py` with browser coverage: API/console authorization, header-signed management-body binding, encrypted console downloads, API-blocked browser downloads, headless CLI/S3 and retired environment rejection. Existing routing, console-session, share and healthcheck harnesses remain required.
