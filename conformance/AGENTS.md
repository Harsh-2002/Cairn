# conformance

End-to-end harnesses that drive a **real `cairn` binary** — bash launcher + (usually) a Python
driver. Unit/property/fuzz tests live next to their sources in each crate; these are the black-box
"does the whole binary behave?" layer. **Almost all of these are CI gates** (`.github/workflows/ci.yml`,
mirrored job-per-script) — editing a script, its asserts, or the behavior it pins can turn the gate
red, so treat a passing local run as load-bearing. Two kinds — keep them distinct.

## e2e / feature (does it work as specified?)
- `run.sh` (+`conformance.py`) — boto3 / real AWS SDK full object lifecycle; the broad smoke gate.
- `listing.sh` (+`.py`) — listing / pagination / versioning (audit B–H): delimiter + CommonPrefixes,
  empty-delimiter, max-keys truncation, the continuation/v1-marker/`start-after` token round-trip
  driven as a real loop, `EncodingType`, delete markers + undelete, version-scoped GET/HEAD/DELETE.
- `multipart.sh` (+`.py`) — full multipart lifecycle via the **low-level** API: out-of-order/undersized
  parts (`InvalidPartOrder`/`EntityTooSmall`), `ListParts`/`ListMultipartUploads` paging, abort/complete
  session-state errors, the `<md5>-<n>` ETag, multipart×versioning. Carries one `known_issue()` (#5).
- `objects.sh` (+`.py`) — payload / headers / range: system-header + `x-amz-meta-*` round-trip,
  CopyObject COPY vs REPLACE directives, response-header overrides, zero-byte objects, range edges
  (416, suffix `bytes=-N`, open `bytes=N-`), URL-encoded / unicode keys, `Content-MD5` `BadDigest`.
- `buckets.sh` (+`.py`) — bucket surface: CreateBucket idempotency + name validation, DeleteBucket
  (`BucketNotEmpty`), HeadBucket, config-subresource PUT→GET→DELETE round-trips with a
  bucket-survives guard after each DELETE (the routing fall-through class), CORS preflight.
- `authz.sh` (+`.py`) — auth / tenancy / credentials: a second identity's tenant isolation,
  `AccessDenied` beats `NoSuchKey`, SigV4 failure codes (`RequestTimeTooSkewed` et al.), presigned-URL
  redeem + expiry rejection. **web console listener ON** (mints the second user via the management API).
- `lifecycle.sh` (+`.py`) — lifecycle scanner **enforcement** (`CAIRN_LIFECYCLE_INTERVAL_SECS=1`):
  an expiration rule actually removes a matching object (polled, no sleep) and leaves a non-match,
  per-bucket scoping, a Disabled rule no-ops, a transition without a configured archive is rejected.
- `archive_restore.py --bin target/debug/cairn` — isolated TLS archive, lost acknowledgement,
  verified `CRNA` exchange, index-row loss, corrupt and missing readbacks, expiry after rule
  removal, quota, second restore and disconnected cold-only backup recovery.
- `checksums.sh` (+`.py`) — modern-SDK flexible-checksum round-trip (ARCH 21.1): PUT/GET/HEAD echo the
  stored `x-amz-checksum-<algo>` (+ `x-amz-checksum-type`) so default-on SDKs validate the transfer;
  CRC32/SHA256 always, CRC32C/CRC64NVME when `botocore[crt]` is installed; Range never echoes.
- `encryption.sh` (+`.py`) — real-SDK SSE object-body conformance (ARCH 27), two boot legs: SSE-KMS +
  SSE-S3 wire echo (PUT/GET/HEAD) + byte-exact GET, mandatory-SSE 400, bucket-default silent encrypt
  (AES256/aws:kms), multipart+SSE incl. UploadPartCopy, cross-policy copy (upgrade/downgrade), and the
  on-disk proofs — committed/staged blobs are VERSION_ENCRYPTED CRNB with the plaintext marker absent,
  a tampered ciphertext byte makes GET fail closed, transparent at-rest (leg 2) advertises nothing.
  Protocol-3 `<uuid>.meta` sidecars are JSON metadata records, not CRNB containers: the helpers
  assert every compressed or encrypted data blob has its sidecar and every plaintext single-part
  data blob ends with the `CRNI` trailer, and that no sidecar leaks object bytes. A completed
  multipart object also has a v2 sidecar (its data file has no inline trailer).
- `share.sh` — object sharing (one-time data-origin bearer URL, capability-free list/get, stable-id
  revoke + durable-session-backed interoperable SigV4 presigned URLs), pure curl. **Control listener
  ON for minting.**
- `rotation.sh` (+`.py`) — master-key rotation lifecycle (#29), sharded.
- `soak.sh` (+`.py`) — two-node replication, byte-identical verify + RSS leak check (boto3);
  any PUT error, replication mismatch, zero verifications or leak-check failure fails it.
  `IDLE=<seconds>` adds a post-write idle phase and gates on the **anonymous** RSS (`RssAnon`)
  delta; total and file-backed RSS are logged separately so SQLite page-cache/mmap warming is not
  reported as a heap leak (default `IDLE=0`, so the 120 s CI run is unchanged). `DURATION=7200
  IDLE=900` is the current gate shape; `DURATION=86400 IDLE=600` remains the long shape. Long runs
  create both nodes under `TMPDIR`: set it to a disk-backed directory, because a 16 GB `/tmp` tmpfs
  fills after about 116k two-node PUTs and turns a memory-gate run into an out-of-space test. For
  the single-node **mixed-feature** soak see `soak_features.sh` below.
- `mesh.sh` (+`.py`) — **5-node FULL mesh** replication (stdlib only): convergence, fan-out latency,
  version-id identity, concurrent same-key, crash resiliency, delete-marker mesh, no-cascade,
  integrity. The driver owns all five node processes and self-tears-down. `mesh.sh [scenario-ids...]`.
- `kill_recovery.py` — **SIGKILL under a live PUT load**, then restart the same store: every
  acknowledged PUT reads back exactly, a completed 10 MiB multipart keeps its full body and
  `?partNumber=1/2`, a lost-response PUT is either exact or absent (never torn), and offline
  `cairn integrity` reports `errors=0`. This is a process crash, not a power loss. Manual; requires
  boto3. **NOT a gate.**
- `crash_consistency.sh` — the F-4 durability property at one crash seam (orphan-blob reclaim).
- `scrub.sh` — integrity scrub, **five arms, one throwaway node each**: corrupt a stored blob on disk
  and assert the background scrub (`CAIRN_SCRUB_INTERVAL_SECS`) flags it
  (`cairn_scrub_corruption_total`) for a **plaintext**, a **transparently at-rest encrypted**
  (`CAIRN_ENCRYPT_AT_REST=true` — the boolean `true`, Figment rejects `1`), a **client SSE-S3**, and a
  **compressed** object, plus an isolated **multipart** object with optional SDK checksums disabled.
  Corruption targets a data blob only: a compressed container can be smaller than its JSON `.meta`
  sidecar, so selecting "largest file" would corrupt a sidecar the scrub never reads.
  The multipart arm proves healthy verification before corruption, then detection through the
  internal SHA-256 with zero composite-ETag skips. The middle two are THE REGRESSION GUARD for the encrypted scrub: the pass
  used to skip any version carrying an `sse_descriptor`, so on an at-rest node it verified 0% of the
  store while logging `scanned=0 corrupt=0 "scrub pass complete"` — indistinguishable from an empty
  store. Every arm also gates the ACCOUNTING: a non-zero `cairn_scrub_objects_total` (no vacuous
  pass) and a zero `cairn_scrub_skipped_total{reason="key_unavailable"}` on a healthy ring.
  Legacy multipart rows without an internal digest or full-object supplementary checksum remain
  counted `{reason="composite_etag"}` skips; the server's unit tests cover that compatibility case.
  Do not soften these assertions back to "reported".
- `object_lock.sh` — Object Lock / WORM across both listeners: immutable creation enablement +
  required versioning; atomic explicit/default PUT, Copy, and multipart state (including
  completion-time default resolution and no source-lock copy); COMPLIANCE/legal hold immutable,
  GOVERNANCE yields only to `s3:BypassGovernanceRetention` + bypass header; management force/prefix
  deletion preserves protected versions while reporting exact partial results. **Control listener
  ON** for the administrator-delete arm.
- `notifications.sh` (+`.py`) — webhook event notifications: local sink, bucket endpoint via the
  management API, assert HMAC-signed S3 event records arrive correctly shaped. **web console listener ON.**
- `sts.sh` (+`.py`) — STS temp creds: mint a scoped session, prove an S3 SDK consumes it
  (`X-Amz-Security-Token`) with exactly the granted access, all else denied. **web console listener ON.**
- `error_pages.sh` — browser error-page content negotiation (ARCH 25.1.1), pure curl: an SDK-shaped
  request keeps the byte-identical `application/xml` `<Error><Code>` document (the invariant every
  other harness's `<Code>` assertions rest on), while only a real browser navigation gets HTML;
  `<img>`/`fetch()` subresources, `text/htmlx`, a bare java `Accept` and HEAD all stay machine-shaped.
- `healthcheck.py` — built-in container probe against real headless nodes on custom IPv4/IPv6
  ports and native TLS. Checks node-lock independence, no local-state creation, wrong-certificate
  refusal, bounded failure while the node is stopped, recovery, and failure after shutdown.
- `console_session.sh` — console httpOnly session-cookie and origin-bound transfer regression (pure
  curl): `cairn_session` authenticates only `/api/v1` on the control listener; both route matrices
  reject cross-plane fall-through; unsafe cookie mutations require the exact control `Origin` while
  explicit Bearer clients remain origin-independent; a browser-shaped CORS preflight + PUT/GET uses
  exact data-origin URLs backed by scoped temporary sessions; object/share responses reject worker
  script fetches and narrow `Service-Worker-Allowed`; logout clears the cookie. **Web console
  listener ON.**
- `backup_restore.sh` — backup/restore/integrity (pure curl, Bearer): `cairn backup`, corrupt then
  `cairn restore` into a FRESH dir → byte-identical, `cairn integrity --repair` drops exactly the
  dangling row. Asserts the manifest-last `manifest.json` + fixed `metadata.sqlite3` snapshot
  layout and parses each synchronous CLI's stdout counts. A completed THREE-PART multipart object
  (two 5 MiB parts + a tail) is snapshotted too: `?partNumber=1/2/3` bytes/content-range/part-count
  and the composite ETag are recorded, `blobs/` must pair a v3 `<uuid>.meta` (`format_version=3`,
  exact layout and BLAKE3 baseline) with its data file, and the restored sidecar must be byte-identical with the parts
  concatenating to the original. A final arm downgrades one restored sidecar to a layout-less v1
  record and removes its row (simulated lost WAL tail): rebuild re-creates the row WITHOUT parts and
  `?partNumber` fails closed (`400 InvalidPart`) while a plain GET still returns the object. Also
  runs stdlib `recovery_state.py`:
  encrypted history/delete markers, ACL/tags/retention/legal hold, active encrypted multipart parts,
  real interrupted replication claims, exact source-to-snapshot table/row fidelity, explicit
  fresh-generation restore transitions and independent quota/live-file/retired-alias checks,
  fail-closed missing-part /
  wrong-key / live-lock / shard checks, and retryable multipart completion after restore.
  Wrong recorded key bindings refuse restore into both fresh and populated targets before
  metadata publication; the target rows/bytes and original snapshot image/manifest stay unchanged. The
  failpoints `crash_multipoint.sh` job runs its `--crash-multipart` exact-claim arm as well.
  The fixed offline baseline arm injects legacy reservation/coarse debt after shutdown and requires
  unknown root lock-like names to block classification without deleting bytes or releasing quota.
  Held startup/repair refuse; a held snapshot restores conservatively, explicit baseline resume
  clears only retired charges, and active encrypted parts/history remain usable. This command-error
  fixture is distinct from process-kill and power-loss evidence.
- `recovery_remote.py` — real Cairn destination and bounded HTTP fault proxy: lose a successful
  initiation/part/abort response, SIGKILL source, compare every snapshot table exactly and validate only specified recovery transitions on restore,
  verify unknown upload-ID incidents versus known-ID cleanup and exact native version redelivery.
  `--cleanup-lease` includes abandoned abort ownership. Requires the v33 streaming sender and runs
  in the backup/restore CI gate; no failpoints build or MinIO download is needed.

## regression / limit (where does it break?)
- `routing.sh` (+`.py`) — **routing fall-through** (audit 2026-07, boto3 + hand-signed raw requests):
  a PRESENT-BUT-INVALID segment must be rejected (400), never collapsed to `None` and re-routed to
  the bucket/root handler — `DELETE /b/<1025-byte key>` destroyed an empty bucket, `GET` of the same
  returned a `ListBucketResult`, `/UPPERCASE` reached ListBuckets. Also pins unhandled
  `?subresource` → 501 (ARCH 13). Asserts exact status codes and that bucket + canary survive.
- `replication_chaos.sh` (+`.py`) — break replication on purpose (target down, source SIGKILL); no loss.
- `crash_multipoint.sh` (+`.py`) — crash at every blob-commit seam (PUT + multipart); reconcile reclaims.
- `concurrency.sh` (+`.py`) — N clients race one key (create / CAS / last-writer), then
  overwrite independent keys. Every acknowledged overwrite must immediately match GET bytes,
  GET ETag and HEAD ETag without an intervening listing or drain.
- `stress.sh` (+`warp`) — the unified **"is it still fast AND stable?"** check to run after a change.
  Parses warp's throughput into a table (peak write/read/mixed obj/s + MiB/s), ramps concurrency to
  prove the server bends-not-breaks past the single-writer ceiling, and samples the **server process**
  every second — RSS, **open fds**, **thread count**, **summed WAL bytes** (shard-aware), **CPU-seconds**
  (and CPU-s/GiB moved) — plus `cairn_writer_queue_depth`, the **HTTP 5xx count**, and the writer's own
  **`cairn_writer_commit_seconds` / `cairn_writer_batch_size`** histograms. The stability gates are
  deliberately **shape/ratio/count** checks (fd·thread·WAL plateau vs monotonic climb; commit tail
  bounded *relative* to the first ramp level; any 5xx
  at all) so they hold on a contended CI runner — absolute obj/s + MiB/s stay **advisory**. Emits a
  PASS/FAIL verdict; `STRESS_OUT=`/`BASELINE=` write/compare a results JSON (schema is additive, so an
  older baseline still compares). Supersedes `warp.sh`+`warp_escalate.sh` (kept as focused tools).
- `stress_encrypted.sh` (+`.py`, `warp`) — the **encrypted-path** stress A/B: the same warp profile
  twice on one box, leg A plaintext vs leg B `CAIRN_ENCRYPT_AT_REST=true` (the boolean **`true`** —
  Figment rejects `1`), so every committed blob is a VERSION_ENCRYPTED CRNB container. Transparent
  at-rest needs no SSE headers, which is why warp can drive both legs unmodified. Read phases straddle
  the 256 KiB small-object threshold (64 KiB + 1 MiB) because an encrypted object is disqualified from
  **both** GET fast paths (sendfile zero-copy and the inline small-object read) and must fall back to
  the streamed read. The `.py` arm (boto3, threads) is the headline gate: byte-exact round-trips under
  concurrency plus the on-disk proof (current-writer CRNB v3 trailer, plaintext marker absent; legacy
  encrypted v2 remains readable) for transparent at-rest, explicit `AES256`, and `aws:kms`. GATES are
  load-independent — correctness, zero op-errors, zero HTTP
  5xx, liveness, absolute RSS/fd/thread/WAL ceilings (same knobs as `stress.sh`), every phase parsing a
  non-zero throughput, and — **on a release build only** — a *catastrophic* collapse floor
  (`ENC_MIN_RATIO_PCT`, default 10%). On a **debug** binary the enc/plain ratio is **advisory, not
  gated**: debug AES-GCM is unoptimized software crypto (release 65–135% of plaintext vs 0.7–34% for
  the same debug build), so gating it would be pure flake and says nothing about the code — CI drives
  the debug artifact, so there the load-independent gates are what protect the encrypted path.
  Throughput ratios, CPU-s/GiB and the RSS/fd deltas between legs are **advisory**; `STRESS_ENC_OUT=`
  writes them as JSON. `SKIP_SSE_ARM=1` is an **operator-requested** warp-only run (still passes); an
  *automatic* skip because boto3 is missing **fails** the run, so a CI box that lost boto3 can't go
  green without ever proving encryption correctness.
- `stress_multipart.sh` (+`.py`, boto3) — the **concurrent multipart write path**, which nothing else
  touches: `multipart.sh` is serial, `encryption.sh` proves one SSE multipart, and the warp harnesses
  never issue a Complete at all. Four scenarios on one hot node. **(1)** N SSE-KMS sessions are
  pre-staged and every `CompleteMultipartUpload` is released from ONE `threading.Barrier` while a
  separate pool runs a steady single-part PUT stream — `assemble` holds one of the 64 blob-**write**
  permits across its serial `assemble_into` loop (a decrypt-then-re-encrypt pass per part) and `stage`
  draws from the SAME pool, so this is the starvation shape. **(2)** one session in that same barrier
  has a staged part corrupted on disk first (flipped ciphertext byte, the `encryption.py` technique):
  its Complete must fail CLOSED with no object committed while every sibling still completes
  byte-exact. **(3)** `ClaimMultipart` complete-vs-abort fired from two threads, and a `RecordPart`
  supersede (part re-uploaded while another part uploads). **(4)** `UploadPartCopy` sessions staged
  concurrently with body sessions, with the staged-part on-disk ciphertext proof. GATES are
  load-independent: byte-exact assemblies + byte-exact background PUTs, zero op errors, exact S3 error
  CODES (`InvalidPart` for a superseded ETag; the race loser from a fixed 4xx set), all-or-nothing
  (never a torn object), the upload id RESOLVED with **no staging orphans**, ordinary PUTs making
  progress AT ALL during the barrier (a count > 0, never a rate), `/healthz` never *stopping*
  (a 60 s per-probe **wedge** timeout — probe latency is load, not signal), the same absolute
  RSS/fd/thread/WAL ceilings as `stress.sh`, and a 5xx counter EQUAL to the driver's declared
  fail-closed budget. Complete wall times and background-PUT throughput with vs without the barrier
  are **advisory** (`STRESS_MP_OUT=` writes the JSON) — CI drives the debug artifact, whose AES-GCM is
  unoptimized. The former **KNOWN GAP** here is now **FIXED and GATED**: when Abort won the race after
  Complete had entered `assemble`, `delete_session` pulled the staged bytes and the loser answered
  500 `InternalError` instead of `NoSuchUpload`. `complete_multipart` now re-checks the session on an
  assemble failure (abort commits its row delete *before* pulling the bytes, so bytes-gone ⇒ row-gone)
  and returns `NoSuchUpload`; scenario 3a hard-gates every loser to a well-formed 4xx. **Coverage boundary:**
  scenario 2 flips a ciphertext BODY byte, which fails inside `assemble` (i.e. *after* `ClaimMultipart`)
  and so deliberately bricks that session; the complementary invariant — a bad **part DEK** is opened
  *before* the claim so the upload stays **retryable** (audit #14) — is covered in-process by
  `wrong_master_key_fails_complete` (`cairn-protocol/tests/protocol_core.rs`), not here, because
  reaching it needs the sealed DEK envelope corrupted in the metadata DB under a live server. Profile is env-tunable
  (`MP_SESSIONS`, `MP_PART_SIZE`, `MP_BG_WORKERS`, `MP_RACE_ROUNDS`, …); the default is ~2 min because
  a real multi-part Complete must pay S3's 5 MiB non-final-part minimum, so 5 MiB is spent only where
  a multi-part assemble is under test and every other part is a small tail.
- `stress_adversarial.sh` (+`.py`, boto3 + raw sockets) — the **REJECTION paths under CONCURRENCY**,
  which nothing else covers: every other limit/abuse probe in this directory is SERIAL (one bad
  `Content-MD5`, one tmpfs fill, one tampered token, one continuation loop on an idle server). Five
  scenarios on one hot node. **(1)** The SigV4 **aws-chunked streaming decoder**
  (`cairn-protocol/src/chunked.rs`, the F-5 component — get it wrong and objects corrupt *silently*):
  one barrier releases valid signed **and** unsigned streaming uploads together with deliberately
  MALFORMED ones — bad chunk signature, truncated stream, chunk length over- **and** under-declared,
  oversized chunk header, non-hex chunk size, missing per-chunk signature. Driven over **raw sockets
  with hand-rolled SigV4**: no SDK will emit malformed framing, and `http.client` loses the response
  when the server rejects mid-body. **(2)** A per-bucket **quota** (set via the management API) and
  `CAIRN_MAX_OBJECT_SIZE` attacked by concurrent PUTs. **(3)** A real **continuation-token loop**
  while other workers PUT/DELETE inside the very prefix being listed. **(4)** **STS** sessions
  minted / used / tampered / **revoked** concurrently. **(5)** Large-fanout **DeleteObjects** mixing
  present, absent, structurally invalid and 3×-duplicated keys. GATES are load-independent: every
  valid stream byte-exact *beside* the malformed ones (a malformed stream must never corrupt a
  concurrent valid one), EXACT `(status, S3 code)` pairs everywhere — never "any 4xx" — with nothing
  committed for a rejected request; stored bytes **never** exceeding the quota **and** the admitted
  count exactly `quota/size` (a race that let one extra write through fails even when the sum still
  fits), every quota rejection exactly `507 InsufficientStorage`, every oversized PUT exactly
  `400 EntityTooLarge`, and a cleared quota re-admitting writes; every listing pass terminating
  inside a bound derived from the **keyspace** (the churn workers cycle a FIXED key ring, so the
  bound is load-independent), with no duplicate key, strictly increasing keys, every token accepted
  and every key that existed for the whole pass returned; a session refused with exactly
  `AccessDenied` / `SignatureDoesNotMatch` (tampered) / `InvalidArgument` (no token) /
  `InvalidAccessKeyId` (revoked, with `CAIRN_AUTH_CACHE_TTL_SECS=0` pinned so revocation is not a
  race); an exact per-key delete split (an **absent** key is a SUCCESS — S3's delete is idempotent)
  with the one invalid key the only `InvalidArgument` and a control namespace intact and byte-exact;
  `/healthz` never *stopping* (60 s wedge timeout); the `stress.sh` RSS/fd/thread/WAL ceilings **plus
  a sampler-read-nothing gate** (a column reading zero all run FAILS — a zero peak passes every
  ceiling); and a 5xx counter EQUAL to the declared budget. **web console listener ON**; the launcher pins
  `CAIRN_MAX_OBJECT_SIZE` (it is under test) and `CAIRN_REQUEST_TIMEOUT_SECS=600`. The four aws-chunked
  framing malformations that once answered **500** (under-declared chunk length, oversized chunk header,
  non-hex chunk size, missing per-chunk signature) are now **FIXED and GATED at exactly `(400,
  InvalidArgument)`**: the decoder classifies each framing `DecodeError` as `BodyError::Malformed`
  (→ 400) and `SizeExceeded` as `BodyError::TooLarge` (→ 413), instead of the old blanket
  `Body(Transport(..)) → other => Error::Internal` (`cairn-types/src/error.rs`). Their `gap` is now
  `None`, so any answer other than the exact 4xx FAILS the run. The pin/`gap` mechanism remains for any
  future deviation. The one legitimately-declared 5xx is `507`, S3's quota answer, which lives in the
  5xx range. Profile is env-tunable
  (`ADV_CHUNK_ROUNDS`, `ADV_PAGE_KEYS`, `ADV_DEL_PRESENT`, …), every knob that could empty a loop is
  validated at startup, and `STRESS_ADV_OUT=` writes the advisory JSON.
- `stress_replication.sh` (+`.py`, boto3) — **replication under SUSTAINED LOAD across a MASTER-KEY
  boundary**, the gap `soak.sh` leaves (plaintext only, one fixed 64 KiB body, source RSS the only
  signal) and `mesh.sh` leaves (distinct keys, but a handful of objects per scenario, not a load).
  TWO nodes, **different master keys** (derived per node from a label, the `mesh.py` technique), wired
  through the **`CAIRN_REPLICATION_ENDPOINT` config path**. Environment and management replication
  endpoints share the SSRF guard, so this loopback topology explicitly sets
  `CAIRN_ALLOW_INTERNAL_ENDPOINTS=true`; the source's web console listener is on
  only so the driver can read `GET /api/v1/replication/summary` (exact outbox counts + true lag). The
  target runs `CAIRN_ENCRYPT_AT_REST=true`, so it re-seals every replica under **its own** key. A
  fixed-size worker pool holds a **CONSTANT** source workload — single-part PUTs, version churn,
  delete markers (both on already-versioned keys and on write-once **tomb** keys), real ≥ 5 MiB
  multipart Completes — plus an SSE-S3/`aws:kms` arm; both nodes are sampled every second.
  **GATED** (all load-independent): every version on **both legs** — plaintext *and* SSE-encrypted —
  read back **from the TARGET by the SOURCE's version id** is BYTE-EXACT — the headline, and only possible if the source decrypted to
  logical bytes and the target re-sealed under its own ring; no replica ever carries **wrong bytes**;
  version-id identity incl. whole-**set** equality for a churn key; every delete marker present on
  the target with the same id and every tombstoned key answering **exactly `404 NoSuchKey`**; the
  **on-disk proof** — target blobs are `VERSION_ENCRYPTED` CRNB with the plaintext marker absent
  while the matching **source** blobs are plain and *do* carry it; the **OUTBOX DRAINING** to 0 after
  writes stop, bounded, with a **no-progress stall** detector (the load-independent way to state "the
  backlog is not growing without bound" — the in-run depth is advisory, since source and target share
  one box); zero driver errors; `/healthz` never *stopping* on either node (60 s **wedge** timeout);
  both alive; per-node 5xx EQUAL to the declared budget (0 — the one deliberate rejection here is a
  400); per-node RSS/fd/thread/WAL **ceilings** (same knobs as `stress.sh`) plus a
  **sampler-read-nothing** gate, because a zero peak would pass its ceiling for free. Convergence-
  latency percentiles, replication throughput, the outbox-depth series, peak lag and per-node CPU/RSS
  are **advisory** (`STRESS_REPL_OUT=` writes the JSON); every knob that could empty a loop
  (`REPL_SECS`, `REPL_WORKERS`, `REPL_MP_PART`, `REPL_SSE_EVERY`, …) is validated at startup. The
  launcher **pins** `CAIRN_REQUEST_TIMEOUT_SECS=600` (so a slow runner cannot manufacture a 503) and
  pre-flights all three ports (a stale cairn answering `/healthz` would otherwise make the run
  silently measure someone else's process). **The SSE arm is THE REGRESSION GUARD for the DEK fix** and is
  gated exactly like the plaintext leg. It was written while `ReplicationEngine::put_object` opened
  the source blob with `BlobStore::open` — **with no DEK** — so an SSE-encrypted source version
  shipped raw **ciphertext**: a **single-part** one was refused `400 BadDigest` at the destination
  and, a 4xx being terminal, **never replicated at all**, while a **multipart-completed** one carries
  a composite `<md5>-<n>` ETag the destination cannot MD5-verify, so it was **ACCEPTED** and the
  replica was right-sized, `200`-answering **garbage** (silent corruption). The engine now resolves
  `row.sse_descriptor` via `cairn_types::sse::open_dek` and reads through `open_with_dek`; nothing
  else in CI would catch a regression, so do **not** soften this arm back to "reported". Because
  replication now ships **decrypted** bodies, the launcher must set
  `CAIRN_REPLICATION_ALLOW_PLAINTEXT_SSE_OVER_HTTP=true` (the two nodes talk over loopback `http://`,
  and a client-encrypted object is otherwise refused on a plaintext endpoint) — it does.
- `soak_features.sh` (+`.py`, boto3) — the **mixed-FEATURE soak**, and **the harness where
  constant-load LEAK DETECTION lives**. Everything else either exercises one feature functionally or
  RAMPS load; `soak.sh` is long-running but is two-node replication only (plaintext, one bucket, a
  fixed 64 KiB body, source RSS the only signal). This one holds a **fixed-size worker pool** busy
  for `SOAK_SECS` (default 180 s, env-tunable to a deep run) against ONE node, so **offered load
  never drifts** — which is precisely what makes a steady-state climb gateable here and deliberately
  *not* in `stress.sh` (which ramps 4→64, where a climb only means more load was offered). The mix
  runs concurrently and continuously: SSE-S3 + `aws:kms` single-part churn; a **versioned** bucket
  accumulating per-version DEKs, delete markers and version-scoped deletes; **composite-checksum**
  multipart (`CRC32`/`COMPOSITE`) completed AND deliberately aborted, plus sessions **abandoned** for
  the background sweeper; an **object-lock** bucket whose GOVERNANCE-locked versions are attacked with
  deletes all run; **STS** session credentials minted on a cadence that drive a slice of the traffic;
  and a **1 s lifecycle** scanner with an expiring prefix plus a control prefix it must never touch.
  Workers own private key namespaces (`w<N>/…`) so a self-inflicted 404 can never fire the
  zero-errors gate. Samples every second: RSS, fds, threads, summed WAL (shard-aware), CPU ticks,
  and — every `SOAK_HEAVY_EVERY` ticks — `.staging` bytes and the `session_credentials` row count.
  `VmRSS`, `RssAnon`, `RssFile` and `RssShmem` must agree in each Linux process sample.
  With `SOAK_OUT` set, `SOAK_IDLE_SECS=120` adds six consecutive workload slices
  and thirteen idle samples through the two-minute mark. The idle period follows
  terminal cleanup and never contributes to the load thresholds.
  Report anonymous, file-backed and shared memory separately; keep the original total-RSS
  thresholds so a component breakdown cannot turn a failed soak into a passing one.
  **GATED, correctness:** zero operation errors, every sampled read byte-exact, WORM unbroken for the
  whole soak, the lifecycle control prefix never touched (and expirations actually observed), a
  tampered session token refused on **every** mint, every completed/aborted upload retiring its
  staging directory and exact cleanup/quota debt within 30 seconds of its response, `/healthz`
  never *stopping* (60 s per-probe **wedge** timeout — latency is load, not signal), server alive, and
  a 5xx counter EQUAL to the declared budget, which for this mix is exactly **zero** (every
  deliberate rejection here is a 4xx). **GATED, leak shape:** RSS and fd use the middle-third vs
  last-third mean window (each requiring BOTH a % growth AND a meaningful absolute delta so a +4 fd
  wobble cannot fail a run). `soak_fds.py` samples open descriptors every 20 ms during
  load, independent of the slower resource scrape. Each third needs ≥80% coverage and no
  observation gap may exceed one second. Use the denser means for the FD growth gate,
  report the sparse means separately and gate the higher peak. `test_soak_fds.py` checks
  burst aliasing, sustained growth and missing evidence before launch.
  Threads, staging bytes and WAL bytes must **plateau** — asserted as
  *last-third minimum vs middle-third maximum* — because a healthy sawtooth comes back down and
  tokio's blocking pool warms lazily; the absolute ceilings still catch a runaway. **GATED,
  ceilings:** the same RSS/fd/thread/WAL knobs and defaults as `stress.sh`. The launcher pins `CAIRN_WAL_CHECKPOINT_INTERVAL_SECS=15` (the 300 s default is
  longer than a CI soak, which would make the WAL climb by *configuration* and the gate unsound) and
  `CAIRN_REQUEST_TIMEOUT_SECS=600` (so a slow runner cannot manufacture a 503). Two assertions need a
  long run and report as **explicitly SKIPPED** rather than silently passing when it is too short:
  the multipart **sweeper** reclaiming abandoned sessions (needs the run to outlast
  `CAIRN_MULTIPART_UPLOAD_LIFETIME_SECS`; it *does* gate at the 180 s default) and an **expired**
  session credential being refused (the server's floor for a session is 900 s, ARCH 14, so it needs
  `SOAK_SECS` > ~930). The `session_credentials` row count is sampled and **reported, never gated**,
  for the same reason: on a sub-900 s soak a rising row count is *correct*. Everything rate-shaped —
  ops/s, Complete wall times, CPU-s/GiB, expirations observed — is advisory (CI drives the debug
  artifact); `SOAK_OUT=` writes it all as JSON. The independent cleanup observer retains at most
  1024 pending session IDs, probes 64 at a time, and fails on overflow, overdue debt, unsupported
  schema, or inconsistent bucket/principal quota totals. It never idles a load worker. Its final
  drain preserves original deadlines and is excluded from the leak samples by a workload-stop
  marker. `test_soak_cleanup.py` exercises this verifier deterministically before the launcher
  starts the server.
- `warp.sh` — the MinIO `warp` macro benchmark (get/put/mixed); downloads `warp` once. Gates on errors.
- `replication_large.sh` (+`.py`) — real 2 GiB + 17 and 5 GiB + 17 logical-byte replication to
  native Cairn and a SHA-pinned MinIO binary. Multipart source generation and all download hashing
  use bounded MiB chunks that differ at every offset; source compression is asserted. Native version
  identity, generic S3 at-least-once semantics, empty healthy upload journals, no remote MPUs and
  a 512 MiB source RSS ceiling are gates. JSON reports size/hash/version/time/RSS evidence. Use an
  optimized binary; `--smoke` is only a 65 MiB wiring check. `LARGE_ENCRYPT=true` covers encrypted
  source/receiver staging; the existing release-build benchmark CI job runs that full-size arm.
  Allow at least 16 GiB working space for native multipart staging plus MinIO replicas. Crash/debt coverage is
  tracked separately in Phase 4C; this harness covers healthy delivery, not real AWS credentials.
- `replication_perf.sh` (+`.py`) — **controlled two-node replication throughput benchmark**, not a
  gate. A target and source on 127.0.0.1, `replbench` with an enabled rule against `ctrlbench` with
  none (both versioned), and Warp `put` in interleaved control/replicated pairs at 1 MiB/c16 and
  64 MiB/c4 — the two shapes are never pooled. Per arm it records exact source PUT counts, shipped
  bytes/objects from the replication counters, live 0.5 s lag/queue samples (the `/metrics` gauges
  only move on the 15 s tick), source/target CPU, drain time and a byte-for-byte + version-id
  sample check. It pins FULL metadata durability, takes the host-wide benchmark lock, keeps both
  stores on `/var/tmp` (XFS) and cleans them on success. `--workers` (default 4) sets
  `CAIRN_REPLICATION_WORKER_CONCURRENCY` for worker-count sweeps (docs §16.4). Offline checks:
  `test_replication_perf.py` (run from `conformance/`). Results and limits:
  `../docs/benchmarks.md` §16.
- `bench_compare.sh` — **Cairn vs MinIO head-to-head**: boots Cairn AND a pinned MinIO server on one
  host and drives warp against each side-by-side (PUT/GET/STAT/DELETE/LIST/MIXED). Manual only; it is
  not wired into CI. **Report-not-gate**: the signal is the Cairn/MinIO ratio, and it fails ONLY on
  warp operation errors (not on who is faster), because throughput variance is large. Parses the
  MEASURED op, not warp's prepare-PUT.
- `delete_single_key.py` — **exact single-key DELETE comparison vs RustFS**, separate from the Warp
  `delete_4k` bulk ratio: a fresh store per arm, an exact 12,000 × 4 KiB pool, exactly one signed S3
  DELETE per key at 16-way concurrency, exact 200/204 + 404 spot checks, and a bounded `list-type=2`
  assertion that the bucket is empty. Records client CPU and per-pair ratios. Cairn pins FULL
  metadata durability; RustFS 1.0.0/1.0.1 `strict` is **write-path only** — its unversioned DELETE
  path is not fsynced — so that ratio is as-configured, not equal-durability. RustFS 1.0.2+ journals
  the delete under strict; the 1.0.4 arm measured 16.53x in Cairn's favour. Name the version. **NOT a
  gate.**
- `delete_versioned_single_key.py` — **the durability-equivalent single-key DELETE arm**: the same
  fresh-store/12,000 × 4 KiB/c16 shape, but versioning is enabled first, so every DELETE creates a
  delete marker and RustFS strict commits the marker `xl.meta`. Gates on `x-amz-delete-marker: true`
  for every DELETE, 404 + marker header on sampled HEADs, an empty current listing, a fully paged
  `?versions` audit (12,000 versions + 12,000 markers over the exact key set), and RustFS's strict
  readback. RustFS 1.0.4 measured 32.49x in Cairn's favour (26/s vs ~850/s); the 1.0.0 arm was
  3.55-5.17x. Reuses `delete_single_key.py`'s SigV4 driver; never pooled with the unversioned or bulk
  ratios. **NOT a gate.**
- `upgrade_drill.py` — **published-release to current-schema upgrade and snapshot rollback**: runs
  the latest published release, writes plaintext/SSE-S3/multipart objects plus a GOVERNANCE-retained,
  legal-held object, snapshots the data directory, starts the current binary, asserts schema v44 or later and
  protocol 3, the clustered `object_versions` shape (`WITHOUT ROWID`, id index present, partial
  `latest_cover` absent), zero `foreign_key_check` violations, the exact Object Lock retention and
  legal-hold rows, and that the integrity baselines the old binary wrote are preserved exactly;
  reads every old object byte-for-byte (a legacy multipart part read fails closed), writes a new
  v3/BLAKE3 multipart, asserts the old binary refuses the upgraded database when the schema or
  protocol advanced, and restores the snapshot so the old binary can read again. The release has no
  pinned tag (the release workflow retires older releases): it is the latest published release, and the
  legacy-only checks run only when that release is older than the binary under test. The v39
  `v2026.09.13` to v44 run is recorded in `docs/upgrade-rollback.md`. Runs in `validate.yml` (full
  profile); manual invocation still works with `--old-bin` and `--new-bin`. **Gate.**
- `delete_single_key_cairn.py` — **Cairn-only writer attribution** for the unversioned single-key
  shape: it imports `delete_single_key.py`'s client unchanged and additionally scrapes `/metrics`
  one full store-metrics tick apart on both sides of the scored window, so the writer's stage rings
  (admission/queue/begin/apply/commit/checkpoint), commit seconds, batch size, process I/O and load
  average describe the delete window only. Reports the stage split; never an engine ratio.
  **NOT a gate.** Offline checks: `test_delete_single_key_cairn.py`.
- `multipart_complete.py` — **completion-inclusive multipart comparison vs RustFS**, separate from
  the Warp `multipart_put_5m` `PUTPART` row (which counts 5 MiB part operations, one tenth of the
  completed-object rate). A fresh strict store per arm, one unscored warm-up, an exact scored
  object count (40 × 10 × 5 MiB by default), four object workers with 4-way part concurrency and no
  cross-object pipelining beyond them: `CreateMultipartUpload` → parts → synchronous
  `CompleteMultipartUpload` per object. Records completed objects/s, parts/s, object-cycle and
  completion p50/p90/p99, per-part p50, completion share, client CPU and (Cairn) the block
  multipart stage means. Gates on an exact completion count, the locally derived composite ETag,
  a full-object GET plus one rotating `?partNumber` byte check on **every** completed object, an
  exact bounded listing, and RustFS's strict readback. **NOT a gate.** Offline checks:
  `test_multipart_complete.py`.
- `warp_escalate.sh` — ramp warp concurrency to the single-writer ceiling; alive + zero errors.
- `blob_limits.sh` (+`.py`) — out-of-space 507 on a small tmpfs, huge object, many objects paginated.
- `load_profile.sh` (+`.py`) — throughput methodology, **NOT a gate**; see `../docs/benchmarks.md`.
- `observability.py --bin target/debug/cairn` — exercise the text and JSON logs and scrape
  `/metrics` on a private fixture. Run with `--fast` for the Linux `fast-io` build. Verify
  request ID correlation, redaction, response status and body/fast-stream accounting. After
  graceful shutdown check the Writer's persisted request history for query operations, early
  rejections versus timeouts, and successful versus failed bucket deletion.
- `sendfile_keepalive.sh` — Python 3 pooled HTTP/1.1 and native HTTPS checks for a Linux `fast-io`
  build. Verify response bytes, TCP reuse across non-GET handoff, client-directed close and
  per-transport counters. Set
  `REQUIRE_KTLS=1` on a capable host to require actual encrypted file transfers.
- `sendfile_bench.sh` — `fast-io` plaintext sendfile A/B (CPU/GiB + engage rate); **NOT a gate.**
- `goal_compare.py` — manual two-pair, ten-workload comparison against pinned RustFS and Warp.
  `--dry-run` prints the plan. Uses the host benchmark lock internally. Resume only with matching
  identities and limits. Compare strict settings and effective bucket state, not just version labels.
- `check_readiness.py` — offline consistency check for the six promotion decisions and retained
  benchmark inputs. Run it after updating performance evidence or the master tracker. Never
  interpret evidence-check success as a release verdict.
- `goal_reads.py` — manual fixed-rate, alternating direct HTTP, native TLS and Caddy comparisons.
  `--suite plain-stages` adds a plaintext fast-stream arm at the same payload size
  as the ordinary and sendfile arms. Compare with `--suite native` to isolate
  dispatch from transport costs. Per-process user/system ticks sum to the scored
  CPU total. Unavailable process I/O is null; it is not evidence of zero syscalls.
  `--equal-cpu --suite native --pairs 5 --netns-accounting --require-http11-alpn`
  is a separate 1 MiB throughput screen. It runs a rustls A/A pair, then five
  alternating triplets. Each 60 s arm targets 10% of one CPU by pacing against
  the server's process clock. Pass `--equal-cpu-client-cgroup` and
  `--equal-cpu-server-cgroup` with separate, uncapped sibling cgroup-v2 leaves.
  The first must already contain only the driver; the second starts empty.
  Reserve disjoint physical CPUs. The scorer still uses process ticks, rejecting
  ambiguous 10 s boundaries. Run `python3 -B -m unittest discover -s conformance
  -p 'test_goal_equal_cpu.py'` for the pacing and isolation controls.
  Use a private network namespace and the host benchmark lock. Include Caddy in CPU/GiB; reject
  unsupported transport, unmatched rate and undersampled results. Use `--object-mib 8` for
  the distinct large-transfer workload. Never pool it with default 1 MiB or 4 KiB controls.
  See `docs/io-archive-goal.md`.
- `goal_tls.py --bin target/debug/cairn` — certificate rotation during an active transfer,
  interrupted handshake, aborted download and AES fallback on a `fast-io` build. Use
  `--require-ktls` on a qualified kernel to prevent fallback counting as engagement.
- `goal_handshakes.py` — fresh-connection A/A and alternating TLS diagnostics in a
  private namespace. Default runs require negotiated HTTP/1.1. `--allow-no-alpn`
  is for historical diagnostics only and must not qualify negotiated handshakes.
- `goal_transfer_pressure.py` — hold four blob-read slots with stalled readers, verify
  readiness and bounded shedding, reset them and check healthy recovery. `--require-ktls`
  exercises real kernel file sends in addition to plaintext. `kernel_tls_guest.sh` boots
  an offline guest in the disposable Debian RDMA test environment.
- `goal_cold.py` — manual Linux page-cache screen with four private fixtures. Set `TMPDIR`
  to a disk-backed directory. Every timed request needs zero resident bytes from `fincore`.
- `goal_writes.py` — manual same-revision release builds, default vs `cairn-blob/io-uring`
  alone. Check the payload budget with `--dry-run` before launching the five-pair matrix.
  `--profile attribution --pairs 2` isolates sampled 1 MiB write stages; it excludes
  warm-up and exporter waits from timing and rejects missing or interrupted samples.
  Both manual drivers acquire the host performance lock internally.
- `goal_ring_pressure.py --bin <ring-build> --work-dir <scratch>` — real Linux ring
  admission and cancellation. Occupy every slot with incomplete signed PUTs, retain
  responsive GETs and readiness, then require cleanup and a successful next publication.
  The driver refuses fallback to a blocking writer and holds the performance lock.
- `goal_mixed.py` — manual closed-loop c1 guard for alternating PUT, GET, HEAD and GET.
  One short control pair and two full alternating pairs; use disk-backed `TMPDIR`.
- `goal_archive_peer.py --bin <binary> --sha256 <digest> --output <new-report>` —
  two actual Cairn nodes on separate loopback ports with private, disposable roots.
  Prove that replacing the destination's current version does not redirect restore,
  and that a self-contained cold backup survives a disconnected recovery. Use the
  synthetic provider fixtures for faults that cannot be injected into a real peer.
- `goal_archive_queue.py --bin target/debug/cairn` — private retry drill with 16 distinct
  versions, corrupt responses, SIGKILL, restart and byte-verified queue drain. Like the mixed
  guard, this acquires the performance lock itself.
- `goal_archive_pressure.py --bin target/debug/cairn` — crosses a 256-entry archive scan
  page with a provider outage, lost replies, SIGKILL, foreground traffic, exact versions,
  resource observations and quota verification. `--smoke` is a small CI check only.
- `goal_archive_races.py --bin target/debug/cairn` — hold a pinned GET open while deleting
  and recreating a bucket during transition or restore, or adding a due expiration tag.
  Verify version identity and access after restart.
- `goal_archive_crash.py --bin target/debug/cairn` — requires a `failpoints` build. Pauses
  on locked inodes around each archive rename, races a versioning change against eviction,
  sends SIGKILL and verifies recovery from the durable receipt. Separate process exits after
  both directory barriers, after restore publication and after expiry reclamation verify both
  receipt copies before restart, wrong-version rejection and disconnected reads.
- `goal_control.py` — separate Cairn A/A, A/B and B/A matrix for the exact builds. Use
  the same constrained namespace and driver as `goal_compare.py`, a new private root and
  trusted hashes. Its controls never contribute scores to the competitor table.
- `goal_stability.py` — manual XFS control for unversioned 4 KiB PUT c8 and 100-key
  DeleteObjects c4 on default builds. Use `--baseline`, `--candidate`, `--work-dir`
  and a fresh `--output`; `--smoke` skips the 15-second Writer metrics refresh waits.
  The full run verifies 2,000 objects per arm and holds the host performance lock.
- [`rdma/`](rdma/README.md) — two isolated Linux guests with Software RoCE and synthetic
  prefix-cache blocks. Run cache unit tests in CI and the privileged virtual network lab in a
  disposable VM. Never advertise a loopback HTTP run as a verbs or hardware result.

## Notes
- `storage_lab/` is the bounded storage-evolution laboratory: standalone Rust workspace + Python
  coordinator with persistent runtime/space accounting and owned process groups. Its README is the
  entry point. `run.sh fanout` compares raw namespace publication and actual BlobStore traversal
  under predeclared paired gates; partial workload matrices cannot select fanout.
  The isolated `cairn-packing-lab` binary models immutable files/segments, bounded publication
  ownership and an independent FULL SQLite actor. Its small `LAB_TEST_PACKING_DRIVER` fixture
  runs in normal CI; `run.sh packing` is a charged single-arm diagnostic, not an adoption gate.
  See `docs/storage-packing-2026-09.md` for its boundary and remaining collection/restore gates.
  Use one campaign ledger across phases; fixed correctness fixtures run in CI, while
  actual measurements require an explicit prebuilt binary and owned `/SSD` root. Do not run older
  unconstrained drivers as a substitute or infer performance from the correctness fixtures.
  `analyze.py` and `summarize.py` charge profile decoding/reduction to the same ledger. Keep
  missing metrics and timing-sample loss visible; allow a profiled target to exit and its wrapper
  to flush before group teardown. Phase heap alignment excludes adjacent load/teardown boundaries.
- Invoke as `BIN=target/debug/cairn PY=python3 bash conformance/<name>.sh` (the CI form). Most
  default `BIN` to `$ROOT/target/debug/cairn`, so they run from any cwd; a few (`run`, `share`,
  `rotation`, `concurrency`, `warp*`) want `target/debug/cairn` relative to the repo root.
- The bash launcher is thin: `mktemp -d` data dir, `CAIRN_CONSOLE_ADDR=off` unless the script needs the
  console, `bootstrap`, `serve`, poll `/healthz`, cleanup via `trap`. **A running server needs the
  dev sandbox disabled** (it binds listen sockets). Default config is env-only (ARCH 28) — these set
  `CAIRN_*` directly; mirror that, never invent a config file.
- Python drivers that **restart** the server (rotation, replication_chaos, crash_multipoint,
  blob_limits, mesh) own the process lifecycle themselves; the bash launcher just hands them the env.
- Needs: boto3 (`run`, `soak`, `soak_features`, `stress_adversarial`, `stress_replication`,
  `replication_chaos`); passwordless sudo (`blob_limits`, for a tmpfs —
  CI runners have it); a `--features failpoints` build for the `crash_*` seams (`FAILPOINTS=...`); a
  `--features fast-io` Linux build for `sendfile_*` (else they SKIP); `warp`/`go` for `warp*`.
- Prefer asserting on synchronous CLI stdout or a metric/poll loop over `sleep` — the no-sleep
  harnesses are deliberately deterministic; don't add timing flake.
- **Every correctness harness runs in the full CI profile** on code/build/dependency PRs.
  Documentation-only PRs use a lightweight profile. Main pushes verify matching PR evidence or
  run fresh full validation when that evidence is unavailable (ARCH 31.7); running locally is only a dev convenience. `mesh.sh` (5-node) and
  `sts_xml.sh` (STS XML surface) are now CI-gated jobs like the rest; `mesh` needs the internal-endpoint
  escape hatch (`CAIRN_ALLOW_INTERNAL_ENDPOINTS=true`, set by `mesh.py`) because it wires targets
  through the management API (SSRF-guarded), unlike `soak`'s config-endpoint path. The remaining
  non-gated items are pure **benchmarks/measurement tools** (`warp.sh`, `warp_escalate.sh`,
  `load_profile.sh`, `sendfile_bench.sh`, `delete_single_key.py`,
  `delete_versioned_single_key.py`, `delete_single_key_cairn.py`, `multipart_complete.py`,
  `upgrade_drill.py`, `replication_perf.py`) whose gating signal is already covered by the CI
  correctness jobs; run them by hand for numbers.
- Spec: replication ARCH 20, durability/storage `docs/storage-durability.md` 8–10, blob limits ARCH 9,
  testing/conformance/perf `docs/testing-performance.md` 29–30. Build/gate: root `../AGENTS.md`.

Protocol-2 crash recovery can reclaim through exact journals before the full scan. Crash harnesses
must verify retired alias absence and empty recovered intent/debt rather than require the scan's
orphan counter to include journal work. Terminal multipart HTTP success precedes deferred cleanup;
the focused stress harness uses a one-second sweep and bounded disk/debt/quota polling.

`api_console.py` covers native/console management, signed payload binding, forced-download shares and headless CLI/S3. With `BROWSER=1` it invokes the Chrome console harness, including blocked-API share downloads and active HTML/SVG refusal. The `console-browser` full-profile job gates this coverage. All launchers use `CAIRN_API_ADDR` and `CAIRN_CONSOLE_ADDR`.
