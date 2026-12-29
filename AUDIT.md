# AUDIT.md — security & architecture review playbook

**This is a living, reusable document.** It is not a one-off review report — it is the process an
agent (or human) follows every time Cairn gets a security/architecture audit, and it accumulates a
history at the bottom so the next run builds on the last one instead of re-discovering it. If you run
an audit using this doc, you are expected to **update it**: correct anything that's gone stale, append
your run to the Audit History table, and fold any newly-learned "known state" facts into the Ground
Truth section below.

Do not treat anything in this file as a substitute for reading the actual code. Where this file
describes current behavior, it was true as of the date attached to that claim — **verify it's still
true before relying on it**, the same way you'd distrust a stale comment.

---

## 1. Orientation — read before anything else

1. `AGENTS.md` (repo root) — project map, build/test gate, crate layout, invariants.
2. `CONTRACT.md` — the hard architectural ceilings (single-node, one SQLite writer, env-only config,
   append-only schema, fail-closed crypto, etc). A finding that requires *crossing* a ceiling to fix is
   a recommendation for a human decision, not something to patch around.
3. `docs/security-errors.md` (ARCH 25, 27) — the existing error model and threat model. Don't restate
   what's already documented there as a "finding" — confirm the code still matches the doc; flag it
   only if it's *drifted*.
4. `SECURITY.md` — disclosure policy and the release-signing/verification story.
5. Whichever of `docs/auth.md`, `docs/storage-durability.md`, `docs/replication.md`,
   `docs/control-plane.md`, `docs/scaling-limits.md` matches the area you're deep-diving.
6. The per-crate `AGENTS.md` for every crate you touch (e.g. `crates/cairn-meta/AGENTS.md`,
   `crates/cairn-server/AGENTS.md`) — folder-scoped constraints not repeated at the root.

## 2. Context

Cairn is a self-hosted, S3-compatible object storage server written in Rust, single-node by design.
Object bytes are plain files on disk; all metadata (buckets, objects, ACLs, policies, credentials,
lifecycle rules) lives in an embedded SQLite database behind one group-committing `Writer`. Two
listeners: an API port (S3, native administration, STS) and a console port (browser administration
and forced-download public shares). Auth is SigV4 (header +
streaming-chunked) and Bearer tokens, plus STS-style AssumeRole/GetSessionToken for short-lived scoped
credentials. Secrets at rest are sealed with an AES-256-GCM master key (rotatable via a key ring). It
supports per-bucket SSE-S3, `CAIRN_ENCRYPT_AT_REST`, SSE-KMS (label-only, not real per-tenant
isolation — documented, not a gap), bucket policies/ACLs/Block-Public-Access, Object Lock (WORM), async
cross-node/S3 replication, webhook notifications, and Prometheus metrics.

**This codebase has already been through multiple rounds of adversarial review.** Don't assume any of
it still holds — verify fresh — but the highest-value use of a new audit run is (a) catching
regressions in previously-hardened areas, or (b) covering surface that's newer or was never in scope
before. See Section 5 Ground Truth for what's already known, and check the Audit History (Section 8) for what the
last run already covered.

**Framing:** this is an authorized internal review of our own codebase for defensive hardening — not
adversarial reconnaissance against a third party.

## 3. Constraints

- Do not cut a release, push to `main`, force-push, or edit `CONTRACT.md`. If a fix requires crossing a
  ceiling in `CONTRACT.md`, stop and report it as a decision for a human.
- Read `docs/` before deciding something is a bug — several "gaps" are documented, deliberate v1
  limitations (SSE-KMS label-only, single-node topology, trusted-host Object Lock enforcement). Do not
  flag documented, in-scope design decisions as findings; focus on gaps *within* the stated scope.
- Every proposed fix needs a regression test in the owning crate, and the full gate must stay green:
  `cargo fmt --all --check && cargo clippy --workspace --all-targets --all-features -- -D warnings &&
  cargo nextest run --workspace`.
- Filing a GitHub issue is a visible, shared-state action (see Section 6) — don't mass-file without a
  confirmation step unless the invoking session was explicitly told to auto-file.

## 4. Review scope

For each area: read the real code, not the doc, and not the class/function name. Every finding needs a
file:line, the attacker-reachable trigger, and the actual impact — no finding without a reproduction
path or a precise explanation of why it's reachable.

### 4.1 Authentication & credential handling
- SigV4: canonical request construction, clock-skew window, replay protection, constant-time signature
  comparison. Streaming-chunked SigV4 — chunk-boundary bypass, length-mismatch handling.
- Bearer token validation — format, expiry, revocation.
- STS AssumeRole/GetSessionToken — session token entropy, expiry enforcement, whether a temp credential
  can exceed its granted policy's scope.
- Master key handling — `CAIRN_MASTER_KEY` in memory, zeroization on drop, whether it or derived keys
  ever surface in logs, `/metrics`, error responses, or panics. **Ground truth (2026-07-29):**
  `crates/cairn-crypto` holds key material in `zeroize::Zeroizing` and scrubs on drop (`system_crypto.rs`
  lines 132, 144, 273) — confirm this still holds, and that nothing introduced since bypasses it.
- Master-key-ring rotation — old-key retention window, atomicity against concurrent secret access.
- Root credential handling (`CAIRN_ROOT_ACCESS_KEY`/`SECRET_KEY`) and the documented dev default —
  confirm it's rejected or loudly warned on outside dev.
- **`install.sh` secret handling — resolved 2026-11-05.** The installer writes the generated secret
  to `/etc/cairn/cairn.env` (or the Docker `.env`) under `umask 077` and `chmod 0600`, and prints only
  the access key and the file path (`install.sh:255`, `:383-400`, `:602-607`). Re-check if the
  delivery path changes; the secret must never return to stdout.

### 4.2 Authorization
- Bucket policy engine — Allow/Deny precedence, wildcard/condition matching, default-deny fallthrough,
  any parse-error path that fails open.
- ACL + Object Ownership interaction — confirm no path grants unintended public access.
- Block Public Access — checked on every relevant path (PUT bucket policy, PUT ACL, presigned URL
  generation), not just one entry point.
- Presigned URL generation/validation — expiry enforcement, scope binding (bucket/key/method), reuse.
- Version-scoped authorization on versioned objects.

### 4.3 Cryptography
- AES-256-GCM nonce/IV uniqueness — random vs counter, behavior across process restarts and
  replication (nonce reuse under GCM is catastrophic — check this specifically).
- SSE-S3 / `CAIRN_ENCRYPT_AT_REST` — encryption happens before fsync, not just before the response;
  plaintext isn't staged to disk longer than necessary during multipart assembly.
- `aws:kms` label surface — confirm it's still clearly non-cryptographic-isolation internally and
  nothing new treats it as real per-tenant KMS.
- TLS config — supported versions/ciphers, cert reload race conditions, whether a plaintext listener
  can be exposed by misconfiguration without warning.
- **Replication ciphertext — ground truth (2026-07-29):** the original bug (replication shipped raw
  ciphertext for SSE objects with no DEK) is **fixed at the code level** — `cairn-replication` resolves
  the version's DEK and ships logical plaintext bytes before the destination re-seals
  (`crates/cairn-replication/src/lib.rs` ~420-440, documented in `docs/replication.md` "Affected
  versions" callout). **Residual, still-open:** objects already replicated *before* the fix are not
  auto-healed; a `cairn replication audit` detection tool exists but is opt-in
  (`CAIRN_REPLICATION_AUDIT_BEFORE`), not automatic. A future audit should check whether this residual
  risk is adequately surfaced to operators upgrading from an affected version, not re-report the base
  bug as new.

### 4.4 Storage & filesystem layer
- Path handling for object keys — traversal (`../`, absolute paths, null bytes, encoded slashes) from
  S3 key names to on-disk paths. **Highest-value area to check line by line.**
- Stage → fsync → atomic rename write path — true atomicity (no window where a partial file is visible/
  servable), and that restart reconciliation can't resurrect or leak orphaned data across
  tenants/buckets.
- Multipart upload part storage/assembly — temp file permissions, cleanup on abort, resource limits
  (can a client exhaust disk via unbounded/never-completed multipart uploads?).
- SQLite usage — parameterized queries only. **Ground truth (2026-07-29):** `crates/cairn-meta/src/
  apply.rs` and `schema.rs` are fully parameterized via `rusqlite::params![...]`; no string-built SQL
  found. Re-verify on every run — this is exactly the kind of thing a careless future patch regresses.
  Also check WAL/concurrent-writer behavior, busy-timeout handling, and whether `cairn backup` gives a
  consistent snapshot relative to on-disk object files.
- Object Lock/WORM — enforced at the storage layer, not just the API layer. Direct-filesystem-access
  bypass is an inherent limitation given the trusted-host assumption (documented — not a finding).

### 4.5 Network / API surface
- Resource limits on the S3 API — max object size, max header size, max multipart parts, request body
  size caps; missing limits that enable DoS.
- **Rate limiting — rechecked 2026-09-06: no per-IP/per-credential attempt limiter exists.** `cairn-server` has a concurrency cap
  (`Semaphore`-based, `server.rs` `concurrency`/`connection_limiter`) that load-sheds with `503` past a
  fixed in-flight ceiling — that is a concurrency cap, not a request-rate limiter. Infrastructure
  endpoints (`/healthz`, `/readyz`, `/metrics`) have a separate fixed four-request budget, with
  metrics capped at two lanes; they are not unbounded. **No per-IP or per-credential auth-attempt
  throttling/lockout exists anywhere in `cairn-auth`.** This is a real, currently-open gap (brute-force
  / credential-stuffing exposure on the auth path) — a future run should size the risk and either raise
  an issue or record a documented decision that it's accepted.
- Webhook delivery (`cairn-webhook`) — SSRF potential via a configured target URL, retry/backoff under
  a malicious/slow endpoint, payload signing so receivers can verify authenticity. Confirm it and every
  other outbound dialer (replication, import) actually routes through the `cairn-net` SSRF guard
  (`guarded_http_connector`) — look specifically for any caller that builds its own client/connector.
- Replication — credential scope, whether the stream itself is encrypted/authenticated, partial-object
  visibility on the target under partial failure.
- API/console separation — `CAIRN_CONSOLE_ADDR=off` removes the browser socket, sessions and assets;
  native `/api/v1` administration remains on the API port with explicit administrator credentials.
  Check cookie rejection on the API port, console-only session/events routes, and forced attachment
  headers on console shares. Closing the console port does not disable native administration.
- CORS — **ground truth (2026-07-29): scoped correctly.** `crates/cairn-protocol/src/service.rs` only
  echoes `Access-Control-Allow-Origin` when the request matches a bucket's *stored* CORS rule (exact
  match, configured literal `"*"`, or a single-wildcard prefix/suffix pattern); no unconditional
  reflection of `Origin` found. Re-verify if `service.rs`'s CORS matching logic changes.

### 4.6 Rust-specific code quality
- `unsafe` — **ground truth (2026-07-29):** workspace-level lint (`Cargo.toml` `[workspace.lints.rust]`)
  is `unsafe_code = "warn"`, but every crate individually hardens this with `#![forbid(unsafe_code)]` in
  its `lib.rs`, **except `cairn-server`**, whose `main.rs` forbids by default and only relaxes to `deny`
  under the opt-in `fast-io` feature, and **`cairn-reflink`**, which uses `deny(unsafe_code)` with one
  local `#[allow(unsafe_code)]` for the `FICLONERANGE` ioctl. The actual `unsafe` blocks in the
  workspace are in `crates/cairn-server/src/sendfile.rs` (7 blocks, each behind an explicit
  `#[allow(unsafe_code)]` with a SAFETY comment, for the `libc`/`ktls` sendfile fast path) and
  `crates/cairn-reflink/src/lib.rs` (one block, with a SAFETY comment, for copy-on-write range
  cloning). Re-run `grep -rn unsafe crates/` on every audit — a new crate or a change to `main.rs`'s
  cfg_attr gating would silently widen this.
- `.unwrap()`/`.expect()`/indexing on request-derived data — panic-as-DoS risk on the S3 or console
  listener; a single malformed request shouldn't take the process down.
- Integer arithmetic on client-supplied sizes/offsets/content-length — overflow/underflow, especially
  byte-range and multipart part-number handling.
- Error types — confirm internal errors (DB, IO, path) aren't leaked verbatim into S3 API error
  responses (info disclosure).
- Dependency audit — **rechecked 2026-09-06:** `.github/workflows/ci.yml` has a checksum-pinned
  cargo-audit 0.22.2 job and separate production/full-tree npm audit policies. The old missing-audit
  finding is fixed. A fresh audit remains necessary: this run found RUSTSEC-2026-0258 in h2 0.4.14
  even though all six GitHub Dependabot alerts were already fixed. The local remediation updates h2
  to 0.4.16. The final scan has zero reported vulnerabilities; `rustls-pemfile` remains an upstream
  unmaintained warning and `chacha20 0.10.0` a yanked-version warning. Both need maintenance tracking,
  not relabeling as reported vulnerabilities; see the linked review's validation section.
- Async task handling — unbounded per-request spawns without backpressure.

### 4.7 Container / deployment
- **Ground truth (2026-07-29): two Dockerfiles exist, for different purposes** — the repo-committed
  root `Dockerfile` (Node + Rust builder image, for local/source builds) and a second one generated
  inline in `.github/workflows/release.yml` (`FROM gcr.io/distroless/static-debian12:nonroot`, copies
  prebuilt release binaries) used only for the published release image. Review each against its own
  purpose — the *release* image is the one that needs to be minimal/distroless/non-root; the dev
  Dockerfile having a full toolchain is expected, not a finding.
- `install.sh` — **rechecked 2026-09-25:** requires a checksum tool, verifies a checksum-pinned
  Cosign bootstrap, signed `SHA256SUMS`, the release binary's checksum and signature before replacing
  the installed binary; missing or failed verification aborts. It generates
  `CAIRN_MASTER_KEY`/`CAIRN_ROOT_SECRET_KEY` via `openssl rand -hex 32` and writes them to the
  restricted installation environment and prints only the access key and env-file path on
  completion; the generated secret is never printed to stdout (secret output rechecked 2026-12-16;
  see Section 4.1). Re-verify these properties against code on later runs.
- systemd/OpenRC — **ground truth (2026-07-29): no unit files are committed to the repo; `install.sh`
  generates them at install time on the target host.** The generated systemd unit sets real hardening
  (`NoNewPrivileges=true`, `ProtectSystem=full`, `ProtectHome=true`, scoped `ReadWritePaths`). **The
  generated OpenRC script has no equivalent hardening directives** — only `command_user`. This asymmetry
  is a real gap worth an issue if OpenRC targets (Alpine, etc.) are a supported deployment path.
- **Release/installer distinction, rechecked 2026-09-25:** the release workflow signs artifacts
  and publishes SBOM/provenance with separated job authority (`SECURITY.md`,
  `tests/release_policy.py`); the installer now enforces signature and checksum verification for
  release binaries and verifies the immutable container image and provenance. Do not refile the
  previously fixed consumption-verification gap.
- `docs/deployment-kubernetes.md` — check recommended manifests for `runAsNonRoot`, read-only root
  filesystem, resource limits, `NetworkPolicy` guidance.

### 4.8 Performance / architecture gaps
- Lock contention (mutex/rwlock scope) on the hot PUT/GET path that would cap throughput under
  concurrent load; whether the metadata-commit-then-ack design serializes unnecessarily.
- SQLite as sole metadata store — scaling ceiling per `docs/scaling-limits.md` (as of 2026-07-29: single
  writer, headline ~13k commits/s synchronous / ~37k async on a 2-vCPU reference host) — confirm the
  code still matches those numbers before citing them; they drift as the writer is tuned.
- Compression path — range reads only decompress the blocks they need, not whole objects.
- Replication lag — actually observable via `/metrics` as claimed; backpressure if the target falls
  behind.
- Benchmark claims live in two places that should stay consistent: the summary table in root
  `README.md` Performance section, and the full methodology in `docs/benchmarks.md`. If they diverge, that's a
  documentation-accuracy finding in its own right.

## 5. Ground truth register

This is the running "state of the world" the ground-truth notes above are pulled from — a flat index so
you don't have to re-read Section 4 to know what's already known. **Update this table on every audit run**;
delete a row once its status is stable and uncontroversial enough that it belongs in `docs/` instead.

| Date | Area | Status | Detail |
|---|---|---|---|
| 2026-12-17 | Post-audit close-out of the 2026-12-16 report | **81/81 confirmed findings fixed with regression tests; NV-01/NV-02/NV-07 resolved; final Rust/web/policy/docs validation green** | Independent three-reviewer panel resolved the remaining decisions (Q1–Q7): STO-03 staged/committed metadata marker with post-publication finalization before ACK; STO-19 immutable `BucketIncarnationId` with SQLite v48/libSQL v45 migrations; STO-20/NV-01 protected rebuild paths via `ProtectedReconcileOracle`; PERF-16 `MetadataStore::submit_shared(Arc<Mutation>)` with non-cloning production backends and Arc-based overlay retry; NV-02 documented single-worker webhook invariant (no claim fencing yet); NV-07 central concrete payload SHA-256 verification for all 17 bounded non-PUT body-bearing S3 operations. Q7 release-mode targeted measurements recorded in `docs/benchmarks.md` §17 (STO-01 finalize cost is a **material +5.9–11.5 ms PUT latency regression**, owned as the correctness cost of the STO-03 ordering; PERF-01 linear listing; PERF-02 ~150× metadata quota-cache reduction; M-1/M-3–M-6 unmeasured). Broad benchmark/soak not rerun; `cargo-audit` unavailable. Full validation: fmt, clippy both feature sets, workspace tests default+all-features, doctests, docs check, web lint/build/audits, shellcheck/installer/policy tests. No push, release or GitHub issue filed. Details in report §15. |
| 2026-12-17 | Post-audit remediation of the 2026-12-16 report | 77/81 confirmed findings fixed with regression tests (60/63 non-performance + 17/18 performance); 4 partial/owner decisions; full Rust/web/policy validation green | Four parallel remediation lanes merged locally (`urgent → high → medium → low`), then validated: `cargo test --workspace` and `--all-features`, doctests, warnings-denied clippy both feature sets, fmt, web lint/build/audits, installer/shellcheck/policy tests passed. Remaining partials: STO-03 cancelled-write durable rejection (protocol-3 owner decision), STO-19 immutable bucket incarnation id, STO-20/NV-01 unreadable-sidecar policy, PERF-16 overlay submit ownership API; NV-02/NV-07 documented boundaries. Broad benchmarks not rerun; `cargo-audit` unavailable in the environment. SQLite schema v47 / libSQL v44 after renumbering the parallel migrations. Details in report §15. |
| 2026-12-16 | Full-repository security, performance, reliability and race audit at `64e96ac` | 63 confirmed non-performance findings (14 High, 8 Medium-High, 19 Medium, 22 Low/Low-Medium) and 18 confirmed performance findings; 2 runtime-reproduced; none filed pending operator review | Independent seven-domain finder/verifier pass; full report in `docs/security-performance-reliability-audit-2026-12-16.md`. Top clusters: sidecar rebuild loses Object Lock on SQLite (runtime reproduced), rebuild ordering/incarnation can lose acknowledged overwrites or publish rejected uploads, overlay-fast/cancellation/retry/drain races, authorization/read TOCTOU, import reserved-header spoofing, inert `BlockPublicAcls`, non-CAS import state, PermissionBuilder dropping policy conditions, quadratic delimiter listing, uncached quota reads and blocking-pool contention. No fixes applied; unpatched security details remain local pending coordinated/private handling. |
| 2026-11-08 | Unversioned-delete write path (v43/v44) | Merged #219, #222, #223; no new security or durability defect found | Cleanup I/O 32→128 cut directory fsyncs 172→117; v43 dropped the duplicate `idx_object_versions_bkv` (parity with libSQL's v2) and `StorageToken` moved to UUIDv7 (internal identity, no bearer use); v44 rebuilt `object_versions` `WITHOUT ROWID` on `(bucket_name,key,version_id)`, kept `id` uniquely indexed and dropped the partial `latest_cover`. Cairn-only delete arm 839.8 → 1,447.3 obj/s (+72.3%), LIST 171,764, ~33 KiB device/delete; the bulk mutation with a co-committed audit measured 1,477.3 (+2.1%, within noise, higher bytes) and was reverted. Full workspace gate, doctests, clippy and fmt green. libSQL deliberately stays at v42 because its engine rejects `WITHOUT ROWID`; the semantic contract is unchanged. |
| 2026-11-08 | v44 migration safety and upgrade gate | Fixed; gate and operator report in place | Object Lock/retention rows survive the parent rebuild via a temporary copy, the cascade still fires, and `foreign_key_check` returns zero violations. A 1M-row replica migration measured 66 s, ~661 MB WAL and 441→657 MB database growth; `upgrade-rollback.md` documents the 3× free-space rule and one-transaction window, and startup now logs database size, free bytes, elapsed time and WAL size with a below-3× warning. `conformance/upgrade_drill.py` runs in CI from `v2026.09.13` and asserts clustered shape, lock rows, old-object reads, old-binary refusal and snapshot rollback. A missed space check still fails closed on `SQLITE_FULL`. |
| 2026-11-08 | Mixed-feature soak thread shape | Resolved; no server leak | The cleanup fan-out was lowered from 128 to 64 (`#229`), and the mean-shift thread gate was replaced with the last-third-min vs middle-third-max plateau test because tokio blocking-pool warm-up is not a leak. A local 180 s run is 141→146 threads with a 0 plateau delta, 0 errors and 0 5xx; the 512 absolute ceiling is unchanged. |
| 2026-11-08 | Mixed-soak thread gate warm-up | Harness gate corrected; no server defect | CI flagged a 134→160 thread mean shift at a peak of only 168/512. The cleanup fan-out is already 64; the shift is tokio blocking-pool warm-up, not a leak. The thread gate now uses the same last-third-min vs middle-third-max plateau test as staging/WAL, with the 512 absolute ceiling unchanged. A local 180 s run is 141→146 with a 0 plateau delta and 0 errors. |
| 2026-11-08 | WAL checkpoint starvation under mixed load | Fixed; bounded checkpoint wait plus write-side backpressure | The zero-timeout TRUNCATE lost every race against the read pool, so the WAL only truncated after load stopped (699 MB peak). `run_checkpoint` now waits at most 100 ms for a reader, and `CAIRN_WAL_BACKPRESSURE_BYTES` (default 256 MiB, resume at 25%) parks new mutations when a reader stays pinned. A 120 s soak with the gate forced to 16 MiB engaged 37 times, drained each in 30-100 ms, and finished with 0 errors, 0 5xx and a 22.3 MiB WAL peak. |
| 2026-11-16 | 1.0 release `v2026.11.16` | No open security alert; release verified | Published by the release workflow from `017c786` after green CI: all 11 jobs passed; the tag resolves to the commit, `cairn --version` on the downloaded asset equals the tag, `SHA256SUMS`, `PUBLISH-MANIFEST.sha256` and `gh attestation verify` pass, `:latest` and the CalVer tag resolve to the `IMAGE-DIGEST` digest, and the policy retired `v2026.09.13`. GitHub showed zero open Dependabot, code-scanning, secret-scanning and advisory alerts and no open PRs. Migration/space/rollback guidance was added to the release notes. **Consequence found:** the CI upgrade drill downloaded the retired release; it now runs against the latest published release and applies its legacy-only checks (SHA-256 baselines, legacy `?partNumber`, old-binary refusal) only when that release is older than the binary under test. |
| 2026-11-15 | Supervisor audit of the 1.0 work (#179-#241), UI and docs | One performance regression found and fixed (v45); no new durability defect | **v44 regression:** dropping `latest_cover` made every current-version lookup on a versioned bucket scan all versions of the key (5.6 ms vs 0.011 ms at 20,000 versions; current LIST 3.5x slower at 50 versions per key). Fixed by schema v45, a slim partial `(bucket_name, key) WHERE is_latest = 1` index with `INDEXED BY` point lookups; unversioned delete/LIST A/B shows no measurable change (docs/benchmarks.md, v45 evidence file). **Checked and not defects:** v44 table rebuild (only `object_locks` references `object_versions`; no triggers; all columns and indexes carried), the clippy let-chain rewrite in #241, CI pinning, token scopes and download checksums, constant-time signature compares, the 900 s skew window, per-address resolver checks. **Open, accepted:** WAL backpressure (#232) has no wait bound, so a reader pinned indefinitely would hold metadata writes; it reopens on shutdown and cannot deadlock the checkpoint. Console dependencies moved to latest (TypeScript 7 blocked by typescript-eslint); axe-core 4.14 found one real WCAG 2.5.3 label defect, fixed. |
| 2026-11-15 | Signed-trailer streaming and SSRF classifier hardening | Medium + Low fixed; no open finding from this pass | `x-amz-content-sha256: STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER` was de-framed by the unsigned decoder because only the exact non-trailer sentinel got a chunk-signing context, so a header-signed trailer upload stored its body without verifying per-chunk signatures, and any other `STREAMING-*` value (SigV4A, arbitrary strings) was accepted unverified. Both signed sentinels now seed the verifying decoder, the unsigned sentinels de-frame as before, and every other `STREAMING-*` value is rejected with `InvalidArgument` before staging; the `x-amz-trailer-signature` line is deliberately not verified (the trailer checksum is untrusted and recomputed server-side). The SSRF classifier now also blocks 198.18.0.0/15, 240.0.0.0/4, 6to4 wrapping an internal IPv4, Teredo, local-use NAT64, `::/96`, site-local and documentation IPv6 ranges. Regression tests: `signed_trailer_streaming_*`, `unknown_streaming_sentinel_is_rejected_before_staging`, `sigv4_streaming_trailer_sentinel_populates_chunk_signing_context`, and the extended `ssrf.rs` range tables. |
| 2026-11-12 | Dependency advisory refresh | RUSTSEC-2026-0459 fixed; no open vulnerability | Upgraded `libsqlite3-sys` 0.30.1 → 0.39.1 via `rusqlite` 0.32.1 → 0.41.1 and `r2d2_sqlite` 0.25 → 0.36 (latest adapter-compatible pair; `rusqlite` 0.42 is newer but the current `r2d2_sqlite` release requires ^0.41). Also updated `tokio` 1.52.3 → 1.54.1 and `rustix` 1.1.4 → 1.1.6 for their advisories, enabled `fallible_uint`, and raised the MSRV to 1.89. `cargo audit` now reports only the allowed `rustls-pemfile` unmaintained warning. Clippy’s new let-chain suggestions were applied mechanically; workspace, all-features and doctests pass. The all-features libSQL test now runs in a fresh process so libSQL initializes SQLite before rusqlite. |
| 2026-11-08 | 1.0 decision closeout | Comparator, rate limiting, audit and id-index decided | RustFS 1.0.4 (still latest) is the published comparator and passed all 12 paired rows. No in-process rate limiter; proxy/firewall deployment limit accepted. The automated open-source pentest is complete and recorded. The id-index refactor is stopped. The only remaining P0 is the owner-authorized CalVer tag. |
| 2026-11-08 | Automated open-source end-to-end pentest | No open high/medium product finding after console hardening | OWASP ZAP (authenticated console), Nuclei, testssl.sh, nmap, ffuf and a 40-assertion SigV4/authorization matrix against a disposable seeded node. No validated high/medium product vulnerability remained after adding strict script CSP and the full browser-hardening header set to web assets, control JSON, early errors and SSE responses. `style-src 'unsafe-inline'` is accepted for React inline styles; scanner false positives and single-use SSE ticket URL disclosure are documented. Raw evidence under `docs/security-evidence/2026-11/`; report in `docs/security-pentest-2026-11.md`. This is automated, not a human third-party audit. |
| 2026-11-08 | R-1 locked-object file-loss rebuild | Fixed; fixture merged #237 | The multipart rebuild fixture now uses an Object Lock bucket with explicit GOVERNANCE retention and legal hold; after deleting the index row and rebuilding from the object file and v3 sidecar, the exact retention mode/date and legal-hold state are restored. `cargo test -p cairn-server rebuild_restores_a_multipart_row_part_layout_and_object_lock` passes. |
| 2026-11-09/10 | Post-v44 24-hour soak | PASS | Two-node replication at 25 obj/s with 64 KiB objects and a 15-minute idle: 1,734,228 PUTs, 0 errors, 0 replication mismatches, 137,487 byte-verified reads, anonymous RSS 1,368.2 → 1,357.3 MiB (−0.8%); total RSS +4.1% file-backed cache. Log in `docs/performance-evidence/2026-11/soak-24h-v44-2026-11-10.log`. |
| 2026-11-08 | Unwritable log volume aborts the server | Fixed; regression test added | `tracing-subscriber` reported a failed event write with `eprintln!`; when stdout/stderr were the full log target, the fallback write panicked and `panic = "abort"` raised SIGABRT. `init_tracing` now sets `log_internal_errors(false)` for text and JSON. `crates/cairn-server/tests/unwritable_logging.rs` runs `serve` with both streams on `/dev/full`, requires a healthy `/healthz` and a clean SIGTERM exit (fails before the fix, passes after). The 512 MB two-node full-volume reproduction now exits both nodes 0 without an abort. |
| 2026-11-08 | Cleanup thread bound and WAL backstop | Superseded by the resolved thread-shape and WAL-backpressure rows above | Historical record of the first R-6 measurement and the 699 MB WAL observation. The final state is cleanup fan-out 64, a 100 ms bounded checkpoint wait, `CAIRN_WAL_BACKPRESSURE_BYTES` default 256 MiB, and a plateau thread gate. |
| 2026-11-08 | RustFS comparator versions | Measured; Cairn is at or above parity on every workload | 1.0.2-1.0.4 commit a strict-gated delete journal and quorum receipt, so the 1.0.0 delete rows are historical. The 1.0.4 3-pair scoreboard measures Cairn at 1.73x PUT 4K, 1.07x PUT 1M (parity), 1.15x GET 4K, 1.64x GET 1M, 1.18x HEAD, 5.13x LIST, 2.04x mixed, 2.71x multipart part GET, 1.08x multipart upload, 19.95x bulk unversioned DELETE, 16.53x single-key unversioned DELETE and 32.49x versioned DELETE (equal durability). Evidence in benchmarks.md 15.6; the 1.0.0 table remains historical. |
| 2026-09-25 | Performance-instrumentation differential audit and evidence hygiene | No new production security or durability defect found; no optimization adopted | Reviewed the current dirty-tree Rust timing paths, bounded metrics, benchmark runners and retained reports against ARCH 8/26/29–30 and the audit playbook. Namespace parent barriers, staged-file sync, rename, destination sync and Writer publication remain ordered; sample rings and metric labels are bounded. Corrected stale installer-verification guidance and one misleading metric comment. Moved 26 referenced, hash-retained JSON reports into `docs/performance-evidence/2026-09/`; no evidence was discarded. The full pinned local gate passed 1,511/1,511 workspace tests (5 skipped; one slow), both Clippy configurations, doctests, formatting, web lint/build/browser checks/audits, installer regressions, Python runner tests and policy tests. Cargo audit found no vulnerability; updated yanked `chacha20` 0.10.0 to 0.10.2, leaving the previously allowed unmaintained `rustls-pemfile` warning. Shared-node benchmark rankings remain inconclusive and are not a release claim; branch CI, deployment and power-loss validation are not implied by this local audit. |
| 2026-09-08 | Storage architecture review baseline | Current main verified at e38bc6c | Local HEAD matches GitHub main. The supplied problem statement uses a72f8df, before PRs #76–#80; maintained visible counts, bounded console rendering, connection-task reaping, TCP_NODELAY and stage diagnostics are now present. Historical load results do not establish the current metadata engine's throughput ceiling. |
| 2026-09-08 | Physical namespace and restart work | Existing scaling limitation confirmed | Ordinary PUT and completed multipart objects use `bucket/uuid` (`crates/cairn-blob/src/lib.rs:936`, `:1145`). Bucket reconciliation visits direct files (`:1384`); startup awaits full reconciliation (`crates/cairn-server/src/stack.rs:651`). `docs/storage-durability.md:50` describes possible prefix directories that are not implemented. Fanout would retain per-object inodes and total scan work; its effect on directory-fsync coalescing requires measurement. |
| 2026-09-08 | CRNB large-object index compatibility and memory | Limits, writer spool and paged reader merged in PRs #81–#83 | Writer and reader now share checked index-size arithmetic and known encoded lengths fail before staging/preallocation. The safe preflight regression fails against e38bc6c and passes after the fix; 47 blob unit and 38 integration tests pass. Nine-byte entries imply a maximum readable 488,671,805,440 logical bytes with 64-KiB encryption-only blocks, or 1,954,687,221,760 bytes with default 256-KiB compression blocks. These are code-derived boundaries, not huge-object test results. The 64-MiB format cap remains. Phase 1C uses verified 65,529-byte pages with provisional summaries until full validation/v3 authentication, then reuses the prepared descriptor. Index working allocations are below 192 KiB at the cap; initial index I/O is still linear. Blob-owned read bounds replace replication's duplicated decoder arithmetic; leases cover prepared blocking results and body work. 107 blob and 373 protocol/replication/type tests pass, including page tampering, descriptor replacement and backend-owned admission bounds. Final head `2fc2bae` passed full CI/CodeQL and merged as `1eed10f`; the local full gate passed 1,340 tests. Integration remains tracked in `docs/storage-evolution-plan.md`. |
| 2026-09-08 | Metadata and memory direction | Keep SQLite pending isolated measurements | Existing sharding is bucket-only; native backup/restore rejects shards >1 and alternate backends. CONTRACT.md still states one database/one writer, so extending topology or adopting segment durability needs an explicit architecture decision. Historical approximately 4-GB RSS does not establish a general leak or RAM-per-stored-byte ratio; allocation, anonymous/file memory, cache and scheduling attribution remain pending. |
| 2026-09-08 | Storage directory fanout laboratory decision | INCONCLUSIVE; KEEP flat, merged PR #87 | Five complete pairs across hot/distributed 4-KiB and 1-MiB controls passed exact survivor checks. Control drift exceeded the predeclared 20% span in every workload; no stable performance ranking or promotion is claimed. Comparison/reduction/cleanup consumed 139.404164 seconds beyond the earlier baseline, cumulative 390.191882 seconds and 542,654,464 bytes peak. Actual BlobStore reads/deletion/reconciliation; raw namespace publisher is not S3 throughput or a new durability protocol. Sources, per-arm evidence and rejection gates are tracked; measured processes/data/raw artifacts are removed. |
| 2026-09-08 | Approved storage lifecycle protocol 2 | Merged PR #91; final-head CI and cost evidence recorded | v36/v37 journal and multipart alias ownership now cover production creation, publication, deletion, recovery and quota across SQLite/libSQL/Turso/doubles/shards. Mandatory planned admission and actual backend/node lifetime replace direct request cleanup. Five real-filesystem startup tests pass; full scans preserve every intent/claimed debt path. The actual io_uring SIGKILL fixture proves exclusion through observed pending teardown, not power loss or an observed post-exit reference window. All 54 code-head CI checks pass at 9c3539f. Twelve cost arms pass correctness; paired 4-KiB PUT latency rises 75.9% and throughput falls 36.9%, with INCONCLUSIVE tail qualification. The report preserves all evidence. Final head e3a296d passed all 54 checks and merged as a72c98e. Coverage remains incomplete; journal-only startup is unactivated. |
| 2026-09-08 | Async Writer savepoint failure handling | Fixed in PR #91; additional issue filing approval pending | The prior main bf17dfe ignored failed savepoint release/rollback in the optional async Writer; PR #91 corrects it. A deterministic partial-write/failed-rollback fixture now causes whole-batch abort and preserves the original row. Typed capacity errors survive fan-out in SQLite/libSQL/Turso, while committed-then-error fixtures retain ambiguity. Found during PR #91 CI investigation; details are in docs/storage-review-2026-09.md. |
| 2026-09-08 | Phase 3D restored-image ownership | Merged PR #92 after all 54 final-head checks passed | A canonical staged Writer establishes fresh storage ownership and clears copied coverage/claims before publication. The prepared inode, digest, schema and recovery tuple are checked around rename after checkpoint/close/synchronization; the source snapshot and manifest stay unchanged. Existing recorded-key identity/retirement checks run read-only before publication. Thirteen metadata and 25 server focused tests, owning Clippy and the encrypted live restore drill pass, including wrong-key refusal without changing existing target state. Schema remains v37 in that PR. Full local validation passed 1,423 default and 1,449 all-feature tests, both Clippy configurations and remaining gates. Baseline coverage follows separately; journal-only startup remains disabled. |
| 2026-09-08 | Phase 3D offline coverage and accounting hold | Local validation and descriptive cost screen passed; final-head CI pending | Append-only v38 retains a baseline hold across failure/restore and requires exact proof authorization before any legacy charge release. Strict bounded classification precedes cleanup; reverse verification covers all historical objects and multipart parts, rejects ambiguous namespace entries, and synchronizes children before parents. The command requires a new validated safety snapshot; it does not perform a restore drill. Full local validation passes 1,466 default and 1,492 all-feature tests, both Clippy configurations, two doctests and the remaining gates. Owning tests include the privileged bind-mount fixture; the encrypted live drill preserves holds, active parts, history and Object Lock through failure/restore/resume. Held restore uses the validated receipt to refuse before reopening metadata, with immediate sidecar-absence coverage. Thirteen recovery helper and 58 laboratory Python tests pass, including every live fixture. The one-shot 100/1,000-object screen preserves every source/restored row and payload; it does not qualify journal boot. Cumulative campaign consumption is 592.146171 seconds with 571,154,432 bytes recorded peak, and all measurement data/raw artifacts are removed. Full startup scans remain mandatory. |
| 2026-09-08 | Storage startup/layout compatibility safeguards | Merged PR #86; full local gate and final-head CI passed | Append-only schema v35 records reader/writer protocol 1, flat writes and full-scan recovery. SQLite/libSQL/Turso reject unsupported schema/protocol before maintenance; sharded startup preflights all databases and snapshot validation checks before target staging. POSIX reconciliation uses bounded pages and descriptor-relative flat/approved nested traversal, preserves unknown names and symlinks, validates oracle result length, and syncs parent changes before reporting pruning. Full scans remain required. Older binaries cannot acquire the new rejection guard retroactively; downgrade requires a verified pre-upgrade snapshot. No lifecycle journal or default fanout is activated. |
| 2026-09-08 | Bounded storage attribution after PR #84 | Partial evidence; retain current architecture | `docs/storage-attribution-2026-09.md` and its JSON preserve eight baseline cases and three decoded heap traces. Writer transaction wall time and blob stage are prominent in their small fixtures; CPU profiling was denied, several wait/ownership splits remain unresolved, and concurrency-32 metadata drops timing samples. SQLite lookaside/page allocations and globally retained Prometheus DDSketch vectors are observed owners. Short-cycle idle RSS still rises; this does not establish a leak, a leak-free plateau or the explanation for historical multi-gigabyte RSS. No production tuning follows. After cleanup the shared campaign is 250.787718 seconds with 219,529,216 bytes recorded peak. |
| 2026-11-05 | BLAKE3/reflink/replication stability review of #190–#194 | No release blocker; F1–F3 fixed in #198 | Independent read-only review of the isolated FICLONERANGE wrapper, schema v42/sidecar v3, reflink completion, overlapping barriers and the CI reflink job. Verified the durability ordering (placement → data fsync/rename → sidecar rename → directory barrier → metadata commit), immutable/unlinked parts, the 4 KiB probe fallback, old-binary refusal, and that every old/current generation decodes unambiguously. No path compares one digest algorithm as another. Findings were low severity: encode did not enforce the decode generation matrix (F1), `run_file_op` did not reject buffered bytes (F2), and the v2 sidecar classifier ignored the SHA-256 value (F3); all three are fixed with tests in #198. Follow-ups: clone-refusal-after-probe test, multipart data-rename crash seam, legacy rebuild/scrub matrix. The review ran the strict XFS reflink suites and reproduced their failure on tmpfs. |
| 2026-07-29 | Replication ciphertext | Fixed (code) / residual risk (pre-fix data) | See Section 4.3 |
| 2026-07-29 | SQL parameterization (`cairn-meta`) | Clean | See Section 4.4 |
| 2026-07-29 | Master key zeroization | Clean | See Section 4.1 |
| 2026-07-29 | CORS origin reflection | Clean, correctly scoped | See Section 4.5 |
| 2026-07-29 | `unsafe` scope | Narrow, justified (sendfile.rs + one reflink ioctl) | See Section 4.6 |
| 2026-07-29 | Rate limiting on auth path | **Open gap** — none exists; documented as outside the supported scope, deploy behind a rate-limiting proxy | See Section 4.5 and `docs/support.md` |
| 2026-09-06 | Dependency audit in CI | Fixed | Pinned cargo-audit plus both npm audit policies; fresh scans still required. |
| 2026-07-29 | `install.sh` secret-to-stdout | **Fixed** 2026-11-05: secret written to a 0600 file, only the path printed | See Section 4.1 |
| 2026-07-29 | OpenRC unit hardening | **Documented limitation** — systemd is the supported service manager; OpenRC is not supported | See Section 4.7 and `docs/support.md` |
| 2026-09-06 | Original ten CodeQL alerts | Triaged and dismissed | #26–32 retained explicit CLI credential output (`won't fix`); #33–35 field-insensitive configuration taint (`false positive`). These are not ten code fixes. |
| 2026-12-29 | CLI user credential output, CodeQL #53–57 | One output path; diagnostics redacted | The reported lines were intentional one-time stdout for `user create` and `user rotate`. Both commands now use a dedicated stdout writer that preserves human and JSON success output. Their failure path reports fixed text and HTTP status only, replacing the generic response-body diagnostic. A portable process-level regression checks stdout and stderr for both commands. The cleartext-logging query remains enabled. |
| 2026-09-09 | Bootstrap Bearer export CodeQL #44 | Reviewed; retained explicit CLI output (`won't fix`) | PR #103's shared credential encoder adds a tracked secret-to-stdout path at `crates/cairn-server/src/main.rs:2769`. This is the same node-local `bootstrap` export accepted for #31/#32 and documented in ARCH 14.5/24.3. The command intentionally prints operator credentials; captured stdout remains sensitive. The console/session and server logging paths do not print the encoded token. No logging-rule suppression or production vulnerability fix is claimed. |
| 2026-09-25 | Trusted-proxy startup-error CodeQL #45 | **Fixed on main** in PRs #111–#113 | `Config::trusted_proxy_allowlist` previously included a rejected `CAIRN_TRUSTED_PROXIES` value in its `ConfigError`; `main` printed that error to stderr. PR #111 made the proxy error fixed, PR #112 made the generic `Config::load()` failure output constant, and PR #113 made the backup-topology refusal constant while preserving the same single-SQLite guard. Real-binary regressions check startup and backup stderr. A separately dispatched full CI/CodeQL run on exact merged main `d0dcd5d` passed; GitHub changed alert #45 to `fixed` at 2026-09-25 10:47 UTC. No alert dismissal was used. |
| 2026-09-09 | Repeated CodeQL nonce-test alert #41 | Test-only fixture corrected | The constants date to `6d9f69f` and remain inside `#[cfg(test)]`. Alert #37 was dismissed, but the separate #41 record stayed open. The nonce regression now generates a key and flips one bit for a guaranteed distinct second key; determinism, block separation and key separation assertions remain. No production hard-coded key was found. |
| 2026-09-06 | S3 service-level authorization | Merged in PR #68 | ListBuckets/CreateBucket bypassed session scope and identity Denies; see S1 in the linked review. |
| 2026-09-06 | Control-plane framing/body admission | Merged in PR #68 | Anti-framing headers and pre-body admin admission; S2/S3 in the linked review. |
| 2026-09-06 | h2 dependency | Merged in PR #68 | RUSTSEC-2026-0258, h2 0.4.14 → 0.4.16; S4 in the linked review. |
| 2026-09-07 | Replication ownership | Merged in PR #71 | Exact attempt-token fencing and active/waiting renewal passed owning-backend tests and exact-head CI. |
| 2026-09-06 | Replication range | Implemented in PR #74; CI required | Bounded-memory signed streaming passed real plaintext/encrypted >2 GiB and >5 GiB transfers to Cairn and MinIO. |
| 2026-09-07 | Replication intent resolution | Merged in PR #69 | Read/parse errors fail affected writes before commit; bulk markers share resolution while permanent version deletes remain independent. Cleanup/retry regression covers injected read faults and malformed config on in-memory and SQLite backends. |
| 2026-09-06 | Release verification | Merged in PR #70 | Installer requires signed checksums/binaries and digest-pinned signed containers with release/commit-bound provenance; pinned verifier bootstrap, no bypass. |
| 2026-09-06 | PR #68 merge review | No blocking findings in scoped review | Reviewed full diff a5f7127..00fd366, policy evaluation and control routing. All 53 GitHub checks succeeded for head 00fd366; subsequently merged in PR #68. Independent local nextest unavailable in this environment. |
| 2026-09-06 | Post-merge architecture prioritization | Existing gaps confirmed on main 34c78e3 | Replication config errors still become empty intent; claim updates remain unfenced with 300 s leases, including batches waiting for sequential processing; sink retains a 2 GiB object cap and shared memory budget. Installer verification remains optional; scrub skips composite-ETag content comparison; native backup deliberately supports single SQLite only. Source/doc assessment, no new runtime reproduction. |

The [2026-09 review and plan](docs/security-architecture-review-2026-09.md) contains baseline
locations, exact alert dispositions, new findings, and acceptance criteria. Its new vulnerability
details remain local pending coordinated remediation/disclosure; it must not be published as an
unpatched public issue.

## 6. Filing findings as GitHub issues

**Every finding gets its own issue** — security defect or architecture/performance gap alike. Don't
bundle unrelated findings into one issue; do link related issues to each other.

### 6.1 Before filing
1. `gh issue list --search "<keyword>" --state all` to check whether this finding (or its root cause)
   already has an issue, open or closed. Cross-reference against Section 5 Ground Truth first — most of the
   effort of avoiding duplicates should happen there, before you even reach for `gh`.
2. Ensure the labels below exist; create any that are missing (`gh label create <name> --color <hex>
   --description "..."`) — as of 2026-07-29 this repo only has GitHub's default label set plus
   `dependencies`/`javascript`, so `audit-finding`, `security`, `architecture`, and the four severity
   labels will need creating on first use.
3. **Present the candidate issue list to the operator before filing** — title + one-line summary per
   issue — and get a go-ahead. This mirrors how any other visible, shared-state action (opening PRs,
   posting comments) is handled in this project: one approval doesn't authorize silent mass-filing in a
   future session. Skip this step only if the session invoking this audit was explicitly told to
   auto-file without review.

For an unpatched security finding, `SECURITY.md` requires private vulnerability reporting. Prepare
the evidence locally and propose a private advisory/report rather than a public issue. This takes
precedence over the generic issue template below. Architecture recommendations can be filed as
ordinary issues after the same candidate-list review; do not include unpatched exploit details.

### 6.2 Labels
- `audit-finding` — umbrella label on every issue this playbook produces, so the whole program is one
  `gh issue list --label audit-finding` query away regardless of severity or type.
- Type: `security` or `architecture` (pick one; use `security` for anything with an attacker-reachable
  trigger, `architecture` for design/performance/scaling gaps with no direct exploit path).
- Severity: `severity:critical` / `severity:high` / `severity:medium` / `severity:low` (impact ×
  likelihood, OWASP-style — critical/high should be rare and mean it).

### 6.3 Issue template

```
Title: [audit] <concise statement of the defect, not the symptom>

## Summary
One or two sentences: what the issue is.

## Scope / affected components
Crate(s), file(s), API surface, or deployment path this touches. Be specific — "cairn-auth,
crates/cairn-auth/src/sigv4.rs:NNN-NNN, the SigV4 header-auth path" not "the auth system."

## Impact
What happens if this goes unaddressed — concretely. Who's affected (which deployment shapes, which
auth path, which client behavior triggers it) and what they can do as a result (read/write/delete
data they shouldn't, DoS the process, bypass a control, etc). No impact statement without a trigger.

## Evidence
File:line citations and, where applicable, the exact request/config/sequence that reaches the code
path. A reproduction beats a description.

## Suggested fix
Code-level, not "add validation" — name the function/check to add or change. If the fix would cross
a CONTRACT.md ceiling, say so explicitly instead of proposing a workaround.

## Found by
Which audit run (date + reference to the Audit History entry below) and whether it's a new finding
or a regression in previously-hardened surface (name the prior fix/PR if it's a regression).
```

### 6.4 After filing
Record the issue number(s) against the corresponding Audit History row (Section 8) — don't let the mapping
between "the run that found it" and "the issue tracking it" live only in GitHub.

## 7. Deliverable for the audit run itself

Beyond the filed issues, produce a short run summary: total findings by severity, how many were
regressions vs. new-surface, the prioritized top-remediation list (risk-to-effort ratio, not just
severity), and a short list of architecture/performance recommendations that are *not* filed as issues
because they're bigger judgment calls for a human (e.g. "add rate limiting" is a real gap but the shape
of the fix is a design decision, not a one-line patch).

## 8. Audit history

Append one row per run. Keep it terse — the detail lives in the issues, not here.

| Date | Scope | Findings filed | Notes |
|---|---|---|---|
| 2026-11-08 | 1.0 completion pass: unversioned-delete write path, schema v43/v44, RustFS 1.0.4 | No open security finding; release tag is the only P0 item left to the owner | All P0 engineering gates are closed: the 1.0.4 paired scoreboard, the v39→v44 upgrade drill in CI, migration space/logging, the post-v44 2-hour soak, R-6/R-7/R-8, and documentation consistency. R-1 (locked-object file-loss rebuild fixture; since closed by #237) and R-5 (production-shaped 100M-row drill, deferred until real data) remain P1 evidence items; rate limiting and third-party audit remain owner decisions. No durability relaxation, no release tag, and no third-party audit claim. |
| 2026-07-29 | Doc created; fact-verification pass only (no full audit run yet) | none | Verified the ground-truth register in Section 5 against current code as the doc's baseline. First full audit run against this playbook is still pending. |
| 2026-09-06 | CodeQL/Dependabot/PR triage, auth/control review, dependency scan, storage/replication architecture | none; candidate review pending | Baseline a5f7127; three Sol agents. Original ten alerts dismissed with individual reasons. Separate local security fixes and evidence-backed roadmap in docs/security-architecture-review-2026-09.md. Full required gate passed (cargo-audit has two allowed maintenance warnings); 1,253 tests passed, one skipped, two doctests passed, four live conformance harnesses passed. Fixes not integrated or deployed. |
| 2026-09-06 | PR #68 review at 00fd366 | none; no new blocking findings | Source review of service authorization, control body admission, framing headers, lockfile and Clippy error refactor. Verified CI run 34035762269 succeeds for the exact PR head and all 53 reported checks pass. Local nextest could not run (rustup sync permission failure, then missing cargo-nextest with installed toolchain selected); no independent local test-pass claim. Existing architecture backlog was not re-audited. Review record is local only; no merge or GitHub review posted. |
| 2026-09-06 | Post-merge roadmap assessment against main 34c78e3 | none; existing findings reassessed | Fetched latest main and verified its tracked tree equals reviewed HEAD. Read replication/storage specs, recovery runbooks, scaling guidance, release verification docs and current implementation. Recommend intent correctness and claim fencing first; mandatory installer checksums as an early independent fix; prioritize streaming by actual object sizes and multipart integrity by data longevity. Extend specific recovery coverage rather than replace existing crash/restore safeguards. PR #68 is now merged; no implementation or test execution in this assessment. |
| 2026-09-07 | Phase 1 replication intent implementation | none; existing finding remediated locally | Regression proved old HTTP 200/fixed HTTP 500; 1,254 workspace tests passed, one skipped, two doctests passed; full root gate passed with two known RustSec maintenance warnings. Live bucket/multipart and two-node soak passed (11,382 PUTs, zero errors/mismatches). Not merged or deployed. |
| 2026-09-07 | CodeQL #36/#37 cryptographic constants | none; test-only false positives | Reviewed main 34c78e3: fixed keys occur only in `#[cfg(test)]` nonce-property test (`compress.rs:1429/1433`); production object/part DEKs use `thread_rng().fill_bytes`. Exact regression passed. Alerts #36 and #37 were dismissed as false positives with operator authorization on 2026-09-07; no production change required. |
| 2026-09-08 | CodeQL #41 cryptographic constant | none; repeated test-only false positive | Reviewed main 1eed10f: `compress.rs:1604` passes `[6u8; 32]` to `block_nonce` only inside `#[cfg(test)] mod tests` (`:867`) to verify key-dependent nonce derivation. This is the same assertion previously reported as #37. Production object/part DEKs remain generated with `thread_rng().fill_bytes` (`service.rs:2302`, `:2568`, `:6274`). The exact `block_nonce_is_deterministic_and_distinct` regression passes. No production vulnerability or key rotation requirement was found in this alert; GitHub disposition remains open. |
| 2026-09-07 | Installer verification implementation, phase 4A | none; existing finding | Implementation merged in PR #70 requires signed checksums/binaries and verified image digest/provenance; pinned verifier bootstrap. Shellcheck, installer regressions, release policy, formatting, web build/lint/audits pass. Real v2026.07.25 binary verification passed; that older release lacks image evidence, so live container success is not claimed. Rust unchanged from the baseline covered by the phase 1 full gate; exact-head CI subsequently passed before merge. Not deployed. |
| 2026-09-07 | Approved phase 2 replication ownership implementation | Existing roadmap item; no new public finding | Exact-token writer fencing and queued/active lease renewal implemented locally across SQLite, libSQL, Turso, double and shard routing. All 28 engine and 273 owning backend tests pass; complete exact-head CI passed on f333e630. Merged in PR #71 as 58be5faa. Not deployed. |
| 2026-09-07 | Phase 3A multipart replica receiver | Existing roadmap item; no new finding | Replica intent is persisted under ReplicateObject authorization, preserving source identity and preventing loops. Mandatory destination encryption applies to staged parts. Authorization regression, live receiver crash/restore and exact-head full CI passed; merged in PR #72. PR #69 and #70 are merged after green CI; no release or deployment performed. |
| 2026-09-07 | Phase 4B full-object integrity | Existing roadmap item; no new finding | Ingest persists internal plaintext SHA-256 under schema v32; scrub verifies multipart bodies and retains legacy unverified status without backfilling damaged bytes. Old scrub regression failed as expected; 1,282 workspace tests, two doctests and complete local gate passed. Live encrypted v32 backup/restore passed. PR #72 and #73 subsequently merged after exact-head CI passed; not deployed. |
| 2026-09-07 | Phase 3B remote multipart cleanup journal | Approved architecture implementation, validation pending | Durable pre-initiate records and pre-part receipts; cleanup survives source/outbox deletion and requires independent exact leases. Unknown receipts retained as incidents; no distributed exactly-once guarantee. Shared backend and engine regressions added; not merged or deployed. |
| 2026-09-07 | Phase 3B internal reliability and memory bounds | Existing approved architecture work | Signed two-pass range reads, durable remote multipart cleanup and cancellation-safe buffer leases implemented. CRNB readers bind allocations to trusted metadata. All 111 replication tests, 75 blob tests, 8 journal/backend tests and final v33 crash/restore drills passed. Complete local gate passed: 1,297 workspace tests, two doctests, both Clippy configurations and audits. Real plaintext/encrypted >2 GiB and >5 GiB transfers to Cairn and MinIO passed with full SHA-256 readback and no healthy-run cleanup debt; peak source RSS 47/52.4 MiB. PR #74 exact-head CI still required; no deployment. |
| 2026-09-07 | Recovery coverage implementation, phase 4C | none; approved reliability work | Baseline live full-table snapshot fidelity passes for encrypted history/parts, ACL/tags/locks, interrupted replication claims and staging reservations; missing-part/live-lock/shards/wrong-key refusals pass. Exact multipart crash and v30/v31 claim-token/replica-intent recovery pass on receiver 140fc72; v32 internal digest and full protected receiver intent recovery also pass on b248e4fa. Final sender v33 5a9a9b1 passes full encrypted crash restore and real-HTTP unknown-initiation, known-part and owned-abort response-loss recovery, including complete remote-journal row fidelity and startup cleanup-claim invalidation. The complete backup/integrity harness and all 20 existing crash checks also pass at 5a9a9b1. CI gate added; exact-head CI still required. DR guidance corrected to complete snapshots and explicit post-snapshot namespace loss. Not merged or deployed. |
| 2026-09-07 | PR #75 loopback fixture findings #38–#40 | Test-harness robustness; no production exposure | Removed unnecessary XML parsing from the forwarding proxy; upload identity comes from read-only peer metadata. Fixed response-header names and reject CR/LF values before writing headers; preserve HEAD length. Four wire regressions reproduce the old behavior and pass after the fix. All three real remote recovery scenarios pass at 5a9a9b1 with the updated fixture. Regression step added to existing CI; updated CodeQL results remain required. |

| 2026-09-07 | Final remote abort cleanup review | Approved internal reliability work | A successful abort may race an in-flight remote part. PR #74 now retains its durable receipt until a bounded signed ListParts confirms empty/untruncated state or NoSuchUpload. Generic S3 requires ListMultipartUploadParts permission. Native marked missing-session GET/DELETE require ReplicateObject authorization and return NoSuchUpload without a second lookup; ordinary uploads retain existing permissions. Late-part regression fails before the fix; five multipart HTTP and 13 protocol replication tests pass. Final integrated gate and exact-head CI required. |
| 2026-09-08 | Single-node storage direction assessment at e38bc6c | None; issue candidates remain local pending operator review | Read the supplied architecture problem statement, current storage/metadata/recovery source, historical load report and post-fix evidence; three independent read-only reviews checked storage, metadata and performance attribution. Identified CRNB writer/read size mismatch and index-memory growth, confirmed flat-layout documentation drift and mandatory full startup scan. Keep SQLite now; prioritize bounded profiling and large-object correctness, then compare directory fanout with hybrid small-record/large-file storage and journaled recovery. Packing, metadata replacement, broad scale targets and superiority over another store remain unproven. Checked existing GitHub issues for duplicates; no issue, comment, PR, code change or load test was initiated. This local audit record is the only repository change. |

| 2026-09-08 | Protocol-2 namespace and shutdown review | [#88](https://github.com/Harsh-2002/Cairn/issues/88), [#89](https://github.com/Harsh-2002/Cairn/issues/89), [#90](https://github.com/Harsh-2002/Cairn/issues/90) | Found constructor traversal before safety checks, DT_UNKNOWN subtree omission, and an import recovery record queued behind the HTTP-only stop sentinel. Namespace fixes pass ordinary and privileged fixtures; producer-order shutdown regression passes; the complete gate is in progress. The operator approved filing; details are in docs/storage-review-2026-09.md. Durable work is preserved; no release, deployment, 3C completion or journal-startup activation is claimed. |
| 2026-09-08 | PR #91 CI and terminal ownership review | Additional async savepoint finding prepared; filing approval pending | Typed metadata capacity errors preserve 507 and ambiguous publication. Async savepoint failures abort the batch; a real partial-write fixture proves isolation. Directory fences prevent pending-rename pruning, and completed coalescer/io_uring descriptors release before acknowledgement while retaining I/O ownership. Focused backend/protocol tests, all 131 enabled blob tests and the rebuilt privileged pending-write SIGKILL fixture pass. Bounded soak cleanup verification preserves error, byte-integrity and leak thresholds. Final code-head gate passes 1,407 default / 1,433 all-feature tests, both Clippy configurations, doctests and all 54 CI checks at 9c3539f. Quota-owner changes invalidate stale cleanup claims immediately; the CI soak verifies all 584 terminal sessions within 30 seconds. Paired cost evidence remains INCONCLUSIVE; Final documentation head e3a296d passed all 54 checks and merged as a72c98e; the unchanged browser job passed its isolated retry after a Chrome startup timeout. |

| 2026-09-08 | PR #93 CodeQL review | No new issue; branch alerts #42/#43 remediated in source | The fixed test-only DEK was replaced by a generated key. The baseline topology refusal now emits a constant message instead of the helper's configuration-derived error; the helper only reports backend/shard topology, with no demonstrated secret disclosure. No alert dismissal or guard weakening. Complete Rust gate passed again (1,466 default / 1,492 all-feature tests); corrected-head CI pending. |

| 2026-09-08 | Isolated phase 4A packing publication review | None; no new blocking finding | Reviewed durable receipt/root binding, exact SQL span/condition checks, encrypted declaration persistence, shared descriptor pinning and cancellation through actual blocking work. 37 Rust tests and 12 coordinator tests pass, including real tiny files/packed/unknown fixtures. FULL actor is laboratory-only; no production format, S3 parity, collection/restore completion or performance adoption claim. Complete workspace gate passes (1,466 default / 1,492 all-feature tests); all 47 Rust lab and 70 Python lab tests pass with every live fixture enabled. Final-head CI pending. |

| 2026-09-08 | Phase 4A CI initialization follow-up | No production finding | Repeated Chrome initialization timeouts now have a fixed 30-second allowance, bounded stderr and six ownership/chunk/deadline fixtures; product performance assertions are unchanged. Initial mixed-feature soak WAL high-water exceeded 512 MiB; unchanged retry passed with the existing ceiling. Preserve the initial result in the packing record. All 54 checks passed at 825d543; PR #94 merged as 3b2edbd with no open branch alerts or review comments. |
| 2026-09-08 | Isolated phase 4B collection and offline recovery integration | None; laboratory review fixes included | Bounded candidate/copy admission, FULL exact-location relocation, durable physical charges, shared reader lifetime and typed offline snapshot/restore. Review corrected per-entry allocation reservation and rejected hard-linked SQLite database/sidecar aliases before SQLite opens. All 66 packing tests, 76 standalone Rust tests and 70 live-enabled Python tests pass; full gate passes 1,466 default / 1,492 all-feature tests. No production format/backup connection, performance selection or power-loss claim. Final-head CI required. |

| 2026-09-09 | Phase 4C whole-pipeline comparison review | No new production finding | Fixed transpose and scattered survivor checks exercise mixed live/dead collection, exact overwrite/delete, ranges, offline snapshot/fresh restore/reopen under shared admission. Predeclared ninety arms at C32/1,024 objects protect unknown and >threshold dedicated files without rejecting smaller thresholds based on unused large packed policies. All 70 packing / 80 Rust lab tests and 84 live-enabled Python tests pass; full workspace gate passes 1,466 default / 1,492 all-feature tests. No measurement or adoption decision yet. PR #95 passed all 54 checks and merged as ea553fc. |

| 2026-09-09 | Phase 4C bounded evidence and decision | No new production finding | Eleven arms passed required correctness/observations; the first 1-MiB packed arm reached its fixed deadline. The incomplete matrix is INCONCLUSIVE / KEEP files; no threshold or production change. All raw evidence is archived before owned process/data/artifact cleanup. The comparison/export charged 326.493302 seconds; campaign 918.639472 seconds, 1,778,102,272 peak bytes. Full local gates passed; final-head CI pending. |
| 2026-09-09 | Populated metadata laboratory and capability comparison | No production finding; hot-bucket Writer criterion qualifies | Both canonical FULL 100,000-row populations and all family/quota/reopen checks passed. Hot C128 occupancy/queue are 95.22%/81.87%, with 10.26% gain over C32 and stable controls. Distributed queue 79.77% misses the 80% predicate. Complete stage evidence is Writer service, not pure SQLite CPU. Measurement/export charged 292.003397 seconds; campaign 1,210.642869 seconds and 1,778,102,272 peak bytes. Evidence is archived and original owned data/processes removed. SQLite remains production; the standalone Fjall comparison is conditional only on the hot population. Full local root gate, 98 laboratory Rust tests (one ignored subprocess helper), and all 104 live Python fixtures pass; final-head CI pending. |
| 2026-09-09 | Conditional Fjall laboratory ownership and failure review | No production finding; fixed-trace adapter only | Pinned 3.1.10/SyncAll actor stages independent failed members before batch commit; exact indexes cover the populated 18-family workload. Tiny trace/128-owner/reopen fixtures and byte-for-byte late-outbox rollback pass. Native journal EFBIG returns no success; SIGKILL before commit and after durable commit/before reply preserves atomic state on reopen. Reads and close retain actual I/O owners. Observer errors drain owned work; final process I/O survives unavailable zombie `/proc` samples. Unsupported surfaces fail closed, and full production semantic/migration/backup/power-loss parity remains unproven. Paged terminal-outbox retention and missing-seed resume refusal have regression coverage. Full local gates pass. Five-pair criteria precede timing; no alternative capacity result yet. |

| 2026-09-09 | Phase 5B bounded evidence / Phase 5C decision | No production finding; INCONCLUSIVE / KEEP SQLite | SQLite's 100,000-row seed completed in 95.338541 seconds; Fjall reached its fixed 105-second preparation deadline. Zero load arms/pairs ran, so no replacement gain or protected-metric result is claimed. Process/data cleanup and hash-verified raw export passed. Metadata charged 496.775609 seconds cumulative; complete campaign 1,415.415082 seconds / 1,778,102,272 peak bytes. Local full gate and 98 Rust / 104 live Python lab fixtures pass; final-head CI/merge pending. No automatic retry or production dependency change. |

| 2026-09-09 | Final storage-evolution integration | Closed implementation and bounded decisions; no new finding | Phase 5 merged in PR #97 as `30d1f64` after all 54 checks passed for `bd9999e`; reviews/comments and open branch code-scanning alerts were empty. Earlier Phase 4C CI/integration is complete in PR #96. All five phases are delivered; production retains files, full startup scans and SQLite. The measured hot-bucket Writer limit is scoped; the alternative preparation deadline yields no replacement gain. All owned measurement data/processes/raw working artifacts and implementation worktrees/merged branches are removed. Checked evidence and the final budget remain tracked. |

| 2026-09-09 | CodeQL #41 and release integration root cause | Existing test-only alert; no new production vulnerability | The nonce constants date to `6d9f69f` (June 7). Generated key material preserves all three nonce assertions and the exact regression passes. Release hardening in `ffc9c8d` followed the last successful July 25 release: its renamed wheel, numbered-toolchain versus repository `stable` override, and custom SLSA build types were not exercised by the static policy gate. Wheel/toolchain regressions now cover the first two. GitHub-compatible workflow provenance retains exact Cairn claims; tests execute both producers and all eight consumers, rejecting altered identity, recipe, version, target, digest and attempt. Installer verification consumes the new schema. Full CI and actual publication remain mandatory release gates; no alert suppression, authority expansion or verification bypass was added. |

| 2026-09-09 | PR #103 CodeQL #44 credential-export review | Existing accepted CLI behavior; no new finding | Reviewed source 4709a52 and prior dispositions #31/#32. The shared encoder flows into the documented explicit node-local bootstrap credential output, with no new HTTP/server logging sink. Alert #44 was dismissed as `won't fix`, retaining the operator export and its stdout exposure. All PR checks passed, including CodeQL after disposition; merged as 789f23e. Local full gate, exact-string login/CLI checks and desktop/mobile autofill regressions passed. |
| 2026-09-25 | Full local gate and differential audit of performance evidence/instrumentation | No new issue filed; existing hardening items remain in the register | Reviewed changed Rust, Python and documentation against the storage ordering and bounded-observability contracts. Both warnings-denied Clippy legs, 1,511 workspace tests (5 skipped), doctests, formatting, web lint/build/browser performance checks and both npm audits, installer tests, benchmark-runner tests and release/CI policy tests pass. Cargo audit reports no vulnerability after replacing yanked `chacha20` 0.10.0 with 0.10.2; `rustls-pemfile` remains an allowed unmaintained warning. Installer verification notes were corrected. Twenty-six referenced raw JSON reports were organized under a dated evidence directory without deleting their hash-bound data. This is a local gate on an audit feature branch, not full manual proof of every code path, exact-head GitHub CI, a release, deployment or a new performance adoption. |
| 2026-09-25 | PR #110 first CI review and all-feature timing-test correction | No production security or durability finding; merge remains gated | The first all-features job exposed backend-specific assumptions in three new sampled-timing tests: enabling `io-uring` omits Tokio-only finalization substage samples. The cancellation fixture also signaled before its pending body read, allowing abort before the incomplete input-wait sample existed. The tests now explicitly select the Tokio backend and signal only when the pending read is polled; all 107 runnable `cairn-blob` all-feature unit tests pass locally (2 ignored). The same first run's mixed-feature soak completed 45,936 operations with zero errors and passing correctness/plateau checks, but exceeded the WAL peak backstop (694,079,488 versus 536,870,912 bytes). That failure is retained, not waived; exact-head CI must pass before merge. |
| 2026-09-25 | Main post-merge CodeQL/dependency/secret-alert follow-up | One existing CodeQL #45 source path fixed locally; no new public issue filed | GitHub reported one open CodeQL alert on `main` (#45, cleartext logging), zero open Dependabot alerts and zero open secret-scanning alerts. Traced #45 from a malformed administrator-supplied trusted-proxy value through config validation to startup stderr; replaced only the outward error with a fixed diagnostic and added a non-echo regression. The parser still rejects the same values. This does not certify the whole product or close the GitHub alert until a clean analysis runs on `main`; full gate and PR review are required before merge. |
| 2026-09-25 | Main CodeQL #45 re-analysis and WAL soak review | Alert remains open; second source fix in progress | PR #111 passed all 59 exact-head checks and merged as `cee0014`, but an independently dispatched full CI on `main` found the same cleartext-logging path at the generic `Config::load()` stderr sink. The proxy-specific error redaction was insufficient. A second fix replaces that sink with fixed output and exercises the actual binary with sensitive-looking invalid environment values. The same main run's soak again exceeded only its 512-MiB WAL peak backstop (712,401,592 bytes); its 32,687 operations had zero errors, byte-integrity and plateau checks passed. No ceiling was relaxed and neither failure is marked resolved by this audit entry. |
| 2026-09-25 | Recurrent WAL peak under mixed-feature soak | Fixed in PR #112; merged-main soak passed | The PR #112 initial strict soak again peaked at 709,756,552 bytes against the unchanged 536,870,912-byte ceiling. Its 33,073 operations had zero errors, byte-integrity and plateau checks passed. The 64-MiB size-triggered checkpoint was inspected only once per ten seconds, allowing hundreds of MiB of writes between probes. The merged fix polls the existing sidecar once per second when the size trigger is enabled, retains the same checkpoint conditions and writer-thread busy behavior, and leaves the soak gate unchanged. The cadence regression and separately dispatched exact-main mixed-feature soak passed at `6187907`; this is a CI backstop result, not a worst-case WAL size guarantee. |
| 2026-09-25 | PR #112 and exact merged-main re-analysis | WAL gate passed; CodeQL #45 still open | All 59 exact-head PR checks passed and PR #112 merged as `6187907`. A separately dispatched full CI on that exact main commit passed, including mixed-feature soak under the unchanged WAL ceiling and Rust CodeQL analysis. GitHub nevertheless moved CodeQL #45 to `main.rs:226`, the backup-topology stderr sink, on the new commit. The alert was not dismissed or called fixed; the next patch removes that sink's environment-derived output and must be verified on main. |
| 2026-09-25 | PR #113 and exact merged-main CodeQL closure | CodeQL #45 fixed; no open GitHub security alerts | PR #113 fixed the backup-topology stderr output without widening accepted topology. Local owning unit/integration tests, warnings-denied server Clippy and all 59 exact-head PR checks passed; merged as `d0dcd5d`. Separately dispatched full CI on that exact main commit passed, including GNU/all-features tests, mixed-feature soak, large-object and sustained replication, and Rust CodeQL. GitHub marked #45 fixed and reported zero open code-scanning, Dependabot and secret-scanning alerts on main. This records the automated gates, not a guarantee that every code path or deployment is vulnerability-free. |
| 2026-12-16 | Full repository audit at `64e96ac`: security, storage/metadata races, protocol, runtime, console/deploy and performance | None filed; 63 confirmed security/durability/protocol/runtime/console findings (14 High, 8 Medium-High, 19 Medium, 22 Low/Low-Medium) and 18 performance findings; operator review/private disclosure pending | Independent seven-domain finder/verifier pass; consolidated report at `docs/security-performance-reliability-audit-2026-12-16.md`. Two failures reproduced with added tests in a disposable copy: SQLite sidecar rebuild loses Object Lock; XML parser trims significant whitespace in keys. No source fixes during the audit, no pushes or GitHub issues; unpatched details remain local per AUDIT §6.1 and SECURITY.md. |
| 2026-12-17 | Four-lane remediation implementation of the 2026-12-16 audit | 77/81 confirmed findings fixed; 4 partial/owner-decision items remain | Local integration (`auditfix/integration`, merged to `main`) fixed security/authz, rebuild durability/lock/TTL/incarnation checks, overlay races, auth/header/TTL/protocol edge cases, console races, and all 18 performance items; SQLite schema v47/libSQL v44. Validation: fmt, clippy default+all-features, workspace tests default+all-features, doctests, web lint/build/audits, shellcheck/installer/policy tests green; `cargo-audit` unavailable. Remaining partials: STO-03 cancelled-write durable marker, STO-19 full immutable incarnation id, STO-20/NV-01 sidecar policy, PERF-16 submit ownership API; NV-02/NV-07 documented boundaries. Broad benchmarks not rerun. Full details in report §15. No push, release, or GitHub issue filed. |
| 2026-12-17 | Independent panel close-out of the 2026-12-16 audit | All 81 confirmed findings fixed; NV-01/NV-02/NV-07 resolved; targeted measurement evidence recorded | Panel Q1–Q7 majority decisions implemented and merged locally through `e8664bc`: STO-03 staged/committed metadata marker and finalize-before-ACK ordering (with a measured material ordinary-PUT latency cost: +5.9 ms 4 KiB inline / +11.5 ms sidecar; flagged as the correctness cost of durable committed metadata); STO-19 immutable bucket incarnation id (SQLite v48/libSQL v45); STO-20/NV-01 protected rebuild paths; PERF-16 shared-mutation `submit_shared(Arc<Mutation>)` and borrowed apply across all production stores; NV-02 single-worker webhook invariant documented/guarded; NV-07 central concrete payload SHA-256 verification for 17 bounded non-PUT body operations. Q7 release-mode measurements recorded in `docs/benchmarks.md` §17 and `docs/performance-evidence/2026-12/q7-closeout-2026-12-17.txt` (PERF-01 linear 1000-prefix listing, PERF-02 ~150× quota-cache metadata reduction, M-1/M-3–M-6 unmeasured); no broad benchmark/soak. Final validation: fmt, clippy default+all-features, workspace tests default+all-features, doctests, docs check, web lint/build/audits (one moderate dev-only `node-semver` advisory), shellcheck/installer/policy tests green; `cargo-audit` unavailable. Disposable worktrees/sessions cleaned. Full details in report §15. No push, release, deployment or GitHub issue filed. |
