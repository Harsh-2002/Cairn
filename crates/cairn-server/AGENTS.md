# cairn-server

The binary (`cairn`, `default-run`). Wires the concrete engine stack, runs the hyper/rustls server
with ordered graceful shutdown and the background loops, owns the `CAIRN_*` config, and carries the
CLI. This is the **only crate that names concrete impls** — everything else is trait-generic.

## Layout (`src/`)
- `main.rs` — entrypoint + the `Command` enum (clap). Node-local commands operate on the data dir
  from config: `serve` (default), `validate-config`, `bootstrap`, `integrity [--repair]`, `migrate`,
  `backup <dir>`, `restore <dir>`, `storage-baseline <empty-backup-dir>`. `healthcheck` reads config
  but bypasses the node lock and storage: `healthcheck.rs` probes the configured S3 readiness
  endpoint, with bounded HTTP and exact configured-certificate TLS pinning. Remote-admin commands (`bucket`/`user`/`replication`/`object`/
  `share`/`overview`/`oidc`, ARCH 24.2) use the shared `cairn-client` library — dispatched **before**
  `Config::load()`, they never touch the local data dir. `cairn oidc status|set|test` manage the
  remote OIDC settings API; `set` reads the client secret from a file/stdin, never prints it, and
  uses the server revision for optimistic concurrency. **One exception**: `replication audit` is NODE-LOCAL (a
  dispatch guard lets it fall through to `Config::load()`), because it reads the durable version-row
  ledger no API exposes; `--verify` additionally re-derives each source plaintext MD5 and GETs the
  replica. See `replication_audit.rs`.
- `node_lock.rs` — non-waiting advisory exclusion shared by every command accessing node-local
  storage (`validate-config` and `healthcheck` bypass it). It locks both the data root and configured database identity,
  making built-in backup/restore explicitly offline relative to `serve`. Lock files open with
  no-follow semantics; database symlinks/hard links and database parents nested below the data root
  are rejected. The snapshot format supports only one SQLite shard; it refuses other topologies,
  uses `VACUUM INTO`, preserves `.staging/multipart`, and publishes a versioned size/SHA-256-bound
  manifest last. Restore rejects snapshot sidecars/symlinks/forward schemas, validates the copied
  key bindings without changing them, and uses the staged Writer to establish fresh storage
  ownership and clear copied coverage/cleanup claims before publication. Intents, debt and live
  references remain intact. A private receipt binds the prepared inode, bytes, schema and generation;
  it is checked before and after rename while the original snapshot manifest remains unchanged.
  Staged and old-generation SQLite connections close before their exact sidecars are removed and
  synced. Immutable SQLite reads are limited to the closed, sidecar-free prepared image. Blob
  restore is no-replace: an existing immutable
  path is accepted only when byte-identical, and new paths publish by hard link with an
  `AlreadyExists` re-check. A non-zero reconciliation error count makes restore fail.
- `baseline.rs` — explicit offline, single-SQLite coverage under the retained node lock. Every
  start/resume creates and validates a fresh safety snapshot, closes its source Writer, then
  checks key bindings before beginning a fresh generation/run and durable legacy-accounting hold.
  Complete database-only classification precedes intent resolution and exact physical cleanup;
  reverse-authority validation, unconditional journal absence and namespace sync precede legacy
  release authorization. Bounded legacy release runs while held; only completion clears the hold.
  Startup and reclaiming maintenance reject any shard's hold before generation/recovery; a held
  restore publishes its prepared image but returns baseline-required without reconciliation.
  The snapshot validates database/reference structure, not an actual restore drill or pre-upgrade
  rollback image. Full startup scans remain mandatory even after completed coverage.
- `integrity --repair` uses the ordinary writer deletion gate with a trusted timestamp and denied
  governance bypass. Missing-blob rows that are still retained or legally held remain as explicit
  `protected_unresolved` damage and make the command fail; the repair must never erase WORM
  metadata merely to make reconciliation look clean.
- `replication_audit.rs` — the source-side enumeration of **encrypted + terminally replicated +
  created before an explicit cutoff** versions: the population the pre-release-X plaintext seam
  damaged (ARCH 20.5). Shared by the CLI and by `background.rs`'s suspect gauges. Reads
  `object_versions.replication_status`, NOT the outbox — the outbox is pruned at
  `CAIRN_REPLICATION_RETENTION_SECS` and lies by omission. **The cutoff is mandatory and never
  defaulted** (`--before` / `CAIRN_REPLICATION_AUDIT_BEFORE`, parsed by `parse_cutoff`): a version
  encrypted and replicated *after* the fix is equally encrypted and equally `completed`, so an
  unbounded predicate counts healthy replicas forever and can never converge. The cutoff applies to
  **two** clocks: `created_at` AND `replicated_at` (schema v23, stamped by `MarkReplicationDone`) —
  `created_at` alone cannot converge either, since it is never rewritten, so a REPAIRED version would
  match forever and the gauge would return to its pre-repair value *because* the repair worked. A
  NULL `replicated_at` (never shipped, or a pre-v23 row) counts as suspect: an upgraded node
  over-reports once and re-ships, which is the right side to err on. `repair_pending`
  (in-window `pending`/`claimed`) is reported separately because a forced requeue empties the suspect
  count *before* any byte re-ships. Convergence is `repair_pending == 0` AND `present_and_suspect ==
  non_current_suspect` — NOT both at zero: the requeue deliberately leaves a non-current version
  whose outbox row was pruned stamped `completed` (nothing can ship it, so `pending` would pin this
  gauge above zero forever), and TRAP 2 already says those are unrepairable in place. That floor is
  published as its own gauge so the alert can subtract it. `--verify` skips non-current
  versions: its GET carries no `versionId`, so comparing one against the destination's current object
  manufactures false `Mismatched` verdicts.
- `config.rs` — **the `CAIRN_*` env config** (strict Figment, `default` + `deny_unknown_fields`).
  `Config::default()` overlaid with env; `validate()` fails fast on load. Add a knob here with a doc
  comment AND validation (ARCH 28). `ReplicationTarget`, `LogFormat` live here too. SSE/STS knobs:
  `CAIRN_STS_ENABLED` (opt-out, default on), `CAIRN_ENCRYPT_AT_REST` (opt-in transparent at-rest),
  `CAIRN_KMS_KEY_IDS` (comma-separated SSE-KMS allow-list → `parse_kms_key_ids`; unset = accept-all),
  `CAIRN_REPLICATION_AUDIT_BEFORE` (the encrypted-suspect audit cutoff; unset = the loop is off).
  `CAIRN_OIDC_*` provider variables are the sole approved runtime-setting exception (ARCH 14.8):
  any of them makes the environment authoritative over SQLite OIDC settings; validate via
  `cairn_control::oidc::validate_oidc_settings` and keep `CAIRN_OIDC_CLIENT_SECRET` opaque/redacted.
- `stack.rs` — `build()` assembles `AppStack`; `open_meta` honours `CAIRN_META_BACKEND`
  (`sqlite`|`libsql`|`turso`) and `CAIRN_META_SHARDS`; `build_crypto` builds the key ring;
  `initialize_key_state` is the #29 startup identity/retire check. It preflights the durable
  id→full-SHA-256 binding and every re-wrap-progress read on **all** SQLite shards before writing any
  key-state row or allowing bootstrap/migration to seal a secret; every read/write error and
  same-id key replacement is fatal. A matching legacy eight-hex row is upgraded on the Writer, while
  `crypto-status` abbreviates the full durable value separately. Before listener bind, startup recovery
  changes every orphaned multipart `completing` claim back to `active`, clears its attempt token,
  and changes every replication
  `claimed` lease back to `pending`; both mutations broadcast to all physical metadata shards and
  a failure is fatal. Full blob reconciliation follows claim recovery, so an ambiguous live release
  is resolved before bind. Wires the S3 service's SSE `KeyProvider`
  (`cairn_protocol::LocalRingProvider` from `CAIRN_KMS_KEY_IDS`), `with_encrypt_at_rest`, and the
  `StorageWriteRuntime` with the committed generation, actual node-lock lifetime, bounded
  recovery admission and synchronous enqueue into the retained FIFO worker. Multipart requests
  capture their complete plan before Writer admission; ordinary PUT/Copy capture theirs before the
  publication savepoint. Recovery waits for backend and kernel quiescence,
  resolves exact intent through the Writer and drains cleanup claims. Startup retains full
  reconciliation; intents and all cleanup claims protect paths. Only a successful full scan may
  retire legacy accounting; protocol-2 debt still requires exact durable cleanup.
- `sidecar_rebuild.rs` — the protocol-3 startup index rebuild: walks every bucket directory, reads
  each `CRNI` trailer or `<uuid>.meta` sidecar, validates it against its data file, and inserts the
  missing index row before readiness. It never invents or deletes rows, logs and skips corrupt or
  mismatched metadata, and runs in addition to the mandatory full reconciliation scan. It creates no
  buckets, users or policies.
- `sts.rs` — the **AWS-STS wire surface** (ARCH 14): `Action=AssumeRole` / `Action=GetSessionToken`
  as a form `POST /` on the S3 data-plane port, returning AWS-STS XML. A dedicated `sts`-scoped
  SigV4 verification (`AuthChain::authenticate_sts`, no dev bypass) mints a `CAIRNTMP…` session over
  `Mutation::CreateSessionCredential`; sessions stay least-privilege (never broader than the caller).
  Administrator sessions use `cairn_authz::intersect_admin_session_policy`: a supplied boundary
  contributes the only Allows and all parent identity Denies survive; without a boundary it emits
  full S3 plus those Denies. The console presigner reuses this same helper. Effective-policy
  synthesis returns `Result`: any identity-policy read/parse error, owned-bucket listing error, or
  composition failure aborts minting as opaque `InternalFailure`, never a partial policy.
- `server.rs` — the accept/serve loops, the outer middleware (request id, span, concurrency
  `Semaphore`, timeout), graceful shutdown, and `/healthz` `/readyz` `/metrics`. Readiness is
  withdrawn before the shared stop signal. Listener drains return a typed report, force-cancelled
  connections are awaited, then, after ordinary producers also stop, the storage recovery queue receives its FIFO drain sentinel. The
  retained signal/TLS-reload tasks abort on owner drop. The final `shutdown complete` line is gated
  on HTTP, ordinary workers, request-tail recovery, final persistence, and auxiliary joins. Each
  accept loop receives an immutable `ListenerRole` (data or control); never infer or widen it per
  request.
- `proxy.rs` — strict `CAIRN_TRUSTED_PROXIES` IP/CIDR parsing plus the shared, right-to-left
  `Forwarded` / `X-Forwarded-For` provenance resolver. Forwarding metadata has no authority unless
  the immediate TCP peer is allow-listed. Its typed direct/forwarded/unavailable client result must
  flow unchanged through authentication, `S3Request`, and `aws:SourceIp`; missing, malformed, or
  conflicting provenance from a trusted peer must never fall back to the proxy address. The
  plaintext fast path must use the same resolver and fall back when that result is unavailable.
- `adapter.rs` — hyper ⇄ `S3Request`/`S3Response`; this is where the closed listener route matrix
  runs before authentication/body processing and path-style addressing enters the S3 service; also
  the management adapter, console session cookie authentication/logout, OIDC public browser route
  dispatch, durable-session console presigner, persistent-share mint/redemption, and
  `crypto-status`. Console OIDC cookies carry an opaque prefixed token resolved through
  `oidc::session_principal`; local access-key cookies keep the existing Bearer path. Share mint
  returns the bearer token/absolute URL once and persists only its domain-separated lookup hash;
  redemption must hash the path token, while management uses the stable non-secret share id.
- `oidc.rs` (with `oidc/provider.rs`, `oidc/token.rs`) — console-only OIDC status/start/callback:
  sealed short-lived transaction cookie (state/nonce/PKCE S256), guarded discovery/JWKS/token
  exchange, asymmetric ID-token verification, exact group policy, atomic `FinishOidcLogin`
  provisioning/session creation, and per-client login rate limiting. Never log codes/tokens/claims/
  secrets; callback failures use fixed `oidc_error` codes. `config.rs` owns the `CAIRN_OIDC_*`
  environment source (authoritative when any variable is set).
- `background.rs` — `spawn()` starts the loops: multipart sweeper, lifecycle scanner, webhook,
  integrity scrub, WAL checkpointer, replication worker pool, the #29 re-wrap + counter-sync, and the
  **opt-in, 6-hourly** encrypted-suspect audit pass — spawned only when `CAIRN_REPLICATION_AUDIT_BEFORE`
  is set (unset = the loop never runs, no gauge, no warn, zero cost), and deliberately NOT in
  `metrics_loop`: it is a version-row walk costing one point query per version in a replicating
  bucket, and `replication_status` has no index — a scrape must never trigger it. It also retains the
  Tokio storage recovery consumer until HTTP and ordinary producers, including imports, stop.
  Only then may the server append its FIFO sentinel. Recovery capacity and node exclusivity
  survive through actual backend jobs. Quiescence/metadata/sync failures preserve durable work
  for restart and make shutdown incomplete. Cleanup claims retain quota until durable absence,
  never merely until a request timeout or expired lease.
  `spawn()` returns retained
  ownership of every loop; shutdown checks precede every new pass/claim batch, one shared deadline
  joins or aborts-and-joins ordinary workers, and only after HTTP, workers, and request-tail recovery
  stop does the final request-metrics → seal-counter → SQLite-checkpoint tail run. Never reintroduce
  a detached spawner or discard a drain/finalization error. `spawn()` creates exactly one
  `ReplicationSinkRuntime` before the replication worker loop and threads clones through every
  env/named/stored-target construction path; never move that resource inside a worker or per-drain
  loop.
- `metrics_agg.rs` — sharded in-process request-metrics aggregator (zero DB I/O on the hot path;
  batched flush through the single writer). `observability.rs` — tracing + Prometheus recorder.
- `key_rewrap.rs` — the #29 re-wrap worker (sqlite-only, one per shard); reseals the DEK onto the
  active key while **flatten-preserving** the SSE descriptor's additive `mode`/`kms_key_id` labels,
  so a rotation never drops them (an at-rest object must not silently start advertising `AES256`).
  `SEALED_SECRET_STREAMS` is the single exhaustive registry shared by the worker, startup gate, and
  crypto-status endpoint: object versions, user SigV4 secrets, replication-target credentials,
  notification HMAC keys, temporary-session secrets, import-job source secrets, and the OIDC client
  secret. Import history remains covered until pruned. OIDC sessions store only domain-separated
  token hashes; the client secret re-wrap path must preserve the singleton config revision and
  every other field. A separate pre-bind migration seals legacy plaintext notification
  keys on **every** metadata backend even when periodic rewrap is disabled. Every periodic config
  write is CAS-protected and invalidates the raw-store-bypassed cache entry; a read/open/CAS failure
  leaves that stream incomplete.
  `sse.rs` — the console SSE pulse channel + ticket mint. `tls.rs` — TLS load + SIGHUP reload.
- `archive.rs` — optional version-pinned S3 archive and restore work in the existing lifecycle loop.
  Use the guarded transport, verify the entire pinned version, and check the exact Writer receipt.
  Keep local payloads by default. Opt-in `CRNA` exchange needs FULL single-shard SQLite, exact
  receipt ownership, verified remote bytes and durable backup materialization before detachment.
  The `failpoints` build alone exposes archive process exits after restored file sync (86),
  restore receipt commit (87) and eviction sync (88); see `conformance/goal_archive_crash.py`.
- `fast_get.rs` / `sendfile.rs` / `ktls.rs` — plaintext and qualified kTLS `sendfile(2)` GETs; **`#[cfg(all(feature =
  "fast-io", target_os = "linux"))]` only** (modules absent otherwise). Its blocking socket work
  must go through `interruptible_blocking_socket`: the async owner keeps a duplicate fd, shutdowns
  it on the shared stop signal, and awaits the blocking handle. A raw/dropped `spawn_blocking`
  handle can outlive the HTTP drain and is forbidden.
- `import_run.rs` — the background S3-import worker: a single scheduler/claimer reclaims orphaned
  (crashed, stale-lease) jobs at startup through the indexed, one-id-at-a-time selector, then
  overlaps a bounded set of pending jobs against one process-wide FIFO object semaphore, running
  the `cairn-import` engine and persisting per-bucket progress/cursors as the resumable checkpoint.
  Its persistent poll heartbeat also drains a fixed budget of row-capped `PruneImportJobs`
  transactions using `CAIRN_IMPORT_RETENTION_SECS`; never restore a full-history read or unbounded
  retention delete to either path. Source/copy
  deadlines release permits before retry backoff, so one stalled job cannot block later work.
  `import_dest.rs` —
  `LocalDestWriter`: lands imported objects through the real `S3Service::handle` (a trusted
  root-admin principal, replaying metadata/tags as request headers) so encryption, compression,
  quota, versioning, and events all apply exactly as a normal upload.

## Notes
- **Two listeners.** S3 + native `/api/v1` + `/share/…` shares + `/healthz` `/readyz` `/metrics` on `CAIRN_API_ADDR`
  (:7373); console + `/api/v1` + SSE + forced-download `/share/…` on `CAIRN_CONSOLE_ADDR` (:7374; `off`/`none` for headless). Infra
  endpoints use a fixed four-request budget independent of the application limiter and fail fast
  when full; metrics is capped at two of those lanes so scrapes cannot starve readiness. These are
  explicit route matrices: sessions/events are console-only; native administration requires explicit credentials.
- **Crypto fails closed; `unsafe` is forbidden.** `#![forbid(unsafe_code)]` on every build except
  `fast-io`, which relaxes to `deny` for the SAFETY-commented syscall blocks. Never widen this.
- **Startup refuses to bind a public address with insecure dev defaults** (built-in dev master key
  or default root secret) unless `CAIRN_ALLOW_INSECURE=true` — a hurried deploy cannot come up fully
  functional and fully insecure. Keep this guard.
- **Readiness gates real traffic.** `/readyz` stays false until migrations + reconciliation finish
  (the durability ordering in ARCH 8 — don't reorder), then probes each metadata read pool with an
  uncached constant-row query plus every concrete SQLite writer. Shutdown is signal → readiness
  false → stop accepts/new worker passes → bounded HTTP+ordinary-worker drain → drain/join the
  multipart cancellation-recovery queue → final metrics/counters/WAL tail. Aborted durable work is
  safe (leases/cursors recover), but its forced cancellation still makes the current shutdown
  report incomplete.
- The multipart sweeper aborts sessions only on the Writer's typed `Aborted` terminal outcome.
  Exact debt authorizes physical cleanup only after owning I/O quiesces. `NotOwner` preserves
  a concurrent Complete's parts and is not a sweep failure. Reservation age never authorizes
  deleting an admitted active attempt. This same task drains exact cleanup on a one-second idle
  cadence, immediately continuing full successful 1,000-path batches with eight concurrent
  cleanups and a 30-second batch deadline. It yields/checks shutdown between batches and checks
  the separately configured stale-session/credential deadline, so sustained cleanup cannot
  suppress those passes. Failed or cancelled claims remain durable.
- Two features change the link/build, not behaviour: `meta-async` links the libSQL/Turso backends
  (and triggers a `-z muldefs` workaround in `build.rs` for the dual-bundled-SQLite collision);
  `fast-io` is experimental Linux-only. The **shipped static-musl
  release is default-features** — neither is on.
- Config tests use figment's `Jail` (serialized, hermetic env). A restricted sandbox can't bind
  listen sockets — run live/e2e with the sandbox disabled.

## Pointers
- Spec: `docs/configuration.md` (28), `docs/control-plane.md` (22–24), `docs/data-plane.md` (6–7),
  `docs/delivery.md` (31). #29 key-rotation runbook: `docs/operations.md`.
- See the root `../../AGENTS.md` for the gate, the 4(+1)-site mutation rule, and workspace invariants.

- Scrub prefers the internal ingest BLAKE3/SHA-256, then legacy FULL_OBJECT checksums, then single-part
  MD5. Composite-only legacy rows remain counted skips; never invent a baseline by scrubbing. A
  missing blob is `superseded` only when re-reading the exact version shows the row was removed or
  its storage path changed; an unchanged row/path still counts as `missing_blob` corruption.
  `CAIRN_SCRUB_BYTES_PER_SEC=0` preserves unthrottled behavior; positive values pace logical bytes
  and shutdown cancels both reads and sleeps.
- Shutdown joins the overlay fold task after draining acknowledged writes and before the final
  checkpoint; the WAL admission pause is an RAII guard so task abort/panic resumes writers. Import
  startup reclaim retries transient metadata errors and a periodic reaper resets expired non-active
  running leases.

Schema/storage compatibility is validated before metadata maintenance. Sharded SQLite preflights
every existing file before opening any Writer; snapshots and restore staging use the same read-only
SQLite guard. This does not make previously released older binaries safe downgrade targets.

`endpoints.rs` resolves public origins for diagnostics and link minting. Configure `CAIRN_API_PUBLIC_URL` and `CAIRN_CONSOLE_PUBLIC_URL` behind ingress; only direct loopback requests infer the opposite port. Retired environment names are errors. Console download content is always an attachment, never active inline content.
