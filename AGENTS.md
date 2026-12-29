# AGENTS.md — Cairn

Cairn is a production-grade, **S3-compatible object store** written from scratch in pure Rust.
Object bytes are plain files on a POSIX filesystem; per-object metadata rides in the object's own
durable file; SQLite is the rebuildable object index and the control-plane authority. It ships as one
static binary with transparent compression, native TLS, async bucket replication, an embedded React
console, and a CLI.

> The **engineering specification is the single source of truth** and lives in [`docs/`](./docs),
> split into focused, section-numbered reference documents. The
> **section numbers are stable** — code comments say e.g. "ARCH 28"; use the table below to open the
> exact document instead of grepping. Read the relevant doc before any non-trivial change.

**Orientation for agents.** This file is the entry point and covers *how* to work here. Three more
things to know:
**[`CONTRACT.md`](./CONTRACT.md)** holds the hard architectural ceilings — the things you may not
decide alone, where the correct move is to stop and ask rather than to build.
**[`AUDIT.md`](./AUDIT.md)** is the reusable security/architecture review playbook — a living doc with
a ground-truth register of known-fixed and known-open items and a required GitHub-issue-per-finding
workflow; read it before starting any security or architecture audit, and update it (don't just
produce a one-off report) when you finish one. And every crate and major directory carries its own
`AGENTS.md` (e.g. [`crates/cairn-meta/AGENTS.md`](./crates/cairn-meta/AGENTS.md),
[`web/AGENTS.md`](./web/AGENTS.md), [`conformance/AGENTS.md`](./conformance/AGENTS.md)) with
folder-scoped context; read the nearest one before changing code in that directory.

## Documentation map — open the doc for what you're touching

| Need | Document | Sections |
|---|---|---|
| Summary, scope, why-Rust, baseline architecture | [`docs/overview.md`](./docs/overview.md) | 0–5 |
| System/node model; concurrency, runtime, I/O | [`docs/data-plane.md`](./docs/data-plane.md) | 6–7 |
| Durability & crash consistency; storage layout; compression | [`docs/storage-durability.md`](./docs/storage-durability.md) | 8–10 |
| Metadata store (writer/WAL/cache); trait spine | [`docs/metadata.md`](./docs/metadata.md) | 11–12 |
| S3 protocol, versioning, tagging, CORS, lifecycle, request lifecycles | [`docs/s3-api.md`](./docs/s3-api.md) | 13, 16–19, 21 |
| Authentication & authorization (SigV4/Bearer, policy/ACL/BPA/ownership) | [`docs/auth.md`](./docs/auth.md) | 14–15 |
| Bucket replication | [`docs/replication.md`](./docs/replication.md) | 20 |
| Management API, web console, CLI | [`docs/control-plane.md`](./docs/control-plane.md) | 22–24 |
| **Configuration reference (`CAIRN_*`)** | [`docs/configuration.md`](./docs/configuration.md) | 28 |
| Error model + security & threat model | [`docs/security-errors.md`](./docs/security-errors.md) | 25, 27 |
| Metrics, logging, audit | [`docs/observability.md`](./docs/observability.md) | 26 |
| Testing, conformance, performance | [`docs/testing-performance.md`](./docs/testing-performance.md) | 29–30 |
| Build/deploy, roadmap, decision log, appendices | [`docs/delivery.md`](./docs/delivery.md) | 31–34 |

Operator runbooks (not the spec): [`docs/operations.md`](./docs/operations.md) (deploy + master-key
rotation), [`docs/backup-restore.md`](./docs/backup-restore.md),
[`docs/disaster-recovery.md`](./docs/disaster-recovery.md),
[`docs/migration.md`](./docs/migration.md) (import from another S3 store),
[`docs/s3-api-matrix.md`](./docs/s3-api-matrix.md), [`docs/benchmarks.md`](./docs/benchmarks.md).
web console visual system: [`docs/design.md`](./docs/design.md). Doc index: [`docs/AGENTS.md`](./docs/AGENTS.md).
External-monitoring dashboard (OpenObserve, generated): [`dashboards/`](./dashboards).

## Build, test, and the gate

The binary is `cairn` (`cargo build --bin cairn`). The offline `cairn backfill-sidecars` command
writes missing sidecars for assembled objects that predate them and, with `--upgrade-v1`, replaces
an existing v1 record with the row's current record (v3 with BLAKE3, or v2 for a legacy row) after an
identity check; it requires the node lock. The following is the **full validation gate**
for code, build, dependency, automation and mixed changes. CI uses `.github/workflows/validate.yml`
and must be green before the change is finished. Ordinary documentation-only PRs use local-link,
anchor, shell-example and workflow-policy checks instead (ARCH 31.7):

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings        # also run with --all-features
cargo nextest run --workspace                                # + cargo test --workspace --doc
cargo audit
(cd web && npm install && npm run lint && npm run build \
  && npm audit --omit=dev --audit-level=moderate && npm audit --audit-level=high)
shellcheck -s sh install.sh tests/install.sh && sh tests/install.sh
```

`make check` runs the fast gate (fmt + clippy + nextest + doctests) in order, aborting on the first
failure; `make check-all` adds the `--all-features` clippy leg, the web console build, and the
standalone-installer shell checks. `make help` lists every target. The `Makefile` is a thin front
door over `cargo` and the conformance harnesses — it doesn't replace them, and the raw commands
above remain the source of truth.

- Toolchain is pinned in `rust-toolchain.toml` (stable). Warnings are denied; `unsafe_code`, `dbg!`,
  and `todo!` are lints — keep them out of committed code.
- `web/` is excluded from the cargo workspace. The built `web/dist` is embedded into `cairn-web` via
  `rust_embed`; without a real `npm run build` the crate compiles against a placeholder that fails
  the `index_referenced_bundles_are_embedded` test.
- The optional `cairn-meta-async` backend (libSQL/Turso) is glibc-only and is excluded from the
  static musl build.

## Workspace layout (`crates/`)

- `cairn-types` — the 9 traits (the spine), domain types, the error tree, in-memory doubles
  (`feature = "testing"`); depends on no engine.
- `cairn-meta` — the default SQLite `MetadataStore`: one group-committing **Writer** + a WAL read
  pool + a read-through cache. Schema/migrations in `schema.rs`; mutation SQL in `apply.rs`.
- `cairn-meta-async` — libSQL/Turso async backend (beta, glibc-only); mirrors `cairn-meta`'s SQL.
- `cairn-blob` — local-filesystem `BlobStore`: durable commit, block compression, reconciliation.
  The only crate doing general filesystem syscalls; the isolated `cairn-reflink` wrapper owns the
  single copy-on-write cloning `ioctl`.
- `cairn-reflink` — the only `unsafe` seam: one `FICLONERANGE` wrapper with copy-on-write
  isolation tests. Cloning is an optimization and every error falls back to a byte copy.
- `cairn-crypto` — `Crypto` (AES-256-GCM envelope + zeroize), `Clock`, `PublicUrl`.
- `cairn-auth` / `cairn-authz` — SigV4 + Bearer authenticator chain; pure policy/ACL/BPA/ownership engine.
- `cairn-net` — the SSRF guard: `validate_endpoint` (validate-time) + `GuardedResolver`/
  `guarded_http_connector` (connect-time, closes the DNS-rebinding gap). Every outbound dialer
  (replication, webhooks, import) goes through this.
- `cairn-xml` — the S3 request/response XML codec (quick-xml).
- `cairn-protocol` — S3 handlers, the request lifecycles, the streaming chunked decoder. The S3
  surface lives in `service.rs`; SSE (SSE-S3, transparent at-rest, SSE-KMS incl. part-level multipart)
  seals/opens here, with the `KeyProvider` trait + `LocalRingProvider` (label-only KMS) in
  `keyprovider.rs`. `overlay.rs` holds the bounded acknowledged-write overlay and its asynchronous
  index fold.
- `cairn-replication` / `cairn-lifecycle` — outbox-driven replication engine; lifecycle scanner.
- `cairn-webhook` — outbox-driven webhook event-notification delivery engine (mirrors `cairn-replication`).
- `cairn-import` — streaming, bounded-concurrency engine that imports buckets + objects from a
  remote S3-compatible store (MinIO/Garage/R2/AWS/another Cairn) into this node; trait-generic like
  `cairn-replication`, wired to a concrete `SourceReader`/`DestWriter` by `cairn-server`.
- `cairn-control` / `cairn-web` — management JSON API (`/api/v1`); embedded React console (source in `web/`).
- `cairn-server` — the binary: wires the concrete stack (`stack.rs`), the hyper/rustls server,
  background loops (`background.rs`), config (`config.rs`), the CLI subcommands (`main.rs`), and the
  startup index rebuild from object files (`sidecar_rebuild.rs`).

## Conventions & invariants (get these right)

- **Configuration is environment-only.** Everything is `CAIRN_*` env vars parsed by strict Figment
  (`deny_unknown_fields`) — no config file, no CLI flags. Add new knobs to
  `crates/cairn-server/src/config.rs` with a doc comment **and** validation (ARCH 28). The sole
  human-approved runtime-setting exception is OIDC console provider configuration (ARCH 14.8):
  `CAIRN_OIDC_*` is authoritative when any variable is set; otherwise settings live in SQLite via
  the admin API/console/`cairn oidc` CLI, with the client secret sealed under the master key and
  registered in the sealed-secret rewrap stream. OIDC browser routes are console-listener-only,
  never S3 credentials; local access-key sign-in remains break-glass.
- **Two listeners.** S3 + native `/api/v1` administration on `:7373` (`CAIRN_API_ADDR`); web console + session-authenticated `/api/v1` and forced-download shares on
  `:7374` (`CAIRN_CONSOLE_ADDR`; set to `off`/`none` for headless). `/healthz`, `/readyz`, `/metrics` are
  served on the S3 port under a small dedicated infrastructure concurrency budget. The AWS-STS surface (AssumeRole /
  GetSessionToken, `cairn-server/src/sts.rs`, `CAIRN_STS_ENABLED`) is a form POST on the S3 port.
- **All writes go through the single `Writer`** (group-commit, savepoint-isolated batches) in
  `cairn-meta`; reads use the WAL read pool. Never open ad-hoc write connections.
- **The 4(+1)-site rule.** A new `Mutation` or shared read must be mirrored in
  `crates/cairn-meta/src/apply.rs` **and** `crates/cairn-meta-async/src/apply.rs`, plus the
  in-memory double in `cairn-types`. A new **per-bucket** `Mutation` must also be classified in
  `cairn-meta/src/shard.rs` — both `ShardedMetadataStore::submit`'s routing match and
  `mutation_bucket` (both now exhaustive, so the compiler forces this). Schema changes are
  **append-only** migrations in `cairn-meta/src/schema.rs` (never edit an applied migration; latest
  is v51 — v21 per-part multipart DEKs, v22 multipart KMS intent, v23
  `object_versions.replicated_at` + the outbox `(bucket_name, key)` index, v24 bounded import
  scheduling/history/retention indexes, v25 hash-only one-time object-share capabilities, v26
  bounded multipart staging reservations, cleanup debt, and O(1) quota/cardinality counters, v27
  multipart initial tags/Object Lock intent (including the legacy-intent proof marker) and
  orphan-lock cleanup, v28 lifecycle row identity in the current-listing covering index, v29
  exact-token multipart completion ownership, v30 replication claim fencing, v31 authenticated
  multipart replica intent, v32 internal plaintext SHA-256 integrity baselines, v33 durable remote multipart cleanup, v34 current-visible roll-ups, v35 storage compatibility,
  v36 exact storage intent/cleanup journals, v37 multipart scratch-alias ownership,
  v38 offline baseline identity and legacy-accounting hold, v39 multipart download filename
  metadata, v40 object TTL expiry (`object_versions.expire_at`, due-sweep index, and the
  current-listing covering index), v41 multipart completed-object part layout
  (`object_versions.multipart_parts`) for `GET`/`HEAD ?partNumber`, v42 BLAKE3 internal integrity
  baselines (`object_versions.internal_blake3`, legacy `internal_sha256` retained, sidecar v3, and
  storage protocol floor 3), v43 dropped the explicit `idx_object_versions_bkv` index that
  duplicated the `UNIQUE(bucket_name, key, version_id)` auto-index (lookups and version-ordered
  seeks use the auto-index; the drop removes one index-page write per unversioned delete), v44
  rebuilt `object_versions` `WITHOUT ROWID` with `PRIMARY KEY (bucket_name, key, version_id)`,
  keeping `id` as a uniquely indexed plain column and dropping the partial `latest_cover` index in
  favour of the clustered key order (lock rows survive the rebuild), v45 restored O(1)
  current-version access on versioned buckets with the slim partial `idx_object_versions_current`
  (`(bucket_name, key) WHERE is_latest = 1`): point lookups and the PUT demote name it with
  `INDEXED BY`, and current listings use it only for buckets that are or were versioned
  (unversioned listings keep the clustered scan), v46 added the sharded `user_quotas` projection,
  `import_jobs.run_token` claim fence, and `multipart_uploads (bucket_name,status,key,id)` index,
  and v47 added the shared replication/webhook outbox predecessor and claim-order indexes
  (`idx_outbox_predecessor`, `idx_outbox_claim_due`, `idx_events_outbox_claim_due`), and v48 added
  the immutable bucket incarnation id (`buckets.incarnation_id`, a unique 32-hex UUID backfilled
  for existing rows and minted fresh at every create), v49 adds the OIDC config, identity-link
  and console-session tables (`oidc_config`, `oidc_identities`, `oidc_sessions`, ARCH 14.8), and
  v50 adds version-bound `archive_receipts`, and v51 fences stub recovery and roll-up repair
  (ARCH 19.5). The
  libSQL backend cannot enable `WITHOUT ROWID` (experimental in its engine), so it keeps the rowid
  layout and its schema stops at v48 (its v28 `latest_cover` still serves current lookups; v43 adds
  the sharded quota projection, import run fencing and multipart index, v44 adds the outbox indexes,
  v45 adds the bucket incarnation id, v46 adds the OIDC tables, v47 adds archive receipts and
  v48 mirrors the stub compatibility fence); the semantic contract is
  identical and only the default SQLite backend takes the clustered layout.
- **Crypto fails closed.** A missing/wrong key or tampered envelope must return an error — never
  plaintext, zeros, or partial data. Server-side encryption (SSE-S3, transparent at-rest via
  `CAIRN_ENCRYPT_AT_REST`, SSE-KMS via `CAIRN_KMS_KEY_IDS`) is **label-only** in v1: every DEK is
  sealed under the one master ring, so a KMS key id is a label/write-time allow-list gate, not
  cryptographic isolation. Secrets are sealed at rest and are never logged, echoed, or returned by
  any endpoint. Master key via `CAIRN_MASTER_KEY` (or a `CAIRN_MASTER_KEY_RING`; rotation runbook in
  `docs/operations.md`).
- **Durability is the contract** (ARCH 8): stage → fsync file → rename → fsync dir → validate hashes
  → commit the metadata transaction (the single linearization point) → reclaim superseded blobs.
  Don't reorder these steps. For a protocol-3 ordinary object the ACK follows the file barrier and
  the index fold is asynchronous; the metadata transaction is the linearization point for
  control-plane and multipart writes. New objects record a BLAKE3 internal baseline; legacy objects
  keep SHA-256. This is a one-way storage-format change (schema v42, sidecar v3, protocol floor 3):
  never add a config selector or dual-write, and never reuse `internal_sha256` for another
  algorithm. A completed plaintext multipart object may share extents with its parts (reflink);
  parts stay immutable until completion cleanup unlinks them, and no path may truncate or punch
  holes in a part while the completed object references it.
- Every fix lands with a regression test in the owning crate, and the applicable validation gate is green, before it
  is "done". Match the surrounding code's style, comment density, and idioms.

## Running locally & gotchas

```sh
export CAIRN_DATA_DIR=/tmp/cairn CAIRN_DB_PATH=/tmp/cairn/cairn.db
export CAIRN_MASTER_KEY=$(openssl rand -hex 32)
cargo run --bin cairn -- validate-config     # validate the env and exit
cargo run --bin cairn -- bootstrap           # ensure the root admin; prints credentials once
cargo run --bin cairn -- serve               # S3 on :7373, console on :7374
```

- Default dev credentials are `cairn` / `cairnadmin` — override `CAIRN_ROOT_ACCESS_KEY` /
  `CAIRN_ROOT_SECRET_KEY` in production.
- A restricted sandbox cannot bind listen sockets; run the server with the sandbox disabled for any
  live/e2e test. Rebuilds are slow (heavy C deps: sqlite, zstd) — prefer per-crate `nextest` while
  iterating, and run the full workspace gate before finishing.
- Heavier conformance harnesses live in `conformance/`: `run.sh` (boto3 / real AWS SDK),
  `crash_consistency.sh` (the F-4 durability harness), `soak.sh` (two-node replication), `warp.sh`.

Replication outbox migration v30 adds exact attempt ownership. Done/fail/defer/renew validate the
claimed status, token, and lease inside the writer savepoint; every backend and shard fan-out must
preserve the typed applied result. Recovery invalidates tokens before new workers can claim.

Schema v34 adds writer-maintained current-visible `bucket_stats.objects`; overview counts read
these roll-ups without scanning object versions. Migration backfills existing databases once.

Schema v35 adds `storage_protocol` compatibility state (reader/writer 1, flat placement,
full-scan recovery). Startup validates schema/protocol support before PRAGMAs, migrations,
sanitation or Writer startup; direct migration calls repeat the guard. Older released binaries
without this check remain unsafe downgrade targets. Restore from a verified pre-upgrade snapshot.

Storage protocol 2 requires durable Writer admission before any new physical write. Use the
move-only BlobStore creation permit and retain its I/O/node lifetime through actual jobs. Publish
with the exact plan; all authoritative removals atomically record cleanup debt. Reclaim only under
exact Writer claims after I/O quiescence and retire only after namespace sync. Full scans remain
mandatory. The data namespace requires Linux 5.6+ `openat2` and refuses descendant mounts/symlinks.

Storage protocol 3 keeps durable admission for multipart writes, fences ordinary writes with the
single publication savepoint, rebuilds the object index from the object files at startup, and owes
no cleanup debt for a consumed staging alias on a successful publication. A plaintext object is one
file ending in its `CRNI` trailer; compressed and encrypted objects also keep `<uuid>.meta`. A
completed multipart object keeps `<uuid>.meta` too: a `format_version=3` record with the ordered
part layout and BLAKE3 baseline, so startup rebuild restores `?partNumber` and the digest; v1/v2
records (and pre-sidecar assemblies) restore the row and their legacy SHA-256 baseline, with v1
failing part-number reads closed.
