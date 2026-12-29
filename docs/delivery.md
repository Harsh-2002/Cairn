# Delivery: build, deployment, roadmap, decisions, appendices

> Part of the Cairn reference docs. The section numbers below are stable identifiers used throughout the code and docs; see the index in [`AGENTS.md`](./AGENTS.md) and [`../AGENTS.md`](../AGENTS.md).

## 31. Build, packaging, deployment, and operations

### 31.1 Build and packaging

Cairn builds with a stable Rust toolchain into a single binary, with a release profile favouring optimisation and a small stripped artifact, and it targets a fully static build so the container needs no system libraries, with the C SQLite compiled in so there is no external database dependency. The embedded web console is produced by the two-stage build of Section 23.2, so a release build yields one binary that contains the server, the management web console, and the CLI subcommands, and a feature switch can omit the web console for a smaller artifact. The container image is built in stages with dependency caching so that incremental builds are fast, and the final image is a minimal distroless or empty base holding just the static binary, which keeps the attack surface and the image size small. Continuous integration mirrors the local gate — formatting, linting with warnings denied (including the all-features build), RustSec and production/full-tree npm dependency audits, shell lint and generation/argument regressions for the standalone installer, the release trust-boundary policy, the workspace test suite on both the glibc and the static-musl targets, the doctests, and the embedded-web console build — and is the authoritative definition of a green change; the end-to-end conformance suite and the crash-consistency and replication harnesses under `conformance/` run there as well, so a feature with a failure mode lands with a harness and a CI job that exercises it, alongside its in-crate regression test.

The exact compiler is pinned in `rust-toolchain.toml`. The Docker build copies that file before
installing Cargo tools and cross-compilation targets, so the pinned bootstrap image's bundled
compiler does not select the compiler for Cairn. CI setup and release provenance use the same
pin; the workspace's `rust-version` separately controls its declared minimum compiler.

Both the Dockerfile and release-assembled image declare an exec-form `HEALTHCHECK` invoking
`cairn healthcheck`: every 30 seconds, a 5-second Docker timeout, three consecutive failures, and
a 60-second startup grace. The command uses the ordinary environment configuration and probes
`GET /readyz` on `CAIRN_API_ADDR`, mapping wildcard IPv4/IPv6 binds to same-family loopback.
It preserves custom ports and explicit bind addresses; Docker host-port mappings, the console
listener and the public URL do not select the probe destination. Port zero cannot be discovered
from static configuration and fails the probe. No node lock, metadata open, credentials, shell,
HTTP proxy, redirect, or additional executable is involved. HTTP must return 200 with the complete
`ready` body within four seconds; response headers and body are bounded.

Native TLS probes pin the exact leaf in `CAIRN_TLS_CERT_PATH` and verify TLS handshake signatures;
an unreadable, malformed or different certificate fails. This local readiness check does not
validate public DNS names, CA chains or certificate expiry. Certificate rotation must update the
configured certificate and reload the server. TLS terminated upstream leaves the local probe on
HTTP. Operators with long startup reconciliation can extend Docker/Compose's health startup grace.

### 31.2 The one-filesystem requirement

The database file, the staging directory, and the per-bucket blob directories must reside on the same filesystem, because the atomic-rename step of the commit protocol works only within a filesystem and a cross-device rename fails; the staging directory is therefore inside the data root by design. This is an operational invariant the documentation states plainly, because violating it by, for instance, placing the staging directory on a different mount would break the durability protocol.

### 31.3 Deployment shapes

Two deployment shapes are first-class. Cairn can terminate TLS itself, reading certificate and key material from configured paths, which lets it run as a standalone secure endpoint. Or it can run behind a terminating reverse proxy on a trusted interface, in which case the proxy's immediate address or canonical CIDR must be configured in `CAIRN_TRUSTED_PROXIES`; the proxy must strip client-supplied forwarding metadata, write a valid `Forwarded` `for=` or `X-Forwarded-For` client chain (both may be sent only when they agree), write `Forwarded` `proto=` or a single `X-Forwarded-Proto` when external HTTPS must be conveyed, pass the authorization, range, conditional, and S3-specific headers through unchanged, and stream rather than buffer large request and response bodies. Cairn ignores forwarding assertions from untrusted peers. Missing, malformed, or conflicting client provenance from a trusted peer makes `aws:SourceIp` unavailable instead of substituting the proxy, and invalid scheme provenance fails closed to HTTP for cookie attributes. For ingress with an external hostname the public base URL is configured so generated URLs are correct. Either shape requires the data filesystem to be on redundant storage as discussed below. Fresh host configurations and Compose manifests generated by the standalone installer bind or publish the S3 and management listeners on loopback by default, including when built-in TLS is configured. Public S3 and public console exposure are independent opt-ins; any selected public listener without TLS additionally requires an explicit public-HTTP risk acknowledgement, and unattended acceptance never supplies either exposure choice implicitly.

### 31.4 Backup and restore

The built-in snapshot format is supported only for the canonical one-node topology:
`CAIRN_META_BACKEND=sqlite` and `CAIRN_META_SHARDS=1`. Sharded SQLite, libSQL, and Turso are
rejected rather than partially captured. Backup and restore are explicitly offline operations.
Every node-local command cooperates on non-waiting advisory locks for both the database identity
and blob root, so `cairn backup`/`restore` refuse to run alongside `serve`; external SQLite and
filesystem tools must also be stopped.

Under that exclusion, backup refuses a busy truncating WAL checkpoint, creates a self-contained
database image through SQLite `VACUUM INTO` instead of copying active pages, and verifies it with
`PRAGMA integrity_check` plus `foreign_key_check`. It copies committed blobs and the whole durable
`.staging/multipart` tree while excluding transient staging files, database sidecars, and lock
files. Acceptance requires a streaming check that every object-version and authoritative
multipart-part storage path in the database has a regular file in the snapshot. A versioned
manifest records the fixed database filename, sqlite/one-shard topology, schema version, creation
metadata, blob-layout version, and exact database size/SHA-256; it is synced and published last as
the completion marker.

Restore validates that manifest, rejects a forward schema, digest mismatch, snapshot
WAL/SHM/rollback journal, symlink, special node, or invalid blob layout before target mutation, and
checks the staged database's recorded master-key bindings and retirement state without updating
them. Before publication, its canonical Writer commits a fresh storage generation, invalidates
copied coverage and cleanup claims, and preserves all authoritative rows and debt. After checkpoint,
close and synchronization, a private size/hash/recovery-state receipt binds the prepared image;
immutable validation immediately before publication leaves it sidecar-free. The original snapshot
and manifest remain unchanged. An old generation with
sidecars is checkpointed through the canonical Writer and fully closed; its main file is synced and
the exact sidecars are removed and parent-synced **before** atomic rename. Thus either side of the
rename is independently reopenable after a crash, with fresh ownership already durable in the new
image. A copied baseline hold survives preparation and blocks ordinary restore finalization until
`storage-baseline` explicitly completes; otherwise reconciliation follows while still locked. A
database may be directly inside the data root or outside it on the same filesystem, never under a
deeper data-root directory that reconciliation could interpret as a bucket. The master key remains
deliberately excluded and must be backed up out of band. The operator procedure and nested-path
upgrade steps are [`backup-restore.md`](./backup-restore.md).

### 31.5 Day-two operations and storage guidance

In steady-state operation the signals to watch are the write-queue depth for write saturation, the write-ahead-log size for checkpoint health since a log that grows without bound indicates long-lived readers starving the checkpointer, the reconciliation counts for startup integrity, the rate of out-of-space responses against storage capacity, and the replication lag and failure counts for the health of redundancy. Because Cairn does not implement drive redundancy, the operational guidance is to place the data filesystem on redundant storage appropriate to the deployment, such as a checksumming redundant filesystem that also detects silent corruption, software or hardware RAID, or a cloud block volume with provider redundancy, and to rely on the optional background scrub for early warning of bit rot and on bucket replication for cross-host and cross-site copies. Capacity, write saturation, and replication failures are the natural alerting targets, and the metrics of Section 26 expose all three.

A planned process stop withdraws readiness before signalling listeners and workers. Acceptors and
claimers stop new work; in-flight HTTP and retained ordinary background tasks drain concurrently
for up to 30 seconds, then overrunning tasks are cancelled and joined. Durable replication/webhook
leases and import cursors make that cancellation recoverable.

Cancelled admitted object, part and completion writes synchronously close further I/O admission
and queue their exact plan from the request guard. The retained storage recovery consumer remains
alive until both HTTP and ordinary background producers, including direct S3 imports, have stopped;
only then does it receive the FIFO drain sentinel and a separate five-second join budget. It waits
for actual backend I/O quiescence, confirms the backend barrier, releases an exact completion token
where applicable, and resolves storage ownership through the Writer. A claim release or ownership
miss does not authorize direct deletion: unreferenced paths become exact cleanup debt, and leased
cleanup settlement follows durable physical absence (Section 11.6). Recovery slots and actual
backend operations retain the node-lock lifetime; a timeout cannot report quiescence or erase debt.
Startup generation recovery and mandatory full blob reconciliation must succeed across every
metadata shard before listener bind.

After the drains, Cairn has a separate 30-second budget to flush request metrics, persist master-key
seal counters, and perform final SQLite checkpoints. The final structured log distinguishes a fully
completed tail from recovery, timeout, flush or checkpoint failure; automation must not interpret
an incomplete tail as a clean durability-finalized shutdown.

The same retained FIFO resolves ordinary-object and multipart-part commit acknowledgement ambiguity
through exact writer probes before cleanup. Admission is bounded by the configured request
concurrency: a permit is acquired before staging or claiming, follows the request guard into any
queued record, and is released after worker resolution. Drop enqueue therefore remains synchronous
and nonblocking while sequential waves of disconnected requests cannot accumulate unbounded
recovery records.

### 31.6 Versioning and the release process

Releases use the UTC date-only tag `vYYYY.MM.DD`. A further release on the same date reissues that tag. Exactly one Cairn CalVer release is active after a successful release run. The workflow publishes static Linux server binaries and native CLI/MCP binaries, `SHA256SUMS`, and the immutable container `IMAGE-DIGEST`. It promotes the signed digest to the date tag and `:latest`, then retires older Cairn releases and tags. A release is a deliberate manual act gated on green CI for the exact commit. Dispatches are serialized with `cancel-in-progress: false`; dispatch only when no run is pending. Before any recovery or publication mutation, the workflow paginates both releases and matching Git refs and refuses a later exact CalVer, subject to the recovery procedure below. An orphan tag, conflicting tag, or release/draft for another commit is also refused. Ordinary draft recovery requires the exact `github.sha` and, if present, its exact lightweight tag. It removes the tag first and draft second so either partial state is recoverable. If publication succeeded but the response or ref check failed, the same run can resume only when the published stable release, lightweight tag, target, asset names, and every downloaded byte match the signed bundle. The crate's Cargo `version` (`0.1.0`) is internal and is **never** the user-facing version.

The release workflow is a staged trust boundary, not one broadly privileged build. Workflow-wide permissions are empty. A job-level ref condition prevents any release step from running unless the dispatch targets `refs/heads/main`, with a quoted shell check retained as defense in depth. GitHub context and matrix values cross into shell steps only through step environment variables whose shell expansions are quoted; direct `${{ ... }}` interpolation in `run:` scripts is policy-forbidden because expression substitution happens before shell parsing. Workflow shell steps use a deliberately small canonical YAML subset — plain `run:` keys and plain-inline or block-scalar scripts, without flow step maps, quoted keys, multiline inline scalars, tags, anchors, or aliases — so the dependency-free policy scanner can fail closed rather than miss an equivalent YAML spelling; embedded self-test fixtures pin those rejection cases. Binary compilation, SBOM assembly, and OCI archive construction have read-only or no token authority and use full-commit action pins, exact tool versions with checksum verification, and digest-pinned base/BuildKit images. Those jobs emit fixed-name SHA-256 manifests and SLSA v1 predicates that bind each subject to the exact commit, once-computed CalVer, target, image name, invocation, and builder workflow; image provenance also records the two binary subjects included in the image. Every privileged predicate consumer validates the exact build type, full builder identity, source URI and one-entry dependency shape, and invocation URL. The invocation must belong to this workflow run and end in a positive attempt number no greater than the current rerun, which permits failed-job recovery without accepting another run's artifact. Separate jobs receive only the minimum authority for one operation. Package write first copies the already-built OCI archive to a run-and-attempt-unique candidate tag. Before any asset attestation or signature, the OIDC signing job independently downloads both original binary-build artifacts, rechecks their checksums/metadata/builder-bound predicates, byte-compares the assembled binaries and predicates with those originals, regenerates and verifies the exact two-entry `SHA256SUMS`, and requires the image predicate's two binary-subject hashes to equal those exact bytes. The image signing job separately re-resolves and signs only the candidate's immutable digest. A contents-write job can recover only an exact-commit draft or byte-identical exact-commit published handoff, uploads the complete signed bundle as a new draft when needed, verifies the exact asset set, publishes it, and verifies that the resulting tag resolves to `github.sha`. A later package-write job verifies the keyless signature before promoting the immutable digest to the CalVer and `:latest` tags. Only after that promotion does a final contents-write job independently paginate releases and Git refs, delete only older exact `vYYYY.MM.DD[.revision]` names using numeric revision ordering, and paginate both sets again to prove retirement; deletion and verification errors remain fatal. No privileged job checks out, compiles, or executes build-artifact content.

GitHub Releases and GHCR are separate services, so no least-privilege workflow can make their mutations one database transaction. The ordering makes the safe partial state explicit: a failed run may leave a signed immutable candidate, a recoverable exact-commit draft, or a byte-verifiable published release that names that digest, while the public mutable `:latest` pointer remains on the previous verified image until every signature and release prerequisite has succeeded. It cannot leave `:latest` advanced to an unsigned/unattested image, and it cannot report success after a failed retirement. `tests/release_policy.py` enforces the immutable pins, exact permission map and dependency handoffs, queued serialization, run-unique candidate, exact same-run provenance, direct binary/predicate/image binding, immutable signing subject, exact-commit draft recovery and byte-identical published resumption, delayed version/latest promotion, strictly-older CalVer-only paginated ref cleanup, and fail-closed retirement; CI runs it before any package installer.

The remaining platform trust root is GitHub's hosted runner: unlike an OCI base, a hosted-runner filesystem has no repository-selectable content digest. Workflows therefore name `ubuntu-24.04` instead of the moving `ubuntu-latest`, checksum the downloaded high-impact tools (Zig, Syft, ORAS, Cosign, and GitHub CLI), and use the runner's preinstalled `curl`, `tar`, `sha256sum`, `jq`, shell, Git/rustup, compiler/linker, and Docker daemon only as bootstrap/system tools. A deployment that requires a fully content-addressed build environment must supply a hardened, immutable self-hosted runner; the permission split and subject manifests remain required there.

**Same-tag reissue.** To replace the currently published CalVer release, manually dispatch
`Release` on the green `main` commit with `reissue_tag` set to the exact published tag and
`reissue_from` set to its current full commit SHA. This is the explicit
exception to ordinary conflict refusal. The prior release must be mutable and the new commit must
descend from it. The replacement uses the same binary, image, signature, and provenance gates as
an ordinary release. The workflow stages a private draft for the run and verifies the downloaded
assets before moving the lightweight Git ref with an expected-old-SHA lease. It then removes the
recorded prior release and publishes the verified draft under the same tag. GitHub release files
can be briefly unavailable during the handoff; the previous image digest remains usable.
After the tag moves, retry the failed jobs in the **same run** so recovery uses the same signed
bundle and draft. Verify the new source commit and image digest before deploying or updating a
digest-pinned installation.

**Restore a date-only tag after an older suffixed release.** If a superseded workflow
published a release such as `vYYYY.MM.DD.1` and retired its date-only tag, dispatch with
`restore_from_tag` naming that exact suffixed tag and `restore_from_sha` its full commit.
The signed replacement uses the date from that tag. The workflow checks that the predecessor
is published, stable, mutable, and on the expected lightweight ref, and that the candidate
descends from it. Any other newer release or ref still blocks publication. The workflow
compares the staged draft assets byte-for-byte with the signed bundle, publishes the date-only
release and promotes its signed image, then checks and retires the named suffix release and ref.
New suffixed tags cannot be published.

GitHub attestation storage requires its supported workflow build type,
`https://actions.github.io/buildtypes/workflow/v1`. The predicate records the exact workflow
repository, ref and path as external parameters, and GitHub repository/runner identity plus
Cairn's recipe, release/target parameters and tool/binary details as internal parameters.
The source dependency names the workflow ref and binds its exact commit digest. Every release
consumer checks this envelope and the complete Cairn claims before mutation. Regression tests
execute both actual JQ producers and all eight consumers against valid and altered predicates;
the installer reads the verified release version from `internalParameters.cairn.parameters`.

The standalone installer consumes that evidence before changing an installation. The release
ships static Linux node/CLI binaries and native macOS/Windows CLI-only binaries, each for x86-64
and ARM64. The latter link `cairn-client` without any server storage, console, or listener code.
Every binary is covered by the same signed manifest and has its own signature and provenance.
Host and client binaries require
both a signed `SHA256SUMS` manifest with one exact selected filename and a valid binary signature.
Container installs require `IMAGE-DIGEST`, its keyless signature, and SLSA provenance binding the
immutable image to the requested release version and resolved source commit. Certificate identity
is the release workflow on `refs/heads/main`, with GitHub Actions as the OIDC issuer. Checksum-pinned
Cosign and GitHub CLI bootstrap the verification; absent or invalid evidence aborts, including for
older releases. Compose updates preserve other settings and replace only the identified Cairn
service image with the verified digest. See [`../SECURITY.md`](../SECURITY.md) for bootstrap trust
assumptions and [`operations.md`](./operations.md) for prerequisites.

The release workflow computes the CalVer once for the Git tag and all binaries.
`crates/cairn-client/build.rs` writes `CAIRN_RELEASE_VERSION` to a build-output file; the client and
the Linux node use that same constant for `--version`, MCP discovery, and node `GET /system`.
A development build reports `x.y.z-dev+g<short-sha>` (or `x.y.z-dev` outside Git). The build-output
file keeps the build version out of the server's strict runtime configuration. Release builds verify
the baked-in version on runnable artifacts before signing. The operator should confirm `cairn
--version` on a downloaded binary matches the published tag.


### 31.7 CI validation and result reuse

`CI` runs on PR updates, pushes to `main`, and manual validation dispatches. PRs select `docs`,
`web`, or `full`. Only ordinary Markdown under `docs/` and the root README, contributor, governance,
security and conduct guides qualify for `docs`. Agent instructions, the contract, executable or
symlinked files, cross-component changes and unknown paths select `full`. Documentation checks cover local
links, incoming heading links and shell-example syntax; workflow policy checks run in every profile.
The `web` profile covers an explicit allowlist of presentation files and console dependency
updates. A `web/package.json` edit qualifies only if changes are limited to `dependencies` and
`devDependencies`. This profile still builds and serves the new embedded console through the real
Linux binary, runs browser regressions, audits dependencies, and scans JavaScript/TypeScript with
CodeQL. Console API, authorization, object preview, and build configuration changes select `full`.
Every other change receives the complete correctness suite, including GNU/musl tests, optional
features, audits, CodeQL, crash tests, bounded soaks and large encrypted replication. The required
`console-browser` job checks native administration, headless S3/CLI operation, browser uploads and
forced console downloads with browser API access blocked, using the shared server build.
The required `cli-mcp` job uses the same build to test the standalone CLI and both supported
MCP stdio revisions against a disposable Cairn node, including transfers, sharing and authorization.

The final `required` job checks every selected result, including unexpected skips, before recording
its versioned JSON receipt. A push to `main` can reuse a successful PR run only when its merged PR,
head/base identities, tested merge tree, workflow policy and required job results match. A targeted
receipt additionally requires successful `main` validation for its base. The verifier checks
GitHub's run and attempt metadata and the artifact digest; it parses bounded data and never executes
PR artifacts. Receipts follow the repository's configured retention period. The main planner
briefly retries GitHub metadata that may not be visible immediately after a merge. Missing evidence
after those retries, ambiguous evidence, and provenance mismatches select fresh full validation.
A manual `CI` dispatch on `main` always forces full validation.

This maintainer-approved reuse policy retains a green CI verdict for the exact merged SHA while
avoiding duplicate tests on identical source. Release dispatch requires the exact-SHA `full`
verdict, either tested on `main` or reused from matching full PR validation. If the latest run
used `docs` or `web`, dispatch full CI on `main` before releasing. Releases never run the suite
again themselves. Release binaries and signed artifacts are built afresh and remain
bound to the release commit under Section 31.6. PR test binaries are never promoted to releases.

The console is linted, audited and built once per web or full validation, then its bundle is shared with
Rust build jobs. The mock-backed browser regressions run as a separate required job in parallel with
bundle creation. GNU doctests use the same explicit target as Nextest to reuse compiled dependencies.
Hashed Python requirements are cached across conformance jobs. Each CodeQL matrix job fetches only
its checksum-pinned language bundle. Independent policy checks run in parallel and still gate the
required result. Assets are embedded in both debug and release binaries, so the shared
conformance binary runs without the build checkout or a runtime `web/dist` directory. Default
conformance jobs share one server binary; distinct target,
feature and coverage builds remain separate. Temporary binaries/bundles expire after one day and
are deleted at run completion where token permissions permit. Only superseded runs of the same PR
are cancelled; validations of distinct `main` commits do not cancel one another. Native test and
release jobs queue by target across workflows. Cairn can use at most two hosted macOS job slots
at once (one Intel and one ARM64), leaving room under the GitHub Free plan's five-job macOS
limit for other repositories. Runner capacity can still delay either target.

`Extended checks` runs weekly on Monday at 03:17 UTC or by manual dispatch. It runs CodeQL on `main`;
the encrypted 2 GiB/5 GiB replication correctness harness stays in ordinary full validation. CodeQL
uses an explicit workflow instead of duplicate default-setup scans. `main` requires PRs, the GitHub
Actions `required` check and an up-to-date base; force pushes and branch deletion are disallowed. An
authorized bootstrap/direct push has no reusable PR evidence and therefore receives full validation.

---


## 32. Phased implementation roadmap

Build in this order. Each phase lists its deliverable and the acceptance criteria that gate the next. The ordering front-loads the foundations, durability and the abstraction boundary, so that later feature work cannot quietly undermine them, and it sequences the large access-control and feature subsystems after the object core is solid.

**Phase 0, skeleton.** The workspace and crate layout, the shared types and the interface definitions, configuration parsing and validation across the full surface, the server standing up the HTTP stack with the middleware, health, readiness, metrics, structured tracing, and ordered graceful shutdown. Accepts when the binary starts, serves health and metrics, validates configuration including the rejection cases, and shuts down cleanly, and when continuous integration builds the workspace and the static target.

**Phase 1, storage and metadata foundations.** The SQLite metadata store with its writer-and-read-pool topology, group commit, migrations, the schema, the repositories, the range-seek helpers, and the cache; the local blob store with the durable commit sequence including directory fsync, ranged reads, multipart staging and assembly, bounded reconciliation, and path safety; and in-memory doubles of both interfaces. Accepts when the unit, property, and crash-consistency tests for these pass, when reconciliation is demonstrably bounded in memory at scale, and when the durability ordering is shown to hold under fault injection.

**Phase 2, authentication and secrets.** The Bearer and SigV4 header and presigned authenticators and the chain, the bootstrap, envelope encryption of secrets at rest, and the principal-establishing middleware, with the development bypass behind its feature. Accepts when SigV4 passes the published vectors, the bootstrap mints an administrator once on an empty store, an inspection of the database finds no plaintext secrets, and a release build cannot bypass authentication.

**Phase 3, S3 object and bucket core.** Putting objects including the streaming chunked decoder, getting with range and conditionals, heading, deleting, creating and deleting and heading buckets, returning location, the object and version-one and version-two listings with prefix and delimiter and pagination, the error mapping, and the size-limit and out-of-space handling. Accepts when the AWS SDK matrix for these passes including SDK-driven chunked puts, the chunked decoder fuzzing is clean, and listing conformance matches the reference across pagination.

**Phase 4, multipart.** Initiation, part upload including by copy, completion with the correct multipart ETag and the double-completion guard, abort, and the sweeper. Accepts when the SDK multipart cycle passes including abort and out-of-order completion, the multipart ETag matches the reference, and a fault during assembly reclaims the blob.

**Phase 5, copy, bulk delete, and public reads.** Copy including same-key metadata replace and conditional copy, bulk delete bounded in memory, and the signed public-read URLs. Accepts when the SDK copy and bulk-delete conformance passes, signed URLs verify and expire correctly, and bulk delete of a large set stays bounded.

**Phase 6, versioning.** The three versioning states, version identifiers, delete markers, version-aware get, delete, and listing, and the suspended-state semantics. Accepts when the SDK versioning and version-listing conformance passes and the state transitions behave as specified.

**Phase 7, authorization engine.** The policy-evaluation engine, ACLs and canned ACLs, Block Public Access, and Object Ownership including the ACLs-disabled mode, wired into the request pipeline with the specified precedence. Accepts when the table-driven authorization tests pass, the public-access-block and ownership behaviours match the reference, and the conformance suite's policy and ACL sections pass for the supported subset.

**Phase 8, tagging and CORS.** Object and bucket tagging with limits and their use in lifecycle filters and policy conditions, and per-bucket CORS with preflight and actual-request handling. Accepts when the SDK tagging and CORS conformance passes and tag-conditioned policy and tag-filtered lifecycle behave correctly.

**Phase 9, lifecycle.** The implemented lifecycle surface includes configuration, the scanner engine, expiration under versioning, noncurrent-version expiration, delete-marker removal and incomplete-upload abort. These actions must apply correctly under a controllable clock and respect versioning. The experimental archive workflow requires an explicitly configured destination (ARCH 19.5).

**Phase 10, bucket replication.** The replication configuration, the durable outbox, the worker pool and the sink, retry and backoff, loop prevention, status tracking, and the metrics, requiring versioning on the source. Accepts when replication between two instances converges, retry and backoff behave under a failing sink, loops are prevented, and lag and failures are observable.

**Phase 11, compression.** The per-bucket block compression with the self-describing blob format and the block index, range-friendly reads, the incompressibility heuristic, ETag invariance, and the logical-versus-physical accounting. Accepts when compressed round-trips are faithful, ranged reads against compressed blobs are correct, the heuristic avoids enlarging incompressible data, and the ETag is invariant to compression.

**Phase 12, control plane.** The management API, the embedded React web console built and compiled into the binary, and the CLI with its remote and node-local commands. Accepts when each management endpoint behaves to its contract and is administrator-gated, the binary serves the embedded web console and the web console performs the documented operations, and the CLI performs both remote administration and the local bootstrap, integrity, and backup operations.

**Phase 13, hardening and observability completion.** The full metric set wired across the request path and the background subsystems, quotas, native TLS, the concurrency limit and timeouts, and the final security review against the threat model. Accepts when the metrics move correctly under load, quotas reject over-limit writes with the right error, native TLS serves correctly, and a soak test shows stable memory and no thread growth under sustained large-transfer concurrency.

**Phase 14, conformance, benchmarks, and documentation.** The cross-client conformance suite and the community conformance suite green for the supported surface in continuous integration, the benchmarks with published numbers and the characterised write ceiling, and the operator documentation derived from the configuration and operations sections. Accepts when the clients and the suite pass in continuous integration, the benchmark numbers are recorded, and backup and restore including the repair mode are exercised end to end. This phase is the production release gate.

**Phase 15, remaining work.** External KMS integration with distinct per-key material,
physical eviction of verified archive payloads, qualification of the optional I/O paths for
standard builds, and the protective version-deletion control remain future work.
Their API, configuration and compatibility requirements must be specified before implementation.

---


## 33. Architecture decision log

| Decision | Summary | Drivers |
|---|---|---|
| Runtime | Tokio by default, with an optional experimental io_uring staging-write backend. | Keep the established default; evaluate the alternative against workload-specific measurements. |
| Metadata concurrency | One serialized, group-committing writer task plus a pool of read-only WAL connections. | Matches SQLite's real model, eliminates write contention, scales reads, and raises small-write throughput via batching. |
| Durability sequence | Stage, fsync the file, rename, fsync the directory, validate, commit metadata, then reclaim. | Crash consistency; a committed row never references a non-durable blob, fixing the reference design's missing directory fsync. |
| Read path | Buffered streaming by default; experimental file transfers over plaintext and qualified kTLS sockets. | Measure large-object CPU cost separately from handshake, disk and proxy costs. |
| Storage model | Preserve the reference model: opaque-identifier blobs, metadata as source of truth, temp-then-rename, reconciliation, signed public reads. | The model is correct and is what makes versioning and the rest accrete in metadata rather than on disk. |
| Object authority | A plaintext object is one file with an inline metadata trailer; compressed/encrypted objects keep a sidecar; SQLite is a rebuildable index for objects. | Removes the second file and the publication barrier without weakening the ACK. |
| Multipart part reads | A completed multipart object records its ordered part number/size layout on the version row, so `GET`/`HEAD ?partNumber` serves the selected part without retaining staging blobs. | S3-compatible partial downloads survive part-row retirement at completion. |
| Abstraction boundary | Blob store, metadata store, authenticator, authorization engine, replication sink, and supporting interfaces as the spine. | Unit-testability with in-memory doubles and swappable backends, including the cold tier and a future metadata engine. |
| Metadata engine | The mature C SQLite compiled in for the initial scope, behind the metadata interface so a pure-Rust SQLite can replace it later. | Maturity and full SQL today; honours the preference for a Rust-native engine without blocking on its readiness. |
| Compression | Optional per-bucket, off by default, block-based with a self-describing blob format and a block index. | Space saving without breaking the simple default, while keeping ranged reads efficient and the ETag plaintext-based. |
| Authorization | A real engine with explicit precedence: explicit deny wins, public-access blocking gates public grants, any allow otherwise suffices, default deny. | Faithful S3 access-control semantics and conformance, with a clear security model. |
| Object ownership | Recommend the ACLs-disabled enforced mode as the default for new buckets. | Removes the most common accidental-exposure vector. |
| Replication | Asynchronous, outbox-driven, at-least-once with idempotent application, requiring versioning on the source. | Cross-host redundancy without clustering, well-defined and idempotent through stable version identity. |
| Versioning | Designed in as a substrate that lifecycle and replication build on, with three states matching S3. | Cheap under the blob model and required by the features that depend on it. |
| Control plane | One JSON management API consumed by both an embedded React web console compiled into the binary and a CLI. | A single artifact to deploy and parity between browser and terminal administration. |
| API and console listeners | API serves S3, native administration and STS; console serves browser administration and forced-download shares through shared in-process handlers. Browser sessions remain console-only. | Headless administration and public console downloads with a private API, with separate browser origins and no privileged console shortcut. |
| Transport | Optional native TLS in addition to running behind a terminating proxy. | A standalone secure endpoint without mandating a proxy. |
| Secrets at rest | Envelope-encrypt SigV4 and replication secrets under an out-of-band master key; hash Bearer secrets. | Database disclosure must not yield usable secrets; high-entropy tokens need only a fast hash. |
| SSE-KMS surface | Accept the aws:kms client surface (header, key id, bucket-key flag) and a per-bucket allow-list, but seal every DEK under the same master key ring — the key id is a validated label, not distinct key material or external-KMS isolation. | SDK and tooling compatibility today without standing up a real KMS; the label-only limitation is documented so it is never mistaken for cryptographic isolation. |
| Multipart encryption at rest | Encrypt every staged part under its own freshly-random per-part DEK (a VERSION_ENCRYPTED CRNB blob), and decrypt-then-re-encrypt at assembly under the object DEK; part intent is pinned at initiate. | Nothing plaintext ever touches disk for an SSE multipart upload, and per-part keys are ephemeral and GC'd with the session rather than entering the rewrap stream. |
| Composite checksums | Compose the object-level checksum from the persisted per-part digests (a checksum-of-checksums with a `-N` part-count suffix), distinct from a whole-object FULL_OBJECT checksum. | Matches S3's multipart checksum semantics without re-reading assembled bytes. |
| Replication reads through the version's DEK | The replication worker resolves the source version's sealed data key and ships **plaintext**, gated on a `https://` destination for client-requested SSE; a source-side audit (`cairn replication audit`) plus a forced resync (`RequeueReplicationVersions`) remediates the versions that shipped as ciphertext before the fix. | Ciphertext sealed under *this* node's master key is meaningless to a destination, and the mirror could not detect it (right length, unverifiable composite ETag). The remediation is source-side and re-ships unconditionally because nothing about a corrupt replica can be diffed. |
| Temporary credentials | An AWS-STS form surface (GetSessionToken, AssumeRole) minting master-key-sealed session credentials on the S3 data plane; AssumeRole records the role for audit only and gates inline session policy to administrators. | SDK-default temporary-credential flows work without a separate STS endpoint or a real role engine. |
| Per-object TTL | Opt-in, per-bucket `X-Amz-Meta-Object-Expires` extension (duration or RFC3339), exact read/listing hiding, asynchronous sweep, versioned delete-marker semantics, and per-object Object Lock exclusion. No default expiry. | Gives ephemeral workloads a per-object deadline without changing standard S3 lifecycle behavior or silently expiring objects that never opted in. |
| Console single sign-on | One optional external OIDC provider for console administrator sign-in (Authorization Code + PKCE, sealed transaction cookie, guarded discovery/JWKS/token, asymmetric ID-token validation, required allowed group, `(issuer, subject)` links, revocable opaque sessions). Configuration is authoritative from `CAIRN_OIDC_*` when any variable is set, otherwise stored in SQLite via admin API/UI/CLI as the sole approved runtime-config exception; the client secret is sealed under the master key. Local access-key login remains break-glass; OIDC never authenticates S3. | Self-hosted Pocket ID/SSO usability from the UI or deployment env without weakening the env-only default, with an explicit human-approved boundary and fail-closed provider handling. The console remains administrator-only, so allowed groups are required when enabled and JIT provisioning creates active administrators. |

---


## 34. Appendices

### 34.1 Metadata schema, field by field

The schema below is the reference for the SQLite store. Types are given in the engine's affinity terms; timestamps are stored in a sortable textual or integer form consistently; and the configuration aspects that arrive as documents are stored as validated text. Identifiers are opaque strings.

**Storage protocol (v35).** `storage_protocol` is a singleton initialized by an append-only
migration. It records compatibility, not journal coverage or an operator-selectable layout.

| Field | Type | Constraints and notes |
|---|---|---|
| singleton | integer | Primary key, exactly 1. |
| minimum_reader | integer | At least 1; 1 for schema v35; 2 from v36 onward. |
| minimum_writer | integer | At least 1; 1 for schema v35; 2 from v36 onward. |
| write_layout | text | Not null; only `flat` is accepted. |
| recovery_mode | text | Not null; only `full-scan` is accepted. |

**Physical storage ownership (v36; alias/index extensions v37).** All identifiers/paths are text. No table below references
buckets or multipart sessions with a cascading foreign key.

| Table | Fields and constraints |
|---|---|
| storage_recovery_state | Singleton 1; nullable generation and coverage identity; coverage state `incomplete`/`complete`; nullable baseline completion timestamp. v38 adds nullable `baseline_id`, boolean `legacy_accounting_hold`, and boolean `legacy_release_authorized`. A held run has incomplete coverage and an exact baseline identity; authorization is generation-bound. |
| storage_write_intents | Attempt primary key, generation, routing bucket, validated plan JSON, cancellation boolean, creation timestamp. v37 adds nullable `upload_id`/`reservation_id`, backfilled from plans and validated against them. Indexed by generation/attempt, bucket/attempt and non-null upload/reservation identity with attempt. |
| storage_intent_paths | Attempt/role primary key; role limited to temporary/final/index_spool; unique exact relative path. Only this bounded child table cascades from its intent. |
| storage_cleanups | Cleanup primary key, unique exact path, retained bucket, optional quota-debt id; claim token/generation/lease are either all absent or all present. v37 adds nullable `quota_owner_path` linking unfinished aliases to their final part path. Pending, bucket, quota and non-null quota-owner indexes support bounded work. |

Migration v36 marks existing `multipart_staging_cleanups.storage_protocol=1` without changing
charged bytes. Protocol-2 physical rows link to that existing accounting; they do not charge bytes
again. v37 also indexes non-null `multipart_staging_cleanups.storage_path`. When a final part
reference disappears, unfinished aliases inherit its sole quota-debt id through `quota_owner_path`;
the charge remains until all linked exact cleanup claims are retired and no intent protects its
path. Legacy cleanup release cannot forgive protocol-2 debt. Admission, publication, reference
removal and cleanup settlement use Writer savepoints with backend/double/shard parity (Section
11.6). Reader/writer floors remain 2, flat writes and mandatory full startup scans remain, and
v36/v37 alone do not establish coverage. v38 permits explicit offline baseline completion while
retaining full scans. It holds all legacy charges until exact cleanup and namespace proof authorize
bounded release; restore and fresh generations invalidate release authorization (Section 8.5.1).

**Users.**

| Field | Type | Constraints and notes |
|---|---|---|
| id | text | Primary key, opaque identifier. |
| display_name | text | Not null. |
| access_key_id | text | Unique, the Bearer access-key identifier. |
| secret_hash | text | Not null, a fast cryptographic hash of the Bearer secret. |
| sigv4_access_key_id | text | Unique, nullable; a user may lack SigV4 credentials. |
| sigv4_secret_ciphertext | blob | Nullable; the SigV4 secret under authenticated encryption. |
| sigv4_secret_nonce | blob | Nullable; the nonce for the above. |
| role | text | Not null, constrained to administrator or member. |
| is_active | integer | Not null, default active. |
| quota_bytes | integer | Nullable; an optional per-user byte quota, null meaning unlimited. |
| policy | text | Nullable; an AWS-IAM-style principal-less identity policy attached to the user, evaluated in union with bucket policy and ACL; null meaning the user has no identity policy. |
| created_at, updated_at | timestamp | Not null. |

**OIDC console sign-in (v49; libSQL/Turso v46).** Account-global tables on shard 0. All writes use the
single Writer; the client secret is stored only as a CRK1 sealed envelope in the exhaustive
re-wrap/retirement stream, and sessions store only domain-separated SHA-256 token hashes.

| Table | Fields and constraints |
|---|---|
| oidc_config | Singleton `id = 1`; `enabled` (integer boolean), `display_name` (text), `issuer` (text), `client_id` (text), `client_secret_sealed` (nullable blob, CRK1), `scopes` (JSON text array), `group_claim` (text), `allowed_groups` (JSON text array), `revision` (integer CAS counter), `updated_at` (timestamp). Every successful save revokes all `oidc_sessions` rows in the same savepoint. |
| oidc_identities | `issuer`, `subject` composite primary key; `user_id` references `users(id) ON DELETE CASCADE`; `email`, `display_name`, `created_at`, `last_login_at`. Unique `(user_id, issuer)`; index on `user_id`. Links are by issuer and subject only, never email. |
| oidc_sessions | `token_hash` primary key (domain-separated SHA-256 hex of the opaque console token); `user_id` references `users(id) ON DELETE CASCADE`; `created_at`, `expires_at`. Indexes on `user_id` and `expires_at`; lookups require an unexpired row whose current user is an active administrator. Expired rows are pruned opportunistically by the login mutation. |

**Buckets.**

| Field | Type | Constraints and notes |
|---|---|---|
| name | text | Primary key. |
| owner_id | text | Not null, references a user. |
| created_at | timestamp | Not null. |
| incarnation_id | text | Not null, unique; immutable 32-character lowercase hex UUID minted at bucket creation (migration v48; libSQL/Turso v45). Existing rows are backfilled uniquely at migration; every create path mints a fresh UUIDv7 and publication/admission compare the exact id (STO-19). |
| versioning_state | text | Not null, one of unversioned, enabled, suspended. |
| ownership_mode | text | Not null, the object-ownership mode governing ACL participation. |
| region | text | Not null, the label returned by the location operation. |
| compression_policy | text | Nullable; the per-bucket compression policy document, absent meaning off. |
| quota_bytes | integer | Nullable; an optional per-bucket byte quota enforced inside the commit transaction, null meaning unlimited. |

**Bucket configuration aspects.** Each of the following is a validated document associated with a bucket, stored either as a column on a bucket-configuration table keyed by bucket name or as its own table; the choice is an implementation detail, but each is one logical document per bucket: the policy, the access-control list, the CORS configuration, the lifecycle configuration, the replication configuration, the replication remote-target descriptors (the ARN-identified targets whose secrets are sealed under the master key), the default-encryption setting (SSE-S3 or the label-only aws:kms applied to new uploads that carry no SSE header, with an optional required flag that rejects a client write lacking SSE), and the tag set. The account-wide and per-bucket public-access-block settings are stored as their four boolean toggles.

**Object versions.**

| Field | Type | Constraints and notes |
|---|---|---|
| id | text | Primary key and immutable identity of one committed metadata row, also the basis of the storage path. Replacing an unversioned/suspended sentinel slot creates a new id; listing carries it internally for lifecycle compare-and-delete but never serializes it. |
| bucket_name | text | Not null, references a bucket. |
| key | text | Not null. |
| version_id | text | Not null; a sentinel value for unversioned or suspended single versions. |
| is_latest | integer | Not null; whether a plain get resolves to this version. |
| is_delete_marker | integer | Not null; a delete marker carries no blob. |
| size_logical | integer | Not null; the plaintext length reported to clients. |
| size_physical | integer | Not null; the on-disk length, operator-visible only. |
| etag | text | Not null; plaintext MD5 or the multipart form, unquoted. |
| content_type | text | Not null, with a default. |
| content_encoding | text | Nullable; the standard S3 system-metadata header echoed back on get and head. |
| cache_control | text | Nullable; the standard S3 system-metadata header echoed back on get and head. |
| content_disposition | text | Nullable; the standard S3 system-metadata header echoed back on get and head. |
| content_language | text | Nullable; the standard S3 system-metadata header echoed back on get and head. |
| expires | text | Nullable; the standard S3 system-metadata header echoed back on get and head. |
| storage_path | text | Nullable for delete markers; the opaque blob path otherwise. |
| compression | text | Not null; the algorithm and block size, or a marker that the blob is uncompressed. |
| cold_locator | text | Nullable archive upload reservation or verified placement and restore state. `archive_receipts` mirrors the exact version binding (SQLite v50, libSQL/Turso v47). |
| sse_descriptor | text | Nullable; JSON containing the SSE data-encryption key sealed under the master key, the advertised mode and optional aws:kms labels, and the metadata-backed encrypted-blob format marker. Current writes set `blob_format_version: 3`; an absent marker denotes a legacy v2 blob. Null means the object data is unencrypted. |
| storage_class | text | Not null; standard, or the cold tier after transition. |
| owner_id | text | Not null; the version's owner under the ownership mode. |
| user_metadata | text | The user-defined metadata entries. |
| acl | text | Nullable; the object ACL where ownership keeps ACLs in force. |
| checksums | text | Nullable; any client-supplied checksums. |
| internal_blake3 | text | Nullable; internal hex BLAKE3 of the logical plaintext for every object written by schema v42 and later. New rows leave `internal_sha256` NULL. Independent of S3 checksums; native snapshots and v3 sidecars preserve it. |
| internal_sha256 | text | Nullable; legacy internal hex SHA-256 recorded by pre-v42 ingest/assembly. Read and scrubbed with SHA-256; never backfilled by scrub and never populated on new rows. |
| replication_status | text | Nullable; pending, completed, failed, or replica, for replication-enabled buckets. |
| replicated_at | integer | Nullable; unix seconds MarkReplicationDone last stamped this version completed (migration v23); NULL = never shipped from this node or shipped pre-v23 (treated as suspect by the encrypted-replica audit). |
| multipart_parts | text | Nullable; JSON array of `{part_number,size}` records for an object completed by a multipart upload (migration v41). Part numbers may be non-contiguous; the offset is the sum of the sizes that precede the selected number, and `GET`/`HEAD ?partNumber=N` serves that part. NULL for single-part PUTs, copies, and objects completed before v41. |
| created_at, updated_at | timestamp | Not null. |
| Unique key | | The combination of bucket, key, and version identifier is unique. |
| Index | | Over bucket and key and version ordering, for current-version lookup and version listing. Migration v44 clusters the default SQLite table on this key (`WITHOUT ROWID`) and keeps `id` uniquely indexed, so the table serves ordered current listings directly. Migration v45 adds the slim partial `idx_object_versions_current` on `(bucket_name, key) WHERE is_latest = 1` so current-version lookups on versioned buckets seek one row instead of every version of the key; v46 adds the sharded `user_quotas` projection, `import_jobs.run_token`, and the `multipart_uploads (bucket_name,status,key,id)` index; v47 adds the replication/webhook outbox predecessor and claim-order indexes; v48 adds the immutable unique bucket `incarnation_id` and backfills existing bucket rows; v49 adds the OIDC configuration, identity-link, and console-session tables above. The libSQL backend keeps the partial latest-row covering index (v28) because its engine rejects `WITHOUT ROWID`, and mirrors the v46/v47 non-layout migrations as v43/v44, the bucket incarnation id as v45, and the OIDC tables as v46. |

**Object tags.** Associated with an object version, a small set of key-value pairs, stored so they can be returned by the tagging operations and matched by lifecycle and policy.

**Multipart uploads.**

| Field | Type | Constraints and notes |
|---|---|---|
| id | text | Primary key, the upload identifier. |
| bucket_name | text | Not null, references a bucket. |
| key | text | Not null. |
| content_type | text | Not null, with a default. |
| status | text | Not null, one of active, completing, aborted. |
| completion_claim_token | text | Nullable internal token. Set only while `completing`; exact-match release and completion prevent stale-attempt ABA (migration v29). |
| replica_intent | text | Nullable authenticated multipart replica identity, response headers and full-object checksums; absent for ordinary/legacy sessions. |
| owner_id | text | Not null. |
| initiated_by | text | Not null for writer-created sessions; the principal charged for active-session and staged-byte limits. Pre-v26 rows inherit `owner_id` (migration v26). |
| intended_acl | text | Nullable; the ACL to apply on completion. |
| user_metadata | text | The metadata to apply on completion. |
| initial_tags | text | Not-null JSON tag set pinned at initiation and installed atomically with the completed version (migration v27). |
| lock_mode, retain_until | text, integer | Nullable explicit retention intent pinned at initiation. Both are null when absent; otherwise the mode is `GOVERNANCE` or `COMPLIANCE` and the deadline is epoch milliseconds (migration v27). |
| legal_hold | integer | Nullable explicit legal-hold intent: null means the initiate header was absent, 0 means explicit OFF, and 1 means ON (migration v27). |
| object_lock_intent_known | integer | Not null, constrained to 0 or 1. New sessions write 1. Migrated pre-v27 sessions retain 0 because their explicit lock intent cannot be proven; completion fails closed on an Object-Lock bucket and preserves the session for abort/restart, while an unlocked bucket accepts only provably empty legacy state. |
| created_at, updated_at | timestamp | Not null. |
| sse_requested | integer | Not null, default 0; 1 means SSE-S3 (AES256) was requested at initiate, so completion encrypts the assembled object (migration v15). |
| encrypt_parts | integer | Not null, default 0; the part-encryption decision pinned at initiate. 1 means every staged part is a per-part-DEK-encrypted CRNB blob (nothing plaintext on disk) and completion is a decrypt-then-re-encrypt pass; 0 is the legacy plaintext-parts path (migration v21). |
| sse_kms_requested | integer | Not null, default 0; 1 means an explicit `aws:kms` header was accepted at initiate, so the assembled object advertises `aws:kms` and its key id (migration v22). |
| sse_kms_key_id | text | Nullable; the validated key-id label to advertise, null meaning the default key (migration v22). |
| sse_bucket_key_enabled | integer | Not null, default 0; echoes `x-amz-server-side-encryption-bucket-key-enabled` (migration v22). |
| Index | | Over status and update time, for the sweeper. |

**Multipart parts.**

| Field | Type | Constraints and notes |
|---|---|---|
| upload_id | text | Not null, references the upload, cascade on delete. |
| part_number | integer | Constrained to the valid part-number range. |
| size | integer | Not null; the plaintext part size. |
| etag | text | Not null; the plaintext MD5 of the part. |
| storage_path | text | Not null. |
| checksum | text | Nullable. |
| part_dek | text | Nullable; the part's freshly-random 32-byte DEK sealed under the master ring when `encrypt_parts` is set. Current writes use `crnb3:` followed by the base64 CRK1 envelope; an unprefixed envelope denotes a legacy v2 part. Unknown prefixes fail closed. Null means plaintext. Consumed and discarded at completion; never enters the object rewrap stream (migration v21). |
| Primary key | | The combination of upload and part number. |

**Replication outbox.**

| Field | Type | Constraints and notes |
|---|---|---|
| id | text | Primary key. |
| bucket_name, key, version_id | text | Not null; the version this entry concerns. |
| operation | text | Not null; an object creation or a delete-marker propagation. |
| rule_id | text | Not null; the replication rule. |
| target_arn | text | Nullable; the remote-target ARN stamped at enqueue (migration v6) so drain-time routing is a per-entry lookup for multi-target buckets; NULL routes via the legacy endpoint. |
| attempts | integer | Not null; the retry count. |
| next_attempt_at | timestamp | Not null; the backoff schedule. |
| priority | integer | Not null, default 0; higher dispatches first, carried from the matching rule. |
| status | text | Not null; pending, claimed, completed, or failed. |
| lease_until | integer | Nullable; the claim-lease expiry, set with the claimed status by the atomic claim so a stalled claim can be reclaimed. |
| claim_token | text | Nullable internal per-attempt token, generated at claim and cleared at settlement/recovery. All settlement and renewal require exact ownership and an unexpired lease (migration v30). |
| last_error | text | Nullable. |
| enqueued_at | integer | Not null, default 0; the wall-clock millis an entry was first enqueued, so lag is the age of the oldest still-unreplicated entry's enqueue time rather than its backed-off next-attempt time. A value of 0 (rows predating the column) is treated as unknown by the lag query (migration v19). |
| Index | | Over status and next-attempt time, for due-entry claiming, and over status and enqueue time, for the per-status aggregate and lag; a third index over (bucket_name, key) on replication_outbox (idx_outbox_bucket_key, migration v23) backing the key-paged forced-resync requeue seek. |

**Remote replication multipart journal.** `replication_uploads` records id (primary key),
bucket_name (original shard identity), outbox_id, origin_token, destination (strict JSON containing
source bucket/key, target ARN, endpoint and destination bucket), nullable upload_id, nullable
cleanup_token/lease_until, next_attempt_at, orphan_reported and nullable last_error. The
`(orphan_reported, next_attempt_at)` index drives bounded cleanup claiming. It has **no foreign
keys**: deleting a source bucket or pruning a terminal outbox must preserve remote cleanup debt.
Only confirmed complete/abort removes a known attempt; unknown initiation receipts remain explicit
incidents and can be upgraded by an exact late receipt (Section 20.4).

**Object locks (migration v16; writer-authority hardening v27).** Per-version S3 Object Lock
(WORM) state lives in a side table so the hot object-versions row is untouched; a row exists only
when retention or legal hold is present. Columns: bucket_name, key, version_id (composite primary
key); lock_mode (`GOVERNANCE` or `COMPLIANCE`, nullable only when retain_until is also null);
retain_until (epoch-ms retention expiry); legal_hold (integer constrained to 0 or 1). Migration v27
rebuilds the table with those structural checks and a composite foreign key to the exact object
version with `ON DELETE CASCADE`. The migration discards only legacy orphan lock rows whose object
version no longer exists; malformed rows still attached to a version fail migration closed.

**Webhook events outbox (migration v17).** The event-notification delivery outbox, mirroring the replication outbox: one row per object event matched to one bucket webhook endpoint, with the ready-to-POST JSON pre-rendered into `payload`. Columns: id (primary key); bucket_name, key, version_id; event_type; endpoint_id; payload; attempts; next_attempt_at; status ('pending'|'claimed'|'completed'|'failed'); last_error (nullable); priority (integer, not null, default 0); lease_until (nullable claim lease). Indexed over status and next-attempt time for claiming.

**Session credentials (migration v18).** STS-style temporary credentials scoped to a parent user. Columns: access_key_id (primary key); parent_user_id; secret_ciphertext (blob, the temporary secret sealed under the master key exactly like a user's SigV4 secret, CRK1 with a null nonce); secret_nonce (nullable); session_token_hash; inline_policy (nullable); expires_at (epoch ms); created_at. Indexed over expiry.

**Object shares (migration v7; capability hardening v25).** `object_shares` is account-global on
metadata shard 0. Columns: `id` (stable non-secret primary key); `token_hash` (unique 32-byte BLOB,
the domain-separated SHA-256 lookup key); bucket, key, optional version and expiry; disposition and
optional filename; creator and creation/revocation times. The raw bearer token is never stored.
Because buckets are shard-local, this global table deliberately has no cross-database foreign key;
`DeleteBucket` explicitly removes matching share rows on shard 0 before deleting a bucket on another
shard. Migration v25 revokes every pre-v25 share, overwrites the legacy plaintext token, rebuilds
the table, and records a durable sanitation marker until SQLite/libSQL/Turso physical compaction
succeeds. A startup failure leaves the marker for retry rather than serving after partial cleanup.

**Key-ring rotation state (migrations v13, v14).** Support for master-key-ring rotation (#29).
`key_ring_state` records each ring id (a CHECK rejects id 0), its full 64-hex SHA-256 durable
identity, and counters; key material never lives here. The original v13 runtime stored only an
eight-hex display prefix, so current startup recognizes a matching legacy-width row and atomically
expands it in place without a schema migration; new rows are always full width and later comparisons
are exact. The status API abbreviates the durable value separately. `rewrap_progress` tracks the
re-wrap cursor per rewrappable stream (e.g. `object_versions.sse_descriptor`), plus a
`done_active_id` completion marker (default 0 = not started, added in v14) so a stream is never
reported complete until a full failure-free pass finishes.

**S3 import jobs (migration v20; bounded-read indexes v24).** The `import_jobs` table (Section 27.7) holds one account-global row per import: an identifier; the source endpoint, region, and access-key id; the **sealed** source secret (ciphertext under the master key, CRK1 envelope with a null nonce, exactly like a user's SigV4 secret) which is never returned by any read; an optional CA-certificate PEM and a TLS skip-verify flag; the requested worker count; the lifecycle state (`pending`/`running`/`completed`/`failed`/`cancelled`); the per-bucket progress and resume cursors serialized as a JSON column; denormalized aggregate object/byte counters; a nullable last-error and a nullable running-job lease; and creation and update timestamps. Migration v24 indexes `(state, created_at, id)` for constant-row FIFO scheduler selection, `(created_at DESC, id DESC)` for stable management keyset pages, and `(state, updated_at)` for retention pruning. Each retention mutation deletes at most 1,000 ids selected through that index, so an upgrade backlog cannot become one history-sized writer transaction. The full record (including the sealed secret and cursors) is read only by the server-internal import worker for the selected id; the management API uses a secret-free, page-bounded view.

**Activity and audit, and migrations.** The activity log records an identifier, an action, the bucket and key where applicable, the size and ETag where applicable, the actor, and a timestamp, indexed by time. The migrations table records each applied schema version and when it was applied.

### 34.2 Indexes summary

The indexes that carry the load are the unique index over bucket, key, and version that serves current-version lookup and version listing through range seeks; the unique indexes over the two access-key identifiers for authentication; the index over multipart status and time for the sweeper; and the index over outbox status and next-attempt time for replication claiming. Listing performance depends on the bucket-key-version index being used as a half-open range seek rather than a scan, which the query construction guarantees.

### 34.3 S3 API support matrix

| Operation | Supported | Notes |
|---|---|---|
| ListBuckets | Yes | |
| CreateBucket, DeleteBucket, HeadBucket | Yes | Delete requires empty; force-empty via the management surface. |
| GetBucketLocation | Yes | Returns the configured region. |
| GetBucketVersioning, PutBucketVersioning | Yes | Three states. |
| GetBucketPolicy, PutBucketPolicy, DeleteBucketPolicy | Yes | With the policy engine. |
| GetBucketAcl, PutBucketAcl | Yes | Where ownership keeps ACLs in force. |
| GetBucketCors, PutBucketCors, DeleteBucketCors | Yes | Per-bucket CORS. |
| GetBucketLifecycle, PutBucketLifecycle, DeleteBucketLifecycle | Yes | Expiration, noncurrent expiration, abort-incomplete, transition. |
| GetBucketReplication, PutBucketReplication, DeleteBucketReplication | Yes | Requires versioning enabled. |
| GetBucketTagging, PutBucketTagging, DeleteBucketTagging | Yes | |
| GetBucketOwnershipControls, PutBucketOwnershipControls | Yes | Including the ACLs-disabled mode. |
| GetPublicAccessBlock, PutPublicAccessBlock, DeletePublicAccessBlock | Yes | Account and bucket level. |
| ListObjectsV2, ListObjects (v1) | Yes | Prefix, delimiter, pagination, start-after or marker. |
| ListObjectVersions | Yes | |
| ListMultipartUploads | Yes | |
| PutObject | Yes | Plain, unsigned-payload, and streaming-chunked bodies; conditional writes; inline tags and ACL and metadata. |
| GetObject, HeadObject | Yes | Range, conditionals, response-header overrides, version selection. |
| DeleteObject | Yes | Delete marker in a versioned bucket; permanent with a version identifier. |
| DeleteObjects (bulk) | Yes | Bounded; up to the request cap. |
| CopyObject | Yes | Metadata replace or preserve; conditional copy; same-key metadata change. |
| CreateMultipartUpload, UploadPart, UploadPartCopy, ListParts, CompleteMultipartUpload, AbortMultipartUpload | Yes | Correct multipart ETag; double-completion guarded. |
| GetObjectAcl, PutObjectAcl | Yes | Where ownership keeps ACLs in force. |
| GetObjectTagging, PutObjectTagging, DeleteObjectTagging | Yes | |
| GetObjectAttributes | Yes | |
| RestoreObject | Experimental | Version-specific Standard retrieval from the configured archive (ARCH 19.5). |
| Presigned GET and PUT | Yes | SigV4 query form. |
| Persistent public-read URL | Yes | Cairn capability extension: API delivery permits inline or attachment; console delivery always forces a binary download (ARCH 22). |
| STS AssumeRole, GetSessionToken | Yes | AWS-STS `Action=` form POST on the S3 data-plane root, minting temporary session credentials sealed under the master key. GetSessionToken inherits the caller's effective access; AssumeRole records RoleArn/RoleSessionName for audit only, and an inline session Policy is admin-only. On by default; disabled with `CAIRN_STS_ENABLED=false`. |
| Object-level SSE-S3 (`x-amz-server-side-encryption: AES256`) | Yes | Accepted on writes and echoed on reads, with the per-object data-encryption key sealed under the master key; a per-bucket default-encryption setting applies it to new uploads that carry no SSE header. |
| Object-level SSE-KMS (`x-amz-server-side-encryption: aws:kms`) | Yes | Accepted on single-part and multipart writes (including at `CreateMultipartUpload`) and on the bucket default; the key id is echoed on reads and the optional allow-list (`CAIRN_KMS_KEY_IDS`) gates writes, failing closed at initiate. Label-only: every DEK is sealed under the master key regardless of the key id — the key id is a label, not distinct key material or external-KMS isolation. |
| GetBucketEncryption, PutBucketEncryption, DeleteBucketEncryption (the `?encryption` subresource) | Yes | The REST subresource reads, sets, and clears the bucket default-encryption configuration as a `ServerSideEncryptionConfiguration` XML document (SSE-S3 or label-only aws:kms, with an optional `required` mandatory-SSE flag owned by the management plane, which this S3 surface neither sets nor returns); DELETE is gated by the same `s3:PutEncryptionConfiguration` action. A bucket with no default returns `ServerSideEncryptionConfigurationNotFoundError`. |
| Object Lock: Put/GetObjectLockConfiguration, Put/GetObjectRetention, Put/GetObjectLegalHold | Yes | WORM retention (GOVERNANCE/COMPLIANCE) plus legal hold, enforced at every permanent-version-delete path; GOVERNANCE bypassable with `s3:BypassGovernanceRetention` + `x-amz-bypass-governance-retention: true`. |
| Requester pays, website and accelerate and analytics and inventory and metrics configurations | No | Out of scope; requests are answered as not implemented. |

### 34.4 Supported policy action catalogue

`s3:RestoreObject` controls initiation and renewal of temporary retrieval for an archived version.
The restored bytes still require the usual object-read authorization.

Each policy action names an operation or family that a statement can allow or deny. The catalogue maps the supported actions to the operations they govern: the object-read actions govern getting objects, their versions, their ACLs, their tags, and their attributes; the object-write actions govern putting objects, their ACLs, and their tags, and deleting objects and their versions and tags; the bucket-listing action governs listing a bucket's objects and versions and multipart uploads; the bucket-read and bucket-write configuration actions govern getting and putting each bucket configuration aspect, namely policy, ACL, CORS, lifecycle, replication, tagging, versioning, ownership, public-access-block, object-lock configuration, and default-encryption configuration (`s3:GetEncryptionConfiguration` / `s3:PutEncryptionConfiguration`); the multipart actions govern initiating, uploading, listing, completing, and aborting uploads; the object-lock actions govern reading and setting a version's retention and legal hold, with a distinct bypass action gating the removal of a GOVERNANCE-mode retention; and the bucket-existence actions govern creating, deleting, and heading buckets. The wildcard and prefix-wildcard forms expand over this catalogue so that a policy can grant a family of actions. The exact action names follow the storage-service action namespace, and the catalogue is the authoritative list of which names Cairn recognises; an unrecognised action in a statement simply never matches.

### 34.5 Supported condition-key catalogue

The condition keys Cairn evaluates, with their source, are: the request's source network address, currently taken from the immediate TCP connection (the strict trusted-forwarding parser is not yet wired into authorization); whether the direct transport was secure; the request's referer and user-agent headers; the current time; the principal type distinguishing anonymous from authenticated; and the storage-service-specific keys, namely the listing prefix, the listing delimiter, and the listing maximum-keys for list operations, the canned-ACL header supplied on a write, the content-sha256 header, the version identifier targeted by a request, and the keys that match against an object's existing tags and against the tags supplied on a request. Each key is usable with the operators its type supports, namely the string operators, the boolean operator, the address operators, the numeric operators, the date operators, the existence operator, and the absent-key qualifier, with the set qualifiers applied to multi-valued keys. A condition naming a key Cairn does not evaluate causes its statement not to match, which keeps an unknown condition from ever broadening access.

---
