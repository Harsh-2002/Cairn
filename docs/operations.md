# Cairn Operations Guide

This guide covers configuring, deploying, and operating a Cairn node. Cairn is a single-node,
locally-backed, S3-compatible object store: one process, one data filesystem, one SQLite
metadata file. Cross-host redundancy comes from asynchronous bucket replication, not clustering.

## Experimental archive qualification

Keep `evict_local` disabled for production until the [archive qualification checklist](io-archive-goal.md#5-archive-recovery-and-capacity)
is complete. Use a private, versioned destination with an exclusive prefix and no autonomous
expiry of pinned versions. An archive is not a second backup. Account for upload requests,
full readbacks, storage duration, restored copies, egress, offline export and retained versions.
An expired temporary grant does not delete remote objects. There is no automatic remote purge;
retain orphaned versions for reconciliation and do not use a prefix-wide cleanup policy.

### Sizing a versioned archive destination

Obtain the size distribution of eligible **versions**, their retention periods,
expected restore frequency and the number of cold backups per billing period.
Account for the following separately:

1. **Storage:** sum billable bytes × billable duration per retained remote
   generation, including previous versions and abandoned uploads. Apply the
   destination's minimum size and minimum duration per object before summing.
   A local expiry or deletion is not a remote cost reduction.
2. **Requests and transfer:** each successful transition sends the object once
   and reads the complete pinned version back. Add full remote reads for each
   cold restore and cold backup, plus retry GETs, recovery HEADs and ambiguous
   PUTs. Use the provider's rates for each operation, response class, retrieval
   and network direction. Do not count a client range request as a range-sized
   remote restore. A second self-hosted node also consumes local disk and I/O.
3. **Recovery:** divide the payload bytes due by the available transfer time
   *after* outage detection, queueing and retries to find the minimum verified
   goodput. Measure through the first byte-verified client read, not just an
   empty queue. Include space for replacement files, old inodes held by readers,
   temporary restored copies and a self-contained backup.

For example, the [bounded outage drill](benchmarks.md#29-archive-backlog-under-foreground-load)
retained 36,700,440 payload bytes but downloaded 72,352,296 bytes: one complete
readback for each of 280 versions and a second read for each of 272 restores.
It recorded 280 PUTs, 1,229 GETs and 16 HEADs, including 693 responses with
status 503. Use these as an accounting cross-check, not a forecast or a bill.

### Rotation and recovery

Rotate destination credentials without changing the endpoint, region or bucket. Verify the new
identity can read the same pinned versions before retiring the prior credential. A target mismatch
is not permission to redirect a restore. Preserve the original files and receipt database when
diagnosing missing versions or corruption; local `integrity --repair` must not erase the last
archive binding. Confirm the provider's version retention, permissions and connectivity before
retrying. Track the archive counters in [observability](observability.md) and check HEAD for
individual pending requests.

Before an upgrade or rollback, take a complete [offline snapshot](backup-restore.md). Backup
of an evicted version requires remote access and enough space to materialize the full object.
Prove the backup on a disconnected, fresh node with archive settings removed. Disabling eviction
does not itself pull existing objects back. Never open a stub-bearing tree with an older binary;
rollback uses a verified compatible pre-upgrade image and data snapshot.

## 1. The one-filesystem invariant

The SQLite database file, the staging directory, and the per-bucket blob directories **must
reside on the same filesystem**, because the commit protocol relies on atomic `rename(2)`,
which only works within a filesystem. The staging area lives inside the data root by design.
Violating this (e.g. mounting staging elsewhere) breaks the durability protocol.

Place the data filesystem on **redundant storage** — Cairn does not implement drive redundancy.
A checksumming, redundant filesystem (ZFS) gives redundancy *and* silent-corruption detection;
software/hardware RAID or a cloud block volume with provider redundancy are also fine.

## 2. Configuration

Configuration is **environment-only**: built-in defaults overlaid with `CAIRN_*` environment
variables. There is no configuration file and no `--config` flag — a Cairn host or container is
configured purely by env. It is validated on load; an invalid configuration fails fast. Validate
without starting: `cairn validate-config`.

| Setting | Env var | Default | Meaning |
|---|---|---|---|
| S3 API listener | `CAIRN_API_ADDR` | `0.0.0.0:7373` | S3 and native `/api/v1` administration, plus `/healthz`, `/readyz`, `/metrics`, and signed `/share/` share URLs. |
| Web console listener | `CAIRN_CONSOLE_ADDR` | `0.0.0.0:7374` | Console, browser management API (`/api/v1`) and forced-download shares. Set `off`/`none`/empty to run headless. |
| Data directory | `CAIRN_DATA_DIR` | `./data` | Root of staging + per-bucket blobs. |
| Database path | `CAIRN_DB_PATH` | `./data/cairn.db` | SQLite metadata file (same FS as data); direct child of the data root or outside it, never in a deeper data-root directory. |
| Region | `CAIRN_REGION` | `us-east-1` | Location label + SigV4 scope. |
| Master key | `CAIRN_MASTER_KEY` | *(dev key)* | 32-byte hex; AEAD key for secrets at rest. **Set in production.** |
| TLS cert / key | `CAIRN_TLS_CERT_PATH` / `CAIRN_TLS_KEY_PATH` | unset | Enable built-in TLS when both set. |
| Max object size | `CAIRN_MAX_OBJECT_SIZE` | 5 TiB | Hard per-object ceiling. |
| Concurrency limit | `CAIRN_CONCURRENCY_LIMIT` | 1024 | Max in-flight requests. |
| Request timeout | `CAIRN_REQUEST_TIMEOUT_SECS` | 300 | Per-request timeout. |
| Log level / format | `CAIRN_LOG_LEVEL` / `CAIRN_LOG_FORMAT` | `info` / `text` | `text` or `json`. Match `x-amz-request-id` with `request_id` in [server logs](observability.md#261-tracing-and-logging). |
| Dev auth | `CAIRN_DEV_AUTH` | `false` | Loopback-only auth bypass (debug builds only). |
| Encrypt at rest | `CAIRN_ENCRYPT_AT_REST` | `false` | Transparently encrypt every stored object (an operator storage property; not advertised as SSE). |
| KMS key-id allow-list | `CAIRN_KMS_KEY_IDS` | *(unset = accept-all)* | Comma-separated `aws:kms` key ids accepted on writes; a label, not key isolation. Gates writes only. |
| STS wire surface | `CAIRN_STS_ENABLED` | `true` | Serve `AssumeRole`/`GetSessionToken` on the S3 port; set `false` to disable. |

> **Master key.** SigV4 secrets and replication credentials are envelope-encrypted under this
> key. Supply it out of band; **keep it out of the backup** that contains the database, so the
> backup alone cannot disclose secrets. Without it, a fixed insecure development key is used.

### Replication targets

The replication worker ships outbox entries to one or more S3-compatible destinations (20).

* **Single target** (node→node) — set `CAIRN_REPLICATION_ENDPOINT`, `CAIRN_REPLICATION_ACCESS_KEY`,
  and `CAIRN_REPLICATION_SECRET` (optionally `CAIRN_REPLICATION_DEST_BUCKET`,
  `CAIRN_REPLICATION_REGION`). Each source bucket's *destination bucket* is resolved from its own
  replication rule; the endpoint and credentials are shared.

* **Multiple targets** — set `CAIRN_REPLICATION_TARGETS` to a JSON array of named destinations,
  each with its own endpoint, credentials, and TLS trust. Each source bucket routes to the target
  whose `dest_bucket` (or `name`) matches its replication rule; a bucket matching no target falls
  back to the single-target keys above when present.

  ```json
  [
    { "name": "west", "endpoint": "https://s3.west.example", "region": "us-west-2",
      "dest_bucket": "mirror-west", "access_key": "AK...", "secret": "...",
      "ca_path": "/etc/cairn/west-ca.pem" },
    { "name": "lab", "endpoint": "https://s3.lab.internal", "region": "us-east-1",
      "dest_bucket": "mirror-lab", "access_key": "AK...", "secret": "...",
      "insecure_skip_verify": true }
  ]
  ```

  Per-target TLS trust for an `https://` endpoint: `ca_path` trusts a private CA's PEM bundle
  instead of the public webpki roots; `insecure_skip_verify` disables certificate verification
  entirely (**dangerous** — testing only, and logged loudly). The two are mutually exclusive.

## 3. Bootstrapping

Bootstrapping is automatic: every `serve` start ensures a single **root** administrator from
`CAIRN_ROOT_ACCESS_KEY` / `CAIRN_ROOT_SECRET_KEY` (default `cairn` / `cairnadmin`) exists, so a fresh
node is usable immediately. There is exactly one default admin; create further users from the console
or `cairn remote user create`.

`cairn bootstrap` is an optional convenience that ensures that same root admin and prints its
credentials:

```sh
cairn bootstrap        # ensures the root admin and prints its credentials
```

It is **idempotent** — it seeds the same `root` identity `serve` would, so running it before `serve`
(or repeatedly) never produces a second default admin. Set `CAIRN_ROOT_ACCESS_KEY` /
`CAIRN_ROOT_SECRET_KEY` before exposing a node; the stored form is only the Bearer hash and the
encrypted SigV4 secret.

A user can be permanently deleted (console, `cairn remote user rm <id>`, or `DELETE
/api/v1/users/{id}`), which revokes all of its access immediately. The root administrator, the last
administrator, the signed-in user, and any user that still owns buckets are refused. Deleting a user
leaves objects it had uploaded into other owners' buckets in place (their owner becomes a historical
id); only its credentials, sessions, and identity policy are removed.

### Upgrading through metadata migration v25

Migration v25 changes persistent object shares to one-time bearer output with hash-only storage.
For security, every share created by an older binary is automatically revoked: its plaintext token
is overwritten, the legacy table is rebuilt, and the local database/WAL is compacted or checkpointed
before readers open. Existing `/share/...` links therefore stop working after this upgrade and
cannot be recovered. Inventory any links that must survive, notify their recipients, and mint
replacement shares after the upgraded node is healthy.

The sanitation step is durable and retryable. A marker remains until physical cleanup succeeds, so
startup fails closed and retries on the next launch rather than serving with a partially sanitized
database. On a large async-backend database the one-time VACUUM may extend the first startup; budget
maintenance time and free disk space for compaction. Do not roll back to a pre-v25 binary against
the migrated database.

## 4. Deployment shapes

Two first-class shapes:

1. **Standalone with built-in TLS.** Set `CAIRN_TLS_CERT_PATH`/`CAIRN_TLS_KEY_PATH`; Cairn
   terminates TLS itself using rustls (aws-lc-rs).
2. **Behind a terminating reverse proxy** on a trusted interface. The proxy must pass the
   authorization, range, conditional, and S3-specific headers through unchanged and must
   **stream** rather than buffer large bodies (otherwise Cairn's backpressure is defeated). Set
   `CAIRN_API_PUBLIC_URL` for correct generated URLs behind ingress.

For Caddy on a shared Docker network, proxy the console hostname to `cairn:7374` and a separate
API hostname to `cairn:7373`. Set `CAIRN_API_PUBLIC_URL` to that origin and `CAIRN_CONSOLE_PUBLIC_URL` to the console origin. Set
`CAIRN_TRUSTED_PROXIES` to Caddy's actual, stable container IP on that network, not its public or
host-LAN address. Caddy's HTTP upstream preserves Host and sets `X-Forwarded-*`; remove incoming
`Forwarded` with `header_up -Forwarded` to avoid conflicting provenance. A console login rejected
with `ConsoleOriginMismatch` requires correcting this proxy identity, Host or scheme; changing
the root password does not fix it. After changing Compose environment values, recreate the Cairn
container so it receives the new configuration.

Never expose the plaintext interface to an untrusted network.

Cairn binds **two listeners**: the S3 data plane (`CAIRN_API_ADDR`, default `:7373`) and the
web console + management API (`CAIRN_CONSOLE_ADDR`, default `:7374`). The API port also exposes native administration with explicit credentials.
Keep the console port on a trusted interface, firewalled off, or disabled entirely with
`CAIRN_CONSOLE_ADDR=off`.

The one-command installer is deliberately stricter than the raw server defaults: a fresh host
configuration binds both listeners to `127.0.0.1`, and generated Compose port mappings publish both
ports on `127.0.0.1`. This remains true when TLS is configured. Use `--expose-api` to make the S3
listener public and, independently, `--expose-console` only when the management surface must be
reachable outside the host. If either public exposure is selected without `--tls-cert` and
`--tls-key`, the install also requires `--acknowledge-public-http`; `--yes` never implies that
acknowledgement. For example:

```sh
# Public HTTPS S3; console remains loopback-only.
sudo sh install.sh --host --yes --tls-cert /etc/tls/cert.pem \
  --tls-key /etc/tls/key.pem --expose-api

# Public plaintext S3 on an explicitly trusted network; console remains loopback-only.
sudo sh install.sh --docker --yes --expose-api --acknowledge-public-http
```

The release artifact is one fully static binary (`musl`) containing the server, the management
web console, and the CLI; it runs in a `scratch`/distroless container.

The image includes a health check that runs `cairn healthcheck` against `/readyz` every 30 seconds.
It follows `CAIRN_API_ADDR` automatically: the default is port 7373, while
`CAIRN_API_ADDR=0.0.0.0:9000` makes it probe port 9000 inside the container. Publishing
`9000:7373` instead leaves the internal probe on 7373. IPv6, headless mode and native TLS are
supported; TLS uses the configured certificate as an exact local pin. No `curl`, shell, credentials
or separate health-port variable is needed. Success is quiet; failure details appear in Docker's
health log. Three consecutive failures after a 60-second startup grace mark the container unhealthy.
For a large store whose startup reconciliation takes longer, override `--health-start-period`
with `docker run` or `healthcheck.start_period` in Compose. This probes local service readiness;
monitor public TLS validity and reverse-proxy reachability separately.

## 5. Day-two operations

Use `/healthz` for liveness and `/readyz` to check whether the node can serve
traffic. Scrape [Prometheus metrics](observability.md#262-metrics) on the
private S3/API listener. For a plaintext local node:

```sh
curl -fsS http://127.0.0.1:7373/metrics
```

- **Slow writes:** compare `cairn_writer_queue_depth` with writer stage timings,
  `cairn_wal_bytes` and `cairn_wal_write_paused` before changing settings.
- **Failed downloads:** compare HTTP status with response-body outcomes.
  A 200 response can still end in a partial transfer.
- **Capacity:** investigate 507 responses against actual free space. Indexed
  payload size is not filesystem usage.
- **Replication:** check `cairn_replication_unreplicated` as well as lag. A
  failed entry can leave the retry queue without reaching the destination.
- **Gaps in console history:** check `cairn_request_metrics_flush_failures_total`
  and writer errors. Stored analytics and live scrapes have separate paths.

### Connect with the CLI or an MCP host

The `cairn` CLI and `cairn mcp` use the node's API origin, separate from the web console origin.
The [client installers](../README.md#install-the-cli-and-mcp-client) select signed assets from the
same release as the server. The static Linux binary (x86-64 or ARM64) can also run the node. The
macOS and Windows assets (x86-64 or ARM64) contain only the CLI and stdio MCP server. The Windows
installer requires PowerShell 7; Windows 11 on Arm runs the installer's pinned x64 verifier under
emulation, then installs the native ARM64 client.

The expanded CLI and MCP are absent from `v2026.11.16`. Until a newer release is published, build
the portable client from a checkout of `main`. This needs the pinned Rust toolchain and a native
C build toolchain; it does not build the server or the web console:

```sh
cargo build --locked --release -p cairn-client
```

Use `target/release/cairn-cli` (`cairn-cli.exe` on Windows) in place of `cairn` in the examples.

Set `CAIRN_API_ENDPOINT` to your node's API origin and supply `CAIRN_ACCESS_KEY` and
`CAIRN_SECRET_KEY` through your secret manager or host environment. Use the Cairn Bearer
credential pair for these clients, and the S3 credential pair for standard SigV4 clients.
MCP and the generic CLI request commands require HTTPS or literal loopback HTTP.

The verified Linux container image can run the same client commands. Pass credentials as environment
variable names, and use a node endpoint the container can reach. For file transfers, bind-mount the
specific directory with the input or output and use its container path. For MCP, keep `-i` and omit
`-t` so stdout carries only protocol messages:

```sh
docker run --rm -i -e CAIRN_API_ENDPOINT -e CAIRN_ACCESS_KEY -e CAIRN_SECRET_KEY \
  ghcr.io/harsh-2002/cairn:latest bucket ls
```

For an administrator, the following commands upload, inspect, and download an object in an
existing bucket:

```sh
cairn object put reports quarterly.csv --file ./quarterly.csv --content-type text/csv
cairn object stat reports quarterly.csv --json
cairn object get reports quarterly.csv --output ./download.csv
```

Use `--version-id` to inspect or retrieve an exact version. `cairn s3 request` and
`cairn api request` cover operations without a named command; see the
[CLI reference](control-plane.md#242-remote-administration-commands) for paths and headers.
Use a standard S3 client for managed multipart uploads and operations that require SigV4.

For MCP, set your host's transport to **stdio**, command to the installed `cairn` path, and
arguments to `["mcp"]`. Pass the same three environment variables to the child process using
your host's secret configuration. Start with a scoped member identity and a known bucket;
S3 `ListBuckets` only shows member-owned buckets, even when a policy grants access to another
bucket.

Check the connection by listing objects in that bucket. For a large file, have the client
transfer it through S3 instead of passing bytes through the tool call. If you need to mint
transfer URLs or Quick Shares, use a separate administrator connection and explicitly set
`CAIRN_MCP_EXPOSE_LINKS=true`. Those URLs are bearer capabilities visible in the tool result.
For a create-only upload, send all headers returned with the URL, including `If-None-Match: *`.
See the [MCP reference](control-plane.md#244-model-context-protocol-over-stdio) for protocol,
pagination, and limits.

### Single sign-on (OIDC)

The console can sign administrators in through one external OIDC provider (Pocket ID is the
reference local provider) while local access-key sign-in remains available as break-glass. This
requires a build from `main` until the next release; it is not in `v2026.11.16`.

Configure it either entirely through `CAIRN_OIDC_*` environment variables (authoritative when any is set;
restart to apply) or, when none is set, at **System → Authentication** in the console, through
`GET`/`PUT /api/v1/settings/oidc` + `POST /api/v1/settings/oidc/test`, or with the remote CLI:

```sh
cairn oidc status
cairn oidc test --issuer https://auth.example.test
printf '%s' "$CLIENT_SECRET" | cairn oidc set \
  --enabled true --display-name "Pocket ID" --issuer https://auth.example.test \
  --client-id cairn --scopes openid,profile,email,groups \
  --allowed-groups infrastructure-admins --client-secret-file -
```

Register the **Callback URL** shown by `status`/Settings with the provider
(`https://<console-origin>/api/v1/session/oidc/callback`, derived from `CAIRN_CONSOLE_PUBLIC_URL`
or the verified console request origin). The provider client must be confidential, allow
PKCE `S256`, return the configured group claim in its ID token, and restrict access to the same
allowed groups. Keep `openid` and add the `groups` scope only when the provider uses it to emit
that claim.
Cairn uses `client_secret_basic` by default and accepts `client_secret_post` when discovery
advertises it without Basic. The reverse proxy must preserve the external console Host/scheme.
For a private HTTPS provider, set `CAIRN_PRIVATE_OIDC_ISSUER` to its exact discovery issuer URL
including any realm path. Endpoints that resolve to private addresses must be at the issuer's
HTTPS origin, and their certificates must be trusted by Cairn. Leave
`CAIRN_ALLOW_INTERNAL_ENDPOINTS` off for this setup and run the OIDC discovery test before enabling
sign-in. Loopback HTTP is for local development and still needs the separate shared internal-endpoint
override. Every allowed OIDC user is provisioned as an active Cairn administrator (the
console is administrator-only); email is never used for linking. If the provider is down or
misconfigured, use local access-key sign-in, correct the settings/test result, and save again
(saving/revoking settings invalidates all OIDC sessions immediately). Cairn logout is local only
and does not sign out the provider. A restart with `CAIRN_OIDC_*` present revokes all existing
OIDC console sessions; database-managed sessions survive an ordinary restart while the database
remains the source. Back up the database and master key together so the sealed OIDC
client secret remains recoverable and rotatable.

### Per-object TTL

Per-object TTL is opt-in per bucket (`PUT /api/v1/buckets/{name}/object-ttl`, the console's
**Object TTL** card, or `cairn bucket ttl show|set`). It is off by default, and an object uploaded
without `X-Amz-Meta-Object-Expires` never expires. For example:

```sh
cairn bucket ttl show my-bucket
cairn bucket ttl set my-bucket --max-days 7
cairn bucket ttl set my-bucket --disable
```

Expired objects disappear from GET/HEAD, listings, metadata paths, `GetObjectAttributes`, and
as copy/part-copy sources at the deadline; the background sweep
(`CAIRN_OBJECT_TTL_INTERVAL_SECS`, default 60s) reclaims bytes and inserts versioned-bucket delete
markers. If the sweep log shows errors, check metadata reachability and Object Lock state: TTL and
Object Lock are mutually exclusive per object. When a bucket is replicated to a generic S3
destination, the TTL header is preserved only as user metadata; configure the destination's own
lifecycle if it must delete the replica, or enable **Reject objects with a TTL** on the replication
target to fail closed.

On **shutdown** (SIGTERM or SIGINT), Cairn first changes `/readyz` to not-ready, then stops accepting
connections and tells every worker to stop before its next scan, pass, or claim batch. Existing HTTP
connections and already-started background work drain concurrently for at most 30 seconds. Every
worker, signal waiter, control-plane forced-resync task, and optional TLS-reload task is retained and
joined (control-plane background tasks are tracked by the service and joined with the rest); an
overrun is aborted and then joined, never detached. Cancelling an in-flight ship/import/webhook delivery is safe rather than
lossy: its lease or cursor is durable. Before the next listener bind, Cairn releases orphaned
replication claims on every metadata shard and resumes import state. It also restores an orphaned
multipart `completing` claim to `active` and clears its attempt token, preserving the session and
uploaded parts for retry.

Once HTTP and workers are gone, a separate 30-second finalization budget drains request metrics,
persists the master-key seal counter on every SQLite shard, and then checkpoints every SQLite WAL.
The last structured log is `shutdown complete` only when HTTP, workers, auxiliary tasks, and this
final durability tail all completed. A task panic, deadline cancellation, flush error, or
busy/failed checkpoint instead produces an explicit incomplete-shutdown error; inspect it before
assuming a planned stop was clean. Drain to a peer (watch replication lag) before a planned stop if
you want the peer fully current. See
[`upgrade-rollback.md`](./upgrade-rollback.md) for the upgrade/rollback procedure,
[`scaling-limits.md`](./scaling-limits.md) for capacity planning, and
[`troubleshooting.md`](./troubleshooting.md) for symptom→fix.

## 6. Durability guarantee

Cairn guarantees that after any crash it converges, with no manual intervention, to a state
where every visible metadata row references a present, durable blob and no orphan remains. The
commit sequence is: stream to staging → fsync the file → rename into place → **fsync the
directory** → validate hashes → commit the metadata transaction (the single linearization
point) → reclaim superseded blobs. For an ordinary unconditional object write the object's own
durable file is the commit, so the write is acknowledged after the file barrier and the index row
folds asynchronously; a conditional, quota-governed, Object-Lock, replica or multipart write is
acknowledged only after its metadata commit is durable. Drive-failure survival is delegated to the
storage layer; host-failure survival comes from bucket replication. Multipart writes admit their
exact intended filenames through the Writer before creation; admission is not an S3 success, and an
ordinary write is fenced by its publication savepoint instead. If PUT/Copy, part upload or completion
is cancelled or loses an acknowledgement,
the retained recovery worker waits for backend I/O and kernel file ownership to quiesce, then
resolves the intent through the Writer. Deletes and replacements persist exact cleanup debt;
quota remains charged until unlink and namespace sync succeed. Errors preserve accounting for
exclusive restart recovery. Shutdown drains this queue after HTTP and background producers,
including imports, stop and before the final WAL checkpoint. Full startup scans remain mandatory;
protocol 2 does not yet enable journal-only startup.

An interrupted explicit offline baseline remains stopped with legacy accounting held until the
operator resumes `cairn storage-baseline <empty-backup-dir>`. This maintenance boundary also
survives snapshot restore; ordinary startup and repair cannot clear it. The command validates a
new safety snapshot before each run, but that validation does not perform a restore drill or
authenticate every payload. See the baseline procedure in `backup-restore.md`.

The blob namespace requires Linux 5.6 or newer with `openat2` support. The configured data root
may itself be a mount; descendant symlinks and mounts are rejected. Keep one filesystem beneath
that root. Do not change the namespace or use unsupported older writers behind Cairn's node lock.
Upgrade offline with a verified backup and fresh restore drill; rollback uses the pre-upgrade
snapshot into a fresh directory, not an older binary pointed at protocol-2 state.

Check `openat2` **inside the serving unit**. On affected systemd versions,
[`RestrictSUIDSGID=yes`](https://github.com/systemd/systemd/issues/38711)
can return `ENOSYS` for `openat2`, even on a recent kernel. `DynamicUser=yes`
also implies this restriction. A successful bootstrap does not establish
that `serve` can initialize the blob namespace. Verify readiness in the
actual service sandbox before sending traffic.

### Startup index rebuild

Startup walks every bucket directory, reads each inline trailer or `<uuid>.meta` sidecar — including the sidecar written for completed multipart objects (v2 carries the part layout) — verifies it against its data file, and inserts missing index rows before readiness. Staged/uncommitted records (`"staged":true`, left by an interrupted or rejected pre-commit write) are expected skips: they are counted as skipped, never inserted, and never treated as failures or protected; a live row that references a staged sidecar keeps both row and file intact. Corrupt or mismatched metadata is logged as failed, counted in `cairn_index_rebuild_rows_total{result="failed"}`, and its exact data ownership path (the `.meta` alias normalized to its data file) is protected from startup reconciliation: startup continues to serve, logs a warning, exposes `cairn_index_rebuild_protected_paths`, and preserves the data/sidecar bytes exactly rather than reclaiming them. Unrelated orphans and cleanup debt remain reclaimable. Metadata backend read/write errors abort startup rather than silently skipping. Subsequent startups re-derive the protected set from the files still present, so repairing or removing a bad file allows normal rebuild/reclaim. `cairn integrity` and `cairn restore` derive and apply the same protection before their reconciliation; other offline namespace operations such as `storage-baseline` do not run rebuild and classify the namespace independently. The rebuild never invents or deletes a row. It runs in addition to the mandatory full reconciliation scan, and it creates no buckets, users or policies — a lost database still loses the namespace.

The built-in backup/restore path is **offline and single-SQLite only**: it refuses a live node and
any configured topology/backend mismatch rather than produce an incomplete snapshot. Its
versioned manifest is written last and binds the sidecar-free database's schema, byte length, and
SHA-256. Restore makes an old sidecar-owning generation self-contained before the database rename,
so a crash cannot combine a new main file with an old WAL. See
[`backup-restore.md`](./backup-restore.md) for the procedure, consistency argument, and mandatory
upgrade steps for legacy database paths nested more than one level below `CAIRN_DATA_DIR`.

### Backfilling a missing sidecar

Assembled multipart objects completed before the sidecar existed have no `<uuid>.meta`. Their rows
are still served from SQLite, but a later index loss cannot rebuild them, and reconciliation may
treat the headerless data as unreferenced. After stopping the server, run the offline backfill:

```sh
cairn backfill-sidecars --dry-run    # count candidates, write nothing
cairn backfill-sidecars             # write every supported missing sidecar
cairn backfill-sidecars --limit 10000
cairn backfill-sidecars --upgrade-v1 # also replace an existing v1 record with v2
```

The command takes the node lock, so it refuses to run while `serve` or any other node-local command
holds it. It pages every bucket's versions, selects composite-ETag versions whose data file exists,
reads the row plus its tags and effective Object Lock state, and writes the sidecar through the
same fsync → rename → directory-barrier sequence as a live write. It is idempotent and, without
`--upgrade-v1`, never overwrites an existing sidecar. A version with a BLAKE3 baseline gets a v3
record (with its part layout when present); a legacy assembled row gets v2 when it has a layout and
v1 otherwise, so `?partNumber` stays fail-closed exactly as before. Only flat `bucket/uuid` paths are
supported; nested laboratory paths are counted as `nested` and skipped. `--limit` bounds candidates
per run; rerun until `candidates=0`.
The command never invents, changes, or deletes an index row, and it does not backfill ordinary
pre-protocol-3 objects. It refuses to write or upgrade a staged/uncommitted record: such a sidecar
is reported as a conflict and left untouched.

**Upgrading a v1 sidecar (`--upgrade-v1`).** An object assembled between the v1 sidecar stage and
the part-layout stage can have a v1 `<uuid>.meta` even though its `object_versions` row records
`multipart_parts`. That v1 record restores the row after index loss but not `?partNumber`. With the
flag, the command decodes each existing sidecar and, only when the record identity agrees, replaces a
v1 record with the row's current record (v3 for a BLAKE3 row, v2 for a legacy row) after verifying
that `row_id`, bucket, key, version id, storage path, ETag and both sizes agree with the row. The
replacement is written to the admitted `.meta.tmp`, fsynced, atomically renamed over the existing
destination and followed by the bucket directory barrier; the data file is never touched. A v2 or v3
record is never rewritten, a staged/uncommitted record is never silently upgraded, a v1 record whose
row has no layout and no BLAKE3 baseline is reported as `skipped_v1`, and any identity disagreement
(or a destination that is not a regular file) is reported as `conflicts` and left untouched while
the pass continues.

The summary line reports `scanned`, `candidates` (versions this run would create or upgrade),
`written`, `existing`, `upgraded`, `skipped_v1`, `conflicts`, `missing_data`, `nested` and `failed`.
Exit status is non-zero only when `failed` is non-zero; investigate any `conflicts` before trusting
the index, and rerun with `--upgrade-v1` until `candidates=0`.

## 7. Master-key rotation

Secrets at rest — per-object data keys (SSE-S3, `aws:kms`, and transparent at-rest), users' SigV4
secrets, replication-target credentials, notification HMAC keys, temporary-session signing
secrets, S3-import source credentials, and database-managed OIDC client secrets — are sealed under
a 32-byte master key. A single key is
fine for most deployments (`CAIRN_MASTER_KEY`, 64 hex chars). To rotate the master key without
re-encrypting object data, use a **key ring** and follow this procedure. The whole flow is online;
no downtime and no re-upload of objects.

**Config.** A ring is a JSON array set in `CAIRN_MASTER_KEY_RING`, replacing `CAIRN_MASTER_KEY`:

```
CAIRN_MASTER_KEY_RING=[{"id":1,"key":"<64-hex old key>"},{"id":2,"key":"<64-hex new key>"}]
CAIRN_MASTER_KEY_ACTIVE_ID=2          # which id NEW seals use (default: the highest id)
CAIRN_KEY_REWRAP_INTERVAL_SECS=300    # background re-wrap cadence (0 disables); sqlite backend only
CAIRN_KEY_COUNTER_SYNC_SECS=60        # active-key seal-count flush cadence
```

Each `id` is a small integer (1–65535); keys are never logged. New seals always use the active
id; every other id in the ring stays available to **open** existing data, so nothing becomes
unreadable when you add a key. On the default SQLite backend an id is a durable identity, not a
reusable slot: Cairn stores the full 64-hex SHA-256 hash as the durable binding for id `N`, and
configuring different key bytes under `N` is a fatal startup error. The management status response
shows only an eight-hex fingerprint; that abbreviation is display-only and is never used for the
identity decision. Add a new id for every rotation; never replace bytes under an existing id on any
backend.

**Procedure (rotate id 1 → id 2):**

1. **Add the new key, keep the old.** Deploy with the ring above (`id:1` + `id:2`, active `2`).
   Before any bootstrap/migration can seal a secret, startup reads the durable id→full-hash bindings
   and every re-wrap completion row on every SQLite shard. A read error or same-id hash mismatch is
   fatal, and the old binding is never overwritten. Databases created by older Cairn versions may
   contain an eight-hex binding: startup accepts it only when it matches the configured full-hash
   prefix, then atomically upgrades it to 64 hex on the single Writer. A retry safely handles some
   shards already upgraded and others still legacy; after upgrade, every comparison is full and
   exact. New writes then seal under id 2; all existing id-1 data still opens. (A single-key
   deployment that has never used a ring is just
   `[{"id":1,"key":"<current CAIRN_MASTER_KEY>"}]`.)
2. **Let re-wrap run.** A background worker immediately runs once at startup and then follows the
   configured cadence. One exhaustive registry drives the worker, startup gate, and status API. It
   re-seals seven durable streams onto the active key: object DEKs, user SigV4 secrets,
   replication-target credentials, webhook HMAC keys, temporary-session secrets, import-job
   source secrets (including terminal import history retained in metadata), and database-managed
   OIDC client secrets (environment-provided OIDC secrets are re-sealed at each startup), resumably
   and idempotently. Legacy plaintext webhook keys are handled even earlier by a mandatory pre-bind,
   cross-backend migration, so disabling periodic rewrap cannot leave them exposed. The worker
   never deletes or rewrites data it cannot open; it only re-seals.
3. **Wait for completion.** Poll the admin endpoint:

   ```
   GET /api/v1/system/crypto-status        # Bearer admin token
   ```

   It reports the active id, the seal count vs the 75%/95% thresholds, per-key state (with only the
   short eight-hex display fingerprint, never the durable full hash or key material), per-stream
   re-wrap completion, and a
   `retire_eligible` flag per key. **Wait until the old key shows `retire_eligible: true`** (all seven
   registry streams re-wrapped onto the active key, on every shard, with no read/open/write
   failures or config CAS misses). A status read error returns an opaque 500; it never reports
   eligibility from partial state.
4. **Retire the old key.** Remove `id:1` from `CAIRN_MASTER_KEY_RING` and redeploy.

> **Do not remove a key before it is `retire_eligible`.** Startup enforces a **retire-gate**: if a
> removed key still has data sealed under it, the server **refuses to start** with a diagnostic
> naming the key id and shard, rather than booting into unreadable data. A gate read error is also
> fatal; warning-and-continue is forbidden. Restore the key to the ring, wait for re-wrap to finish,
> then retire it.

> **In-flight multipart uploads and retirement.** A multipart upload seals each part under the
> master key active when the part was uploaded, and those per-part keys are transient (not covered by
> the re-wrap stream — they are consumed and discarded at completion). If a key is retired while an
> upload started under it is still in flight, that upload's `CompleteMultipartUpload` fails closed
> (the session stays active and can be aborted + retried); no plaintext is exposed and no corrupt
> object is written. The exposure window is bounded by the multipart-session lifetime, so either drain
> in-flight uploads before retiring or accept that any spanning a retirement must be re-run.

**Seal-count bound.** Each key uses fresh random 96-bit GCM nonces; the active key's seal count is
tracked (and survives restarts). At 75% of the safe ceiling the server logs a "rotate soon"
warning; at 95% it refuses *new* seals (opens are never blocked) — rotate before then.

**Backend note.** Automatic re-wrap, the durable id→hash binding/retire gate, and the durable seal
counter are implemented for the default `sqlite` backend. The libSQL/Turso backends can rotate and
read all data (old keys still open everything), but do not auto-re-wrap or persist this rotation
state, so the retire-gate and `retire_eligible` are not available there — keep every historical key
id in the ring on those backends and never reuse an id for new bytes.

## 8. Server-side object encryption

Object data can be encrypted at rest in several ways; every mode uses a per-object AES-256-GCM data
key (DEK) sealed under the node master key / ring (§7), so all of them are covered by master-key
rotation.

- **Client SSE-S3.** A PUT with `x-amz-server-side-encryption: AES256` stores the object encrypted
  and advertises it back — nothing to configure.
- **Bucket default / mandatory.** Set a bucket's default encryption via the S3 `?encryption`
  subresource (`PutBucketEncryption`); with the management-plane `required` flag a plaintext client
  PUT is refused. Per bucket, not node-wide.
- **`aws:kms` requests.** A PUT with `x-amz-server-side-encryption: aws:kms` (optionally
  `-aws-kms-key-id`) is accepted for SDK compatibility. **The key id is a validated label, not
  distinct key material** — every DEK still seals under the node master key, so this is not
  cryptographic tenant isolation. Constrain which ids clients may name with `CAIRN_KMS_KEY_IDS`
  (comma-separated allow-list; unset accepts any id). The list gates writes only — removing an id
  never locks existing objects.
- **Transparent at-rest.** `CAIRN_ENCRYPT_AT_REST=true` encrypts every committed object even when the
  client requested no SSE, as an operator storage property (no `x-amz-server-side-encryption` is
  advertised). It is a confidentiality/throughput trade — an encrypted object engages neither the
  sendfile nor the small-object GET fast path — so it stays opt-in.

Multipart uploads are encrypted per part: each staged part is written encrypted and assembly
re-encrypts under the object DEK, so nothing plaintext is ever on disk for an SSE upload. An upload
pins its encryption intent at `CreateMultipartUpload`; see §7's retirement note for the fail-closed
window when the master key is retired mid-upload.

The encrypted blob format upgrades lazily. Existing v2 object descriptors have no
`blob_format_version` field, and existing encrypted multipart-part envelopes are unprefixed; those
two metadata forms are the only signals that authorize the legacy reader. New writes stamp object
format v3 and prefix part envelopes with `crnb3:`. The v2 reader also requires its unauthenticated
trailer algorithm/block geometry to match the version row's trusted compression descriptor, its
trailer/index logical total to match the object row's `size_logical` (or multipart part-row size),
and its per-block physical lengths to match the raw/compressed writer invariant after GCM overhead. No
offline conversion is required, but do not remove or rewrite those compatibility markers or
compression descriptors by hand: an unknown marker, marker/file mismatch, or trusted-compression
mismatch is reported as corruption before bytes are served.

### 8.7 Repairing encrypted objects that replicated wrongly (the plaintext-seam incident)

**What happened.** Before release X the replication engine read source blobs with **no data key**
(`docs/replication.md` 20.1). Any version encrypted by SSE-S3, SSE-KMS, or `CAIRN_ENCRYPT_AT_REST`
was therefore shipped to the mirror as raw **ciphertext**. Two outcomes, and they need different
urgency:

- the destination rejected it with `400 BadDigest` **only** when the source object happened to carry
  a supplementary `x-amz-checksum-*` value. That is terminal and never retried, so the object is
  simply **absent** on the mirror. Unprotected, but not misleading;
- otherwise — a multipart-completed object, a `curl` or presigned PUT, an older SDK — the
  destination **accepted** it. The replica exists, is exactly the right size, answers `200`, and is
  **garbage**. Anyone who failed over to the mirror in that window restored garbage and got a `200`
  while doing it.

Upgrading fixes new writes. **It heals nothing already on the mirror.**

#### Detect

`GET /replication/failed` is **not** the ledger and will reassure you falsely: the outbox is pruned
at `CAIRN_REPLICATION_RETENTION_SECS` (default 24 h) and shows only recent failures. The durable
ledger is the version row (`object_versions.replication_status`), which is never pruned. Enumerate
it node-locally:

```sh
# --before is REQUIRED: the moment you deployed the fix on THIS node.
cairn replication audit --before 2026-07-23T10:00:00Z         # or bare epoch seconds
cairn replication audit --before 2026-07-23T10:00:00Z --bucket photos --json
cairn replication audit --before 2026-07-23T10:00:00Z --verify  # EXPENSIVE, see below
```

**Why the cutoff is mandatory.** Only versions written by the *pre-fix* binary can be damaged. A
version encrypted and replicated after the fix is equally encrypted and equally `completed`, and is
perfectly healthy — nothing about the row distinguishes it except when it was created. Audit without
a bound and you are counting your healthy encrypted replicas alongside the damaged ones: the number
never reaches zero, so it tells you nothing about whether the repair worked. Use the deployment
timestamp; err slightly late rather than early (an extra re-ship costs egress, a missed one leaves
garbage on the mirror).

The output separates three populations:

| Count | Meaning | Action |
|---|---|---|
| `present_and_suspect` | On the mirror, may be garbage. **The dangerous one.** | Repair. |
| `absent` | Rejected at the destination, never landed. Unprotected but honest. | Repair (or accept). |
| `repair_pending` | In-window and queued/claimed: **repair in flight**, bytes not yet re-shipped. | Wait. |

Do **not** try to narrow the set by comparing with the remote: the engine requested the *plaintext*
length, so a corrupt replica has exactly the right number of wrong bytes. A layout-bearing
multipart source now replays its part layout and its ETag matches; a legacy layout-less source
lands as a single PUT and its ETag can differ even for a **correct** replica. `--verify` is the only
conclusive check and it transfers every suspect object in full. `--verify` compares against the
destination's **current** object (its GET carries no `versionId`), so it **skips non-current source
versions** and reports them as `skipped_non_current` — comparing a superseded version against the
destination's current object would report a mismatch for a perfectly healthy mirror. Those versions
are unrepairable here anyway (trap 2 below). Verification reuses the target's stored SigV4
credential and therefore requires `s3:GetObject` on the destination object ARN. Cairn's canned
replication-user policy includes that scoped readback alongside `ReplicateObject` and
`ReplicateDelete`; a hand-written destination policy must add it before `--verify` (ordinary
replication delivery itself does not read the destination).

On a dashboard, watch `cairn_replication_encrypted_suspect_versions` **and**
`cairn_replication_encrypted_repair_pending_versions` (plus `…_encrypted_absent_versions` and
`…_encrypted_non_current_suspect_versions`, which is the *floor* of the suspect gauge — see
"Verifying convergence" below). These are
**opt-in**: they are emitted only when `CAIRN_REPLICATION_AUDIT_BEFORE` is set — same value as
`--before` — and the loop does not run at all otherwise. They are recomputed on a **6-hour
background cadence**, not per scrape: there is no index on `object_versions.replication_status`, and
adding one would be a schema migration this remediation deliberately does not take. A pass is
near-free on a store with **no enabled replication rule** (skipped before any version is read) but a
bucket that *does* replicate costs a full version listing **plus one point query per version**, since
the listing page carries no SSE descriptor — on a large replicated bucket that is the whole cost, and
it is the other reason the cadence is slow and the loop opt-in.

#### Decide — the three traps

Each of these silently wastes a repair pass. The audit prints all three; read them.

1. **Resync is gated on `ExistingObjectReplication`.** Most rules do not set it, and a resync against
   such a rule returns success and enqueues **nothing**. Edit the rule first (S3
   `PUT /{bucket}?replication` (PutBucketReplication), or the console's replication editor).
2. **The backfill enumerates CURRENT versions only.** A non-current version that replicated corrupt
   is **not repaired** by any command here — the audit counts these as `non_current_suspect`. Full
   version-history fidelity on the mirror requires rebuilding the destination bucket (delete and
   re-replicate, or re-import). This is stated plainly rather than papered over.
3. **Repair re-ships PLAINTEXT.** If the destination endpoint is `http://`, the confidentiality gate
   refuses every client-encrypted (SSE-S3/SSE-KMS) object and reschedules it *forever* without ever
   consuming the attempt budget — so the repair never fails, it just never happens. Move the endpoint
   to `https://`, or set `CAIRN_REPLICATION_ALLOW_PLAINTEXT_SSE_OVER_HTTP=true` and accept sending
   decrypted bodies over an unauthenticated link. Transparent at-rest (`CAIRN_ENCRYPT_AT_REST`)
   objects are **not** gated — that is an operator storage property, not a client contract.

#### Repair — re-ship unconditionally, never diff

```sh
# 0. Record the moment you deploy — that timestamp is the audit cutoff for every step below.
CUTOFF=2026-07-23T10:00:00Z
# 1. Upgrade every node. Source first is fine; the wire format is unchanged, and an in-flight
#    outbox entry carries no encryption state, so it is read by the NEW code at drain time.
# 2. Look.
cairn replication audit --before "$CUTOFF"
# 3. Fix trap 1 (edit the rule) and trap 3 (https:// or the opt-in) if the audit flagged them.
# 4. Recover the recent 'failed' entries the outbox still remembers.
cairn replication retry photos
# 5. Re-ship the corrupt-but-'completed' population. --force is REQUIRED for any pass after the
#    first, and harmless on the first.
cairn replication resync photos --force
# 6. Verify — see below. Done is repair-pending 0 AND suspects down to the non-current floor;
#    neither number alone is a completion signal.
cairn replication audit --before "$CUTOFF"
# 7. Optional hard proof (current versions only).
cairn replication audit --before "$CUTOFF" --verify
```

##### Verifying convergence — read this before watching the numbers

The audit's suspect predicate runs on **two** clocks, and you need both to read the numbers:

* `created_at < cutoff` — only versions written by the pre-fix binary can be damaged;
* `replicated_at IS NULL OR replicated_at < cutoff` — `replicated_at` (schema **v23**) is stamped by
  the replication engine every time a version ships successfully. It is what makes a **repaired**
  version leave the population. Without it a damaged version would match forever: `created_at` is
  never rewritten, so once the repair re-stamped the row `completed` the count would return to its
  pre-repair value *because the repair worked*.

**Three consequences, all of which will surprise you if you have not read this.**

**1. The suspect count drops sharply the moment the repair is queued, before a single byte
re-ships.** `--force` flips the repairable damaged rows to `pending`, and `pending` is not a suspect
state. If you watch `present_and_suspect` alone you will see it fall immediately — which is not
success — and then you will see `repair_pending` carry the real progress.

So the sequence to expect is:

1. before the repair: `present_and_suspect` high, `repair_pending` 0;
2. immediately after `--force`: `present_and_suspect` down to `non_current_suspect` (see below),
   `repair_pending` high — nothing has shipped yet;
3. as the queue drains: `repair_pending` falls, and each entry that completes gets a fresh
   `replicated_at` *after* the cutoff — so it leaves the population entirely instead of returning to
   `present_and_suspect`. Both numbers therefore fall and stay down;
4. **done when `repair_pending == 0` AND `present_and_suspect == non_current_suspect`.** Neither
   number alone is a completion signal, and on a bucket with non-current suspects `0 / 0` is *not*
   the end state — see the next point. `repair_pending` really does reach 0: a version is only ever
   moved to `pending` when something can actually ship it. That is the difference `replicated_at`
   and the requeue's ledger scope make together.

**2. `present_and_suspect` floors at `non_current_suspect`, and that floor is correct.** A forced
requeue moves a version row to `pending` — i.e. into `repair_pending`, "repair in flight" — only when
something will genuinely ship it: the version is **current** (the resync backfill that follows
enumerates current objects, so it gets a fresh queue entry), or it still has an outbox row (the
requeue just put that row back to `pending`).

A **non-current** version whose outbox row the retention sweep already pruned — which, 24 h after the
incident, is essentially all of them — has neither. Nothing enqueues it, so if it were marked
`pending` it would sit there forever: the ledger would claim queued work that no queue holds,
`repair_pending` could never reach 0, and the alert below would fire permanently on a node whose
repair had in fact finished. So it stays counted in `present_and_suspect` and in
`non_current_suspect`, which is the truth — it is still on the mirror and still wrong, and **no
command in this runbook repairs it** (trap 2). Getting it off the mirror means rebuilding the
destination bucket: delete and re-replicate, or re-import.

`repair_pending` can also stall above zero for two *operator-fixable* reasons, and both are printed
by the audit: **trap 1** (no enabled rule sets `ExistingObjectReplication`, so the backfill enqueues
nothing for the current versions the requeue just marked `pending`) and **trap 3** (an `http://`
destination with client-encrypted objects, whose entries are rescheduled forever and never fail).
Fix the trap and re-run the resync; the number then drains.

**3. On a node upgraded mid-incident, the FIRST audit over-reports.** `replicated_at` is `NULL` for
every row that existed before the v23 migration — including versions that replicated perfectly well
long ago — and a `NULL` stamp is counted as suspect. So the first audit after the upgrade will size
the damage *too large*, and the excess resolves itself as those versions are re-shipped and stamped.

This is deliberate, and it is the right direction to be wrong in: an over-report costs a wasted
re-ship, an under-report leaves a garbage replica on the mirror that nobody ever goes looking for. Do
not try to "fix" the first number by narrowing the cutoff — you would be hiding real damage to make a
dashboard look tidy. Let it re-ship.

Alert on
`cairn_replication_encrypted_suspect_versions - cairn_replication_encrypted_non_current_suspect_versions > 0`
**or** `cairn_replication_encrypted_repair_pending_versions > 0`, and only once
`CAIRN_REPLICATION_AUDIT_BEFORE` is set — an unbounded audit cannot converge, so an alert on it would
fire forever on a healthy node.

Subtracting the non-current floor is not cosmetic: those versions are unrepairable by any command
here, so a bare `suspect > 0` alert on a bucket that has them is a permanently-firing alarm, exactly
what the cutoff exists to avoid. Track `…_non_current_suspect_versions` on its own — it should be
flat, and it going *up* means new damage, not leftover damage. If you have decided to rebuild the
destination bucket, it drops to 0 when you do and the subtraction becomes a no-op.

`--force` submits `RequeueReplicationVersions`, which flips the bucket's terminal (`completed` /
`failed`) outbox rows back to `pending` with the attempt budget reset, and resets the version-row
ledger stamps of everything that will actually be re-shipped. Without it, a **second** resync inside
the retention window is a silent no-op: the
backfill's enqueue is `INSERT OR IGNORE` on a deterministic `backfill:{rule}:{key}:{version}` id, and
that id still has a row. Add `--all-versions` to widen the requeue beyond encrypted keys (it requires
`--force`, and is rejected without it rather than silently ignored).

The requeue is scoped to the **key**, not the individual version: every terminal entry of any key
that has at least one encrypted version is re-queued, including that key's later plaintext versions
and delete markers. That is deliberate and load-bearing — re-shipping only the encrypted version
would PUT it *after* newer versions already at the destination, reverting the mirror's current object
to an old one, or resurrecting an object whose delete marker was never re-shipped.

The two halves have **deliberately different scopes**, and the asymmetry is the accurate rule rather
than an optimisation. The *outbox* half moves every terminal row of every key in scope. The *ledger*
half is narrower: a version row goes back to `pending` only if it is the **current** version (the
backfill will re-enqueue it) or it still has an outbox row (now requeued). `pending` in the ledger is
a claim that something will ship this version, and for a non-current version whose outbox row was
pruned nothing ever will — writing `pending` there would be the ledger lying, and the lie is not
harmless: it is what would leave `repair_pending` permanently above zero and the alarm permanently
firing. Those versions stay counted as suspects (trap 2), which is what they are.

The requeue is **paged by key**, not by row, and the page unit is a correctness property rather than
a tuning knob: every terminal row of a key is requeued in the same transaction as its siblings, and
each pass resumes strictly past the previous page's last key. A row-bounded page would serve rows in
index order — every `completed` row ahead of every `failed` one — and could requeue a key's newer
version pages before its older one, letting the 30-second heartbeat ship them out of order. The one
unbounded case is a single key with an enormous version history: its rows are never split, because
splitting them is the bug.

> **A forced resync on a very large bucket is write-heavy.** It rewrites every terminal outbox row
> and every terminal version-row stamp for the keys in scope, through the single metadata writer.
> The work is paged (a bounded number of keys per transaction, resuming forward until the bucket's
> keyspace is drained) precisely so it does not hold one long transaction and stall every other write
> on the node — but the total write volume is proportional to the bucket, the WAL will grow during
> the pass, and write latency will be elevated while it runs. Do it in a maintenance window on a
> bucket with millions of versions, one bucket at a time.
>
> If the requeue ever exhausts its batch budget it logs **`requeue DID NOT CONVERGE`** with a
> `resume_after` key and records a `ResyncReplicationTruncated` entry in the activity feed; if it
> errors part-way it logs **`requeue FAILED part-way`** and records `ResyncReplicationFailed`, with
> the same cursor. Either way the repair is INCOMPLETE — keys at or past that cursor were not
> requeued. Re-run the resync. (The HTTP response cannot carry this: the requeue runs after the
> request has already been answered `202 Accepted`, which is why both land in the activity feed
> rather than only in the log.)

Expect a **drain surge and destination egress** on the first pass: buckets that were silently not
replicating will start.

**Rolling back to a pre-fix binary silently resumes the corruption.** This upgrade is one-way in
that sense; nothing needs draining before it.

**Standing rule this incident bought** (see also `docs/testing-performance.md` 29): resolve a DEK
from the row you were handed, per read, and never cache one across passes — the master-key re-wrap
worker re-seals descriptors underneath a live consumer.

#### Release-note text (paste verbatim)

> **Encrypted objects did not replicate correctly before this release.** The replication worker read
> source blobs without their data key, so any object encrypted by SSE-S3, SSE-KMS, or
> `CAIRN_ENCRYPT_AT_REST` was shipped to the mirror as raw ciphertext. Where the source object
> carried a supplementary checksum the destination refused it and the object is simply **missing**
> on the mirror. Where it did not — every multipart-completed object, and any single-part object PUT
> without an `x-amz-checksum-*` header (`curl`, presigned PUT, older SDKs) — the destination
> **accepted** it: the replica exists, is exactly the right size, and answers `200` with garbage.
> **Anyone who failed over to a mirror in this window restored garbage for those objects, and got a
> 200 while doing it.**
>
> Upgrading fixes all new replication. It does **not** heal what is already on the mirror. Run
> `cairn replication audit --before <the moment you upgraded this node>` on each source node to size
> the damage (it reads the durable version-row ledger; the failed-entry API only covers the last
> `CAIRN_REPLICATION_RETENTION_SECS`; the cutoff is required because a version encrypted and
> replicated *after* the fix is indistinguishable from a damaged one by anything but its age), then follow
> the repair runbook in `docs/operations.md` 8.7. Three things will silently make a repair do
> nothing, and the audit flags all three: a rule without `ExistingObjectReplication`, a non-current
> version (the backfill only covers current versions), and an `http://` destination (repair ships
> plaintext and the confidentiality gate refuses it). Rolling back to a pre-fix binary resumes the
> corruption.

## 9. Replication multipart cleanup

Configure an incomplete-multipart-upload expiration rule on each replication destination before
using multipart replication. A lost initiation response can leave a remote upload whose ID the
source never learned. Cairn retains that incident; destination lifecycle expiration is the
recovery path for an unknown ID.

Known IDs remain in the source metadata journal until a confirmed abort or completion. The existing
replication workers retry aborts once per minute after the originating delivery claim ends. A
removed target or a changed endpoint/destination retains cleanup debt: restore the original route
and working credentials to let automatic cleanup proceed. Changing a rule does not authorize
sending old cleanup requests to a new destination.

Inspect a consistent metadata backup using a read-only SQLite connection (inspect each configured
metadata shard):

```sql
SELECT id, bucket_name, outbox_id, destination, upload_id, orphan_reported, last_error
FROM replication_uploads
ORDER BY next_attempt_at, id;
```

The destination JSON contains routing identity, never credentials. `upload_id IS NULL` with
`orphan_reported=1` means the receipt is unknown; use the destination's multipart inventory and
lifecycle policy to investigate. Do not delete rows to silence an alert: that discards recovery
information, including the identity needed to accept a delayed receipt. Restore the journal with
the rest of metadata during disaster recovery, even if source objects/outbox rows were pruned.

A successful remote abort is followed by a bounded `ListParts` check (`max-parts=1`). Cleanup
remains pending until an empty, untruncated result or `NoSuchUpload` confirms that no parts remain;
a late part, read error or malformed response keeps the receipt for another abort attempt.
Generic S3 target policies must allow `s3:ListMultipartUploadParts` in addition to
`s3:AbortMultipartUpload`; an `AccessDenied` confirmation leaves debt visible rather than silently
discarding it. Cairn-to-Cairn cleanup retains the existing scoped replication authorization.
This follows [Amazon S3's abort verification guidance](https://docs.aws.amazon.com/AmazonS3/latest/API/API_AbortMultipartUpload.html).

## Installer verification prerequisites

Host installs require a working SHA-256 utility and network access to download and verify the
release and the installer-pinned Cosign tool. Both the checksum list and executable signature are
mandatory. Container installs additionally verify the release image's signature and provenance,
using a pinned GitHub CLI; provide GitHub/registry authentication where its verification flow
requires it. Missing artifacts, tooling, or verification access stop installation without changing
the installed binary or running container configuration. There is no insecure fallback.

Container updates retain the generated project's other settings and replace only the Cairn image
with a verified immutable digest. A customized project without exactly one `cairn` image entry is
rejected rather than rewritten speculatively. Releases without `IMAGE-DIGEST` and matching
provenance cannot be installed through this path. See `../SECURITY.md` for trust identities and
bootstrap assumptions.

## API and console ingress

Set public origins separately from bind addresses:

```sh
export CAIRN_API_ADDR=0.0.0.0:7373
export CAIRN_CONSOLE_ADDR=0.0.0.0:7374
export CAIRN_API_PUBLIC_URL=https://cairn-s3.ctl.qzz.io
export CAIRN_CONSOLE_PUBLIC_URL=https://cairn.ctl.qzz.io
```

A Caddy configuration on the shared Docker network:

```caddyfile
cairn.ctl.qzz.io {
    reverse_proxy cairn:7374 {
        header_up -Forwarded
    }
}
cairn-s3.ctl.qzz.io {
    reverse_proxy cairn:7373 {
        header_up -Forwarded
    }
}
```

Set `CAIRN_TRUSTED_PROXIES` to the actual stable proxy peer IP/network. Preserve Host and forwarded
scheme/client provenance; do not merge the two origins. Recreate the container after environment
changes. The installer accepts `--api-public-url` and `--console-public-url` to render these values.

For API-only deployment, set `CAIRN_CONSOLE_ADDR=off`; AWS CLI and `cairn overview --api-endpoint`
continue to use the API endpoint. For public S3 with private administration, restrict `/api/v1` and
`/api/v1/*` at the API proxy as well as restricting the console port. A port firewall alone cannot
separate native administration from S3 on the same listener.

For private API with public downloads, publish the console hostname and allow public GET/HEAD
requests only to `/share/*`; apply your normal operator access restriction to the console UI and
`/api/v1/*`. Share recipients do not need API access. Browser uploads and inline previews still
require API access from the operator's network. Console download links stop working when the
console listener is disabled; API shares remain available.
