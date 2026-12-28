# Support and deployment scope

**Status: 1.0 (declared 2026-11-07, released as `v2026.11.16`).** This page states what is supported today, what is not, and the
operational conditions the durability claims assume. It does not grant an SLA and is not a
third-party certification. The measured evidence is in
[`stability-2026-11-05.md`](stability-2026-11-05.md).

## Supported deployment

- **One deployment.** Cairn runs as one process with one embedded SQLite database and one data
  directory per deployment. Copies on other hosts use asynchronous bucket replication or
  backup/restore.
- **Linux 5.6 or newer**, x86_64 or aarch64. The data namespace requires `openat2` with
  `RESOLVE_BENEATH`, `RESOLVE_NO_SYMLINKS` and `RESOLVE_NO_XDEV`.
- **Local filesystem.** XFS is recommended; btrfs also supports reflink completion. ext4 and other
  filesystems are supported through the streaming copy fallback, which is slower for plaintext
  multipart completion. Do **not** put the data directory on a Docker overlayfs writable layer —
  mount it as a volume or bind mount on XFS/btrfs.
- **S3 surface** in [`s3-api-matrix.md`](s3-api-matrix.md): objects, versioning, multipart,
  checksums, range/conditional reads, tagging, CORS, lifecycle expiry and abort, Object Lock,
  presigned URLs, STS session credentials, and the documented management API. Unsupported S3
  features remain unsupported; the matrix is authoritative.
- **Client access:** the standalone CLI and the [stdio MCP server](control-plane.md#244-model-context-protocol-over-stdio)
  use the same S3 and management authorization. Client builds target Linux (static musl), macOS,
  and Windows on x86-64 and ARM64. Native server hosting remains Linux only. See
  [client setup](operations.md#connect-with-the-cli-or-an-mcp-host) for release availability.
- **Durability:** `CAIRN_META_SYNCHRONOUS=full` (the default) commits the metadata transaction
  before the acknowledgement. The ACK also follows the data-file fsync, rename and destination
  directory barrier. A pre-upgrade snapshot and a tested restore are required operational
  practices, not optional extras.
- **Replication:** one-way asynchronous bucket replication, at-least-once with idempotent version
  application, requiring versioning on the source. The RPO is the replication lag at the moment the
  source is lost; there is no automatic promote-to-primary. A replica is a read-only copy for
  redundancy and geo-distribution.
- **Backup/restore** per [`backup-restore.md`](backup-restore.md), with the data directory and
  SQLite database kept together on the same filesystem.
- **Console sign-in:** local access-key credentials or one external OpenID Connect provider
  (Pocket ID is validated) configured through `CAIRN_OIDC_*` environment variables or the runtime
  admin API/UI/CLI when no OIDC environment variable is set. OIDC is console-listener-only, requires
  a matching allowed group claim, provisions active administrators keyed by issuer and subject, and
  never authenticates S3; local access-key sign-in remains the break-glass path.
- **Upgrade:** forward upgrade is supported from the last published release. The previous release
  `v2026.09.13` (schema v39, protocol 2) upgraded through the current schema v49/protocol 3 and
  verified by `conformance/upgrade_drill.py` (clustered table, Object Lock retention/legal-hold
  preservation, zero foreign-key violations, exact old-object reads and old-binary refusal). The
  release policy has since retired that release, so the drill now runs in CI against the latest
  published release (`v2026.11.16` today) and each future release becomes the next upgrade source. **Downgrade is unsupported** after schema v42; the old binary refuses the upgraded
  database. Restore the pre-upgrade snapshot to roll back.
- **TLS and access control:** native TLS on the listeners, SigV4/Bearer authentication, the
  policy/ACL/BPA/ownership engine, and the management console. Put a reverse proxy or network
  policy in front of a public deployment (see the limits below).

## Not supported or deliberately limited

- **High availability / automatic failover.** Replication is asynchronous and manual to promote; each
  deployment is an independent failure domain.
- **Rate limiting on the authentication path.** Cairn does not implement it. Put a reverse proxy,
  firewall, or upstream rate limiter in front of a public endpoint. Adding it is a product decision,
  not a hidden default. (The OIDC browser start route applies a small per-client attempt cap, but
  this is not a general authentication rate limiter.)
- **OIDC scope.** One external provider for console sign-in only; no IdP group-to-role mapping
  (every allowed OIDC user is an administrator, so restrict the provider client/allowed groups),
  no RP-initiated or back-channel provider logout (Cairn logout is local), no OIDC bearer/S3
  federation, and no auto-linking by email or username.
- **MCP transport.** The server runs as a local stdio subprocess. Cairn exposes no remote
  Streamable HTTP MCP endpoint or MCP OAuth flow. Files still move over S3, subject to the
  node's configured quotas and size limits.
- **OpenRC units.** The shipped service units and hardening target systemd.
- **Reflink on every filesystem.** `FICLONERANGE` is used only for known-plaintext, uncompressed,
  unencrypted multipart completions on the same XFS/btrfs filesystem. Every other shape and
  filesystem uses the streaming copy path. The copy path is correct but does not get the reflink
  completion speedup.
- **The unversioned DELETE ratio.** RustFS 1.0.0 and 1.0.1 strict do not fsync their unversioned
  delete path, so those comparisons are as-configured throughput, not equal durability. From 1.0.2
  through 1.0.4 a user-bucket unversioned delete commits a strict-gated recovery journal and quorum
  receipt before success (the `xl.meta` unlink itself is still not directory-synced), so an
  unversioned DELETE ratio must name the RustFS version. The 1.0.4 rows are measured: Cairn wins
  the bulk **19.95×**, single-key **16.53×** and versioned **32.49×** arms (`benchmarks.md` §15.6).
  The 1.0.0 rows remain historical and must not be quoted as current. Quote the versioned
  delete-marker arm for the strictest equal-durability number.
- **Replication throughput on a remote target.** The controlled benchmark runs both nodes on one
  host, which is a worst-case contention measurement. A remote target changes the network and disk
  contention; measure it for the deployment. The worker count is tunable
  (`CAIRN_REPLICATION_WORKER_CONCURRENCY`): 4 is the balance, 2 favours source foreground, 8 favours
  backlog drain.
- **Long-duration evidence.** The 2026-11-05 record includes a 30-minute soak with a 10-minute idle
  plateau. A 24-hour run at 25 obj/s with 64 KiB objects completed **1,697,128 PUTs with 0 errors,
  0 replication mismatches and 137,552 verified reads**. It exposed source-only RSS growth from
  completed replication-outbox rows scanned by the metrics tick; #215 restricts the active counts to
  pending/claimed/failed and counts completed on the status index. A 2-hour run on the fixed binary
  with a 15-minute idle passed with **140,653 PUTs, 0 errors, 0 mismatches and anonymous RSS
  155.6 → 153.5 MiB (−1.3%)**. The same gate was re-run on the v44 release binary: **137,831 PUTs,
  0 errors, 0 mismatches, 11,496 verified reads and anonymous RSS 162.4 → 154.1 MiB (−5.2%)**.
  The v44 **24-hour** run then passed with **1,734,228 PUTs, 0 errors, 0 replication mismatches,
  137,487 verified reads and anonymous RSS 1,368.2 → 1,357.3 MiB (−0.8%)**. The owner accepted the
  2-hour memory gate; the 24-hour run closes the post-v44 long-duration gate. Long runs create their
  data under `TMPDIR`; point it at a disk-backed directory (the reference host's `/tmp` is a 16 GB
  tmpfs and a two-node soak fills it). Power-loss testing remains site-specific; measure your own
  object mix.
- **Independent assurance.** The security/architecture review is internal, supplemented by the
  2026-11-08 automated open-source pentest (ZAP, Nuclei, testssl.sh, nmap, ffuf and a SigV4
  authorization matrix). It is **not** a human third-party audit or a certification; see
  [`security-pentest-2026-11.md`](security-pentest-2026-11.md).

## Operational checklist

1. Back up the data directory and database; verify a restore before upgrading.
2. Keep the master key/ring and the pre-upgrade snapshot; without them, sealed secrets and the old
   format are unrecoverable.
3. Use XFS or btrfs for the data directory if reflink completion matters; verify with
   `stat -f -c %T <data dir>`.
4. Keep time synchronized; SigV4 rejects skewed clocks.
5. Monitor replication lag and `cairn_replication_unreplicated`, scrub results, disk space, and the
   SQLite/WAL footprint.
6. For a public deployment, terminate TLS at a trusted proxy and apply rate limiting and network
   access control there.
7. Test the upgrade and rollback path against a copy of production data, not only a fresh store.

## Reporting and security

Security reports follow [`../SECURITY.md`](../SECURITY.md); do not open a public issue for an
unpatched vulnerability. Operational procedures are in [`operations.md`](operations.md) and
[`disaster-recovery.md`](disaster-recovery.md).
