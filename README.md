# Cairn

Self-hosted, S3-compatible object storage with an embedded web console.

Cairn runs as one binary. It stores each object as durable files on the local filesystem — a
plaintext object is one file, its payload followed by a metadata trailer — and keeps its index in
embedded SQLite, rebuildable from those files. No external database or storage service to operate.
Asynchronous bucket replication provides copies on other hosts.

[![Cairn web console](https://harsh-2002.github.io/Cairn/screenshots/overview-dashboard.webp)](https://harsh-2002.github.io/Cairn/)

[Install](#install) · [Features](#what-it-supports) · [Configuration](#configuration-and-operation) ·
[Performance](#performance-and-planned-work) · [Stability](#stability) ·
[Contributing](#build-and-contribute) · [License](#license)

## What it supports

- **S3:** multipart uploads and part reads, range reads, checksums, versioning, presigned URLs,
  tagging, CORS, lifecycle expiration and incomplete-upload abort, Object Lock and per-bucket object
  TTL. See the [S3 compatibility matrix](docs/s3-api-matrix.md).
- **Console:** manage buckets, users and policies; upload, preview and share objects; inspect usage,
  metrics, replication and import jobs.
- **CLI and MCP:** use `cairn` as a [standalone CLI](docs/control-plane.md#242-remote-administration-commands)
  for storage and administration, or launch [`cairn mcp`](docs/control-plane.md#244-model-context-protocol-over-stdio)
  from an agent host. Files transfer directly over S3.
- **Security:** native TLS, bucket policies, scoped temporary credentials, SSE-S3 and transparent
  object encryption at rest (`CAIRN_ENCRYPT_AT_REST=true`). The `aws:kms` interface uses key labels
  backed by the node's master-key ring; it does not integrate with an external KMS or provide
  independent cryptographic isolation between key IDs.
  [OpenID Connect sign-in](docs/operations.md#single-sign-on-oidc) is available for console administrators.
  Local access-key sign-in remains the break-glass path.
- **Storage and operations:** block compression, durable writes, asynchronous replication,
  webhooks, S3 import, quotas, object expiry, integrity checks, backup/restore and Prometheus
  metrics.

## Install

### Host a Cairn server

Requires Linux 5.6+ on x86_64 or aarch64 with `openat2` support and a local filesystem that
supports durable file and directory synchronization. XFS is recommended; btrfs also supports
reflink completion, and ext4 works through the streaming-copy path. Docker uses the host's kernel.

The installer sets up Docker or a host service, generates credentials and a master key, and can
configure TLS. Running it again updates the installation:

```sh
curl -fsSL https://raw.githubusercontent.com/Harsh-2002/Cairn/main/install.sh | sudo sh
```

See the [operations guide](docs/operations.md) and [download verification](SECURITY.md#verifying-release-artifacts).

### Install the CLI and MCP client

Install the client on **Linux, macOS, or Windows** and connect it to a running Cairn server.

**Linux and macOS**

```sh
curl -fsSL https://raw.githubusercontent.com/Harsh-2002/Cairn/main/install.sh \
  | sh -s -- --cli
```

**Windows (PowerShell 7+)**

```powershell
Invoke-WebRequest https://raw.githubusercontent.com/Harsh-2002/Cairn/main/install-cli.ps1 -OutFile install-cli.ps1
.\install-cli.ps1
```

Add the install directory to your `PATH` and set these environment variables:

| Variable | Value |
| --- | --- |
| `CAIRN_API_ENDPOINT` | Your server's API URL, for example `https://s3.example.com` |
| `CAIRN_ACCESS_KEY` | Your Cairn Bearer access key |
| `CAIRN_SECRET_KEY` | The matching Bearer secret key |

**CLI:** Run `cairn bucket ls`. **MCP:** Set your MCP client's command to `cairn`, arguments to
`["mcp"]`, and transport to stdio. Pass the same environment variables. See the
[CLI and MCP setup guide](docs/operations.md#connect-with-the-cli-or-an-mcp-host) for examples.
For AI agents, use the [Cairn skill](docs/skills/cairn/SKILL.md) with any MCP host that supports stdio.

## Try it locally with Docker

Create a master-key file **once** and keep it with this installation. The command refuses to
replace an existing file:

```sh
(umask 077; set -C; printf 'CAIRN_MASTER_KEY=%s\n' "$(openssl rand -hex 32)" > cairn.env)

docker run -d --name cairn \
  -p 127.0.0.1:7373:7373 -p 127.0.0.1:7374:7374 \
  -v cairn-data:/data --env-file ./cairn.env \
  ghcr.io/harsh-2002/cairn:latest
```

Open [the console](http://localhost:7374) and sign in with the local-development credentials
`cairn` / `cairnadmin`. The S3 endpoint is `http://localhost:7373`.

With the AWS CLI installed, try an upload and download:

```sh
export AWS_ACCESS_KEY_ID=cairn AWS_SECRET_ACCESS_KEY=cairnadmin AWS_DEFAULT_REGION=us-east-1
aws --endpoint-url http://localhost:7373 s3 mb s3://demo
printf 'hello cairn\n' | aws --endpoint-url http://localhost:7373 s3 cp - s3://demo/hi.txt
aws --endpoint-url http://localhost:7373 s3 cp s3://demo/hi.txt -
```

Reuse `cairn.env` whenever you recreate the container with `cairn-data`. Keep the master key
outside the database backup and out of version control. For network deployment, set
`CAIRN_ROOT_ACCESS_KEY` and `CAIRN_ROOT_SECRET_KEY` before first startup, configure TLS, and restrict
access to the management port. Follow the [operations guide](docs/operations.md).

## Configuration and operation

Cairn reads `CAIRN_*` environment variables; `cairn validate-config` checks them before startup.
Docker's `--env-file` supplies those variables; Cairn itself does not read a configuration file.

| Variable | Default | Purpose |
|---|---|---|
| `CAIRN_API_ADDR` | `0.0.0.0:7373` | S3 + native management listener |
| `CAIRN_CONSOLE_ADDR` | `0.0.0.0:7374` | Console, browser API and download links; `off` leaves native API available |
| `CAIRN_DATA_DIR` | `./data` | Object storage root |
| `CAIRN_DB_PATH` | `./data/cairn.db` | SQLite metadata/index database |
| `CAIRN_MASTER_KEY` | Development key | Set a persistent 32-byte hex master key |
| `CAIRN_ENCRYPT_AT_REST` | `false` | Encrypt newly written objects without requiring client SSE headers |
| `CAIRN_TLS_CERT_PATH` / `CAIRN_TLS_KEY_PATH` | Unset | Native TLS certificate and private key |

The container sets its data root and database to `/data` and `/data/cairn.db`.
Health (`/healthz`), readiness (`/readyz`) and metrics (`/metrics`) use the S3 port.
Scrape `GET /metrics` with Prometheus or an external OpenTelemetry Collector.
Cairn does not push telemetry. To investigate a failed request, match its
`x-amz-request-id` to `request_id` in the [server logs](docs/observability.md#261-tracing-and-logging).

### API and console endpoints

Use `http://localhost:7373` for both S3 clients and Cairn administration. The console at
`http://localhost:7374` has its own session API and public download links. Set
`CAIRN_CONSOLE_ADDR=off` for API-only operation. Closing the console port does not restrict
native administrator access on the API port.

Behind a reverse proxy, set both `CAIRN_API_PUBLIC_URL` and `CAIRN_CONSOLE_PUBLIC_URL` to distinct
HTTP(S) origins. See [deployment examples](docs/operations.md#api-and-console-ingress) and the
[configuration migration](docs/upgrade-rollback.md#api-and-console-configuration-migration).

More guides:

- [All configuration settings](docs/configuration.md)
- [Backup and restore](docs/backup-restore.md) · [Upgrades and rollback](docs/upgrade-rollback.md)
- [Replication](docs/replication.md) · [Import from another S3 store](docs/migration.md)
- [Troubleshooting](docs/troubleshooting.md) · [Scaling limits](docs/scaling-limits.md)

Replication is asynchronous and can lag. Use backups and appropriate underlying disk redundancy
for your durability requirements.

## Performance and planned work

### Cairn vs RustFS 1.1.0

Cairn `cd5fb13` led in both run orders across all ten workloads on a shared-core
Google Cloud `e2-micro`. Each result is the mean of two runs per engine.

| Workload | Cairn | RustFS 1.1.0 |
|---|---:|---:|
| PUT 4 KiB (upload) | 45.31 obj/s | 21.22 obj/s |
| PUT 1 MiB (upload) | 4.44 MiB/s | 3.35 MiB/s |
| GET 4 KiB (download) | 209.67 obj/s | 94.88 obj/s |
| GET 1 MiB (download) | 54.36 MiB/s | 21.56 MiB/s |
| HEAD 4 KiB (metadata) | 261.81 obj/s | 116.68 obj/s |
| LIST 1,000 keys | 2,301.20 keys/s | 1,113.44 keys/s |
| Mixed 1 MiB | 20.56 ops/s | 12.13 ops/s |
| Multipart GET (5 MiB parts) | 71.68 MiB/s | 34.99 MiB/s |
| Multipart PUT (5 MiB parts) | 5.34 MiB/s | 4.10 MiB/s |
| Batch DELETE 4 KiB | 242.62 obj/s | 16.45 obj/s |

Both servers used the same workloads over local loopback. These results apply to the tested
configurations and do not establish equivalent power-loss durability.
[Benchmark setup, latency, and limits](docs/benchmarks.md#25-cairn-cd5fb13-vs-rustfs-110).

Optional io_uring writes and sendfile over plaintext or eligible kTLS connections are experimental and
disabled in standard builds; see
[the I/O reference](docs/data-plane.md#76-the-read-data-path-and-zero-copy).

The [Software RoCE lab](conformance/rdma/README.md) tests signed S3 reads of
versioned KV-cache blocks over TLS between virtual Linux guests. It is a
conformance experiment, separate from the standard server and CLI.

The experimental [archive workflow](docs/s3-api.md#195-transition-to-a-remote-cold-tier) verifies a remote
copy and supports explicit restore. Local eviction is opt-in and requires single-shard SQLite with full synchronization.

## Stability

See the [support statement](docs/support.md) for deployment scope and limits, and the
[stability record](docs/stability-2026-11-05.md) for long-running and recovery test results.

## Build and contribute

See [CONTRIBUTING.md](CONTRIBUTING.md) for prerequisites, local builds, and required checks.

The [engineering specification](docs/AGENTS.md) describes the architecture and invariants;
[CONTRACT.md](CONTRACT.md) records architectural constraints.
[Open issues](https://github.com/Harsh-2002/Cairn/issues) track work and bug reports.

## License

[Apache-2.0](LICENSE). See [governance](GOVERNANCE.md), the [security policy](SECURITY.md) and the
[code of conduct](CODE_OF_CONDUCT.md).
