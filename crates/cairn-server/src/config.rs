//! The configuration surface (ARCH 28). Configuration is **environment-only**: the whole config
//! is `Config::default()` overlaid with `CAIRN_*` environment variables, so the binary runs on a
//! bare host or inside a container configured purely by env with no file to mount. The config is
//! validated on load so an invalid configuration fails fast with a clear message rather than at
//! first use.

use cairn_types::{SecretKey32, SecretString};
use figment::Figment;
use figment::providers::{Env, Serialized};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};
use zeroize::Zeroizing;

/// Whether logs are emitted as human-readable text or machine-readable JSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    /// Human-readable text.
    Text,
    /// Newline-delimited JSON.
    Json,
}

/// The full server configuration. A subset of the ARCH 28.2 surface is wired in the
/// skeleton; later waves extend it (compression, quotas, replication, lifecycle, TLS).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// Where the API listener binds (`CAIRN_API_ADDR`): S3, native administration at
    /// `/api/v1`, STS, public shares and infrastructure endpoints. Default `0.0.0.0:7373`.
    pub api_addr: SocketAddr,
    /// Where the **web console** listener binds (`CAIRN_CONSOLE_ADDR`): the management console served at
    /// the root path, the management API (`/api/v1`) and forced-download public shares.
    /// Disabling this listener leaves native administration on the API listener available.
    /// Default `0.0.0.0:7374`.
    /// Set it empty (or `off`/`none`/`disabled`) to run headless with no web console listener.
    pub console_addr: String,
    /// Root of the staging and per-bucket blob directories.
    pub data_dir: PathBuf,
    /// Location of the SQLite metadata file.
    pub db_path: PathBuf,
    /// Which metadata backend drives the store (`CAIRN_META_BACKEND`). One of `sqlite` (the
    /// default rusqlite/bundled-C store), `libsql` (the async embedded libSQL driver), or `turso`
    /// (the pure-Rust SQLite rewrite). The on-disk database file is the same SQLite format for all
    /// three, so the choice is purely which engine drives it.
    pub meta_backend: String,
    /// External S3 data-origin base URL used when generating share and presigned URLs behind
    /// ingress. It must be browser-origin-distinct from the console/management endpoint.
    pub api_public_url: Option<String>,
    /// External console origin used for forced-download public share links.
    pub console_public_url: Option<String>,
    /// Enable OpenID Connect console sign-in for an environment-managed provider.
    pub oidc_enabled: Option<bool>,
    /// Label shown on the console sign-in button.
    pub oidc_display_name: Option<String>,
    /// Exact OIDC provider issuer URL.
    pub oidc_issuer: Option<String>,
    /// OIDC OAuth client identifier.
    pub oidc_client_id: Option<String>,
    /// OIDC OAuth client secret; Debug output is always redacted.
    pub oidc_client_secret: Option<cairn_types::SecretString>,
    /// Comma-separated OAuth scopes; defaults to openid,profile,email,groups.
    pub oidc_scopes: Option<String>,
    /// ID-token claim containing provider groups; defaults to groups.
    pub oidc_group_claim: Option<String>,
    /// Comma-separated exact provider group names permitted to sign in.
    pub oidc_allowed_groups: Option<String>,
    /// Exact HTTPS issuer trusted on a private LAN (`CAIRN_PRIVATE_OIDC_ISSUER`).
    /// This process-level trust setting does not change where provider settings are stored.
    pub private_oidc_issuer: Option<String>,
    /// TLS certificate path (enables built-in TLS when set together with the key).
    pub tls_cert_path: Option<PathBuf>,
    /// TLS private-key path.
    pub tls_key_path: Option<PathBuf>,
    /// Comma-separated exact IP addresses or canonical CIDR networks for reverse proxies whose
    /// forwarding metadata Cairn may trust (`CAIRN_TRUSTED_PROXIES`). Unset trusts no peer and
    /// ignores every `Forwarded`/`X-Forwarded-*` header. Hostnames and `/0` networks are rejected.
    pub trusted_proxies: Option<String>,
    /// Maximum number of in-flight requests.
    pub concurrency_limit: usize,
    /// Per-request timeout, in seconds.
    pub request_timeout_secs: u64,
    /// Maximum time a connection may take to send its complete request head
    /// (`CAIRN_HEADER_READ_TIMEOUT_SECS`), before the connection is dropped. Bounds a slowloris that
    /// dribbles or never finishes the request line/headers — the per-request timeout only starts
    /// once the head is fully parsed, so without this a partial-head connection is held forever
    /// (audit 2026-07). Applies to both listeners.
    pub header_read_timeout_secs: u64,
    /// Maximum number of concurrent TCP connections accepted per listener
    /// (`CAIRN_MAX_CONNECTIONS`). A connection past the cap is dropped immediately (counted as
    /// `cairn_connections_rejected_total`), so a flood of idle/slow sockets can't exhaust file
    /// descriptors and memory ahead of the per-request concurrency limiter (audit 2026-07).
    pub max_connections: usize,
    /// Hard per-object size ceiling, in bytes.
    pub max_object_size: u64,
    /// The region label returned by the location operation and used in SigV4 scope checks.
    pub region: String,
    /// The 32-byte master key (64 hex chars) for envelope-encrypting secrets at rest. Required
    /// in production; absent, a fixed development key is used (insecure, for local testing).
    /// Ignored when [`master_key_ring`](Self::master_key_ring) is set.
    pub master_key: Option<SecretString>,
    /// A master-key RING for rotation (`CAIRN_MASTER_KEY_RING`, audit #29): a JSON array of
    /// `{"id":<u16 1..65535>,"key":"<64-hex>"}`. When set it replaces `master_key`; new secrets
    /// seal under the active key id and old keys stay available to open existing data. Leave
    /// unset for a single-key deployment (no new config required).
    pub master_key_ring: Option<SecretString>,
    /// Which ring id NEW seals use (`CAIRN_MASTER_KEY_ACTIVE_ID`). Defaults to the highest id in
    /// the ring. Must name a key present in [`master_key_ring`](Self::master_key_ring).
    pub master_key_active_id: Option<u16>,
    /// Log verbosity filter (e.g. `info`, `cairn=debug`).
    pub log_level: String,
    /// Log output format.
    pub log_format: LogFormat,
    /// Enable the development authentication bypass (loopback only; debug builds).
    pub dev_auth: bool,
    /// Acknowledge running with insecure development defaults on a non-loopback interface
    /// (`CAIRN_ALLOW_INSECURE`). Off by default: startup refuses to bind a public address while the
    /// built-in development master key (no `CAIRN_MASTER_KEY`) or the default root secret is in use,
    /// so a hurried deploy cannot come up fully functional and fully insecure. Set `true` only on a
    /// trusted/closed network where those defaults are acceptable (e.g. a demo or an internal rig).
    pub allow_insecure: bool,
    /// How often the lifecycle scanner applies each bucket's rules, in seconds.
    pub lifecycle_interval_secs: u64,
    /// How often the per-object TTL sweep applies due expirations, in seconds
    /// (`CAIRN_OBJECT_TTL_INTERVAL_SECS`). Defaults to 60s: TTL visibility is enforced on read,
    /// while physical reclamation is bounded by this interval.
    pub object_ttl_interval_secs: u64,
    /// How often the webhook event-notification worker drains the delivery outbox to the configured
    /// per-bucket endpoints, in seconds (`CAIRN_WEBHOOK_INTERVAL_SECS`, ARCH 20-style). The claim is a
    /// cheap indexed query, so the loop is a no-op for buckets without notifications; default 15s.
    pub webhook_interval_secs: u64,
    /// How often the multipart sweeper reclaims stale upload sessions, in seconds.
    pub multipart_sweep_interval_secs: u64,
    /// Maximum active multipart upload sessions in one bucket
    /// (`CAIRN_MULTIPART_MAX_ACTIVE_UPLOADS_PER_BUCKET`).
    pub multipart_max_active_uploads_per_bucket: u32,
    /// Maximum active multipart upload sessions attributed to one authenticated principal
    /// (`CAIRN_MULTIPART_MAX_ACTIVE_UPLOADS_PER_PRINCIPAL`).
    pub multipart_max_active_uploads_per_principal: u32,
    /// Maximum distinct part numbers recorded or reserved in one multipart upload
    /// (`CAIRN_MULTIPART_MAX_PARTS_PER_UPLOAD`; capped at S3's 10,000).
    pub multipart_max_parts_per_upload: u16,
    /// Integrity scrub interval (`CAIRN_SCRUB_INTERVAL_SECS`, ARCH 8.6/26.4); zero disables it.
    /// Re-reads plaintext, compressed, and encrypted blobs through their declared cipher. Content
    /// verification prefers internal ingest SHA-256, then legacy full-object checksums or single-
    /// part MD5. Corruption is logged/counted; unavailable keys and legacy composite-only baselines
    /// remain explicit coverage skips. Enumeration is paged, but every blob is read, so schedule
    /// for quiet periods or configure byte pacing. A checksumming filesystem remains defense-in-depth.
    pub scrub_interval_secs: u64,
    /// Maximum logical scrub bytes per second (`CAIRN_SCRUB_BYTES_PER_SEC`, ARCH 28).
    /// Zero retains unthrottled scrubbing; positive values pace each streamed chunk.
    pub scrub_bytes_per_sec: u64,
    /// How often the master-key re-wrap worker re-seals secrets onto the active key, in seconds
    /// (`CAIRN_KEY_REWRAP_INTERVAL_SECS`, audit #29 Phase D; `0` disables). SQLite backend only.
    pub key_rewrap_interval_secs: u64,
    /// How often the active key's seal counter is flushed to durable state, in seconds
    /// (`CAIRN_KEY_COUNTER_SYNC_SECS`, audit #29 Phase E; `0` disables). SQLite backend only.
    pub key_counter_sync_secs: u64,
    /// How long an idle multipart upload session lives before the sweeper aborts it, in seconds.
    pub multipart_upload_lifetime_secs: u64,
    /// How often the WAL checkpointer runs a truncating checkpoint, in seconds.
    pub wal_checkpoint_interval_secs: u64,
    /// Size threshold, in bytes, above which a truncating WAL checkpoint is triggered between the
    /// regular interval ticks (`CAIRN_WAL_CHECKPOINT_SIZE_BYTES`, ARCH 8.4). `0` disables the
    /// size-based trigger, leaving only the interval. Default 64 MiB.
    pub wal_checkpoint_size_bytes: u64,
    /// Per-shard WAL size, in bytes, above which new metadata mutations on **that shard** wait for
    /// the checkpointer to drain its log (`CAIRN_WAL_BACKPRESSURE_BYTES`, ARCH 8.4/26.2). This is
    /// the hard bound for a log that a long-lived reader prevents from truncating: the trigger
    /// above asks the checkpointer to act, while this gate stops that shard's writers from
    /// outrunning it without pausing healthy shards. A shard resumes once its WAL falls to a
    /// quarter of this value. `0` disables the gate. Default 256 MiB.
    pub wal_backpressure_bytes: u64,
    /// Metadata write durability (`CAIRN_META_SYNCHRONOUS`): `full` (default) or `normal` (ARCH 30).
    /// The default `full` runs `PRAGMA synchronous=FULL` under WAL: an acknowledged write is durable
    /// — it survives power loss — at the cost of a per-commit fsync that the group-commit writer
    /// amortizes across concurrent writes (see `CAIRN_META_GROUP_COMMIT_LINGER_MICROS`). `normal` is
    /// an opt-in throughput mode (`PRAGMA synchronous=NORMAL`, ≈1.7× writer throughput, no per-commit
    /// fsync) that never corrupts but may lose the last few uncheckpointed transactions on power loss.
    pub meta_synchronous: String,
    /// Group-commit linger window in microseconds (`CAIRN_META_GROUP_COMMIT_LINGER_MICROS`): how
    /// long the single writer waits to coalesce more concurrent writes into one commit. Default `0`
    /// (off). Lingering amortizes the per-commit fsync under the default `synchronous=full` when many
    /// writes are concurrent (raise it for write-heavy concurrency); under `synchronous=normal` there
    /// is no per-commit fsync to amortize, so it only adds latency. Capped at 1000 (1 ms).
    pub meta_group_commit_linger_micros: u64,
    /// Number of read-only WAL connections in the metadata read pool
    /// (`CAIRN_META_READ_POOL_SIZE`). Default `max(8, cpu_count)`, capped at 64. Readers take
    /// independent WAL snapshots and never block the writer, so this scales concurrent read
    /// throughput; the cap bounds memory (each reader holds its own page cache, see below).
    pub meta_read_pool_size: u32,
    /// Page-cache budget per metadata connection, in bytes (`CAIRN_META_CACHE_BYTES_PER_CONN`).
    /// Default 64 MiB. Total provisioned cache is roughly this × `(read_pool_size + 1)`.
    pub meta_cache_bytes_per_conn: u64,
    /// Hard ceiling, in bytes, on the total metadata page cache across all connections
    /// (`CAIRN_META_CACHE_TOTAL_BUDGET_BYTES`). Default 2 GiB. Startup refuses a configuration whose
    /// `cache_bytes_per_conn × (read_pool_size + 1)` exceeds this, so a large pool cannot silently
    /// provision enough cache to OOM the process.
    pub meta_cache_total_budget_bytes: u64,
    /// `mmap_size` in bytes for metadata read connections (`CAIRN_META_MMAP_BYTES`). Default 256 MiB.
    pub meta_mmap_bytes: u64,
    /// Number of metadata shards (`CAIRN_META_SHARDS`, ARCH 30, Phase 3.2). Default `1` (the
    /// metadata lives in one database, as before). With `N > 1` the metadata is partitioned across
    /// N databases by bucket name — `db_path`, then `db_path.shard1`, `.shard2`, … — so disjoint
    /// buckets commit through N independent single-writers in parallel. This is a **deployment-time
    /// decision fixed at first init**: changing it on populated data would route a bucket to a shard
    /// that does not hold its rows. Supported on the `sqlite` backend only; capped at 64. User-quota
    /// enforcement becomes eventually-consistent under sharding (it cannot be atomic across shards).
    /// Each shard opens its **own** writer + read pool, so the SQLite page-cache and blocking-thread
    /// footprint scale by `N`: with `N > 1` you will likely need to raise
    /// `CAIRN_META_CACHE_TOTAL_BUDGET_BYTES` (or lower `CAIRN_META_CACHE_BYTES_PER_CONN`), since the
    /// startup budget check now accounts for the shard multiplier and refuses an over-provisioned ring.
    pub meta_shards: usize,
    /// The base domain for **virtual-host-style** S3 addressing (`CAIRN_S3_DOMAIN`), e.g.
    /// `s3.example.com`. When set, a request whose `Host` is `<bucket>.<domain>` is routed to that
    /// bucket with the whole path as the key; path-style addressing always remains supported. Unset
    /// disables virtual-host routing (path-style only). (ARCH 13.1)
    pub s3_domain: Option<String>,
    /// Byte budget for the in-memory metadata/configuration cache (`CAIRN_META_CACHE_BYTES`, ARCH
    /// 11.5). The cache fronts hot bucket-config reads (policy/ACL/CORS/public-access-block) so
    /// authorization does not re-read SQLite on every request. `0` disables the cache. Default
    /// 64 MiB.
    pub meta_cache_bytes: u64,
    /// Time-to-live, in seconds, for the authentication cache (`CAIRN_AUTH_CACHE_TTL_SECS`, ARCH
    /// 30). It memoizes the per-request credential lookup (sealed secret + the user fields a
    /// principal needs) keyed by access-key-id and the parsed identity policy keyed by user-id, so
    /// a stream of requests from one identity skips two metadata reads and a policy parse. Changes
    /// to a user's credentials, active state, or policy take effect immediately regardless of the
    /// TTL (a user mutation bumps a shared epoch that drops every cached entry); the TTL only bounds
    /// staleness for entries no mutation ever touches. `0` disables the cache. Default 30 s.
    pub auth_cache_ttl_secs: u64,
    /// Maximum number of concurrent blob transfers (`CAIRN_BLOB_IO_POOL_SIZE`, ARCH 7.4). Each
    /// object read/write/assemble holds one permit for its file I/O, so a flood of large transfers
    /// cannot exhaust the runtime's blocking-pool threads. Tune to the device's useful I/O
    /// concurrency: lower for a single spinning disk, higher for a fast NVMe array. Default 64.
    pub blob_io_pool_size: usize,
    /// Bound on concurrent blob **read** transfers (`CAIRN_BLOB_IO_READ_POOL_SIZE`), separate from
    /// the (write) `blob_io_pool_size`. A read holds its permit for the whole client-paced download,
    /// so a flood of slow readers can exhaust this pool — keeping it distinct means they starve only
    /// other reads, never writes (audit 2026-07). Default 64.
    pub blob_io_read_pool_size: usize,
    /// Number of experimental io_uring executor threads (`CAIRN_URING_THREADS`). Must be
    /// positive; defaults to one. Ignored by builds without the `io-uring` blob feature.
    pub uring_threads: std::num::NonZeroUsize,
    /// Tokio runtime worker (compute) threads (`CAIRN_RUNTIME_WORKER_THREADS`, ARCH 30). `0` lets
    /// the runtime pick the CPU count (the default). Set it to pin compute parallelism explicitly.
    pub runtime_worker_threads: usize,
    /// Tokio runtime max blocking threads (`CAIRN_RUNTIME_MAX_BLOCKING_THREADS`, ARCH 30): the cap
    /// on threads serving `spawn_blocking`, which is where every metadata read (the WAL read pool)
    /// and blob file transfer runs. `0` derives the pool-cap floor: `max(512, blob_io_pool_size +
    /// blob_io_read_pool_size + meta_read_pool_size × meta_shards + 64)`. Metadata reads and blob
    /// transfers still share this blocking pool, so the floor is sizing headroom rather than hard
    /// separation. A non-zero value is validated to stay at or above that floor.
    pub runtime_max_blocking_threads: usize,
    /// Replication destination endpoint (e.g. `http://backup-host:9000`). When set, the
    /// replication worker ships outbox entries to this S3-compatible target (ARCH 20).
    pub replication_endpoint: Option<String>,
    /// Destination bucket at the replication endpoint (path-style).
    pub replication_dest_bucket: Option<String>,
    /// Destination access-key id.
    pub replication_access_key: Option<String>,
    /// Destination secret access key.
    pub replication_secret: Option<SecretString>,
    /// Destination signing region (defaults to `region` when unset).
    pub replication_region: Option<String>,
    /// How often the replication worker drains the outbox, in seconds.
    pub replication_interval_secs: u64,
    /// A JSON array of named replication targets (`CAIRN_REPLICATION_TARGETS`). When present each
    /// source bucket's destination is resolved to the matching named target (by the target's
    /// `dest_bucket` or `name`) and shipped with that target's own endpoint, credentials, and TLS
    /// trust (ARCH 20). The single-target `CAIRN_REPLICATION_*` keys above remain as the default
    /// target used for any source bucket that does not match a named target. Each element is a
    /// [`ReplicationTarget`]; parsed with `serde_json` on load.
    pub replication_targets: Option<SecretString>,
    /// Optional archive destination (`CAIRN_ARCHIVE_TARGET`), supplied as strict target JSON.
    pub archive_target: Option<SecretString>,
    /// How many due outbox entries one replication drain pass claims at once
    /// (`CAIRN_REPLICATION_BATCH_SIZE`).
    pub replication_batch_size: u32,
    /// How many replication worker tasks drain the outbox concurrently
    /// (`CAIRN_REPLICATION_WORKER_CONCURRENCY`). Per-key, per-target ordering is preserved by the
    /// durable claim lease and the predecessor check regardless of pool size.
    pub replication_worker_concurrency: usize,
    /// Process-wide byte budget for replication source readers and multipart control buffers
    /// (`CAIRN_REPLICATION_BUFFER_BUDGET_BYTES`). Every worker and every env/named/stored-target
    /// sink shares one weighted semaphore, so increasing worker concurrency or target fan-out
    /// cannot multiply this memory allowance. Default 2 GiB.
    pub replication_buffer_budget_bytes: u64,
    /// One wall-clock deadline for a destination delivery
    /// (`CAIRN_REPLICATION_DELIVERY_TIMEOUT_SECS`), covering admission, hashing, all upload requests, and
    /// bounded response-body drains without resetting on progress. Default one hour; capped at one
    /// day so a typo cannot effectively disable the guard.
    pub replication_delivery_timeout_secs: u64,
    /// Max delivery attempts before a retryable replication failure becomes terminal
    /// (`CAIRN_REPLICATION_MAX_ATTEMPTS`).
    pub replication_max_attempts: u32,
    /// Base (and minimum) retry backoff in seconds (`CAIRN_REPLICATION_BASE_BACKOFF_SECS`).
    pub replication_base_backoff_secs: u64,
    /// Ceiling on the exponential retry backoff in seconds (`CAIRN_REPLICATION_MAX_BACKOFF_SECS`);
    /// must be `>=` the base backoff.
    pub replication_max_backoff_secs: u64,
    /// Retention for terminal replication-outbox rows in seconds
    /// (`CAIRN_REPLICATION_RETENTION_SECS`): completed and failed entries older than this are
    /// periodically reclaimed so the outbox stays a bounded work queue rather than a permanent
    /// per-object ledger. Pending/claimed entries (outstanding work) are never pruned.
    pub replication_retention_secs: u64,
    /// Allow replicating an object the CLIENT asked us to encrypt (SSE-S3 / SSE-KMS) to a plaintext
    /// `http://` replication endpoint (`CAIRN_REPLICATION_ALLOW_PLAINTEXT_SSE_OVER_HTTP`, ARCH 20).
    ///
    /// Replication ships the **decrypted** body: the engine unseals the version's DEK and reads the
    /// plaintext, because shipping the stored ciphertext would leave the mirror holding bytes no
    /// destination can decrypt. For a client-encrypted object over an `http://` endpoint that puts
    /// data the client explicitly asked to have encrypted onto an unauthenticated, unencrypted link.
    ///
    /// Default `false`: such an object is refused per-object as *unavailable*, so it is rescheduled
    /// without consuming its attempt budget and ships by itself once the endpoint becomes `https://`
    /// (or this is set). Nothing else is affected — unencrypted objects, and objects encrypted only
    /// by transparent at-rest encryption (`CAIRN_ENCRYPT_AT_REST`, an operator storage property
    /// rather than a client contract), replicate over `http://` exactly as before.
    ///
    /// Set `true` only when the link is trusted by other means (an in-datacentre VLAN, a VPN, a
    /// service mesh doing the TLS). It emits a loud startup warning.
    pub replication_allow_plaintext_sse_over_http: bool,
    /// The cutoff for the background **encrypted-suspect audit** — an RFC-3339 timestamp
    /// (`2026-07-23T10:00:00Z`) or whole epoch seconds (`CAIRN_REPLICATION_AUDIT_BEFORE`, ARCH 20.5,
    /// 26.2). Set it to the moment this node was upgraded past the SSE replication defect.
    ///
    /// **Unset by default, and unset means the loop does not run at all**: no version walk, no
    /// gauges, no warning, zero cost. That is deliberate. The pass counts encrypted versions stamped
    /// terminally replicated, and *only* versions written by the pre-fix binary can be damaged — a
    /// version encrypted and replicated after the fix is equally encrypted and equally `completed`,
    /// and is perfectly healthy. Without a cutoff the count is permanently non-zero on every healthy
    /// node that uses SSE with replication: an alert on it would fire forever and a runbook that
    /// says "watch it fall to zero" would be describing something that cannot happen. A permanent
    /// false alarm shipped as a default is worse than no alarm, so the operator opts in by supplying
    /// the one fact the node cannot know.
    ///
    /// With it set, `cairn_replication_encrypted_suspect_versions` and
    /// `cairn_replication_encrypted_repair_pending_versions` genuinely converge to zero as a repair
    /// completes, and alerting on either is meaningful. The one-off CLI (`cairn replication audit`)
    /// takes the same value as `--before` and does not require this knob.
    ///
    /// Validated at load: an unparseable value fails startup rather than surfacing six hours later
    /// inside a background loop.
    pub replication_audit_before: Option<String>,
    /// Retention for terminally-failed webhook-outbox (`events_outbox`) rows in seconds
    /// (`CAIRN_EVENTS_OUTBOX_RETENTION_SECS`): failed entries older than this are periodically
    /// reclaimed so a misconfigured/decommissioned webhook sink cannot grow the metadata DB (the
    /// single source of truth) without bound. Pending/claimed entries (outstanding work) are never
    /// pruned; delivered entries are removed on delivery.
    pub events_outbox_retention_secs: u64,

    /// Whether operator-configured outbound dialers (replication targets, webhook endpoints, S3
    /// import sources, and the update feed) may connect to an internal address
    /// (`CAIRN_ALLOW_INTERNAL_ENDPOINTS`).
    /// Default `false`: the SSRF guard refuses a destination that resolves to a loopback, private
    /// (RFC1918), link-local (incl. the cloud-metadata `169.254.169.254`), ULA, or unspecified
    /// address, at connect time (ARCH 27). Set `true` only when Cairn must reach storage on a
    /// private network (e.g. an on-prem MinIO on `10.x`); it emits a loud startup warning.
    pub allow_internal_endpoints: bool,

    /// Whether the node periodically checks for a newer Cairn release and surfaces it in the console
    /// (`CAIRN_UPDATE_CHECK_ENABLED`, ARCH 28). Cairn is always self-hosted, so this is how an
    /// operator learns a new version shipped; default `true`. The check is best-effort — it dials the
    /// feed through the SSRF guard, caches the result, and fails silently when the node is air-gapped.
    /// Set `false` to disable the outbound request entirely.
    pub update_check_enabled: bool,
    /// The release feed the update check queries (`CAIRN_UPDATE_CHECK_URL`); default the project's
    /// GitHub Releases "latest" endpoint. Point it at a private mirror to avoid contacting GitHub.
    pub update_check_url: String,
    /// How often the update check runs, in seconds (`CAIRN_UPDATE_CHECK_INTERVAL_SECS`); default
    /// 3600 (hourly). Must be positive when the check is enabled.
    pub update_check_interval_secs: u64,

    /// Default object-worker count for a new S3 import job when the request does not specify one
    /// (`CAIRN_IMPORT_DEFAULT_WORKERS`, ARCH 27).
    pub import_default_workers: usize,
    /// Hard cap on an import job's object-worker count (`CAIRN_IMPORT_MAX_WORKERS`); a request asking
    /// for more is clamped. Must be ≥ `import_default_workers`.
    pub import_max_workers: usize,
    /// The authoritative process-wide ceiling on total in-flight object copies across all active
    /// import jobs (`CAIRN_IMPORT_GLOBAL_MAX_INFLIGHT`). Held **below** the blob-I/O permit pool so
    /// bulk imports cannot starve the node's live GET/PUT traffic. Validated `< 64`.
    pub import_global_max_inflight: usize,
    /// TCP connect deadline for an S3 import source (`CAIRN_IMPORT_CONNECT_TIMEOUT_SECS`).
    pub import_connect_timeout_secs: u64,
    /// Deadline for an S3 import source to return response headers after dispatch
    /// (`CAIRN_IMPORT_RESPONSE_HEAD_TIMEOUT_SECS`).
    pub import_response_head_timeout_secs: u64,
    /// Maximum silence between source response-body chunks
    /// (`CAIRN_IMPORT_BODY_IDLE_TIMEOUT_SECS`).
    pub import_body_idle_timeout_secs: u64,
    /// Maximum wall-clock time for one complete source GET → local PUT attempt
    /// (`CAIRN_IMPORT_WHOLE_OBJECT_TIMEOUT_SECS`).
    pub import_whole_object_timeout_secs: u64,
    /// How often the import worker wakes to claim a pending/stale job, in seconds
    /// (`CAIRN_IMPORT_POLL_INTERVAL_SECS`).
    pub import_poll_interval_secs: u64,
    /// Retention for finished (completed/failed/cancelled) import-job rows in seconds
    /// (`CAIRN_IMPORT_RETENTION_SECS`); older rows are pruned so the table stays bounded.
    pub import_retention_secs: u64,

    /// Whether the request-metrics usage-analytics subsystem is enabled
    /// (`CAIRN_REQUEST_METRICS_ENABLED`). When off, no per-request counters accumulate and the
    /// flush loop is not spawned; the `/api/v1/metrics/requests` endpoint then returns empty series
    /// (ARCH 26.5).
    pub request_metrics_enabled: bool,
    /// How often the in-process request-metrics aggregator is flushed to the rollup table and pruned,
    /// in seconds (`CAIRN_REQUEST_METRICS_FLUSH_SECS`).
    pub request_metrics_flush_secs: u64,
    /// The rollup window granularity in seconds (`CAIRN_REQUEST_METRICS_BUCKET_SECS`): request counts
    /// are floored to this window before storage. Smaller is finer-grained but more rows.
    pub request_metrics_bucket_secs: u64,
    /// How many days of request-metrics rollup rows to retain
    /// (`CAIRN_REQUEST_METRICS_RETENTION_DAYS`); older rows are pruned on each flush.
    pub request_metrics_retention_days: u64,

    /// Whether the AWS-STS wire surface is served on the S3 data plane
    /// (`CAIRN_STS_ENABLED`, ARCH 14). On by default (opt-out) so the AWS SDK default
    /// credential-provider chain and Terraform's `assume_role{}` block obtain temporary credentials
    /// (`AssumeRole`/`GetSessionToken`) with zero configuration. When `false`, a form `POST /` on the
    /// S3 listener is not intercepted for STS and falls through to normal S3 routing; the
    /// management-plane mint (`POST /api/v1/credentials/temporary`) is unaffected either way. Set
    /// `false` to shrink the attack surface if no SDK/Terraform client needs the standard mint.
    pub sts_enabled: bool,

    /// Whether every committed object is transparently encrypted at rest, even when the client did
    /// not request server-side encryption (`CAIRN_ENCRYPT_AT_REST`, ARCH 27). Off by default. When
    /// on, a PUT/copy/multipart-completion with no SSE header and no bucket default-encryption still
    /// mints a per-object DEK (sealed under the master key) and stores the blob encrypted — but the
    /// object advertises **no** `x-amz-server-side-encryption` (it is an operator storage property,
    /// not an SSE contract the client asked for; the `AtRest` descriptor mode records this). An
    /// explicit client SSE header or a bucket default still takes priority and IS advertised.
    /// This is a confidentiality/throughput trade: an encrypted object can engage neither the
    /// sendfile zero-copy nor the small-object whole-read GET fast path, so it stays opt-in.
    pub encrypt_at_rest: bool,

    /// The SSE-KMS key-id allow-list (`CAIRN_KMS_KEY_IDS`, ARCH 27): a comma-separated list of key
    /// ids accepted on an `x-amz-server-side-encryption: aws:kms` write (or a bucket KMS default).
    /// **Unset (the default) accepts ANY key id** — the key id is a *label*, not cryptographic
    /// isolation: every DEK is sealed under the same node master-key ring regardless of the id, and
    /// this list gates **writes only** (removing an id does not lock existing objects, whose reads
    /// unwrap under the master key). Set it to constrain which ids clients may name. Parsed by
    /// [`parse_kms_key_ids`](Self::parse_kms_key_ids); blank entries are ignored.
    pub kms_key_ids: Option<String>,

    /// The root administrator's access key (`CAIRN_ROOT_ACCESS_KEY`). On every startup an active
    /// administrator with this access key is ensured in the store; the same access key + secret work
    /// for the web console login, the management API (as a Bearer token `access.secret`), and the S3 API
    /// (SigV4). Defaults to a well-known value for out-of-the-box access — override in production.
    pub root_access_key: String,
    /// The root administrator's secret key (`CAIRN_ROOT_SECRET_KEY`). Paired with
    /// [`root_access_key`](Self::root_access_key); see its docs.
    pub root_secret_key: SecretString,

    /// Minimum response size, in bytes, for the experimental `sendfile` GET fast path
    /// (`CAIRN_FASTIO_MIN_BYTES`; only consulted in a `fast-io` build). The fast path now keeps the
    /// connection alive across requests, but each fast-pathed GET still hands the socket to a
    /// blocking thread for `sendfile` (with two non-blocking-mode toggles); for a tiny body that
    /// per-request overhead can outweigh the zero-copy saving over the normal streamed path, so a GET
    /// whose body is below this floor falls back to hyper instead. `0` disables the floor (every
    /// eligible GET takes the fast path). Defaults to 256 KiB — large enough that the sendfile saving
    /// dominates. Has no effect without `fast-io`.
    pub fastio_min_bytes: u64,
}

/// Per-connection metadata page cache for the default configuration.
///
/// The pool scales with the host, but the total cache budget is fixed. A flat 64 MiB per
/// connection therefore made the default configuration invalid on hosts with enough CPUs
/// (roughly 32+): `64 MiB × (read_pool + 1) > 2 GiB`, and startup refused. Scale the default down
/// so the hard total budget always holds, while small hosts keep the full 64 MiB.
fn default_meta_cache_bytes_per_conn(read_pool_size: u32) -> u64 {
    const PER_CONN: u64 = 64 * 1024 * 1024;
    const TOTAL: u64 = 2 * 1024 * 1024 * 1024;
    const MINIMUM: u64 = 1024 * 1024;
    (TOTAL / (u64::from(read_pool_size) + 1)).clamp(MINIMUM, PER_CONN)
}

impl Default for Config {
    fn default() -> Self {
        let meta_read_pool_size = std::thread::available_parallelism()
            .map(|n| (n.get() as u32).clamp(8, 64))
            .unwrap_or(8);
        Self {
            api_addr: "0.0.0.0:7373".parse().expect("valid default addr"),
            console_addr: "0.0.0.0:7374".to_owned(),
            data_dir: PathBuf::from("./data"),
            db_path: PathBuf::from("./data/cairn.db"),
            meta_backend: "sqlite".to_owned(),
            api_public_url: None,
            console_public_url: None,
            oidc_enabled: None,
            oidc_display_name: None,
            oidc_issuer: None,
            oidc_client_id: None,
            oidc_client_secret: None,
            oidc_scopes: None,
            oidc_group_claim: None,
            oidc_allowed_groups: None,
            private_oidc_issuer: None,
            tls_cert_path: None,
            tls_key_path: None,
            trusted_proxies: None,
            concurrency_limit: 1024,
            request_timeout_secs: 300,
            header_read_timeout_secs: 15,
            max_connections: 8192,
            max_object_size: 5 * 1024 * 1024 * 1024 * 1024, // 5 TiB
            region: "us-east-1".to_owned(),
            master_key: None,
            master_key_ring: None,
            master_key_active_id: None,
            log_level: "info".to_owned(),
            log_format: LogFormat::Text,
            dev_auth: false,
            allow_insecure: false,
            lifecycle_interval_secs: 3600,
            object_ttl_interval_secs: 60,
            webhook_interval_secs: 15,
            multipart_sweep_interval_secs: 3600,
            multipart_max_active_uploads_per_bucket: 1_000,
            multipart_max_active_uploads_per_principal: 1_000,
            multipart_max_parts_per_upload: 10_000,
            scrub_interval_secs: 0,
            scrub_bytes_per_sec: 0,
            key_rewrap_interval_secs: 300,
            key_counter_sync_secs: 60,
            multipart_upload_lifetime_secs: 86_400,
            wal_checkpoint_interval_secs: 300,
            wal_checkpoint_size_bytes: 64 * 1024 * 1024,
            wal_backpressure_bytes: 256 * 1024 * 1024,
            meta_synchronous: "full".to_owned(),
            meta_group_commit_linger_micros: 0,
            // Scale read concurrency with the host; floor 8 so a small box still parallelizes
            // reads, cap 64 so the cache budget stays bounded.
            meta_read_pool_size,
            meta_cache_bytes_per_conn: default_meta_cache_bytes_per_conn(meta_read_pool_size),
            meta_cache_total_budget_bytes: 2 * 1024 * 1024 * 1024,
            meta_mmap_bytes: 256 * 1024 * 1024,
            meta_shards: 1,
            s3_domain: None,
            meta_cache_bytes: 64 * 1024 * 1024,
            auth_cache_ttl_secs: 30,
            blob_io_pool_size: 64,
            blob_io_read_pool_size: 64,
            uring_threads: std::num::NonZeroUsize::MIN,
            runtime_worker_threads: 0,
            runtime_max_blocking_threads: 0,
            replication_endpoint: None,
            replication_dest_bucket: None,
            replication_access_key: None,
            replication_secret: None,
            replication_region: None,
            replication_interval_secs: 30,
            replication_targets: None,
            archive_target: None,
            replication_batch_size: 64,
            replication_worker_concurrency: 4,
            replication_buffer_budget_bytes:
                cairn_replication::DEFAULT_REPLICATION_BUFFER_BUDGET_BYTES,
            replication_delivery_timeout_secs:
                cairn_replication::DEFAULT_REPLICATION_DELIVERY_TIMEOUT_SECS,
            replication_max_attempts: 8,
            replication_base_backoff_secs: 5,
            replication_max_backoff_secs: 900,
            replication_retention_secs: 86_400,
            // Refuse by default: a correctness fix (replicating plaintext instead of ciphertext)
            // must not silently start putting client-encrypted bodies on an unencrypted link.
            replication_allow_plaintext_sse_over_http: false,
            // Unset: the encrypted-suspect audit loop does not run and emits no gauge until an
            // operator supplies the cutoff. See the field doc — a gauge with no cutoff cannot
            // converge, and a permanently-firing default alarm is worse than none.
            replication_audit_before: None,
            events_outbox_retention_secs: 86_400,
            allow_internal_endpoints: false,
            update_check_enabled: true,
            update_check_url: "https://api.github.com/repos/Harsh-2002/Cairn/releases/latest"
                .to_owned(),
            update_check_interval_secs: 3_600,
            import_default_workers: 8,
            import_max_workers: 32,
            import_global_max_inflight: 24,
            import_connect_timeout_secs: 10,
            import_response_head_timeout_secs: 30,
            import_body_idle_timeout_secs: 60,
            import_whole_object_timeout_secs: 86_400,
            import_poll_interval_secs: 30,
            import_retention_secs: 604_800,
            request_metrics_enabled: true,
            request_metrics_flush_secs: 15,
            request_metrics_bucket_secs: 60,
            request_metrics_retention_days: 31,
            sts_enabled: true,
            encrypt_at_rest: false,
            kms_key_ids: None,
            root_access_key: "cairn".to_owned(),
            root_secret_key: "cairnadmin".into(),
            fastio_min_bytes: 256 * 1024,
        }
    }
}

/// One entry of the `CAIRN_REPLICATION_TARGETS` JSON array: a named replication destination with
/// its own endpoint, credentials, and TLS trust knobs (ARCH 20). A source bucket is routed to the
/// target whose `dest_bucket` (or, failing that, `name`) matches the bucket's replication rule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicationTarget {
    /// A stable name for the target, used to match a source bucket's replication rule when the
    /// rule names the target rather than a destination bucket.
    pub name: String,
    /// The endpoint base URL, e.g. `https://s3.us-west-2.example.com`.
    pub endpoint: String,
    /// The SigV4 signing region for this target.
    pub region: String,
    /// The destination bucket (path-style) at this target.
    pub dest_bucket: String,
    /// The destination access-key id.
    pub access_key: String,
    /// The destination secret access key.
    pub secret: SecretString,
    /// An optional path to a PEM file of CA certificates to trust for this target's TLS endpoint,
    /// instead of the built-in webpki roots. Honoured only for `https://` endpoints.
    #[serde(default)]
    pub ca_path: Option<PathBuf>,
    /// When true, the target's TLS server certificate is **not** verified. Dangerous; intended
    /// only for testing against a self-signed endpoint, and logged loudly when used.
    #[serde(default)]
    pub insecure_skip_verify: bool,
}

impl Config {
    /// Parse the `replication_targets` JSON document into the typed target list. Returns an empty
    /// vector when no targets are configured.
    ///
    /// # Errors
    /// Returns a [`ConfigError::Parse`] if the JSON is malformed or does not match the
    /// [`ReplicationTarget`] shape.
    /// Resolve the web-console listener address from [`console_addr`](Self::console_addr): `Some(addr)` to bind a
    /// web console listener, or `None` for headless mode (empty / `off` / `none` / `disabled`).
    ///
    /// # Errors
    /// Returns a [`ConfigError::Invalid`] if a non-empty value does not parse as `host:port`.
    pub fn console_listen_addr(&self) -> Result<Option<SocketAddr>, ConfigError> {
        let v = self.console_addr.trim();
        if v.is_empty() || matches!(v.to_ascii_lowercase().as_str(), "off" | "none" | "disabled") {
            return Ok(None);
        }
        v.parse::<SocketAddr>().map(Some).map_err(|e| {
            ConfigError::Invalid(format!(
                "CAIRN_CONSOLE_ADDR {v:?} is not a valid host:port: {e}"
            ))
        })
    }

    pub fn parse_replication_targets(&self) -> Result<Vec<ReplicationTarget>, ConfigError> {
        match &self.replication_targets {
            None => Ok(Vec::new()),
            Some(json) => serde_json::from_str(json).map_err(|e| {
                ConfigError::Parse(format!("invalid CAIRN_REPLICATION_TARGETS JSON: {e}"))
            }),
        }
    }

    /// Parse the `CAIRN_KMS_KEY_IDS` allow-list (comma-separated) into the SSE-KMS key-id list, or
    /// `None` when unset/blank (accept-all — the key id is a label, not a gate, ARCH 27). Blank
    /// entries are dropped; a value with no non-blank entries collapses to `None`.
    #[must_use]
    pub fn parse_kms_key_ids(&self) -> Option<Vec<String>> {
        let raw = self.kms_key_ids.as_deref()?;
        let ids: Vec<String> = raw
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        if ids.is_empty() { None } else { Some(ids) }
    }

    /// Parse the strict trusted reverse-proxy allow-list.
    ///
    /// # Errors
    /// Returns [`ConfigError::Invalid`] for an empty value, malformed address/network,
    /// non-canonical CIDR, duplicate, or trust-everything network.
    pub(crate) fn trusted_proxy_allowlist(
        &self,
    ) -> Result<crate::proxy::TrustedProxies, ConfigError> {
        crate::proxy::TrustedProxies::parse(self.trusted_proxies.as_deref())
            // Startup errors reach stderr (and often a service manager's persistent journal).
            // A malformed environment value may contain a secret pasted into the wrong knob.
            .map_err(|_| {
                ConfigError::Invalid(
                    "CAIRN_TRUSTED_PROXIES must contain canonical IP addresses or CIDR networks"
                        .into(),
                )
            })
    }

    /// Resolve the validated import timeout seconds into the shared runtime representation.
    #[must_use]
    pub fn import_timeouts(&self) -> cairn_import::ImportTimeouts {
        cairn_import::ImportTimeouts::from_secs(
            self.import_connect_timeout_secs,
            self.import_response_head_timeout_secs,
            self.import_body_idle_timeout_secs,
            self.import_whole_object_timeout_secs,
        )
    }

    /// Construct the one process-wide replication resource owner from the already-validated ARCH
    /// 28 settings. Call this once per process and clone the result into every sink.
    #[must_use]
    pub fn replication_sink_runtime(&self) -> cairn_replication::ReplicationSinkRuntime {
        cairn_replication::ReplicationSinkRuntime::new(
            self.replication_buffer_budget_bytes,
            std::time::Duration::from_secs(self.replication_delivery_timeout_secs),
        )
        .expect("validated replication resource limits")
    }

    /// Writer-enforced multipart cardinality ceilings.
    #[must_use]
    pub fn multipart_limits(&self) -> cairn_types::meta::MultipartLimits {
        cairn_types::meta::MultipartLimits {
            max_active_uploads_per_bucket: self.multipart_max_active_uploads_per_bucket,
            max_active_uploads_per_principal: self.multipart_max_active_uploads_per_principal,
            max_parts_per_upload: self.multipart_max_parts_per_upload,
        }
    }
}

impl Config {
    /// Load configuration from the environment only: the built-in [`Config::default`] overlaid
    /// with `CAIRN_*` environment variables, then validated. There is no configuration file — a
    /// Cairn host or container is configured purely by env (ARCH 28).
    ///
    /// # Errors
    /// Returns a [`ConfigError`] if the environment fails to parse or validation fails.
    pub fn load() -> Result<Self, ConfigError> {
        reject_retired_environment()?;
        let mut figment =
            Figment::from(Serialized::defaults(Config::default())).merge(Env::prefixed("CAIRN_"));
        // Credential values are opaque strings. Do not let Figment interpret quote characters,
        // booleans, numbers, or surrounding whitespace as configuration syntax inside them.
        for (env, field) in [
            ("CAIRN_ROOT_ACCESS_KEY", "root_access_key"),
            ("CAIRN_ROOT_SECRET_KEY", "root_secret_key"),
            ("CAIRN_OIDC_DISPLAY_NAME", "oidc_display_name"),
            ("CAIRN_OIDC_ISSUER", "oidc_issuer"),
            ("CAIRN_OIDC_CLIENT_ID", "oidc_client_id"),
            ("CAIRN_OIDC_CLIENT_SECRET", "oidc_client_secret"),
            ("CAIRN_OIDC_SCOPES", "oidc_scopes"),
            ("CAIRN_OIDC_GROUP_CLAIM", "oidc_group_claim"),
            ("CAIRN_OIDC_ALLOWED_GROUPS", "oidc_allowed_groups"),
            ("CAIRN_PRIVATE_OIDC_ISSUER", "private_oidc_issuer"),
            ("CAIRN_ARCHIVE_TARGET", "archive_target"),
        ] {
            match std::env::var(env) {
                Ok(value) => figment = figment.merge(Serialized::default(field, value)),
                Err(std::env::VarError::NotPresent) => {}
                Err(std::env::VarError::NotUnicode(_)) => {
                    return Err(ConfigError::Parse(format!("{env} must be valid UTF-8")));
                }
            }
        }
        let cfg: Config = figment
            .extract()
            .map_err(|e| ConfigError::Parse(e.to_string()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Parse the process-level private OIDC issuer trust restriction, if configured.
    pub(crate) fn private_oidc_issuer(
        &self,
    ) -> Result<Option<crate::oidc::PrivateIssuer>, ConfigError> {
        self.private_oidc_issuer
            .as_deref()
            .map(|issuer| {
                crate::oidc::PrivateIssuer::parse(issuer).ok_or_else(|| {
                    ConfigError::Invalid("CAIRN_PRIVATE_OIDC_ISSUER must be a valid HTTPS issuer URL on a permitted address".to_owned())
                })
            })
            .transpose()
    }

    /// Return environment-managed OIDC settings when any supported OIDC variable was set.
    pub(crate) fn oidc_environment(
        &self,
    ) -> Result<Option<cairn_types::meta::OidcSettings>, ConfigError> {
        if self.oidc_enabled.is_none()
            && self.oidc_display_name.is_none()
            && self.oidc_issuer.is_none()
            && self.oidc_client_id.is_none()
            && self.oidc_client_secret.is_none()
            && self.oidc_scopes.is_none()
            && self.oidc_group_claim.is_none()
            && self.oidc_allowed_groups.is_none()
        {
            return Ok(None);
        }
        let mut settings = cairn_types::meta::OidcSettings::default();
        let csv = |raw: &str| {
            if raw.trim().is_empty() {
                Vec::new()
            } else {
                raw.split(',').map(|part| part.trim().to_owned()).collect()
            }
        };
        settings.enabled = self.oidc_enabled.unwrap_or_default();
        if let Some(value) = &self.oidc_display_name {
            settings.display_name.clone_from(value);
        }
        if let Some(value) = &self.oidc_issuer {
            settings.issuer.clone_from(value);
        }
        if let Some(value) = &self.oidc_client_id {
            settings.client_id.clone_from(value);
        }
        if let Some(value) = &self.oidc_scopes {
            settings.scopes = csv(value);
        }
        if let Some(value) = &self.oidc_group_claim {
            settings.group_claim.clone_from(value);
        }
        if let Some(value) = &self.oidc_allowed_groups {
            settings.allowed_groups = csv(value);
        }
        if self
            .oidc_client_secret
            .as_ref()
            .is_some_and(|secret| secret.len() > 4096)
        {
            return Err(ConfigError::Invalid(
                "CAIRN_OIDC_CLIENT_SECRET exceeds 4096 bytes".into(),
            ));
        }
        cairn_control::oidc::validate_oidc_settings(
            &mut settings,
            self.oidc_client_secret
                .as_ref()
                .is_some_and(|secret| !secret.is_empty()),
        )
        .map_err(|message| ConfigError::Invalid(format!("CAIRN_OIDC_*: {message}")))?;
        Ok(Some(settings))
    }

    /// Deployment guardrail (release hardening): refuse to serve on a non-loopback interface while
    /// the built-in development master key (no `CAIRN_MASTER_KEY`/ring) or the well-known default
    /// root secret is in use, so a hurried public deploy cannot come up fully functional yet fully
    /// insecure. Loopback binds and an explicit `CAIRN_ALLOW_INSECURE=true` (a trusted/closed
    /// network) are allowed. Called by both `serve` and `validate-config`, kept separate from
    /// `validate` so field validation stays pure and the bare defaults still parse.
    ///
    /// # Errors
    /// Returns [`ConfigError::Invalid`] when an insecure default is in use on a public bind.
    pub fn refuse_insecure_public_bind(&self) -> Result<(), ConfigError> {
        if self.allow_insecure
            || (self.api_addr.ip().is_loopback()
                && self
                    .console_listen_addr()?
                    .is_none_or(|addr| addr.ip().is_loopback()))
        {
            return Ok(());
        }
        if self.master_key.is_none() && self.master_key_ring.is_none() {
            return Err(ConfigError::Invalid(
                "refusing to serve on a non-loopback address with the built-in development master \
                 key: set CAIRN_MASTER_KEY (or CAIRN_MASTER_KEY_RING), or CAIRN_ALLOW_INSECURE=true \
                 to override on a trusted network"
                    .into(),
            ));
        }
        if self.root_secret_key == "cairnadmin" {
            return Err(ConfigError::Invalid(
                "refusing to serve on a non-loopback address with the default root secret: set \
                 CAIRN_ROOT_SECRET_KEY, or CAIRN_ALLOW_INSECURE=true to override on a trusted network"
                    .into(),
            ));
        }
        Ok(())
    }

    /// Whether built-in TLS is configured.
    #[must_use]
    pub fn tls_enabled(&self) -> bool {
        self.tls_cert_path.is_some() && self.tls_key_path.is_some()
    }

    /// The minimum blocking-pool size covering the metadata read pools and both blob I/O pools,
    /// plus headroom for incidental blocking calls. Metadata reads and blob transfers still share
    /// the Tokio blocking pool, so this is sizing headroom, not hard separation.
    ///
    /// Under `CAIRN_META_SHARDS>1` each shard opens its own read pool of `meta_read_pool_size` WAL
    /// connections, and every metadata read runs inside its own `spawn_blocking` task, so the real
    /// read-side demand is `meta_read_pool_size × meta_shards` (audit 2026-07: the floor undercounted
    /// it by a factor of `meta_shards`).
    fn blocking_pool_floor(&self) -> usize {
        self.blob_io_pool_size
            + self.blob_io_read_pool_size
            + self.meta_read_pool_size as usize * self.meta_shards
            + 64
    }

    /// The blocking-thread cap to configure the runtime with: the explicit value, or a derived safe
    /// default of `max(512, floor)` when unset (`0`). Validation guarantees an explicit value is at
    /// or above the floor.
    #[must_use]
    pub fn effective_max_blocking_threads(&self) -> usize {
        if self.runtime_max_blocking_threads != 0 {
            self.runtime_max_blocking_threads
        } else {
            self.blocking_pool_floor().max(512)
        }
    }

    /// The explicit worker-thread count, or `None` to let the runtime default to the CPU count.
    #[must_use]
    pub fn effective_worker_threads(&self) -> Option<usize> {
        (self.runtime_worker_threads != 0).then_some(self.runtime_worker_threads)
    }

    /// Validate the configuration, rejecting the cases ARCH 28.2 enumerates.
    ///
    /// # Errors
    /// Returns a [`ConfigError`] describing the first invalid setting.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.oidc_environment()?;
        self.private_oidc_issuer()?;
        crate::archive::settings(self)?;
        // The experimental executor has 64 staging slots process-wide. Extra reactors
        // cannot service additional files and would waste locked kernel memory.
        if self.uring_threads.get() > 64 {
            return Err(ConfigError::Invalid(
                "CAIRN_URING_THREADS must be in 1..=64".into(),
            ));
        }
        if self.data_dir.as_os_str().is_empty() {
            return Err(ConfigError::Invalid("data_dir must not be empty".into()));
        }
        if self.db_path.as_os_str().is_empty() {
            return Err(ConfigError::Invalid("db_path must not be empty".into()));
        }
        if database_parent_is_strict_descendant(&self.data_dir, &self.db_path)? {
            return Err(ConfigError::Invalid(format!(
                "CAIRN_DB_PATH must be directly inside CAIRN_DATA_DIR or outside it; nested \
                 database paths are unsafe because reconciliation treats their parent as a bucket \
                 (data_dir={}, db_path={})",
                self.data_dir.display(),
                self.db_path.display()
            )));
        }
        if !matches!(self.meta_backend.as_str(), "sqlite" | "libsql" | "turso") {
            return Err(ConfigError::Invalid(format!(
                "meta_backend must be one of sqlite|libsql|turso, got {:?}",
                self.meta_backend
            )));
        }
        // --- metadata throughput tuning (ARCH 28.2/30) ---
        if !matches!(self.meta_synchronous.as_str(), "normal" | "full") {
            return Err(ConfigError::Invalid(format!(
                "meta_synchronous must be normal|full, got {:?}",
                self.meta_synchronous
            )));
        }
        if self.meta_group_commit_linger_micros > 1000 {
            return Err(ConfigError::Invalid(
                "meta_group_commit_linger_micros must be <= 1000 (1 ms)".into(),
            ));
        }
        if !(1..=64).contains(&self.meta_read_pool_size) {
            return Err(ConfigError::Invalid(
                "meta_read_pool_size must be between 1 and 64".into(),
            ));
        }
        // The auth cache's TTL is a staleness backstop, not the primary invalidation (user
        // mutations drop entries immediately via the shared epoch). Cap it at one hour so a
        // mis-set value can never let a stale credential/policy linger unboundedly, while still
        // allowing `0` to disable the cache.
        if self.auth_cache_ttl_secs > 3600 {
            return Err(ConfigError::Invalid(
                "auth_cache_ttl_secs must be <= 3600 (1 hour); 0 disables the cache".into(),
            ));
        }
        // Metadata sharding (Phase 3.2): 1..=64, and >1 only on the sqlite backend (the libSQL /
        // Turso engines self-manage their WAL and are not wired for the per-shard checkpointer).
        if !(1..=64).contains(&self.meta_shards) {
            return Err(ConfigError::Invalid(
                "meta_shards must be between 1 and 64".into(),
            ));
        }
        if self.meta_shards > 1 && self.meta_backend != "sqlite" {
            return Err(ConfigError::Invalid(format!(
                "meta_shards > 1 is supported only on the sqlite backend, not {:?}",
                self.meta_backend
            )));
        }
        // Runtime blocking-pool floor: `spawn_blocking` serves both the metadata read pool and blob
        // file I/O, so an explicit cap set below their combined concurrency would stall reads and
        // transfers. `0` auto-derives a safe value (see `effective_max_blocking_threads`).
        let blocking_floor = self.blocking_pool_floor();
        if self.runtime_max_blocking_threads != 0
            && self.runtime_max_blocking_threads < blocking_floor
        {
            return Err(ConfigError::Invalid(format!(
                "runtime_max_blocking_threads ({}) is below the floor {} required by the blob I/O \
                 pool ({}) + metadata read pool ({}); raise it or set 0 to auto-derive",
                self.runtime_max_blocking_threads,
                blocking_floor,
                self.blob_io_pool_size,
                self.meta_read_pool_size,
            )));
        }
        // Cache-budget clamp (R3 guardrail): the writer connection plus every reader each provision
        // `cache_bytes_per_conn`, so a large pool can silently OOM the host. Refuse at startup.
        // Under sharding every shard opens an independent writer + read pool with the same sizing, so
        // the true footprint is `(read_pool_size + 1) × meta_shards` connections (audit 2026-07: the
        // clamp ignored `meta_shards`, so a sharded node could provision N× the budget and OOM).
        let conns =
            (u64::from(self.meta_read_pool_size) + 1).saturating_mul(self.meta_shards as u64);
        let total_cache = self.meta_cache_bytes_per_conn.saturating_mul(conns);
        if total_cache > self.meta_cache_total_budget_bytes {
            return Err(ConfigError::Invalid(format!(
                "metadata cache budget exceeded: {} bytes/conn × {} conns ({} shards) = {} > total \
                 budget {} (lower CAIRN_META_CACHE_BYTES_PER_CONN / CAIRN_META_READ_POOL_SIZE / \
                 CAIRN_META_SHARDS or raise CAIRN_META_CACHE_TOTAL_BUDGET_BYTES)",
                self.meta_cache_bytes_per_conn,
                conns,
                self.meta_shards,
                total_cache,
                self.meta_cache_total_budget_bytes
            )));
        }
        // W3 guardrail: sqlite disables inline auto-checkpointing (PRAGMA wal_autocheckpoint=0) so
        // the background checkpointer is its WAL bound; libSQL keeps SQLite's built-in
        // autocheckpoint and has no external loop, but still benefits from a deterministic
        // size/interval bound; turso self-manages its WAL. Require a deterministic bound (a size
        // trigger, or a sub-minute interval) for the sqlite/libsql backends.
        if self.meta_backend != "turso"
            && self.wal_checkpoint_size_bytes == 0
            && self.wal_checkpoint_interval_secs > 60
        {
            return Err(ConfigError::Invalid(
                "with inline WAL auto-checkpointing disabled, set CAIRN_WAL_CHECKPOINT_SIZE_BYTES > 0 \
                 or CAIRN_WAL_CHECKPOINT_INTERVAL_SECS <= 60 to keep the WAL bounded".into(),
            ));
        }
        for (name, value) in [
            ("CAIRN_API_PUBLIC_URL", &self.api_public_url),
            ("CAIRN_CONSOLE_PUBLIC_URL", &self.console_public_url),
        ] {
            if value
                .as_ref()
                .is_some_and(|url| crate::endpoints::Origin::parse(url).is_none())
            {
                return Err(ConfigError::Invalid(format!(
                    "{name} must be an http(s) origin with no credentials, path, query or fragment"
                )));
            }
        }
        if let (Some(api), Some(console)) = (&self.api_public_url, &self.console_public_url)
            && crate::endpoints::Origin::parse(api) == crate::endpoints::Origin::parse(console)
        {
            return Err(ConfigError::Invalid(
                "CAIRN_API_PUBLIC_URL and CAIRN_CONSOLE_PUBLIC_URL must be distinct origins".into(),
            ));
        }
        match (&self.tls_cert_path, &self.tls_key_path) {
            (Some(_), None) | (None, Some(_)) => {
                return Err(ConfigError::Invalid(
                    "TLS requires both tls_cert_path and tls_key_path".into(),
                ));
            }
            _ => {}
        }
        // Forwarded headers become transport provenance only after this strict allow-list parses.
        // Validate at startup so a typo cannot silently make a proxy-backed HTTPS login issue a
        // non-Secure administrator cookie.
        self.trusted_proxy_allowlist()?;
        if self.request_timeout_secs == 0 {
            return Err(ConfigError::Invalid(
                "request_timeout_secs must be positive".into(),
            ));
        }
        if self.concurrency_limit == 0 {
            return Err(ConfigError::Invalid(
                "concurrency_limit must be positive".into(),
            ));
        }
        if self.header_read_timeout_secs == 0 {
            return Err(ConfigError::Invalid(
                "header_read_timeout_secs must be positive".into(),
            ));
        }
        if self.max_connections == 0 {
            return Err(ConfigError::Invalid(
                "max_connections must be positive".into(),
            ));
        }
        if self.max_object_size == 0 {
            return Err(ConfigError::Invalid(
                "max_object_size must be positive".into(),
            ));
        }
        if self.dev_auth && !self.api_addr.ip().is_loopback() {
            return Err(ConfigError::Invalid(
                "dev_auth is only permitted on a loopback api_addr".into(),
            ));
        }
        if self.lifecycle_interval_secs == 0 {
            return Err(ConfigError::Invalid(
                "lifecycle_interval_secs must be positive".into(),
            ));
        }
        if self.object_ttl_interval_secs == 0 {
            return Err(ConfigError::Invalid(
                "object_ttl_interval_secs must be positive".into(),
            ));
        }
        if self.webhook_interval_secs == 0 {
            return Err(ConfigError::Invalid(
                "webhook_interval_secs must be positive".into(),
            ));
        }
        if self.update_check_enabled && self.update_check_interval_secs == 0 {
            return Err(ConfigError::Invalid(
                "update_check_interval_secs must be positive".into(),
            ));
        }
        if self.multipart_sweep_interval_secs == 0 {
            return Err(ConfigError::Invalid(
                "multipart_sweep_interval_secs must be positive".into(),
            ));
        }
        if self.multipart_max_active_uploads_per_bucket == 0 {
            return Err(ConfigError::Invalid(
                "multipart_max_active_uploads_per_bucket must be positive".into(),
            ));
        }
        if self.multipart_max_active_uploads_per_principal == 0 {
            return Err(ConfigError::Invalid(
                "multipart_max_active_uploads_per_principal must be positive".into(),
            ));
        }
        if self.multipart_max_parts_per_upload == 0 || self.multipart_max_parts_per_upload > 10_000
        {
            return Err(ConfigError::Invalid(
                "multipart_max_parts_per_upload must be between 1 and 10000".into(),
            ));
        }
        if self.multipart_upload_lifetime_secs == 0 {
            return Err(ConfigError::Invalid(
                "multipart_upload_lifetime_secs must be positive".into(),
            ));
        }
        if self.wal_checkpoint_interval_secs == 0 {
            return Err(ConfigError::Invalid(
                "wal_checkpoint_interval_secs must be positive".into(),
            ));
        }
        // A tiny WAL gate would pin writers almost permanently; require a meaningful threshold when
        // the feature is enabled. Zero is the explicit off switch.
        if self.wal_backpressure_bytes != 0 && self.wal_backpressure_bytes < 16 * 1024 * 1024 {
            return Err(ConfigError::Invalid(
                "wal_backpressure_bytes must be at least 16 MiB, or 0 to disable it".into(),
            ));
        }
        // The replication drain cadence was previously unvalidated; a `0` would busy-spin the worker.
        if self.replication_interval_secs == 0 {
            return Err(ConfigError::Invalid(
                "replication_interval_secs must be positive".into(),
            ));
        }
        if self.replication_batch_size == 0 {
            return Err(ConfigError::Invalid(
                "replication_batch_size must be positive".into(),
            ));
        }
        if !(1..=64).contains(&self.replication_worker_concurrency) {
            return Err(ConfigError::Invalid(
                "replication_worker_concurrency must be between 1 and 64".into(),
            ));
        }
        if !(1..=cairn_replication::MAX_REPLICATION_BUFFER_BUDGET_BYTES)
            .contains(&self.replication_buffer_budget_bytes)
        {
            return Err(ConfigError::Invalid(format!(
                "replication_buffer_budget_bytes must be between 1 and {}",
                cairn_replication::MAX_REPLICATION_BUFFER_BUDGET_BYTES
            )));
        }
        if !(1..=cairn_replication::MAX_REPLICATION_DELIVERY_TIMEOUT_SECS)
            .contains(&self.replication_delivery_timeout_secs)
        {
            return Err(ConfigError::Invalid(format!(
                "replication_delivery_timeout_secs must be between 1 and {}",
                cairn_replication::MAX_REPLICATION_DELIVERY_TIMEOUT_SECS
            )));
        }
        // The range checks above express the portable operator contract; this catches a narrower
        // semaphore ceiling on an unusual target architecture before any worker is spawned.
        cairn_replication::ReplicationSinkRuntime::new(
            self.replication_buffer_budget_bytes,
            std::time::Duration::from_secs(self.replication_delivery_timeout_secs),
        )
        .map_err(|e| ConfigError::Invalid(format!("invalid replication resource limits: {e}")))?;
        if self.replication_max_attempts == 0 {
            return Err(ConfigError::Invalid(
                "replication_max_attempts must be positive".into(),
            ));
        }
        if self.replication_base_backoff_secs == 0 {
            return Err(ConfigError::Invalid(
                "replication_base_backoff_secs must be positive".into(),
            ));
        }
        if self.replication_max_backoff_secs < self.replication_base_backoff_secs {
            return Err(ConfigError::Invalid(
                "replication_max_backoff_secs must be >= replication_base_backoff_secs".into(),
            ));
        }
        if self.replication_retention_secs == 0 {
            return Err(ConfigError::Invalid(
                "replication_retention_secs must be positive".into(),
            ));
        }
        // The plaintext-SSE-over-http opt-in is only meaningful for an `http://` destination. If the
        // ONLY configured destination is the env single target and it is `https://`, the knob is
        // inert — and a knob that reads as "encrypted bodies may go out in the clear" must never sit
        // in an environment doing nothing, because the next operator will assume it is load-bearing.
        // Only checked when there is no target list and no chance of a console-configured target
        // shape being misjudged (`replication_targets` unset), so this can never refuse a startup
        // whose real destinations live outside the env.
        if self.replication_allow_plaintext_sse_over_http
            && self.replication_targets.is_none()
            && self
                .replication_endpoint
                .as_deref()
                .is_some_and(|e| e.starts_with("https://"))
        {
            return Err(ConfigError::Invalid(
                "replication_allow_plaintext_sse_over_http is set but the only configured \
                 replication endpoint is https:// — the knob has no effect; unset it"
                    .into(),
            ));
        }
        // Fail fast on an unparseable audit cutoff. The value is only consumed by a background loop
        // that first ticks minutes after startup, so without this check a typo would look like a
        // clean boot and then silently produce no gauges at all.
        if let Some(raw) = self.replication_audit_before.as_deref()
            && let Err(e) = crate::replication_audit::parse_cutoff(raw)
        {
            return Err(ConfigError::Invalid(format!(
                "replication_audit_before: {e}"
            )));
        }
        if self.events_outbox_retention_secs == 0 {
            return Err(ConfigError::Invalid(
                "events_outbox_retention_secs must be positive".into(),
            ));
        }
        // Import knobs: workers positive & default ≤ max, the global in-flight cap held below the
        // blob-I/O permit pool (so an import can't starve live traffic), and cadences positive.
        if self.import_default_workers == 0 || self.import_max_workers == 0 {
            return Err(ConfigError::Invalid(
                "import_default_workers and import_max_workers must be positive".into(),
            ));
        }
        if self.import_default_workers > self.import_max_workers {
            return Err(ConfigError::Invalid(
                "import_default_workers must not exceed import_max_workers".into(),
            ));
        }
        if !(1..64).contains(&self.import_global_max_inflight) {
            return Err(ConfigError::Invalid(
                "import_global_max_inflight must be between 1 and 63 (below the blob-I/O pool)"
                    .into(),
            ));
        }
        if self.import_connect_timeout_secs == 0
            || self.import_response_head_timeout_secs == 0
            || self.import_body_idle_timeout_secs == 0
            || self.import_whole_object_timeout_secs == 0
        {
            return Err(ConfigError::Invalid(
                "import connect, response-head, body-idle, and whole-object timeouts must all be \
                 positive"
                    .into(),
            ));
        }
        if self.import_poll_interval_secs == 0 {
            return Err(ConfigError::Invalid(
                "import_poll_interval_secs must be positive".into(),
            ));
        }
        if self.import_retention_secs == 0 {
            return Err(ConfigError::Invalid(
                "import_retention_secs must be positive".into(),
            ));
        }
        // Request-metrics cadences must be positive when the subsystem is enabled, else the flush
        // loop would busy-spin and the rollup window would divide by zero (ARCH 26.5).
        if self.request_metrics_enabled {
            if self.request_metrics_flush_secs == 0 {
                return Err(ConfigError::Invalid(
                    "request_metrics_flush_secs must be positive".into(),
                ));
            }
            if self.request_metrics_bucket_secs == 0 {
                return Err(ConfigError::Invalid(
                    "request_metrics_bucket_secs must be positive".into(),
                ));
            }
            if self.request_metrics_retention_days == 0 {
                return Err(ConfigError::Invalid(
                    "request_metrics_retention_days must be positive".into(),
                ));
            }
        }
        // Master key / ring (audit #29). A ring (`CAIRN_MASTER_KEY_RING`) replaces the single key;
        // validate its JSON, ids, and active id at load so a typo fails fast rather than at the
        // first secret seal/open. Otherwise a present single `master_key` must be 64 hex chars.
        // (There is no separate public-read signing secret — the share-URL key derives from the
        // master key.)
        // A pinned active id only makes sense with a ring; without one it would be silently ignored
        // (a single `master_key` is always id 1), so reject the combination rather than mislead.
        if self.master_key_ring.is_none() && self.master_key_active_id.is_some() {
            return Err(ConfigError::Invalid(
                "CAIRN_MASTER_KEY_ACTIVE_ID is only valid together with CAIRN_MASTER_KEY_RING"
                    .into(),
            ));
        }
        if let Some(ring_json) = &self.master_key_ring {
            let keys = parse_key_ring(ring_json)
                .map_err(|e| ConfigError::Invalid(format!("CAIRN_MASTER_KEY_RING {e}")))?;
            if let Some(active) = self.master_key_active_id {
                if !keys.iter().any(|(id, _)| *id == active) {
                    return Err(ConfigError::Invalid(format!(
                        "CAIRN_MASTER_KEY_ACTIVE_ID {active} is not present in CAIRN_MASTER_KEY_RING"
                    )));
                }
                // Forward-only rotation (audit #29 / 2026-07): the active key must be the NEWEST
                // (highest id) in the ring. The retire-gate assumes ids increase and `active` is the
                // newest, so it only flags a removed key with `id < active`; rolling `active` BACK
                // below a higher-id ring key would let that newer key (id > active) be retired while
                // it still seals data — silent, unrecoverable loss. Rotate forward by adding a
                // higher-id key, never by lowering the active id.
                let max_id = keys.iter().map(|(id, _)| *id).max().unwrap_or(active);
                if active != max_id {
                    return Err(ConfigError::Invalid(format!(
                        "CAIRN_MASTER_KEY_ACTIVE_ID {active} must be the highest id in \
                         CAIRN_MASTER_KEY_RING (found {max_id}); rotate forward by adding a \
                         higher-id key, never by lowering the active id (audit #29)"
                    )));
                }
            }
        } else if let Some(mk) = &self.master_key
            && (mk.len() != 64 || !mk.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Err(ConfigError::Invalid(
                "master_key must be 64 hex characters (a 32-byte key)".into(),
            ));
        }
        // Validate every environment-configured outbound endpoint before either listener binds.
        // The connector repeats the literal check at every dial (and guards DNS results), but this
        // gives an operator an immediate, setting-specific error instead of a silent background
        // failure. Validate even a disabled update feed: an inert blocked URL must not become live
        // merely because the enable knob changes on a later restart.
        let outbound_guard = cairn_net::GuardConfig::new(self.allow_internal_endpoints);
        cairn_net::validate_endpoint(&self.update_check_url, &outbound_guard).map_err(|e| {
            ConfigError::Invalid(format!("CAIRN_UPDATE_CHECK_URL is not permitted: {e}"))
        })?;
        if let Some(endpoint) = self.replication_endpoint.as_deref() {
            cairn_net::validate_endpoint(endpoint, &outbound_guard).map_err(|e| {
                ConfigError::Invalid(format!("CAIRN_REPLICATION_ENDPOINT is not permitted: {e}"))
            })?;
        }

        // A malformed replication-targets document is an operator error that must surface at load,
        // not when the first drain tries to route an object. Reject blocked literal endpoints and
        // targets that set both a CA path and skip-verify, since the trust knobs are mutually
        // exclusive.
        for target in self.parse_replication_targets()? {
            cairn_net::validate_endpoint(&target.endpoint, &outbound_guard).map_err(|e| {
                ConfigError::Invalid(format!(
                    "replication target {:?} endpoint is not permitted: {e}",
                    target.name
                ))
            })?;
            if target.ca_path.is_some() && target.insecure_skip_verify {
                return Err(ConfigError::Invalid(format!(
                    "replication target {:?} sets both ca_path and insecure_skip_verify",
                    target.name
                )));
            }
        }
        // Validate (but don't bind) the web-console listener address.
        let web = self.console_listen_addr()?;
        if let Some(web) = web
            && web == self.api_addr
        {
            return Err(ConfigError::Invalid(
                "CAIRN_CONSOLE_ADDR must differ from the S3 API listener (CAIRN_API_ADDR)".into(),
            ));
        }
        Ok(())
    }
}

fn database_parent_is_strict_descendant(
    data_dir: &Path,
    db_path: &Path,
) -> Result<bool, ConfigError> {
    let data_dir = lexical_absolute(data_dir)?;
    let db_parent = db_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let db_parent = lexical_absolute(db_parent)?;
    Ok(db_parent != data_dir && db_parent.starts_with(data_dir))
}

fn lexical_absolute(path: &Path) -> Result<PathBuf, ConfigError> {
    let absolute = if path.is_absolute() {
        path.to_owned()
    } else {
        std::env::current_dir()
            .map_err(|error| {
                ConfigError::Invalid(format!(
                    "failed to resolve storage paths against the current directory: {error}"
                ))
            })?
            .join(path)
    };
    let mut normalized = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(component.as_os_str()),
            Component::Normal(value) => normalized.push(value),
        }
    }
    Ok(normalized)
}

/// One entry of the master-key ring (`CAIRN_MASTER_KEY_RING`, audit #29). Strict like [`Config`]:
/// an unexpected field (e.g. a typo'd key name) is rejected rather than silently ignored.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct KeySpec {
    id: u16,
    key: SecretString,
}

/// Parse and validate the master-key ring JSON into `(id, 32-byte key)` pairs: non-empty, no id 0,
/// no duplicate id, each key exactly 64 hex chars. Decoded key bytes are returned to the caller
/// (and never logged). Returns a human-readable reason on failure.
pub(crate) fn parse_key_ring(json: &str) -> Result<Vec<(u16, SecretKey32)>, String> {
    let specs: Vec<KeySpec> =
        serde_json::from_str(json).map_err(|e| format!("is not a valid JSON ring: {e}"))?;
    if specs.is_empty() {
        return Err("must contain at least one key".to_owned());
    }
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::with_capacity(specs.len());
    for s in specs {
        if s.id == 0 {
            return Err("key id 0 is reserved".to_owned());
        }
        if !seen.insert(s.id) {
            return Err(format!("duplicate key id {}", s.id));
        }
        if s.key.len() != 64 || !s.key.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(format!("key id {} must be 64 hex characters", s.id));
        }
        let bytes = Zeroizing::new(
            hex::decode(s.key.expose_secret())
                .map_err(|_| format!("key id {} has invalid hex", s.id))?,
        );
        let key = SecretKey32::from_slice(&bytes)
            .ok_or_else(|| format!("key id {} must decode to 32 bytes", s.id))?;
        out.push((s.id, key));
    }
    Ok(out)
}

/// A configuration load/validation error.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// A configuration layer failed to parse.
    #[error("failed to parse configuration: {0}")]
    Parse(String),
    /// A value was invalid.
    #[error("invalid configuration: {0}")]
    Invalid(String),
}

/// Retired configuration keys are errors, never silently ignored aliases.
pub(crate) fn reject_retired_environment() -> Result<(), ConfigError> {
    cairn_client::reject_retired_environment().map_err(ConfigError::Invalid)
}

#[cfg(test)]
// `figment::Jail::expect_with` takes a closure returning `figment::Result<()>`, whose `Err`
// variant (`figment::Error`) is large; the type is dictated by figment's API, not ours, so the
// `result_large_err` lint is not actionable for these env-isolation tests.
#[allow(clippy::result_large_err)]
mod tests {
    use super::*;

    fn base() -> Config {
        Config::default()
    }

    #[test]
    fn default_is_valid() {
        assert!(base().validate().is_ok());
    }

    #[test]
    fn default_cache_scales_to_the_read_pool_on_large_hosts() {
        for pool in [8u32, 31, 32, 64] {
            let per_connection = default_meta_cache_bytes_per_conn(pool);
            assert!(per_connection >= 1024 * 1024);
            assert!(
                per_connection * (u64::from(pool) + 1) <= 2 * 1024 * 1024 * 1024,
                "pool {pool} with {per_connection} bytes/conn exceeds the default budget"
            );
        }
        // The shape that made startup refuse on a 32+ vCPU host: pool 64 with the old flat 64 MiB.
        let mut config = base();
        config.meta_read_pool_size = 64;
        config.meta_cache_bytes_per_conn = default_meta_cache_bytes_per_conn(64);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn rejects_database_strictly_nested_below_data_dir() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");

        let mut config = base();
        config.data_dir = data.clone();
        config.db_path = data.join("metadata/cairn.db");
        let error = config.validate().unwrap_err().to_string();
        assert!(error.contains("CAIRN_DB_PATH"), "{error}");

        config.db_path = data.join("cairn.db");
        assert!(
            config.validate().is_ok(),
            "a direct child remains the supported single-filesystem default"
        );

        config.db_path = root.path().join("metadata/cairn.db");
        assert!(
            config.validate().is_ok(),
            "a database outside the blob root remains supported"
        );

        config.db_path = data.join("nested/../cairn.db");
        assert!(
            config.validate().is_ok(),
            "lexical aliases must be normalized before classifying the layout"
        );
    }

    /// The plaintext-SSE-over-http opt-in must be OFF by default — replication now ships DECRYPTED
    /// bodies, and a correctness fix must not silently start putting client-encrypted data on an
    /// unauthenticated link — and must not be able to sit in an environment doing nothing.
    #[test]
    fn plaintext_sse_over_http_opt_in_defaults_off_and_refuses_being_inert() {
        assert!(
            !Config::default().replication_allow_plaintext_sse_over_http,
            "the default MUST be refuse"
        );
        // Set with an http:// endpoint: meaningful, accepted.
        let mut c = base();
        c.replication_allow_plaintext_sse_over_http = true;
        c.replication_endpoint = Some("http://peer.example.com:9000".to_owned());
        assert!(c.validate().is_ok());
        // Set with only an https:// endpoint and no target list: provably inert, refused — a knob
        // reading "encrypted bodies may go out in the clear" must never be decorative.
        c.replication_endpoint = Some("https://peer.example.com".to_owned());
        assert!(c.validate().is_err());
        // ...unless a target list is configured, whose endpoints are not judged here.
        c.replication_targets = Some("[]".into());
        assert!(c.validate().is_ok());
    }

    /// The encrypted-suspect audit cutoff is OFF by default (so the background loop never runs and
    /// emits no gauge), accepts both operator-facing forms, and fails startup on a typo rather than
    /// surfacing as "no gauges appeared" six hours into an incident.
    #[test]
    fn replication_audit_before_defaults_off_and_is_validated() {
        assert!(
            Config::default().replication_audit_before.is_none(),
            "the audit loop must be opt-in: an unbounded suspect gauge cannot converge, and a \
             permanently-firing default alarm is worse than no alarm"
        );
        let mut c = base();
        assert!(c.validate().is_ok());
        c.replication_audit_before = Some("2026-07-23T10:00:00Z".to_owned());
        assert!(c.validate().is_ok(), "RFC-3339 is accepted");
        c.replication_audit_before = Some("1753264800".to_owned());
        assert!(c.validate().is_ok(), "bare epoch seconds are accepted");
        c.replication_audit_before = Some("last tuesday".to_owned());
        let err = c.validate().unwrap_err().to_string();
        assert!(
            err.contains("replication_audit_before"),
            "the failure must name the knob, got {err:?}"
        );
    }

    fn hex64(b: u8) -> String {
        format!("{b:02x}").repeat(32)
    }

    #[test]
    fn parse_key_ring_accepts_a_valid_ring() {
        let json = format!(
            r#"[{{"id":1,"key":"{}"}},{{"id":2,"key":"{}"}}]"#,
            hex64(0xab),
            hex64(0xcd)
        );
        let keys = parse_key_ring(&json).expect("valid ring");
        assert_eq!(keys.len(), 2);
        assert_eq!(keys[0].0, 1);
        assert_eq!(keys[1].0, 2);
        assert_eq!(keys[0].1.expose_secret(), &[0xabu8; 32]);
    }

    #[test]
    fn active_key_id_must_be_the_highest_ring_id() {
        // Audit #29 / 2026-07: rotation is forward-only. The active key must be the newest (highest
        // id) in the ring — otherwise a ring key with id > active could be retired while it still
        // seals data (the retire-gate only flags id < active), an unrecoverable loss.
        let ring = format!(
            r#"[{{"id":1,"key":"{}"}},{{"id":2,"key":"{}"}},{{"id":3,"key":"{}"}}]"#,
            hex64(1),
            hex64(2),
            hex64(3)
        );
        let mut c = base();
        c.master_key = None;
        c.master_key_ring = Some(ring.into());
        // active = the highest id validates.
        c.master_key_active_id = Some(3);
        assert!(c.validate().is_ok(), "active == max ring id is valid");
        // active rolled back below a higher-id ring key is refused.
        c.master_key_active_id = Some(2);
        assert!(
            c.validate().is_err(),
            "active below the highest ring id must be rejected (pre-fix this was accepted)"
        );
        // Omitting active (defaults to the highest id) is valid.
        c.master_key_active_id = None;
        assert!(
            c.validate().is_ok(),
            "defaulting active to the max id is valid"
        );
    }

    #[test]
    fn parse_key_ring_rejects_malformed_rings() {
        assert!(parse_key_ring("not json").is_err());
        assert!(parse_key_ring("[]").is_err(), "empty ring");
        assert!(
            parse_key_ring(&format!(r#"[{{"id":0,"key":"{}"}}]"#, hex64(1))).is_err(),
            "id 0 reserved"
        );
        let dup = format!(
            r#"[{{"id":1,"key":"{}"}},{{"id":1,"key":"{}"}}]"#,
            hex64(1),
            hex64(2)
        );
        assert!(parse_key_ring(&dup).is_err(), "duplicate id");
        assert!(
            parse_key_ring(r#"[{"id":1,"key":"abcd"}]"#).is_err(),
            "key not 64 hex chars"
        );
        assert!(
            parse_key_ring(&format!(r#"[{{"id":1,"key":"{}","oops":1}}]"#, hex64(1))).is_err(),
            "unknown field rejected (deny_unknown_fields)"
        );
    }

    #[test]
    fn rejects_active_id_without_a_ring() {
        let mut c = base();
        c.master_key = Some(hex64(7).into());
        c.master_key_active_id = Some(2);
        assert!(c.validate().is_err(), "active id requires a ring");
        // With a matching ring it validates.
        c.master_key_ring = Some(format!(r#"[{{"id":2,"key":"{}"}}]"#, hex64(7)).into());
        assert!(c.validate().is_ok());
        // An active id absent from the ring is rejected.
        c.master_key_active_id = Some(9);
        assert!(
            c.validate().is_err(),
            "active id must be present in the ring"
        );
    }

    #[test]
    fn rejects_incomplete_tls() {
        let mut c = base();
        c.tls_cert_path = Some(PathBuf::from("/x/cert.pem"));
        assert!(c.validate().is_err());
        c.tls_key_path = Some(PathBuf::from("/x/key.pem"));
        assert!(c.validate().is_ok());
    }

    #[test]
    fn trusted_proxy_allowlist_is_strict_and_validated_at_startup() {
        let mut c = base();
        assert!(
            !c.trusted_proxy_allowlist()
                .expect("unset means trust none")
                .contains("127.0.0.1".parse().unwrap())
        );

        c.trusted_proxies = Some("127.0.0.1,10.42.0.0/16,2001:db8::/32".to_owned());
        let allowlist = c.trusted_proxy_allowlist().expect("valid allow-list");
        assert!(allowlist.contains("127.0.0.1".parse().unwrap()));
        assert!(allowlist.contains("10.42.9.8".parse().unwrap()));
        assert!(allowlist.contains("2001:db8:1::7".parse().unwrap()));
        assert!(c.validate().is_ok());

        for invalid in [
            "",
            "proxy.internal",
            "127.0.0.1,",
            "10.42.9.8/16",
            "0.0.0.0/0",
            "pasted-secret-DO-NOT-LOG\nsecond-line",
        ] {
            c.trusted_proxies = Some(invalid.to_owned());
            let error = c.validate().unwrap_err().to_string();
            assert!(
                error.contains("CAIRN_TRUSTED_PROXIES"),
                "error must name the environment variable: {error}"
            );
            assert!(
                (invalid.is_empty() || !error.contains(invalid))
                    && !error.contains("pasted-secret-DO-NOT-LOG"),
                "error must not echo the rejected configuration value: {error}"
            );
        }
    }

    #[test]
    fn load_reads_trusted_proxies_only_from_the_environment() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_TRUSTED_PROXIES", "127.0.0.1,10.0.0.0/8");
            let cfg = Config::load().expect("valid proxy allow-list loads");
            assert_eq!(cfg.trusted_proxies.as_deref(), Some("127.0.0.1,10.0.0.0/8"));
            assert!(
                cfg.trusted_proxy_allowlist()
                    .expect("parsed")
                    .contains("10.2.3.4".parse().unwrap())
            );
            Ok(())
        });
        figment::Jail::expect_with(|jail| {
            let rejected = "pasted-secret-DO-NOT-LOG";
            jail.set_env("CAIRN_TRUSTED_PROXIES", rejected);
            let error = Config::load().unwrap_err().to_string();
            assert!(error.contains("CAIRN_TRUSTED_PROXIES"));
            assert!(!error.contains(rejected));
            Ok(())
        });
    }

    #[test]
    fn public_url_environment_uses_distinct_documented_names() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_API_PUBLIC_URL", "https://api.example.test");
            jail.set_env("CAIRN_CONSOLE_PUBLIC_URL", "https://console.example.test");
            let cfg = Config::load().expect("documented public URL vars load");
            assert_eq!(
                cfg.api_public_url.as_deref(),
                Some("https://api.example.test")
            );
            assert_eq!(
                cfg.console_public_url.as_deref(),
                Some("https://console.example.test")
            );
            Ok(())
        });
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_PUBLIC_URL", "https://api.example.test");
            assert!(
                Config::load().is_err(),
                "stale CAIRN_PUBLIC_URL must be rejected by strict config"
            );
            Ok(())
        });
    }

    #[test]
    fn root_credential_environment_values_are_exact_strings() {
        figment::Jail::expect_with(|jail| {
            for value in [
                "first.last@example.test",
                "'single quoted'",
                "\"double quoted\"",
                " spaces and 'quotes' with \"punctuation\". ",
                "123456",
                "true",
                "[1, 2]",
                "{key=value}",
                "管理者",
            ] {
                jail.set_env("CAIRN_ROOT_ACCESS_KEY", value);
                jail.set_env("CAIRN_ROOT_SECRET_KEY", value);
                let cfg = Config::load().expect("credential strings load literally");
                assert_eq!(cfg.root_access_key, value);
                assert_eq!(cfg.root_secret_key.expose_secret(), value);
            }
            Ok(())
        });
    }

    #[test]
    fn rejects_zero_timeout_and_concurrency() {
        let mut c = base();
        c.request_timeout_secs = 0;
        assert!(c.validate().is_err());
        let mut c = base();
        c.concurrency_limit = 0;
        assert!(c.validate().is_err());
    }

    #[test]
    fn rejects_replication_resource_limits_outside_the_hard_bounds() {
        let mut c = base();
        c.replication_buffer_budget_bytes = 0;
        assert!(c.validate().is_err());

        let mut c = base();
        c.replication_buffer_budget_bytes =
            cairn_replication::MAX_REPLICATION_BUFFER_BUDGET_BYTES + 1;
        assert!(c.validate().is_err());

        let mut c = base();
        c.replication_delivery_timeout_secs = 0;
        assert!(c.validate().is_err());

        let mut c = base();
        c.replication_delivery_timeout_secs =
            cairn_replication::MAX_REPLICATION_DELIVERY_TIMEOUT_SECS + 1;
        assert!(c.validate().is_err());
    }

    #[test]
    fn rejects_zero_slowloris_guards() {
        // Audit 2026-07: the header-read timeout (slowloris) and the connection cap must be positive
        // — a zero would disable the very guard, so it is a misconfiguration, not "unlimited".
        let mut c = base();
        c.header_read_timeout_secs = 0;
        assert!(c.validate().is_err());
        let mut c = base();
        c.max_connections = 0;
        assert!(c.validate().is_err());
    }

    #[test]
    fn rejects_bad_public_url() {
        let mut c = base();
        c.api_public_url = Some("ftp://nope".into());
        assert!(c.validate().is_err());
        c.api_public_url = Some("https://ok.example".into());
        assert!(c.validate().is_ok());
    }

    #[test]
    fn rejects_zero_background_intervals() {
        for mutate in [
            (|c: &mut Config| c.lifecycle_interval_secs = 0) as fn(&mut Config),
            |c: &mut Config| c.webhook_interval_secs = 0,
            |c: &mut Config| c.multipart_sweep_interval_secs = 0,
            |c: &mut Config| c.multipart_upload_lifetime_secs = 0,
            |c: &mut Config| c.wal_checkpoint_interval_secs = 0,
        ] {
            let mut c = base();
            mutate(&mut c);
            assert!(c.validate().is_err());
        }
    }

    #[test]
    fn multipart_cardinality_limits_are_strict_and_s3_bounded() {
        let mut c = base();
        c.multipart_max_active_uploads_per_bucket = 0;
        assert!(c.validate().is_err());

        let mut c = base();
        c.multipart_max_active_uploads_per_principal = 0;
        assert!(c.validate().is_err());

        let mut c = base();
        c.multipart_max_parts_per_upload = 0;
        assert!(c.validate().is_err());
        c.multipart_max_parts_per_upload = 10_001;
        assert!(c.validate().is_err());
        c.multipart_max_parts_per_upload = 10_000;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn multipart_limits_map_to_writer_contract() {
        let mut c = base();
        c.multipart_max_active_uploads_per_bucket = 12;
        c.multipart_max_active_uploads_per_principal = 7;
        c.multipart_max_parts_per_upload = 345;
        let limits = c.multipart_limits();
        assert_eq!(limits.max_active_uploads_per_bucket, 12);
        assert_eq!(limits.max_active_uploads_per_principal, 7);
        assert_eq!(limits.max_parts_per_upload, 345);
    }

    #[test]
    fn rejects_zero_request_metrics_cadences_when_enabled() {
        for mutate in [
            (|c: &mut Config| c.request_metrics_flush_secs = 0) as fn(&mut Config),
            |c: &mut Config| c.request_metrics_bucket_secs = 0,
            |c: &mut Config| c.request_metrics_retention_days = 0,
        ] {
            let mut c = base();
            mutate(&mut c);
            assert!(c.validate().is_err());
        }
        // The same zeros are tolerated when the subsystem is disabled (nothing reads them).
        let mut c = base();
        c.request_metrics_enabled = false;
        c.request_metrics_flush_secs = 0;
        c.request_metrics_bucket_secs = 0;
        c.request_metrics_retention_days = 0;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn metadata_tuning_defaults_validate() {
        // The metadata defaults (synchronous=full for durable acked writes, linger 0, cpu-scaled
        // pool, 64 MiB/conn) must pass validation out of the box.
        assert!(base().validate().is_ok());
        // Durability is safe by default: acknowledged writes survive power loss unless an operator
        // explicitly opts into the `normal` throughput mode.
        assert_eq!(Config::default().meta_synchronous, "full");
    }

    #[test]
    fn rejects_bad_metadata_tuning() {
        let cases: [fn(&mut Config); 4] = [
            |c| c.meta_synchronous = "sometimes".to_owned(),
            |c| c.meta_group_commit_linger_micros = 2000, // > 1 ms cap
            |c| c.meta_read_pool_size = 0,
            |c| c.meta_read_pool_size = 128, // > 64 cap
        ];
        for mutate in cases {
            let mut c = base();
            mutate(&mut c);
            assert!(c.validate().is_err());
        }
        // Both normal and full are accepted.
        for s in ["normal", "full"] {
            let mut c = base();
            c.meta_synchronous = s.to_owned();
            assert!(c.validate().is_ok());
        }
    }

    #[test]
    fn meta_shards_bounds_and_backend() {
        // 1 (default) and any value up to 64 validate on sqlite. Give the cache budget ample
        // headroom so this exercises the shard-count bound, not the (separate, shard-scaled) cache
        // clamp — at 64 shards the default per-conn cache legitimately exceeds the default budget.
        for n in [1usize, 2, 16, 64] {
            let mut c = base();
            c.meta_shards = n;
            c.meta_cache_total_budget_bytes = 256 * 1024 * 1024 * 1024;
            assert!(c.validate().is_ok(), "shards {n} on sqlite must validate");
        }
        // 0 and >64 are rejected.
        for n in [0usize, 65] {
            let mut c = base();
            c.meta_shards = n;
            assert!(c.validate().is_err(), "shards {n} must be rejected");
        }
        // >1 is sqlite-only.
        let mut c = base();
        c.meta_shards = 4;
        c.meta_backend = "libsql".to_owned();
        assert!(
            c.validate().is_err(),
            "sharding requires the sqlite backend"
        );
    }

    #[test]
    fn runtime_blocking_pool_floor_is_enforced() {
        let mut c = base();
        c.blob_io_pool_size = 64;
        c.blob_io_read_pool_size = 32;
        c.meta_read_pool_size = 16;
        c.meta_shards = 1;
        // floor = blob_write(64) + blob_read(32) + meta_read(16)*shards(1) + 64 = 176.
        let floor = c.blocking_pool_floor();
        assert_eq!(floor, 176);
        // 0 auto-derives max(512, floor) and validates.
        c.runtime_max_blocking_threads = 0;
        assert!(c.validate().is_ok());
        assert_eq!(c.effective_max_blocking_threads(), 512);
        // An explicit value at or above the floor validates.
        c.runtime_max_blocking_threads = floor;
        assert!(c.validate().is_ok());
        assert_eq!(c.effective_max_blocking_threads(), floor);
        // Below the floor is rejected (would starve reads/transfers).
        c.runtime_max_blocking_threads = floor - 1;
        assert!(c.validate().is_err());
        // Worker threads: 0 = auto (None), explicit = pinned.
        c.runtime_max_blocking_threads = 0;
        assert_eq!(c.effective_worker_threads(), None);
        c.runtime_worker_threads = 8;
        assert_eq!(c.effective_worker_threads(), Some(8));
    }

    #[test]
    fn auth_cache_ttl_bounds() {
        // 0 (disabled) and any value up to the one-hour cap validate; above it is refused.
        for ttl in [0_u64, 1, 30, 3600] {
            let mut c = base();
            c.auth_cache_ttl_secs = ttl;
            assert!(c.validate().is_ok(), "ttl {ttl} must validate");
        }
        let mut c = base();
        c.auth_cache_ttl_secs = 3601;
        assert!(
            c.validate().is_err(),
            "ttl above the 1-hour cap must be rejected"
        );
    }

    #[test]
    fn rejects_metadata_cache_budget_overflow() {
        // 64 readers + writer × 64 MiB ≈ 4.1 GiB, over the 2 GiB default budget → refuse.
        let mut c = base();
        c.meta_read_pool_size = 64;
        c.meta_cache_bytes_per_conn = 64 * 1024 * 1024;
        assert!(c.validate().is_err());
        // Raising the budget (or shrinking per-conn cache) makes it valid again.
        c.meta_cache_total_budget_bytes = 8 * 1024 * 1024 * 1024;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn cache_budget_accounts_for_shards() {
        // Regression (audit 2026-07): each shard opens its own writer + read pool, so the budget
        // clamp must scale with CAIRN_META_SHARDS. These settings are within budget at 1 shard but
        // provision N× as much page cache when sharded — the clamp must reject the sharded case.
        let mut c = base();
        c.meta_backend = "sqlite".to_owned();
        c.meta_read_pool_size = 8; // 9 conns/shard
        c.meta_cache_bytes_per_conn = 64 * 1024 * 1024; // 9 × 64 MiB = 576 MiB < 2 GiB at 1 shard
        c.meta_shards = 1;
        assert!(c.validate().is_ok(), "single shard is within budget");
        c.meta_shards = 8; // 72 conns × 64 MiB ≈ 4.6 GiB > 2 GiB
        assert!(
            c.validate().is_err(),
            "8 shards must exceed the cache budget (pre-fix this passed)"
        );
    }

    #[test]
    fn rejects_unbounded_wal_when_autocheckpoint_disabled() {
        // wal_autocheckpoint is always 0 now; a disabled size trigger + a long interval would let
        // the WAL grow unbounded between checkpoints (sqlite/libsql) → refuse (the W3 guardrail).
        let mut c = base();
        c.wal_checkpoint_size_bytes = 0;
        c.wal_checkpoint_interval_secs = 3600;
        assert!(c.validate().is_err());
        // A sub-minute interval is a sufficient bound on its own.
        c.wal_checkpoint_interval_secs = 30;
        assert!(c.validate().is_ok());
        // turso self-manages its WAL, so the guard does not apply there.
        let mut t = base();
        t.meta_backend = "turso".to_owned();
        t.wal_checkpoint_size_bytes = 0;
        t.wal_checkpoint_interval_secs = 3600;
        assert!(t.validate().is_ok());
    }

    #[test]
    fn wal_backpressure_threshold_is_validated() {
        let mut c = base();
        c.wal_backpressure_bytes = 0;
        assert!(c.validate().is_ok());
        c.wal_backpressure_bytes = 16 * 1024 * 1024;
        assert!(c.validate().is_ok());
        c.wal_backpressure_bytes = 16 * 1024 * 1024 - 1;
        assert!(c.validate().is_err());
    }

    #[test]
    fn accepts_custom_background_intervals() {
        let mut c = base();
        c.lifecycle_interval_secs = 600;
        c.multipart_sweep_interval_secs = 600;
        c.multipart_upload_lifetime_secs = 7200;
        c.wal_checkpoint_interval_secs = 60;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn meta_backend_defaults_to_sqlite_and_validates_choices() {
        // Default is sqlite (the byte-identical, unchanged default path).
        assert_eq!(base().meta_backend, "sqlite");
        for ok in ["sqlite", "libsql", "turso"] {
            let mut c = base();
            c.meta_backend = ok.to_owned();
            assert!(c.validate().is_ok(), "{ok} must be accepted");
        }
        // An unknown backend is rejected at load.
        let mut c = base();
        c.meta_backend = "postgres".to_owned();
        assert!(c.validate().is_err());
    }

    /// `CAIRN_META_BACKEND` selects the backend from the environment; unset leaves the default.
    #[test]
    fn load_reads_meta_backend_from_env() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_META_BACKEND", "libsql");
            assert_eq!(Config::load().expect("loads").meta_backend, "libsql");
            Ok(())
        });
        figment::Jail::expect_with(|_jail| {
            assert_eq!(Config::load().expect("loads").meta_backend, "sqlite");
            Ok(())
        });
    }

    /// The sendfile size floor defaults to 256 KiB and is overridable from the environment,
    /// including `0` to disable it. It needs no validation — any byte count is valid.
    #[test]
    fn load_reads_fastio_min_bytes_from_env() {
        assert_eq!(Config::default().fastio_min_bytes, 256 * 1024);
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_FASTIO_MIN_BYTES", "0");
            assert_eq!(Config::load().expect("loads").fastio_min_bytes, 0);
            Ok(())
        });
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_FASTIO_MIN_BYTES", "1048576");
            assert_eq!(Config::load().expect("loads").fastio_min_bytes, 1_048_576);
            Ok(())
        });
    }

    /// The AWS-STS wire surface is on by default (opt-out) and can be disabled from the environment.
    #[test]
    fn load_reads_sts_enabled_from_env() {
        assert!(
            Config::default().sts_enabled,
            "STS is on by default (opt-out)"
        );
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_STS_ENABLED", "false");
            assert!(!Config::load().expect("loads").sts_enabled);
            Ok(())
        });
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_STS_ENABLED", "true");
            assert!(Config::load().expect("loads").sts_enabled);
            Ok(())
        });
    }

    /// `CAIRN_KMS_KEY_IDS` is unset by default (accept-all) and parses a comma-separated allow-list,
    /// dropping blank entries; an all-blank value collapses to `None`.
    #[test]
    fn parse_kms_key_ids_from_env() {
        assert_eq!(Config::default().parse_kms_key_ids(), None);
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_KMS_KEY_IDS", "alias/a, alias/b ,,");
            assert_eq!(
                Config::load().expect("loads").parse_kms_key_ids(),
                Some(vec!["alias/a".to_owned(), "alias/b".to_owned()])
            );
            Ok(())
        });
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_KMS_KEY_IDS", " , ");
            assert_eq!(Config::load().expect("loads").parse_kms_key_ids(), None);
            Ok(())
        });
    }

    /// The integrity scrub is off by default (`0`) and its interval is read from the environment.
    #[test]
    fn load_reads_scrub_interval_from_env() {
        assert_eq!(Config::default().scrub_interval_secs, 0);
        assert_eq!(Config::default().scrub_bytes_per_sec, 0);
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_SCRUB_INTERVAL_SECS", "86400");
            jail.set_env("CAIRN_SCRUB_BYTES_PER_SEC", "1048576");
            assert_eq!(
                Config::load().expect("loads").scrub_bytes_per_sec,
                1_048_576
            );
            assert_eq!(Config::load().expect("loads").scrub_interval_secs, 86_400);
            jail.set_env("CAIRN_SCRUB_BYTES_PER_SEC", "-1");
            assert!(
                Config::load().is_err(),
                "negative byte rates must be rejected"
            );
            Ok(())
        });
    }

    /// The insecure-default deployment guardrail: a public bind is refused while the built-in dev
    /// master key or the default root secret is in use, unless explicitly overridden.
    #[test]
    fn refuses_insecure_defaults_on_public_bind() {
        assert!(
            !Config::default().allow_insecure,
            "override is off by default"
        );
        let public = |f: fn(&mut Config)| {
            let mut c = base();
            c.api_addr = "0.0.0.0:7373".parse().unwrap();
            f(&mut c);
            c.refuse_insecure_public_bind()
        };
        // Loopback is always allowed, even with the bare dev defaults.
        let mut lo = base();
        lo.api_addr = "127.0.0.1:7373".parse().unwrap();
        lo.console_addr = "off".into();
        assert!(lo.refuse_insecure_public_bind().is_ok());
        // Public bind with the built-in dev master key (none) -> refused.
        assert!(public(|_| {}).is_err());
        // A real master key but the default root secret -> still refused.
        assert!(public(|c| c.master_key = Some("ab".repeat(32).into())).is_err());
        // Real key + a non-default root secret -> allowed.
        assert!(
            public(|c| {
                c.master_key = Some("ab".repeat(32).into());
                c.root_secret_key = "a-real-secret".into();
            })
            .is_ok()
        );
        // The explicit override permits it on a trusted/closed network.
        assert!(public(|c| c.allow_insecure = true).is_ok());
    }

    #[test]
    fn rejects_dev_auth_on_non_loopback() {
        let mut c = base();
        c.dev_auth = true;
        c.api_addr = "0.0.0.0:9000".parse().unwrap();
        assert!(c.validate().is_err());
        c.api_addr = "127.0.0.1:9000".parse().unwrap();
        assert!(c.validate().is_ok());
    }

    #[test]
    fn private_oidc_issuer_alone_does_not_override_database_settings() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "CAIRN_PRIVATE_OIDC_ISSUER",
                "https://identity.example/realms/cairn",
            );
            let cfg = Config::load().expect("valid private issuer");
            assert!(cfg.private_oidc_issuer().unwrap().is_some());
            assert!(cfg.oidc_environment().unwrap().is_none());
            assert!(!cfg.allow_internal_endpoints);
            jail.set_env(
                "CAIRN_PRIVATE_OIDC_ISSUER",
                "https://identity.example/?unsafe",
            );
            assert!(Config::load().is_err());
            jail.set_env("CAIRN_PRIVATE_OIDC_ISSUER", "http://localhost");
            assert!(Config::load().is_err());
            Ok(())
        });
    }

    /// Environment-only loading: with no `CAIRN_*` set, `load` returns the validated defaults.
    /// `Jail` clears the ambient environment, so this also proves the loader needs no config file.
    #[test]
    fn load_env_only_returns_defaults_when_unset() {
        figment::Jail::expect_with(|_jail| {
            let cfg = Config::load().expect("defaults load and validate");
            assert_eq!(cfg.api_addr, Config::default().api_addr);
            assert_eq!(cfg.region, "us-east-1");
            assert!(cfg.replication_targets.is_none());
            assert!(cfg.oidc_environment().unwrap().is_none());
            Ok(())
        });
    }

    #[test]
    fn oidc_environment_is_authoritative_even_when_disabled() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_OIDC_ENABLED", "false");
            let config = Config::load().unwrap();
            let settings = config.oidc_environment().unwrap().unwrap();
            assert!(!settings.enabled);
            assert_eq!(settings.display_name, "Single sign-on");
            assert_eq!(settings.scopes, ["openid", "profile", "email", "groups"]);
            Ok(())
        });
    }

    #[test]
    fn oidc_environment_credentials_are_opaque_and_configuration_is_strict() {
        figment::Jail::expect_with(|jail| {
            const SECRET: &str = " \"test opaque client secret\" ";
            jail.set_env("CAIRN_OIDC_ENABLED", "true");
            jail.set_env("CAIRN_OIDC_ISSUER", "https://oidc.example");
            jail.set_env("CAIRN_OIDC_CLIENT_ID", "12345");
            jail.set_env("CAIRN_OIDC_CLIENT_SECRET", SECRET);
            assert!(
                Config::load()
                    .unwrap_err()
                    .to_string()
                    .contains("allowed_groups")
            );
            jail.set_env("CAIRN_OIDC_ALLOWED_GROUPS", " administrators, team-a ");
            let config = Config::load().unwrap();
            assert!(!format!("{config:?}").contains(SECRET.trim()));
            assert_eq!(
                config.oidc_client_secret.as_ref().unwrap().expose_secret(),
                SECRET
            );
            let settings = config.oidc_environment().unwrap().unwrap();
            assert_eq!(settings.client_id, "12345");
            assert_eq!(settings.allowed_groups, ["administrators", "team-a"]);
            jail.set_env("CAIRN_OIDC_SCOPES", "profile");
            assert!(Config::load().unwrap_err().to_string().contains("scopes"));
            jail.set_env("CAIRN_OIDC_SCOPES", "openid,profile");
            assert!(Config::load().is_ok());
            jail.set_env("CAIRN_OIDC_ISSUER", "http://oidc.example");
            assert!(Config::load().unwrap_err().to_string().contains("issuer"));
            jail.set_env("CAIRN_OIDC_ISSUER", "http://[::1]:3000");
            assert!(Config::load().is_ok());
            jail.set_env("CAIRN_OIDC_UNKNOWN_FIELD", "1");
            assert!(Config::load().is_err());
            Ok(())
        });
    }

    /// Environment variables override the defaults — the only configuration source there is.
    /// There is no longer a TOML layer: `load` takes no path and reads `CAIRN_*` exclusively.
    #[test]
    fn load_env_only_applies_overrides() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_REGION", "eu-west-1");
            jail.set_env("CAIRN_API_ADDR", "0.0.0.0:8080");
            jail.set_env("CAIRN_LOG_FORMAT", "json");
            jail.set_env("CAIRN_REPLICATION_INTERVAL_SECS", "7");
            jail.set_env("CAIRN_REQUEST_METRICS_RETENTION_DAYS", "14");
            jail.set_env("CAIRN_REQUEST_METRICS_FLUSH_SECS", "5");
            let cfg = Config::load().expect("env overrides load and validate");
            assert_eq!(cfg.region, "eu-west-1");
            assert_eq!(cfg.api_addr, "0.0.0.0:8080".parse().unwrap());
            assert_eq!(cfg.log_format, LogFormat::Json);
            assert_eq!(cfg.replication_interval_secs, 7);
            assert_eq!(cfg.request_metrics_retention_days, 14);
            assert_eq!(cfg.request_metrics_flush_secs, 5);
            Ok(())
        });
    }

    #[test]
    fn load_reads_replication_budget_and_delivery_deadline_from_env() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_REPLICATION_BUFFER_BUDGET_BYTES", "1048576");
            jail.set_env("CAIRN_REPLICATION_DELIVERY_TIMEOUT_SECS", "45");
            let cfg = Config::load().expect("replication resource limits load");
            assert_eq!(cfg.replication_buffer_budget_bytes, 1_048_576);
            assert_eq!(cfg.replication_delivery_timeout_secs, 45);
            Ok(())
        });
    }

    /// A TOML file present on disk is ignored: configuration comes only from env (and defaults),
    /// proving the file-merge support is gone. The file would have changed `region` if honoured.
    #[test]
    fn load_ignores_any_toml_file() {
        figment::Jail::expect_with(|jail| {
            jail.create_file("Cairn.toml", "region = \"from-toml\"\n")?;
            let cfg = Config::load().expect("loads without consulting the file");
            assert_eq!(cfg.region, "us-east-1", "the TOML file must not be read");
            Ok(())
        });
    }

    /// The single-target `CAIRN_REPLICATION_*` keys still load (the fallback/default target).
    #[test]
    fn load_keeps_single_target_replication_keys() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_REPLICATION_ENDPOINT", "http://backup:9000");
            jail.set_env("CAIRN_REPLICATION_DEST_BUCKET", "mirror");
            jail.set_env("CAIRN_REPLICATION_ACCESS_KEY", "AKID");
            jail.set_env("CAIRN_REPLICATION_SECRET", "shh");
            let cfg = Config::load().expect("single-target keys load");
            assert_eq!(
                cfg.replication_endpoint.as_deref(),
                Some("http://backup:9000")
            );
            assert_eq!(cfg.replication_dest_bucket.as_deref(), Some("mirror"));
            assert_eq!(cfg.replication_access_key.as_deref(), Some("AKID"));
            assert_eq!(cfg.replication_secret.as_deref(), Some("shh"));
            Ok(())
        });
    }

    /// `CAIRN_REPLICATION_TARGETS` carries a JSON array of named targets parsed with `serde_json`.
    #[test]
    fn load_parses_replication_targets_json() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "CAIRN_REPLICATION_TARGETS",
                r#"[
                    {"name":"west","endpoint":"https://s3.west.example","region":"us-west-2",
                     "dest_bucket":"mirror-west","access_key":"AKW","secret":"sw","ca_path":"/etc/ca.pem"},
                    {"name":"east","endpoint":"http://s3.east.example:9000","region":"us-east-1",
                     "dest_bucket":"mirror-east","access_key":"AKE","secret":"se",
                     "insecure_skip_verify":true}
                ]"#,
            );
            let cfg = Config::load().expect("targets JSON loads and validates");
            let targets = cfg.parse_replication_targets().expect("targets parse");
            assert_eq!(targets.len(), 2);
            assert_eq!(targets[0].name, "west");
            assert_eq!(targets[0].dest_bucket, "mirror-west");
            assert_eq!(targets[0].ca_path, Some(PathBuf::from("/etc/ca.pem")));
            assert!(!targets[0].insecure_skip_verify);
            assert_eq!(targets[1].name, "east");
            assert!(targets[1].insecure_skip_verify);
            assert!(targets[1].ca_path.is_none());
            Ok(())
        });
    }

    /// A malformed `CAIRN_REPLICATION_TARGETS` document fails fast at load.
    #[test]
    fn load_rejects_malformed_replication_targets() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_REPLICATION_TARGETS", "{ not an array");
            assert!(
                Config::load().is_err(),
                "malformed targets JSON must be rejected"
            );
            Ok(())
        });
    }

    /// A target may not request both a custom CA and skip-verify; the two trust knobs conflict.
    #[test]
    fn rejects_target_with_conflicting_trust_knobs() {
        let mut c = base();
        c.replication_targets = Some(
            r#"[{"name":"x","endpoint":"https://e","region":"r","dest_bucket":"d",
                 "access_key":"a","secret":"s","ca_path":"/ca.pem","insecure_skip_verify":true}]"#
                .into(),
        );
        assert!(c.validate().is_err());
    }

    /// `parse_replication_targets` yields an empty list when unset.
    #[test]
    fn parse_targets_empty_when_unset() {
        assert!(base().parse_replication_targets().unwrap().is_empty());
    }

    #[test]
    fn config_and_typed_target_debug_redact_secret_sentinels() {
        let mut c = base();
        c.master_key = Some("master-secret-sentinel".into());
        c.master_key_ring = Some("ring-secret-sentinel".into());
        c.root_secret_key = "root-secret-sentinel".into();
        c.replication_secret = Some("replication-secret-sentinel".into());
        c.replication_targets = Some(
            r#"[{"name":"x","endpoint":"https://example.com","region":"r",
                 "dest_bucket":"d","access_key":"a","secret":"target-secret-sentinel"}]"#
                .into(),
        );

        let debug = format!("{c:?}");
        for sentinel in [
            "master-secret-sentinel",
            "ring-secret-sentinel",
            "root-secret-sentinel",
            "replication-secret-sentinel",
            "target-secret-sentinel",
        ] {
            assert!(!debug.contains(sentinel), "config Debug leaked {sentinel}");
        }

        let target = c.parse_replication_targets().unwrap().remove(0);
        let target_debug = format!("{target:?}");
        assert!(!target_debug.contains("target-secret-sentinel"));
        assert!(target_debug.contains("<redacted>"));
    }

    /// Environment-configured outbound endpoints are rejected at startup when they name an
    /// internal IP literal. This is operator feedback in addition to the connector's per-dial
    /// enforcement (CAIRN-AUD-039).
    #[test]
    fn rejects_internal_literal_update_and_replication_endpoints() {
        let mut c = base();
        c.update_check_url = "http://127.0.0.1:8080/latest".to_owned();
        let error = c.validate().unwrap_err().to_string();
        assert!(error.contains("CAIRN_UPDATE_CHECK_URL"), "{error}");

        c.update_check_url = Config::default().update_check_url;
        c.replication_endpoint = Some("http://169.254.169.254/".to_owned());
        let error = c.validate().unwrap_err().to_string();
        assert!(error.contains("CAIRN_REPLICATION_ENDPOINT"), "{error}");

        c.replication_endpoint = None;
        c.replication_targets = Some(
            r#"[{"name":"metadata","endpoint":"http://[::1]:9000","region":"r",
                 "dest_bucket":"d","access_key":"a","secret":"s"}]"#
                .into(),
        );
        let error = c.validate().unwrap_err().to_string();
        assert!(error.contains("replication target \"metadata\""), "{error}");
    }

    #[test]
    fn internal_endpoint_opt_in_applies_to_startup_validation() {
        let mut c = base();
        c.update_check_url = "http://127.0.0.1:8080/latest".to_owned();
        c.replication_endpoint = Some("http://169.254.169.254/".to_owned());
        c.replication_targets = Some(
            r#"[{"name":"local","endpoint":"http://[::1]:9000","region":"r",
                 "dest_bucket":"d","access_key":"a","secret":"s"}]"#
                .into(),
        );
        c.allow_internal_endpoints = true;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn rejects_zero_replication_interval() {
        let mut c = base();
        c.replication_interval_secs = 0;
        assert!(c.validate().is_err(), "a zero drain interval busy-spins");
        c.replication_interval_secs = 30;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn rejects_bad_import_knobs() {
        let mut c = base();
        assert!(c.validate().is_ok());
        // The global in-flight cap must stay below the blob-I/O pool (64) so it can't starve live I/O.
        c.import_global_max_inflight = 64;
        assert!(c.validate().is_err(), "global cap must be < 64");
        c.import_global_max_inflight = 24;
        // Default workers must not exceed the hard cap.
        c.import_default_workers = 40;
        c.import_max_workers = 32;
        assert!(c.validate().is_err(), "default must be <= max");
        c.import_default_workers = 8;
        assert!(c.validate().is_ok());
        // Every network phase is bounded; zero would silently disable that deadline.
        let clear_timeout: [fn(&mut Config); 4] = [
            |cfg: &mut Config| cfg.import_connect_timeout_secs = 0,
            |cfg: &mut Config| cfg.import_response_head_timeout_secs = 0,
            |cfg: &mut Config| cfg.import_body_idle_timeout_secs = 0,
            |cfg: &mut Config| cfg.import_whole_object_timeout_secs = 0,
        ];
        for clear in clear_timeout {
            let mut invalid = base();
            clear(&mut invalid);
            assert!(
                invalid.validate().is_err(),
                "zero import timeout must be rejected"
            );
        }
        // Cadences must be positive.
        c.import_poll_interval_secs = 0;
        assert!(c.validate().is_err(), "a zero poll interval busy-spins");
    }

    #[test]
    fn loads_import_timeouts_from_environment() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("CAIRN_IMPORT_CONNECT_TIMEOUT_SECS", "11");
            jail.set_env("CAIRN_IMPORT_RESPONSE_HEAD_TIMEOUT_SECS", "22");
            jail.set_env("CAIRN_IMPORT_BODY_IDLE_TIMEOUT_SECS", "33");
            jail.set_env("CAIRN_IMPORT_WHOLE_OBJECT_TIMEOUT_SECS", "44");
            let cfg = Config::load().expect("import timeout environment loads");
            assert_eq!(cfg.import_connect_timeout_secs, 11);
            assert_eq!(cfg.import_response_head_timeout_secs, 22);
            assert_eq!(cfg.import_body_idle_timeout_secs, 33);
            assert_eq!(cfg.import_whole_object_timeout_secs, 44);
            Ok(())
        });
    }

    #[test]
    fn rejects_malformed_master_key() {
        let mut c = base();
        c.master_key = Some("not-hex".into());
        assert!(c.validate().is_err(), "non-hex master key rejected");
        c.master_key = Some("ab".repeat(31).into()); // 62 hex chars — wrong length
        assert!(c.validate().is_err(), "wrong-length master key rejected");
        c.master_key = Some("zz".repeat(32).into()); // 64 chars but not hex digits
        assert!(c.validate().is_err(), "non-hex characters rejected");
        c.master_key = Some("ab".repeat(32).into()); // 64 valid hex chars = 32 bytes
        assert!(
            c.validate().is_ok(),
            "a valid 64-hex master key is accepted"
        );
        c.master_key = None;
        assert!(
            c.validate().is_ok(),
            "absent master key allowed (dev fallback)"
        );
    }
}
