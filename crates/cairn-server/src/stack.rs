//! Builds and owns the concrete engine stack — the only place that names concrete
//! implementations (ARCH 12.7). It opens the metadata store and blob store, wires the
//! authenticator chain and the S3 service, and runs startup reconciliation before serving.

use crate::config::Config;
use cairn_auth::AuthChain;
use cairn_blob::LocalBlobStore;
use cairn_crypto::{SystemClock, SystemCrypto};
use cairn_meta::{
    CachedMetadataStore, KeyHashBindingMatch, KeyRingStateRow, OpenOptions, SqliteMetadataStore,
    classify_key_hash_binding,
};
use cairn_protocol::S3Service;
use cairn_types::blob::ReconcileOpts;
use cairn_types::traits::{
    Authenticator, AuthorizationEngine, BlobStore, Clock, Crypto, MetadataStore, ReconcileOracle,
};
use std::sync::Arc;

/// What [`open_meta`] yields: the (possibly sharded) trait-object store, the boxed reconcile oracle,
/// and the per-shard typed sqlite handles for the WAL checkpointer (empty for libSQL/Turso).
type OpenedMeta = (
    Arc<dyn MetadataStore>,
    Box<dyn ReconcileOracle + Send + Sync>,
    Vec<Arc<SqliteMetadataStore>>,
);

/// One opened sqlite shard: its trait-object store, reconcile oracle, and typed handle.
type OpenedShard = (
    Arc<dyn MetadataStore>,
    Box<dyn ReconcileOracle + Send + Sync>,
    Arc<SqliteMetadataStore>,
);

/// The assembled runtime stack shared across requests.
pub struct AppStack {
    /// The S3 protocol service.
    pub s3: S3Service,
    /// The management JSON API service.
    pub control: cairn_control::ControlService,
    /// Guarded provider client and console OIDC login admission state.
    pub oidc: crate::oidc::Runtime,
    /// Optional remote archive runtime.
    pub archive: Option<crate::archive::Archive>,
    /// The acknowledged-write overlay shared with the S3 service. Console operations that page or
    /// delete object rows drain it first, so they never act on a view the index has not caught up
    /// with.
    pub overlay: Option<Arc<cairn_protocol::Overlay>>,
    /// Shared release-update status, written by the background update-check loop and read live by
    /// `GET /system` (a clone is also held inside `SystemInfo` so the console sees the freshest value).
    pub update_status: Arc<std::sync::RwLock<cairn_control::UpdateStatus>>,
    /// The authenticator chain.
    pub auth: Arc<dyn Authenticator>,
    /// The same authenticator chain behind its concrete type, kept so the STS wire surface can call
    /// `AuthChain::authenticate_sts` (an inherent method that hosts an `sts`-scoped signature; the
    /// generic `Authenticator::authenticate` deliberately rejects a non-`s3` scope). Mirrors the
    /// `store: Vec<Arc<SqliteMetadataStore>>` concrete-handle-alongside-`dyn` pattern above; one
    /// extra startup `Arc` clone, zero per-request cost.
    pub auth_chain: Arc<AuthChain>,
    /// Whether the AWS-STS wire surface is served on the S3 data plane (`CAIRN_STS_ENABLED`, ARCH
    /// 14). When `false`, a form `POST /` on the S3 listener is not intercepted for STS.
    pub sts_enabled: bool,
    /// The metadata store behind its trait object, used by request handlers, the readiness
    /// probe, and the background subsystems (multipart sweeper, lifecycle scanner). Backend-
    /// agnostic: it is the sqlite, libSQL, or Turso store depending on `CAIRN_META_BACKEND`.
    pub meta: Arc<dyn MetadataStore>,
    /// The blob store. Held for the background subsystems (sweeper, periodic reconcile).
    #[allow(dead_code)]
    pub blob: Arc<dyn BlobStore>,
    /// The same local blob store behind its concrete type, kept so the metrics loop can scrape
    /// `plaintext_length_mismatch_total()` into `cairn_blob_plaintext_length_mismatch_total` — an inherent
    /// accessor, not part of the `BlobStore` trait object. Mirrors the `meta_cache` /
    /// `store: Vec<Arc<SqliteMetadataStore>>` concrete-handle-alongside-`dyn` pattern; one extra
    /// startup `Arc` clone, zero per-request cost.
    pub blob_local: Arc<LocalBlobStore>,
    /// The reconciliation oracle behind its trait object. Held for periodic out-of-band reconcile.
    /// Boxed because the concrete oracle type differs per backend (sqlite vs the shared async one).
    #[allow(dead_code)]
    pub oracle: Box<dyn ReconcileOracle + Send + Sync>,
    /// Typed handles to the concrete SQLite shard stores, **only populated for the `sqlite`
    /// backend** (one per `CAIRN_META_SHARDS`; a single entry when unsharded). The WAL
    /// checkpointer's `checkpoint()` and `wal_size_bytes()` are inherent methods on
    /// `SqliteMetadataStore`, not part of the `MetadataStore` trait object, so the concrete stores
    /// are threaded through here rather than reached via `meta` (ARCH 8.4/11.2). The libSQL and
    /// Turso engines self-manage their WAL, so this is **empty** for them and the WAL-checkpointer
    /// background loop does not run.
    pub store: Vec<Arc<SqliteMetadataStore>>,
    /// A typed handle to the read-through config cache wrapping `meta`, kept so the metrics loop can
    /// scrape its `(hits, misses)` counters into `cairn_meta_cache_hits_total`/`_misses_total`
    /// (ARCH 11.5). `meta` above is this same store behind the trait object; this handle exists
    /// only for the inherent `stats()` accessor, which is not part of the `MetadataStore` trait.
    pub meta_cache: Arc<CachedMetadataStore>,
    /// The master-key crypto facility, threaded to the replication drain so it can unseal stored
    /// per-bucket remote replication targets (`ConfigAspect::ReplicationTargets`, ARCH 20.5).
    pub crypto: Arc<SystemCrypto>,
    /// Pulsed by the S3 write path after a write commits replication outbox entries, so the
    /// replication worker drains immediately (event-driven) instead of waiting its poll heartbeat.
    pub replication_notify: Arc<tokio::sync::Notify>,
    /// Pulsed by the control plane when an import job is created/resumed, so the import worker claims
    /// it immediately instead of waiting its poll heartbeat (mirrors `replication_notify`).
    pub import_notify: Arc<tokio::sync::Notify>,
    /// Process-local queue that restores multipart `completing` claims and resolves staged
    /// PUT/Copy blobs when an owning request future is cancelled. Its producers are injected into
    /// `S3Service`; its single receiver is retained and shutdown-drained by the background
    /// supervisor.
    pub multipart_claim_recovery: Arc<crate::multipart_claim_recovery::MultipartClaimRecoveryQueue>,
    /// The committed serving generation and actual exclusive node guard retained by every I/O job.
    pub storage_generation: cairn_types::storage::StorageToken,
    pub storage_lifetime: Arc<dyn Send + Sync>,
    /// Short-lived, single-use tickets for the SSE live-update stream (`hash -> (expiry_ms,
    /// minting principal)`). EventSource cannot send an Authorization header, so the browser mints
    /// a ticket with its Bearer token then opens the stream with `?ticket=`. In-process and
    /// node-local; nothing durable.
    pub sse_tickets: crate::sse::SseTicketStore,
    /// The base domain for virtual-host-style S3 addressing (`CAIRN_S3_DOMAIN`, ARCH 13.1), e.g.
    /// `s3.example.com`. When set, a request whose `Host` is `<bucket>.<s3_domain>` routes to that
    /// bucket with the whole path as the key; `None` leaves path-style addressing as the only form.
    pub s3_domain: Option<String>,
    /// The SigV4 signing region (`CAIRN_REGION`), used when minting presigned URLs so the
    /// credential scope matches what the verifier derives.
    pub region: String,
    /// Whether operator-configured outbound dialers may reach internal addresses
    /// (`CAIRN_ALLOW_INTERNAL_ENDPOINTS`). Threaded into every replication/webhook/import sink so the
    /// SSRF guard's connect-time policy is server-global and consistent. Default `false` (enforcing).
    pub allow_internal_endpoints: bool,
    /// Whether a CLIENT-encrypted (SSE-S3 / SSE-KMS) object may be replicated — as the decrypted
    /// body, which is what replication ships — to a plaintext `http://` endpoint
    /// (`CAIRN_REPLICATION_ALLOW_PLAINTEXT_SSE_OVER_HTTP`). Threaded into every replication sink
    /// (env single target, env named targets, and stored per-bucket targets) so the policy is
    /// server-global. Default `false` (refuse, and reschedule the object rather than fail it).
    pub replication_allow_plaintext_sse_over_http: bool,
    /// Validated API/console bindings and public origins used by URL minting.
    pub endpoints: crate::endpoints::Endpoints,
    /// The in-process request-metrics aggregator (ARCH 26.5). Every completed request bumps a
    /// counter here (zero DB I/O on the hot path); the background flush loop drains it into a
    /// batched upsert through the single writer. Held behind an `Arc` so the request path and the
    /// flush loop share one accumulator.
    pub request_metrics: Arc<crate::metrics_agg::RequestMetricsAgg>,
}

impl std::fmt::Debug for AppStack {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppStack").finish_non_exhaustive()
    }
}

/// Build the cryptography facility from the configured master key ring (or single key, or a
/// development key). With a ring (`CAIRN_MASTER_KEY_RING`, audit #29) new seals use the active key
/// (`CAIRN_MASTER_KEY_ACTIVE_ID`, default = highest id) and the legacy (pre-ring, no-magic) blobs
/// decrypt under the lowest id — the conventional original key (3.4.1). The Phase-E seal-count
/// base is primed later from durable state (`prime_seal_count`).
pub(crate) fn build_crypto(cfg: &Config) -> Result<SystemCrypto, String> {
    if let Some(ring_json) = &cfg.master_key_ring {
        let keys = crate::config::parse_key_ring(ring_json)
            .map_err(|e| format!("invalid CAIRN_MASTER_KEY_RING {e}"))?;
        let max_id = keys
            .iter()
            .map(|(id, _)| *id)
            .max()
            .expect("ring is non-empty");
        let min_id = keys
            .iter()
            .map(|(id, _)| *id)
            .min()
            .expect("ring is non-empty");
        let active = cfg.master_key_active_id.unwrap_or(max_id);
        if cfg.master_key.is_some() {
            tracing::debug!("CAIRN_MASTER_KEY_RING is set; CAIRN_MASTER_KEY is ignored");
        }
        SystemCrypto::from_ring(keys, active, min_id, 0)
            .map_err(|e| format!("invalid master key ring: {e}"))
    } else if let Some(hex) = &cfg.master_key {
        SystemCrypto::from_hex(hex).map_err(|e| format!("invalid master_key: {e}"))
    } else {
        tracing::warn!(
            "no master_key configured; using a fixed DEVELOPMENT key (insecure). Set CAIRN_MASTER_KEY in production."
        );
        Ok(SystemCrypto::new(cairn_types::SecretKey32::new([0u8; 32])))
    }
}

/// The `(id, key_hash, is_active)` rows durably bound in `key_ring_state` (audit #29).
///
/// The durable hash is the full 64-hex SHA-256(key) — never key material. The status API abbreviates
/// it separately. Unlike the old best-effort display seeding, deriving this identity cannot
/// silently fall back: invalid configuration is a startup error, and an existing id may never be
/// rebound to a different hash.
fn ring_for_state(cfg: &Config) -> Result<Vec<(u16, String, bool)>, String> {
    use sha2::{Digest, Sha256};
    let hash = |bytes: &[u8]| hex::encode(Sha256::digest(bytes));
    if let Some(ring_json) = &cfg.master_key_ring {
        let keys = crate::config::parse_key_ring(ring_json)
            .map_err(|e| format!("invalid CAIRN_MASTER_KEY_RING {e}"))?;
        let max_id = keys
            .iter()
            .map(|(id, _)| *id)
            .max()
            .ok_or_else(|| "CAIRN_MASTER_KEY_RING must not be empty".to_owned())?;
        let active = cfg.master_key_active_id.unwrap_or(max_id);
        return Ok(keys
            .iter()
            .map(|(id, k)| (*id, hash(k.expose_secret()), *id == active))
            .collect());
    }
    if let Some(mk) = &cfg.master_key {
        let bytes = hex::decode(mk.expose_secret())
            .map_err(|_| "invalid CAIRN_MASTER_KEY hex".to_owned())?;
        return Ok(vec![(1, hash(&bytes), true)]);
    }
    Ok(vec![(1, hash(&[0u8; 32]), true)]) // development key
}

/// Pure retire-gate decision for one shard (audit #29 / spec 5.4). Given the key ids this shard has
/// ever recorded, the current env ring ids, the active id, and the lowest `done_active_id` across
/// the re-wrap streams, return the removed ids whose data is NOT proven re-wrapped off them.
///
/// A removed key K is unsafe unless a failure-free re-wrap pass completed under a strictly higher
/// active id (`min_done > K`), which proves all data sealed under K moved onto that id. Merely
/// being older than the new active id (`K < active`) is not enough: a removed key id that is
/// greater than the new active id (e.g. ring `[1,2,3]` -> `[1,2]` after a pass under 3) still has
/// data sealed under it and must be restored. An empty result means it is safe to start.
pub(crate) fn retire_gate_unsafe_ids(
    recorded_ids: &[u16],
    env_ids: &std::collections::HashSet<u16>,
    _active: u16,
    min_done: u16,
) -> Vec<u16> {
    let mut bad: Vec<u16> = recorded_ids
        .iter()
        .copied()
        .filter(|id| !env_ids.contains(id) && min_done <= *id)
        .collect();
    bad.sort_unstable();
    bad.dedup();
    bad
}

/// Validate one shard's durable key identity and retirement state.
///
/// The `Result` inputs are intentional: tests inject both state and progress read failures through
/// this exact decision seam. Either error is fatal; only successful reads may authorize startup.
fn validate_key_gate_reads(
    shard: usize,
    ring: &[(u16, String, bool)],
    env_ids: &std::collections::HashSet<u16>,
    active: u16,
    states: Result<Vec<KeyRingStateRow>, cairn_types::MetaError>,
    progress: Result<Vec<(String, u16)>, cairn_types::MetaError>,
) -> Result<Vec<KeyRingStateRow>, String> {
    let states = states
        .map_err(|e| format!("master-key gate: read key_ring_state on shard {shard}: {e}"))?;
    let progress = progress
        .map_err(|e| format!("master-key gate: read rewrap_progress on shard {shard}: {e}"))?;

    for (id, configured_hash, _) in ring {
        if let Some(stored) = states.iter().find(|row| row.id == *id) {
            match classify_key_hash_binding(&stored.key_hash, configured_hash) {
                KeyHashBindingMatch::Exact | KeyHashBindingMatch::LegacyPrefix => {}
                KeyHashBindingMatch::Mismatch => {
                    return Err(format!(
                        "master-key identity mismatch on shard {shard}: key id {id} is already \
                         bound to different key material or a malformed durable hash; refusing \
                         same-id replacement. Restore the original key bytes for id {id}, or \
                         rotate by adding a new id."
                    ));
                }
            }
        }
    }

    let dones: std::collections::HashMap<String, u16> = progress.into_iter().collect();
    let min_done = crate::key_rewrap::SEALED_SECRET_STREAMS
        .iter()
        .map(|stream| dones.get(stream.name()).copied().unwrap_or(0))
        .min()
        .unwrap_or(0);
    let recorded: Vec<u16> = states.iter().map(|row| row.id).collect();
    let unsafe_ids = retire_gate_unsafe_ids(&recorded, env_ids, active, min_done);
    if !unsafe_ids.is_empty() {
        // Report typed numeric IDs here, before startup reduces free-text errors to recovery advice.
        tracing::error!(
            shard,
            removed_key_ids = ?unsafe_ids,
            active_key_id = active,
            "This shard still needs the removed master keys"
        );
        return Err(format!(
            "audit #29 retire-gate: shard {shard} still holds data sealed under master key id(s) \
             {unsafe_ids:?} that were removed from CAIRN_MASTER_KEY_RING before re-wrap onto the \
             active key {active} completed (re-wrap reached id {min_done}). Restore those key \
             id(s) to the ring and wait for GET /api/v1/system/crypto-status to report them \
             retire_eligible before removing them; refusing to start to avoid unreadable data."
        ));
    }
    Ok(states)
}

/// Validated key state awaiting startup's binding writes and counter initialization.
#[derive(Debug)]
pub(crate) struct KeyStatePreflight {
    ring: Vec<(u16, String, bool)>,
    sealed_count: u64,
}

/// Read the existing master-key identity and retirement gate without changing the database or
/// priming the crypto counter. Restore uses this before publishing its staged database image.
/// Missing legacy key-state rows remain accepted; this checks recorded bindings and retirement
/// progress, not the decryptability of every stored ciphertext.
pub(crate) async fn preflight_key_state(
    store: &[&SqliteMetadataStore],
    crypto: &SystemCrypto,
    cfg: &Config,
) -> Result<KeyStatePreflight, String> {
    let ring = ring_for_state(cfg)?;
    let env_ids: std::collections::HashSet<u16> = ring.iter().map(|(id, _, _)| *id).collect();
    let active = crypto.active_key_id();
    let mut sealed_count = 0;
    for (i, s) in store.iter().enumerate() {
        let states = validate_key_gate_reads(
            i,
            &ring,
            &env_ids,
            active,
            s.key_ring_states().await,
            s.rewrap_done_active_ids().await,
        )?;
        sealed_count = sealed_count.max(
            states
                .iter()
                .filter(|row| row.id == active)
                .map(|row| row.sealed_count)
                .max()
                .unwrap_or(0),
        );
    }
    Ok(KeyStatePreflight { ring, sealed_count })
}

/// Fail-closed master-key initialization for every SQLite shard.
///
/// Phase 1 reads and validates every shard — durable id→full-hash identity, re-wrap progress, and
/// the retire gate — before **any** key-state write occurs. A matching legacy eight-hex prefix is
/// accepted only so phase 2 can atomically upgrade it to the configured full hash through each
/// Writer. That write defensively rechecks the binding in one transaction; once upgraded, later
/// comparisons are exact. Every read/write error is fatal. A retry after a partial cross-shard
/// phase-2 failure accepts the already-full shards and upgrades the remaining legacy shards.
/// Finally, the active key's in-process seal counter is primed from the preflight snapshots.
async fn initialize_key_state(
    store: &[Arc<SqliteMetadataStore>],
    crypto: &SystemCrypto,
    cfg: &Config,
) -> Result<(), String> {
    let shards: Vec<_> = store.iter().map(Arc::as_ref).collect();
    let KeyStatePreflight { ring, sealed_count } =
        preflight_key_state(&shards, crypto, cfg).await?;
    let active = crypto.active_key_id();

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64);
    for (i, s) in store.iter().enumerate() {
        s.key_ring_apply_config(ring.clone(), now)
            .await
            .map_err(|e| format!("master-key gate: bind configured ring on shard {i}: {e}"))?;
    }

    crypto.prime_seal_count(sealed_count);
    if !store.is_empty() {
        tracing::info!(
            active_key_id = active,
            primed_seal_count = sealed_count,
            ring_keys = ring.len(),
            "master-key identity and retirement gate passed"
        );
    }
    Ok(())
}

/// The on-disk path for shard `i`: shard 0 is `base` itself (so existing single-shard data is
/// shard 0 untouched), and shard `i>0` is a sibling `base.shard{i}`.
fn shard_db_path(base: &std::path::Path, i: usize) -> std::path::PathBuf {
    if i == 0 {
        base.to_path_buf()
    } else {
        let mut name = base.as_os_str().to_owned();
        name.push(format!(".shard{i}"));
        std::path::PathBuf::from(name)
    }
}

/// Open one sqlite shard at `db_path`, returning its trait-object store, reconcile oracle, and the
/// typed handle the WAL checkpointer drives.
fn open_sqlite_shard(db_path: &std::path::Path, opts: &OpenOptions) -> Result<OpenedShard, String> {
    let store = cairn_meta::open(db_path, opts)
        .map_err(|e| format!("open metadata store (sqlite) at {}: {e}", db_path.display()))?;
    let oracle: Box<dyn ReconcileOracle + Send + Sync> = Box::new(store.reconcile_oracle());
    let store = Arc::new(store);
    let meta: Arc<dyn MetadataStore> = store.clone();
    Ok((meta, oracle, store))
}

/// Open the metadata store for the configured backend (ARCH 12.7). Returns the trait-object store
/// (a [`cairn_meta::ShardedMetadataStore`] router when `meta_shards > 1`), the boxed reconcile
/// oracle, and — for the `sqlite` backend only — the typed `SqliteMetadataStore` handles the WAL
/// checkpointer drives (one per shard; empty for the self-WAL-managing libSQL/Turso engines).
async fn open_meta(cfg: &Config) -> Result<OpenedMeta, String> {
    // Throughput tuning from config (ARCH 28.2/30), applied identically to whichever backend is
    // selected. `cache_size` follows SQLite's convention: negative => KiB of page cache.
    let synchronous_full = cfg.meta_synchronous == "full";
    let group_commit_linger = (cfg.meta_group_commit_linger_micros > 0)
        .then(|| std::time::Duration::from_micros(cfg.meta_group_commit_linger_micros));
    let read_pool_size = cfg.meta_read_pool_size;
    let cache_size = -((cfg.meta_cache_bytes_per_conn / 1024) as i64);
    let mmap_bytes = cfg.meta_mmap_bytes as i64;

    match cfg.meta_backend.as_str() {
        "sqlite" => {
            // The default, byte-identical path: the rusqlite/bundled-C store. Migrations run
            // inside `open`. Typed handles are kept for the WAL checkpointer (one per shard).
            let opts = OpenOptions {
                synchronous_full,
                read_pool_size,
                group_commit_linger,
                busy_timeout_ms: 5000,
                mmap_bytes,
                cache_size,
            };
            if cfg.meta_shards <= 1 {
                let (meta, oracle, store) = open_sqlite_shard(&cfg.db_path, &opts)?;
                return Ok((meta, oracle, vec![store]));
            }
            // Sharded (Phase 3.2): open N shard databases, partition by bucket name through the
            // routing store, and route each storage path to its owning shard for reconcile.
            // Validate every existing shard before opening any Writer: an unsupported later
            // shard must not allow an earlier one to migrate or sanitize its database first.
            for i in 0..cfg.meta_shards {
                let path = shard_db_path(&cfg.db_path, i);
                if path
                    .try_exists()
                    .map_err(|e| format!("inspect metadata shard {i}: {e}"))?
                {
                    cairn_meta::validate_database_compatibility(&path)
                        .map_err(|e| format!("metadata compatibility on shard {i}: {e}"))?;
                }
            }
            let mut metas: Vec<Arc<dyn MetadataStore>> = Vec::with_capacity(cfg.meta_shards);
            let mut oracles: Vec<Box<dyn ReconcileOracle + Send + Sync>> =
                Vec::with_capacity(cfg.meta_shards);
            let mut handles: Vec<Arc<SqliteMetadataStore>> = Vec::with_capacity(cfg.meta_shards);
            for i in 0..cfg.meta_shards {
                let (meta, oracle, store) =
                    open_sqlite_shard(&shard_db_path(&cfg.db_path, i), &opts)?;
                metas.push(meta);
                oracles.push(oracle);
                handles.push(store);
            }
            let router = cairn_meta::ShardedMetadataStore::new(metas);
            router
                .sync_user_quotas()
                .await
                .map_err(|e| format!("sync sharded user quotas: {e}"))?;
            let meta: Arc<dyn MetadataStore> = Arc::new(router);
            let oracle: Box<dyn ReconcileOracle + Send + Sync> =
                Box::new(cairn_meta::ShardedReconcileOracle::new(oracles));
            Ok((meta, oracle, handles))
        }
        #[cfg(feature = "meta-async")]
        "libsql" => {
            let opts = cairn_meta_async::OpenOptions {
                synchronous_full,
                read_pool_size,
                group_commit_linger,
                busy_timeout_ms: 5000,
                mmap_bytes,
                cache_size,
            };
            let store = cairn_meta_async::open_libsql(&cfg.db_path, &opts)
                .await
                .map_err(|e| format!("open metadata store (libsql): {e}"))?;
            let oracle = Box::new(store.reconcile_oracle());
            let meta: Arc<dyn MetadataStore> = Arc::new(store);
            Ok((meta, oracle, vec![]))
        }
        #[cfg(feature = "meta-async")]
        "turso" => {
            let opts = cairn_meta_async::OpenOptions {
                synchronous_full,
                read_pool_size,
                group_commit_linger,
                busy_timeout_ms: 5000,
                mmap_bytes,
                cache_size,
            };
            let store = cairn_meta_async::open_turso(&cfg.db_path, &opts)
                .await
                .map_err(|e| format!("turso backend unavailable: {e}"))?;
            let oracle = Box::new(store.reconcile_oracle());
            let meta: Arc<dyn MetadataStore> = Arc::new(store);
            Ok((meta, oracle, vec![]))
        }
        // The libSQL/Turso backends are compiled in only with the `meta-async` cargo feature, so the
        // default release binary links only the rusqlite engine (no dual-bundled-SQLite collision —
        // it builds cleanly on every linker, including the aarch64 cross path). This arm exists only
        // when the feature is OFF (otherwise the specific arms above match and this is unreachable).
        #[cfg(not(feature = "meta-async"))]
        backend @ ("libsql" | "turso") => Err(format!(
            "meta_backend {backend:?} requires a binary built with --features meta-async \
             (the default binary supports only sqlite)"
        )),
        // `Config::validate` already rejects any other value at load, so this is unreachable in
        // practice; it is kept as a defensive clear error rather than a panic.
        other => Err(format!(
            "unknown meta_backend {other:?} (expected sqlite|libsql|turso)"
        )),
    }
}

/// Open just the metadata store (and its reconcile oracle) for the configured backend, for the
/// node-local CLI commands (`bootstrap`, `integrity`). This honours `CAIRN_META_BACKEND` so an
/// operator who selects libSQL or Turso bootstraps and reconciles through that same engine, rather
/// than silently falling back to the rusqlite engine. Migrations run as part of opening.
///
/// # Errors
/// Returns a message if the store cannot be opened for the configured backend.
pub(crate) async fn open_meta_store(
    cfg: &Config,
) -> Result<
    (
        Arc<dyn MetadataStore>,
        Box<dyn ReconcileOracle + Send + Sync>,
    ),
    String,
> {
    let (meta, oracle, _store) = open_meta(cfg).await?;
    Ok((meta, oracle))
}

/// Open the stores, wire the stack, and run startup reconciliation.
///
/// # Errors
/// Returns a message if any store cannot be opened or the master key is invalid.
pub async fn build(
    cfg: &Config,
    node_lock: Arc<crate::node_lock::NodeLock>,
) -> Result<AppStack, String> {
    let use_uring = LocalBlobStore::preflight_io_uring(cfg.uring_threads)
        .map_err(|error| format!("select staging writer: {error}"))?;
    if cfg.replication_allow_plaintext_sse_over_http {
        // Loud, operator-visible warning: replication ships the DECRYPTED body, so this permits
        // data the client asked us to encrypt to cross an unauthenticated, unencrypted link.
        tracing::warn!(
            "CAIRN_REPLICATION_ALLOW_PLAINTEXT_SSE_OVER_HTTP is set: objects the client encrypted \
             with SSE-S3/SSE-KMS will be replicated as DECRYPTED bodies over plaintext http:// \
             endpoints"
        );
    }
    if cfg.allow_internal_endpoints {
        // Loud, operator-visible warning: the SSRF guard is off, so a replication target, webhook,
        // import source, or update feed may reach loopback/private/cloud-metadata addresses.
        tracing::warn!(
            "CAIRN_ALLOW_INTERNAL_ENDPOINTS is set: outbound dialers (replication, webhook, import, \
             update check) may connect to internal/loopback/link-local addresses — the SSRF guard \
             is DISABLED"
        );
    }
    tokio::fs::create_dir_all(&cfg.data_dir)
        .await
        .map_err(|e| format!("create data_dir: {e}"))?;

    // Open the configured metadata backend. `inner_meta` is the raw trait-object store; `oracle`
    // is the boxed reconcile oracle; `store` is the typed sqlite handle for the WAL checkpointer
    // (None for the self-WAL-managing libSQL/Turso engines).
    let (inner_meta, oracle, store) = open_meta(cfg).await?;

    // Front the store with the read-through config cache (ARCH 11.5) before handing it to the S3
    // and control services, so the hot authorization config reads (policy/ACL/CORS/public-access)
    // are memoised instead of re-reading SQLite per request. `meta_cache_bytes == 0` yields a pure
    // pass-through. The typed `meta_cache` handle is kept so the metrics loop can scrape `stats()`.
    let meta_cache = Arc::new(CachedMetadataStore::new(inner_meta, cfg.meta_cache_bytes));
    let meta: Arc<dyn MetadataStore> = meta_cache.clone();
    let storage_lifetime: Arc<dyn Send + Sync> = node_lock;
    let archive = crate::archive::Archive::open(cfg)?;
    if archive
        .as_ref()
        .is_some_and(crate::archive::Archive::evicts_local)
    {
        let [sqlite] = store.as_slice() else {
            return Err("archive eviction requires one SQLite Writer".into());
        };
        sqlite.enable_archive_fences();
    }
    let storage_generation = begin_storage_generation(&*meta).await?;

    // Protocol-3 object publications acknowledge after the data and metadata files are durable,
    // before the index commit is guaranteed. Repair the index from those files before serving, so a
    // power loss can never hide an acknowledged object from GET/LIST.
    let rebuilt = crate::sidecar_rebuild::rebuild_missing_object_rows(
        &*meta,
        &cfg.data_dir,
        &storage_generation,
        archive.as_ref().map(|a| a.target.as_str()),
    )
    .await
    .map_err(|error| format!("object index rebuild failed: {error}"))?;
    let protected_paths = rebuilt.protected_paths;
    metrics::gauge!("cairn_index_rebuild_protected_paths").set(protected_paths.len() as f64);
    if rebuilt.scanned > 0 || rebuilt.failed > 0 {
        metrics::counter!("cairn_index_rebuild_rows_total", "result" => "scanned")
            .increment(rebuilt.scanned);
        metrics::counter!("cairn_index_rebuild_rows_total", "result" => "inserted")
            .increment(rebuilt.inserted);
        metrics::counter!("cairn_index_rebuild_rows_total", "result" => "already_indexed")
            .increment(rebuilt.already_indexed);
        metrics::counter!("cairn_index_rebuild_rows_total", "result" => "skipped")
            .increment(rebuilt.skipped);
        metrics::counter!("cairn_index_rebuild_rows_total", "result" => "failed")
            .increment(rebuilt.failed);
        tracing::info!(
            scanned = rebuilt.scanned,
            inserted = rebuilt.inserted,
            already_indexed = rebuilt.already_indexed,
            skipped = rebuilt.skipped,
            failed = rebuilt.failed,
            protected = protected_paths.len(),
            "object index rebuilt from metadata files"
        );
    }
    if !protected_paths.is_empty() {
        tracing::warn!(
            protected = protected_paths.len(),
            "object index rebuild found unreadable or inconsistent metadata; startup reconciliation \
             will preserve those exact files for operator recovery"
        );
    }
    // Preserve every failed metadata path (data file and `.meta` pair) through startup and later
    // reconciliations; unrelated orphans and cleanup debt remain reclaimable (STO-20/NV-01).
    let oracle: Box<dyn ReconcileOracle + Send + Sync> = if protected_paths.is_empty() {
        oracle
    } else {
        Box::new(crate::sidecar_rebuild::ProtectedReconcileOracle::new(
            oracle,
            protected_paths,
        ))
    };

    let blob_impl = LocalBlobStore::open(
        cfg.data_dir.clone(),
        maintenance_lease(&storage_generation, storage_lifetime.clone()),
    )
    .await
    .map_err(|e| format!("open blob store: {e}"))?
    .with_io_uring(use_uring)
    .with_io_pool_size(cfg.blob_io_pool_size)
    .with_read_io_pool_size(cfg.blob_io_read_pool_size);

    // Fail fast if the data root and staging are on different filesystems: the commit protocol's
    // atomic rename would fail with EXDEV on every write (ARCH 2.4, 9.2, GAP medium #10).
    #[cfg(unix)]
    blob_impl
        .check_single_filesystem()
        .map_err(|e| format!("single-filesystem check failed: {e}"))?;

    let blob_local = Arc::new(blob_impl);
    let blob: Arc<dyn BlobStore> = blob_local.clone();

    // Keep the concrete `SystemCrypto` (the replication target unsealing needs the concrete type,
    // `seal_target`/`open_target` take `&SystemCrypto`) as well as the `dyn Crypto` view the rest
    // of the stack uses.
    let system_crypto = Arc::new(build_crypto(cfg)?);
    // The durable id→hash binding and retire gate are a precondition for using this crypto at all.
    // Run them immediately after construction, before root bootstrap, compatibility migrations, or
    // any other path can seal a secret. The two-phase helper reads every shard before writing one.
    initialize_key_state(&store, &system_crypto, cfg).await?;
    let crypto: Arc<dyn Crypto> = system_crypto.clone();
    let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());

    // The authentication cache (ARCH 30): credential + parsed-policy memoization keyed by
    // access-key-id / user-id, sharing the metadata cache's user-mutation epoch so a
    // create/update/deactivate/set-policy drops every cached entry immediately. The TTL is a
    // staleness backstop; `auth_cache_ttl_secs == 0` disables it.
    let auth_cache = Arc::new(cairn_auth::AuthCache::new(
        std::time::Duration::from_secs(cfg.auth_cache_ttl_secs),
        meta_cache.auth_epoch_handle(),
    ));
    // Build the chain once and keep both the concrete `Arc<AuthChain>` (for `authenticate_sts`) and
    // the `dyn Authenticator` view the rest of the stack uses.
    let auth_chain = Arc::new(AuthChain::new(
        meta.clone(),
        crypto.clone(),
        clock.clone(),
        auth_cache,
        cfg.dev_auth,
    ));
    let auth: Arc<dyn Authenticator> = auth_chain.clone();
    let authz: Arc<dyn AuthorizationEngine> = Arc::new(cairn_authz::PolicyEngine);
    let replication_notify = Arc::new(tokio::sync::Notify::new());
    let import_notify = Arc::new(tokio::sync::Notify::new());
    let multipart_claim_recovery = Arc::new(
        crate::multipart_claim_recovery::MultipartClaimRecoveryQueue::new(cfg.concurrency_limit),
    );
    // Ordinary object acknowledgements fold their index row asynchronously; reads and every key
    // mutation drain this bounded overlay first. The control plane shares it so console operations
    // that page or delete object rows see the same view.
    let overlay = cairn_protocol::Overlay::start(meta.clone(), 8192usize);
    let write_fence = Arc::new(cairn_types::WriteFence::new());
    let s3 = S3Service::new(
        meta.clone(),
        blob.clone(),
        authz,
        clock.clone(),
        crypto.clone(),
        cfg.region.clone(),
        cfg.max_object_size,
    )
    .with_encrypt_at_rest(cfg.encrypt_at_rest)
    .with_multipart_limits(cfg.multipart_limits())
    .with_archive_target(archive.as_ref().map(|a| a.target.clone()))
    .with_key_provider(Arc::new(cairn_protocol::LocalRingProvider::new(
        crypto.clone(),
        cfg.parse_kms_key_ids(),
    )))
    .with_replication_wake({
        let n = replication_notify.clone();
        Arc::new(move || n.notify_one())
    })
    .with_storage_runtime(cairn_protocol::StorageWriteRuntime::new(
        storage_generation.clone(),
        storage_lifetime.clone(),
        multipart_claim_recovery.admission_callback(),
        multipart_claim_recovery.callback(),
    ))
    // Ordinary object acknowledgements fold their index row asynchronously; reads and every key
    // mutation drain this bounded overlay first.
    .with_overlay(Arc::clone(&overlay))
    .with_write_fence(Arc::clone(&write_fence));
    let update_status = Arc::new(std::sync::RwLock::new(
        cairn_control::UpdateStatus::default(),
    ));
    let environment_oidc = cfg.oidc_environment().map_err(|error| error.to_string())?;
    let private_oidc_issuer = cfg
        .private_oidc_issuer()
        .map_err(|error| error.to_string())?;
    let oidc = crate::oidc::Runtime::new(
        cfg.allow_internal_endpoints,
        environment_oidc.is_some(),
        private_oidc_issuer,
    )
    .ok_or_else(|| "could not initialize OIDC session entropy".to_owned())?;
    let environment_oidc = if let Some(settings) = environment_oidc {
        let client_secret_sealed = cfg
            .oidc_client_secret
            .as_ref()
            .filter(|secret| !secret.is_empty())
            .map(|secret| crypto.seal(secret.expose_secret().as_bytes()))
            .transpose()
            .map_err(|_| "could not seal environment OIDC client secret".to_owned())?
            .map(|secret| secret.ciphertext);
        // A restart with environment authority invalidates old sessions, including sessions
        // created under a previously effective database configuration.
        meta.submit(cairn_types::Mutation::RevokeOidcSessions)
            .await
            .map_err(|error| error.to_string())?;
        Some(cairn_types::meta::OidcConfigRecord {
            settings,
            client_secret_sealed,
            ..Default::default()
        })
    } else {
        None
    };
    let control = cairn_control::ControlService::new(
        meta.clone(),
        blob.clone(),
        crypto.clone(),
        clock.clone(),
        cairn_control::SystemInfo {
            // The build-injected release/dev version (see `build.rs::emit_version`), so `GET /system`
            // and the console footer report the same string as `cairn --version`.
            version: crate::CAIRN_VERSION.to_owned(),
            api_addr: cfg.api_addr.to_string(),
            console_addr: cfg.console_addr.clone(),
            api_public_url: cfg.api_public_url.clone(),
            console_public_url: cfg.console_public_url.clone(),
            tls: cfg.tls_enabled(),
            data_dir: cfg.data_dir.clone(),
            started_at: std::time::Instant::now(),
            update_status: update_status.clone(),
        },
    )
    .with_oidc(cairn_control::oidc::OidcControl {
        environment: environment_oidc,
        probe: oidc.provider.clone(),
    })
    .with_replication_wake({
        let n = replication_notify.clone();
        Arc::new(move || n.notify_one())
    })
    .with_root_access_key(cfg.root_access_key.clone())
    .with_allow_internal_endpoints(cfg.allow_internal_endpoints)
    .with_import_timeouts(cfg.import_timeouts())
    .with_import_wake({
        let n = import_notify.clone();
        Arc::new(move || n.notify_one())
    })
    .with_write_fence(write_fence)
    .with_pending_write_drain(overlay.clone());

    // Ensure the root administrator exists so the deployment is usable immediately: the same access
    // key + secret log into the web console, authenticate the management API, and sign S3 requests.
    ensure_root_admin(&meta, &crypto, &clock, cfg).await?;

    // Older releases stored notification HMAC keys as plaintext JSON. Seal those values through the
    // ordinary writer before any listener binds, on every metadata backend and even when periodic
    // key rewrap is disabled. Fail startup rather than knowingly serve with database-readable keys.
    let migrated_webhooks =
        crate::key_rewrap::migrate_legacy_webhook_secrets(&*meta, &*crypto).await?;
    if migrated_webhooks > 0 {
        tracing::info!(
            buckets = migrated_webhooks,
            "sealed legacy webhook signing secrets during startup"
        );
    }

    recover_storage_intents(
        &*meta,
        &*blob,
        &storage_generation,
        storage_lifetime.clone(),
    )
    .await?;

    // Completion ownership is process-local: no request survives a restart. Restore every
    // transient `completing` claim before reconciliation or listener bind so the durable session
    // and its parts remain retryable instead of being stranded forever. This global mutation fans
    // out across all metadata shards and is idempotent.
    recover_orphaned_multipart_claims(&*meta).await?;

    // Startup reconciliation reclaims orphaned blobs from any crash window before serving. The
    // oracle is taken by `&dyn ReconcileOracle`, so the boxed oracle is borrowed via `as_ref`.
    // No request is in flight yet (the listener is not bound), so a crash-orphan is unambiguous —
    // reclaim it immediately (margin 0); the safety margin only matters for a reconcile that races
    // live PUTs, which startup never does.
    let report = require_startup_reconciliation(
        blob.reconcile(
            oracle.as_ref(),
            ReconcileOpts {
                staging_safety_margin_secs: 0,
                ..ReconcileOpts::default()
            },
            maintenance_lease(&storage_generation, storage_lifetime.clone()),
        )
        .await,
    )?;
    tracing::info!(
        orphans = report.orphans_reclaimed,
        scanned = report.blobs_scanned,
        "startup reconciliation complete"
    );
    recover_multipart_staging_accounting(&*meta).await?;
    drain_exclusive_storage_cleanup(
        &*meta,
        &*blob,
        &storage_generation,
        storage_lifetime.clone(),
    )
    .await?;

    // Replication crash-recovery: release any `claimed` outbox entries left leased by a worker that
    // crashed mid-ship. A freshly-started process has no live workers, so every claimed row is an
    // orphan — reclaim them to `pending` now so they re-ship immediately, instead of waiting out the
    // 300s claim lease. Runs before the listener binds and the workers start, so it never races a
    // live claim. Failure is fatal: a sharded fan-out can recover early shards before a later shard
    // errors, and only a startup retry can safely complete that idempotent partial recovery.
    recover_orphaned_replication_claims(&*meta).await?;

    Ok(AppStack {
        s3,
        control,
        oidc,
        archive,
        overlay: Some(overlay),
        update_status,
        auth,
        auth_chain,
        sts_enabled: cfg.sts_enabled,
        meta,
        meta_cache,
        crypto: system_crypto,
        replication_notify,
        import_notify,
        multipart_claim_recovery,
        storage_generation,
        storage_lifetime,
        sse_tickets: crate::sse::SseTicketStore::default(),
        blob,
        blob_local,
        oracle,
        store,
        s3_domain: cfg.s3_domain.clone(),
        region: cfg.region.clone(),
        allow_internal_endpoints: cfg.allow_internal_endpoints,
        replication_allow_plaintext_sse_over_http: cfg.replication_allow_plaintext_sse_over_http,
        endpoints: crate::endpoints::Endpoints {
            api_addr: cfg.api_addr,
            console_addr: cfg.console_listen_addr().map_err(|e| e.to_string())?,
            api_public_url: cfg
                .api_public_url
                .as_deref()
                .and_then(crate::endpoints::Origin::parse),
            console_public_url: cfg
                .console_public_url
                .as_deref()
                .and_then(crate::endpoints::Origin::parse),
        },
        request_metrics: Arc::new(crate::metrics_agg::RequestMetricsAgg::new(
            cfg.request_metrics_bucket_secs,
        )),
    })
}

pub(crate) async fn begin_storage_generation(
    meta: &dyn MetadataStore,
) -> Result<cairn_types::storage::StorageToken, String> {
    require_unheld_storage(meta).await?;
    let generation = cairn_types::storage::StorageToken::generate();
    match meta
        .submit(cairn_types::Mutation::BeginStorageGeneration {
            generation: generation.clone(),
        })
        .await
        .map_err(|error| format!("begin storage generation: {error}"))?
    {
        cairn_types::MutationOutcome::Ack => Ok(generation),
        _ => Err("unexpected storage generation acknowledgement".into()),
    }
}

/// Incomplete coverage alone still permits the ordinary full scan. A durable accounting hold
/// instead requires the explicit baseline path, before generation changes or physical recovery.
pub(crate) async fn require_unheld_storage(meta: &dyn MetadataStore) -> Result<(), String> {
    let states = meta
        .storage_baseline_states()
        .await
        .map_err(|error| format!("read storage baseline state: {error}"))?;
    if states.is_empty() {
        return Err("storage baseline state is missing".into());
    }
    if states.iter().any(|state| state.legacy_accounting_hold) {
        return Err(
            "storage baseline is held; resume with cairn storage-baseline <empty-backup-dir>"
                .into(),
        );
    }
    Ok(())
}

pub(crate) async fn require_baseline_ownership(
    meta: &dyn MetadataStore,
    token: &cairn_types::storage_baseline::StorageBaselineToken,
) -> Result<(), String> {
    let states = meta
        .storage_baseline_states()
        .await
        .map_err(|error| format!("read held storage baseline state: {error}"))?;
    if states.is_empty() || states.iter().any(|state| !state.matches(token)) {
        return Err("storage baseline does not own every metadata database".into());
    }
    Ok(())
}

/// The baseline has classified the complete namespace before resolving copied intents. This
/// converts their exact ownership to debt without invoking ordinary reconciliation or release.
pub(crate) async fn recover_baseline_storage(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    token: &cairn_types::storage_baseline::StorageBaselineToken,
    lifetime: Arc<dyn Send + Sync>,
) -> Result<(), String> {
    require_baseline_ownership(meta, token).await?;
    recover_storage_intents(meta, blob, &token.generation, lifetime).await?;
    recover_orphaned_multipart_claims(meta).await
}

pub(crate) async fn drain_baseline_storage_cleanup(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    token: &cairn_types::storage_baseline::StorageBaselineToken,
    lifetime: Arc<dyn Send + Sync>,
) -> Result<(), String> {
    require_baseline_ownership(meta, token).await?;
    drain_storage_cleanup(meta, blob, &token.generation, lifetime).await
}

/// Offline commands and startup share the same generation, kernel-quiescence and claim recovery.
/// The caller retains its actual exclusive node guard through every dependent maintenance job.
pub(crate) async fn recover_exclusive_storage(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    lifetime: Arc<dyn Send + Sync>,
) -> Result<cairn_types::storage::StorageToken, String> {
    let generation = begin_storage_generation(meta).await?;
    recover_storage_intents(meta, blob, &generation, lifetime).await?;
    recover_orphaned_multipart_claims(meta).await?;
    Ok(generation)
}

pub(crate) async fn finish_exclusive_storage_scan(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    generation: &cairn_types::storage::StorageToken,
    lifetime: Arc<dyn Send + Sync>,
) -> Result<(), String> {
    require_unheld_storage(meta).await?;
    recover_multipart_staging_accounting(meta).await?;
    drain_exclusive_storage_cleanup(meta, blob, generation, lifetime).await
}

pub(crate) async fn drain_exclusive_storage_cleanup(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    generation: &cairn_types::storage::StorageToken,
    lifetime: Arc<dyn Send + Sync>,
) -> Result<(), String> {
    require_unheld_storage(meta).await?;
    drain_storage_cleanup(meta, blob, generation, lifetime).await
}

async fn drain_storage_cleanup(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    generation: &cairn_types::storage::StorageToken,
    lifetime: Arc<dyn Send + Sync>,
) -> Result<(), String> {
    loop {
        let batch = crate::multipart_claim_recovery::drain_storage_cleanup(
            meta,
            blob,
            generation,
            lifetime.clone(),
            128,
        )
        .await?;
        if batch.claimed != batch.retired {
            return Err(
                "exclusive storage cleanup did not durably retire every claimed path".into(),
            );
        }
        if batch.claimed == 0 {
            return Ok(());
        }
    }
}

/// A maintenance operation uses the same physical ownership primitive while exclusive node
/// ownership excludes serving requests. The generation is already committed by the caller.
pub(crate) fn maintenance_lease(
    generation: &cairn_types::storage::StorageToken,
    lifetime: Arc<dyn Send + Sync>,
) -> cairn_types::storage::io::StorageIoLease {
    cairn_types::storage::io::StorageIoWatch::new(
        cairn_types::storage::StorageToken::generate(),
        generation.clone(),
        lifetime,
    )
    .1
}

async fn recover_storage_intents(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    generation: &cairn_types::storage::StorageToken,
    lifetime: Arc<dyn Send + Sync>,
) -> Result<(), String> {
    use cairn_types::storage::StorageMutation;
    use cairn_types::storage::io::StorageIoWatch;
    loop {
        let cairn_types::MutationOutcome::StorageIntentBatch(plans) = meta
            .submit(cairn_types::Mutation::ListStorageIntents {
                generation: generation.clone(),
                limit: 128,
            })
            .await
            .map_err(|error| format!("list prior storage ownership: {error}"))?
        else {
            return Err("unexpected prior storage ownership page".into());
        };
        if plans.is_empty() {
            return Ok(());
        }
        for plan in plans {
            // The exclusive node guard excludes old namespace threads. A separate probe of each
            // exact data-file lock also excludes kernel work which can outlive its process.
            let (mut watch, lease) = StorageIoWatch::new(
                plan.attempt.clone(),
                plan.generation.clone(),
                lifetime.clone(),
            );
            blob.confirm_storage_quiescence(&plan, lease)
                .await
                .map_err(|error| format!("prior storage I/O is not quiescent: {error}"))?;
            let quiescence = watch.quiescent().await;
            match meta
                .submit(cairn_types::Mutation::Storage {
                    bucket: plan.bucket,
                    operation: StorageMutation::ResolveRecovered {
                        current_generation: generation.clone(),
                        quiescence,
                    },
                })
                .await
                .map_err(|error| format!("resolve prior storage ownership: {error}"))?
            {
                cairn_types::MutationOutcome::StorageUpdated { applied: true } => {}
                _ => return Err("prior storage ownership lost its recovery generation".into()),
            }
        }
    }
}

async fn recover_orphaned_multipart_claims(meta: &dyn MetadataStore) -> Result<(), String> {
    meta.submit(cairn_types::meta::Mutation::RecoverMultipartClaims)
        .await
        .map_err(|error| format!("recover orphaned multipart completion claims: {error}"))?;
    tracing::info!("orphaned multipart completion claims recovered");
    Ok(())
}

async fn recover_multipart_staging_accounting(meta: &dyn MetadataStore) -> Result<(), String> {
    let mut released = 0u64;
    loop {
        match meta
            .submit(cairn_types::meta::Mutation::RecoverMultipartStagingAccounting { limit: 1_000 })
            .await
            .map_err(|error| format!("recover multipart staging accounting: {error}"))?
        {
            cairn_types::meta::MutationOutcome::MultipartAccountingReleased(0) => break,
            cairn_types::meta::MutationOutcome::MultipartAccountingReleased(count) => {
                released += count;
            }
            outcome => {
                return Err(format!(
                    "recover multipart staging accounting returned unexpected outcome: {outcome:?}"
                ));
            }
        }
    }
    if released > 0 {
        tracing::info!(
            released,
            "released crash-orphaned multipart staging accounting"
        );
    }
    Ok(())
}

async fn recover_orphaned_replication_claims(meta: &dyn MetadataStore) -> Result<(), String> {
    meta.submit(cairn_types::meta::Mutation::RecoverClaimedReplication)
        .await
        .map_err(|error| format!("recover orphaned replication claims: {error}"))?;
    tracing::info!("orphaned replication claims recovered");
    Ok(())
}

/// Convert the pre-bind reconciliation result into the stack-construction contract.
///
/// Serving with unresolved metadata/blob divergence violates ARCH 8, so every reconciliation
/// failure is fatal. Keeping this mapping in a small pure seam makes the startup behavior directly
/// testable without weakening the filesystem-only blob boundary with a production fault injector.
fn require_startup_reconciliation(
    result: Result<cairn_types::blob::ReconcileReport, cairn_types::error::BlobError>,
) -> Result<cairn_types::blob::ReconcileReport, String> {
    let report = result.map_err(|error| format!("startup reconciliation failed: {error}"))?;
    if report.errors > 0 {
        return Err(format!(
            "startup reconciliation failed: {} filesystem reclamation operation(s) failed",
            report.errors
        ));
    }
    Ok(report)
}

#[cfg(test)]
mod multipart_recovery_tests {
    use super::recover_orphaned_multipart_claims;
    use cairn_types::id::{BucketName, MultipartClaimToken, ObjectKey, UploadId, UserId};
    use cairn_types::meta::{
        ClaimOutcome, MultipartSession, MultipartStatus, Mutation, MutationOutcome,
    };
    use cairn_types::testing::InMemoryMetadataStore;
    use cairn_types::time::Timestamp;
    use cairn_types::traits::MetadataStore;

    #[tokio::test]
    async fn pre_bind_recovery_restores_an_orphaned_completion_claim() {
        let store = InMemoryMetadataStore::new();
        let upload_id = UploadId::from_string("restart-recovery".to_owned());
        store
            .submit(Mutation::CreateMultipart {
                session: Box::new(MultipartSession {
                    upload_id: upload_id.clone(),
                    bucket: BucketName::parse("recovery-bucket").unwrap(),
                    key: ObjectKey::parse("large-object").unwrap(),
                    content_type: "application/octet-stream".to_owned(),
                    content_disposition: None,
                    status: MultipartStatus::Active,
                    owner_id: UserId("owner".to_owned()),
                    initiated_by: UserId("owner".to_owned()),
                    intended_acl: None,
                    replica_intent: None,
                    user_metadata: Vec::new(),
                    initial_tags: Vec::new(),
                    lock_intent: cairn_types::ExplicitObjectLockIntent::default(),
                    sse_requested: false,
                    encrypt_parts: false,
                    sse_kms_requested: false,
                    sse_kms_key_id: None,
                    sse_bucket_key_enabled: false,
                    created_at: Timestamp(1),
                    updated_at: Timestamp(1),
                }),
                limits: cairn_types::meta::MultipartLimits::default(),
            })
            .await
            .unwrap();
        assert!(matches!(
            store
                .submit(Mutation::ClaimMultipart {
                    upload_id: upload_id.clone(),
                    claim_token: MultipartClaimToken::generate(),
                })
                .await
                .unwrap(),
            MutationOutcome::MultipartClaim(ClaimOutcome::Claimed(_))
        ));

        recover_orphaned_multipart_claims(&store).await.unwrap();
        assert_eq!(
            store
                .get_multipart(&upload_id)
                .await
                .unwrap()
                .expect("session survives recovery")
                .status,
            MultipartStatus::Active
        );
        assert!(matches!(
            store
                .submit(Mutation::ClaimMultipart {
                    upload_id,
                    claim_token: MultipartClaimToken::generate(),
                })
                .await
                .unwrap(),
            MutationOutcome::MultipartClaim(ClaimOutcome::Claimed(_))
        ));
    }
}

#[cfg(test)]
mod reconciliation_tests {
    use super::require_startup_reconciliation;
    use cairn_types::blob::ReconcileReport;
    use cairn_types::error::BlobError;

    #[test]
    fn failed_blob_walk_is_fatal_before_listener_bind() {
        let error =
            require_startup_reconciliation(Err(BlobError::Io("sentinel walk failure".to_owned())))
                .expect_err("startup must not continue after reconciliation failure");

        assert!(error.contains("startup reconciliation failed"));
        assert!(error.contains("sentinel walk failure"));
    }

    #[test]
    fn successful_reconciliation_report_is_preserved() {
        let report = ReconcileReport {
            blobs_scanned: 7,
            orphans_reclaimed: 2,
            ..ReconcileReport::default()
        };

        assert_eq!(
            require_startup_reconciliation(Ok(report.clone())).unwrap(),
            report
        );
    }

    #[test]
    fn partial_reclamation_failure_is_fatal_before_accounting_recovery() {
        let report = ReconcileReport {
            blobs_scanned: 7,
            orphans_reclaimed: 2,
            errors: 1,
            ..ReconcileReport::default()
        };

        let error = require_startup_reconciliation(Ok(report))
            .expect_err("accounting must remain charged when a filesystem unlink failed");
        assert!(error.contains("startup reconciliation failed"));
        assert!(error.contains("1 filesystem reclamation operation"));
    }
}

/// Ensure an active administrator with the configured root access key exists, so the server is
/// usable out of the box. The same `CAIRN_ROOT_ACCESS_KEY` / `CAIRN_ROOT_SECRET_KEY` pair is valid
/// for the web console login, the management API (as a Bearer token `access.secret`), and the S3 API
/// (SigV4 — the access key is registered as the SigV4 key id too). Idempotent: created when absent,
/// secret/role refreshed when the env changed, left untouched when already in sync.
pub(crate) async fn ensure_root_admin(
    meta: &Arc<dyn MetadataStore>,
    crypto: &Arc<dyn Crypto>,
    clock: &Arc<dyn Clock>,
    cfg: &Config,
) -> Result<(), String> {
    use cairn_types::auth::Role;
    use cairn_types::id::UserId;
    use cairn_types::meta::{Mutation, User, UserRecord};

    let akid = cfg.root_access_key.clone();
    let want_hash = cairn_auth::hash_bearer_secret(&cfg.root_secret_key);

    let existing = meta
        .user_by_bearer_key(&akid)
        .await
        .map_err(|e| format!("root admin lookup: {e}"))?;

    // Already present, active, admin, and the secret matches the env — nothing to do.
    if let Some(ub) = &existing
        && ub.user.is_active
        && ub.user.role == Role::Administrator
        && ub.secret_hash == want_hash
    {
        return Ok(());
    }

    let now = clock.now();
    let sealed = crypto
        .seal(cfg.root_secret_key.as_bytes())
        .map_err(|e| format!("seal root secret: {e}"))?;
    let id = existing
        .as_ref()
        .map(|u| u.user.id.clone())
        .unwrap_or_else(UserId::generate);
    // Preserve the original creation time when re-affirming an existing root (e.g. a secret/role
    // refresh on restart); only a brand-new root is stamped `now`. `created_at` means "when created",
    // not "when last touched" — `updated_at` carries that.
    let created_at = existing.as_ref().map_or(now, |u| u.user.created_at);
    let record = UserRecord {
        user: User {
            id,
            display_name: "root".to_owned(),
            access_key_id: akid.clone(),
            sigv4_access_key_id: Some(akid.clone()),
            role: Role::Administrator,
            is_active: true,
            quota_bytes: None,
            created_at,
            updated_at: now,
        },
        bearer_secret_hash: want_hash,
        // CRK1 envelope (audit #29): the nonce is inside the ciphertext; store NULL nonce.
        sigv4_secret_ciphertext: Some(sealed.ciphertext),
        sigv4_secret_nonce: None,
    };
    let mutation = if existing.is_some() {
        Mutation::UpdateUser(Box::new(record))
    } else {
        Mutation::CreateUser(Box::new(record))
    };
    meta.submit(mutation)
        .await
        .map_err(|e| format!("seed root admin: {e}"))?;

    if cfg.root_access_key == "cairn" && cfg.root_secret_key == "cairnadmin" {
        tracing::warn!(
            access_key = %akid,
            "using DEFAULT root admin credentials (cairn / cairnadmin) — set CAIRN_ROOT_ACCESS_KEY \
             and CAIRN_ROOT_SECRET_KEY to secure this deployment"
        );
    } else {
        tracing::info!(access_key = %akid, "root administrator ensured");
    }
    Ok(())
}

#[cfg(test)]
mod retire_gate_tests {
    use super::{retire_gate_unsafe_ids, ring_for_state, validate_key_gate_reads};
    use crate::config::Config;
    use cairn_meta::KeyRingStateRow;
    use cairn_types::MetaError;
    use std::collections::HashSet;

    fn ids(xs: &[u16]) -> HashSet<u16> {
        xs.iter().copied().collect()
    }

    #[test]
    fn flags_only_unswept_removed_keys() {
        // Removed id=1 with NO re-wrap (min_done=0) under active 2 -> unsafe (the P4 brick case).
        assert_eq!(retire_gate_unsafe_ids(&[1, 2], &ids(&[2]), 2, 0), vec![1]);
        // Removed id=1 but re-wrap completed to id=2 -> safe to retire (the legitimate P3 flow).
        assert!(retire_gate_unsafe_ids(&[1, 2], &ids(&[2]), 2, 2).is_empty());
        // Multi-rotation: id=1 long-removed and swept to 2; now active=3 mid-pass -> still safe
        // (no false refusal just because the new rotation has not finished).
        assert!(retire_gate_unsafe_ids(&[1, 2, 3], &ids(&[2, 3]), 3, 2).is_empty());
        // Dangerous: active=3 but data only swept to 2, and id=2 (which still holds data) removed.
        assert_eq!(
            retire_gate_unsafe_ids(&[1, 2, 3], &ids(&[1, 3]), 3, 2),
            vec![2]
        );
        // A previously-highest id removed while the new active id is lower is unsafe: data sealed
        // under id 3 was never re-wrapped off it, so startup must fail closed until it is restored.
        assert_eq!(
            retire_gate_unsafe_ids(&[1, 2, 3], &ids(&[1, 2]), 2, 0),
            vec![3]
        );
        assert_eq!(
            retire_gate_unsafe_ids(&[1, 2, 3], &ids(&[1, 2]), 2, 3),
            vec![3]
        );
        // Id 3 is only safe when a completed pass under a strictly higher id moved data off it.
        assert!(retire_gate_unsafe_ids(&[1, 2, 3], &ids(&[1, 2]), 2, 4).is_empty());
        // No keys removed (every recorded id still in the ring) -> always safe.
        assert!(retire_gate_unsafe_ids(&[1, 2], &ids(&[1, 2]), 2, 0).is_empty());
    }

    fn state(id: u16, hash: &str) -> KeyRingStateRow {
        KeyRingStateRow {
            id,
            key_hash: hash.to_owned(),
            is_active: true,
            sealed_count: 0,
            created_at: 1,
        }
    }

    #[test]
    fn configured_key_identity_uses_the_full_sha256() {
        let ring = ring_for_state(&Config::default()).expect("development key is valid");
        assert_eq!(ring.len(), 1);
        assert_eq!(
            ring[0].1, "66687aadf862bd776c8fc18b8e9f8e20089714856ee233b3902a591d0d5f2925",
            "the durable identity must retain all 256 SHA-256 bits"
        );
    }

    #[test]
    fn same_id_replacement_is_rejected_before_binding() {
        let configured = "11".repeat(32);
        let durable = "22".repeat(32);
        let err = validate_key_gate_reads(
            2,
            &[(7, configured, true)],
            &ids(&[7]),
            7,
            Ok(vec![state(7, &durable)]),
            Ok(Vec::new()),
        )
        .expect_err("same-id replacement must fail closed");
        assert!(err.contains("key id 7"));
        assert!(err.contains("same-id replacement"));
    }

    #[test]
    fn every_gate_read_error_is_fatal() {
        let full_hash = "11".repeat(32);
        let ring = [(7, full_hash.clone(), true)];
        let state_err = validate_key_gate_reads(
            0,
            &ring,
            &ids(&[7]),
            7,
            Err(MetaError::Engine("injected state read failure".to_owned())),
            Ok(Vec::new()),
        )
        .expect_err("key-state read failure must refuse startup");
        assert!(state_err.contains("read key_ring_state"));

        let progress_err = validate_key_gate_reads(
            1,
            &ring,
            &ids(&[7]),
            7,
            Ok(vec![state(7, &full_hash)]),
            Err(MetaError::Engine(
                "injected progress read failure".to_owned(),
            )),
        )
        .expect_err("re-wrap progress read failure must refuse startup");
        assert!(progress_err.contains("read rewrap_progress"));
    }

    #[test]
    fn removed_previously_highest_key_id_blocks_preflight() {
        let full_hash = "11".repeat(32);
        let ring = [(1, full_hash.clone(), false), (2, full_hash.clone(), true)];
        // Ring was [1,2,3] before restart; id 3 (previously highest/active) is now removed.
        let states = || {
            Ok(vec![
                state(1, &full_hash),
                state(2, &full_hash),
                state(3, &full_hash),
            ])
        };
        let progress = |done: u16| {
            Ok(cairn_server_streams()
                .iter()
                .map(|stream| ((*stream).to_owned(), done))
                .collect::<Vec<_>>())
        };
        for done in [0, 3] {
            let err = validate_key_gate_reads(0, &ring, &ids(&[1, 2]), 2, states(), progress(done))
                .expect_err(
                    "removed id 3 has no strictly higher completed rewrap (min_done <= id)",
                );
            assert!(err.contains("id(s) [3]"), "{err}");
        }
        // Only a completed pass under a strictly higher active id proves data moved off id 3.
        validate_key_gate_reads(0, &ring, &ids(&[1, 2]), 2, states(), progress(4))
            .expect("min_done > 3 makes the removed id retire-safe");
    }

    fn cairn_server_streams() -> Vec<&'static str> {
        crate::key_rewrap::SEALED_SECRET_STREAMS
            .iter()
            .map(|stream| stream.name())
            .collect()
    }

    #[test]
    fn partial_shard_legacy_upgrade_is_safe_to_retry() {
        let full_hash = format!("deadbeef{}", "11".repeat(28));
        let ring = [(7, full_hash.clone(), true)];
        for (shard, stored) in [(0, full_hash.as_str()), (1, "deadbeef")] {
            validate_key_gate_reads(
                shard,
                &ring,
                &ids(&[7]),
                7,
                Ok(vec![state(7, stored)]),
                Ok(Vec::new()),
            )
            .expect("both an already-upgraded shard and its matching legacy peer must preflight");
        }
    }
}

#[cfg(test)]
mod key_preflight_tests {
    use super::{build_crypto, initialize_key_state, preflight_key_state, ring_for_state};
    use crate::config::Config;
    use rusqlite::{Connection, OpenFlags, types::Value};
    use std::{path::Path, sync::Arc};

    fn ring_config(keys: &[(u16, u8)]) -> Config {
        Config {
            master_key_ring: Some(
                serde_json::to_string(
                    &keys
                        .iter()
                        .map(|(id, byte)| {
                            serde_json::json!({"id": id, "key": hex::encode([*byte; 32])})
                        })
                        .collect::<Vec<_>>(),
                )
                .unwrap()
                .into(),
            ),
            ..Config::default()
        }
    }

    type TableRows = Vec<Vec<Value>>;

    fn key_tables(path: &Path) -> [TableRows; 2] {
        let connection =
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        [
            "SELECT * FROM key_ring_state ORDER BY id",
            "SELECT * FROM rewrap_progress ORDER BY stream",
        ]
        .map(|sql| {
            let mut statement = connection.prepare(sql).unwrap();
            let columns = statement.column_count();
            statement
                .query_map([], |row| (0..columns).map(|index| row.get(index)).collect())
                .unwrap()
                .collect::<rusqlite::Result<TableRows>>()
                .unwrap()
        })
    }

    #[tokio::test]
    async fn preflight_preserves_legacy_bindings_progress_and_counters() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("staged.db");
        let cfg = ring_config(&[(1, 1), (2, 2)]);
        let store = cairn_meta::open(&path, &Default::default()).unwrap();
        let mut prior_ring = ring_for_state(&cfg).unwrap();
        for (id, _, active) in &mut prior_ring {
            *active = *id == 1;
        }
        store.key_ring_apply_config(prior_ring, 11).await.unwrap();
        store.key_ring_sync_seal_count(2, 73).await.unwrap();
        store
            .rewrap_set_progress("users".into(), Some("cursor".into()), 5, 1, 31)
            .await
            .unwrap();
        store.checkpoint_and_close().await.unwrap();
        // Represent an existing legacy snapshot before opening its sole Writer.
        let connection = Connection::open(&path).unwrap();
        connection
            .execute(
                "UPDATE key_ring_state SET key_hash=substr(key_hash, 1, 8) WHERE id=1",
                [],
            )
            .unwrap();
        drop(connection);

        let store = cairn_meta::open(&path, &Default::default()).unwrap();
        let crypto = build_crypto(&cfg).unwrap();
        let before = key_tables(&path);
        preflight_key_state(&[&store], &crypto, &cfg).await.unwrap();
        assert_eq!(key_tables(&path), before);
        assert_eq!(
            crypto.seal_count(),
            0,
            "preflight must not prime the counter"
        );

        let store = Arc::new(store);
        initialize_key_state(std::slice::from_ref(&store), &crypto, &cfg)
            .await
            .unwrap();
        let states = store.key_ring_states().await.unwrap();
        assert_eq!(states[0].key_hash, ring_for_state(&cfg).unwrap()[0].1);
        assert!(!states[0].is_active);
        assert!(states[1].is_active);
        assert_eq!(states[0].created_at, 11);
        assert_eq!(states[1].created_at, 11);
        assert_eq!(states[1].sealed_count, 73);
        assert_eq!(crypto.seal_count(), 73);
        assert_eq!(key_tables(&path)[1], before[1]);
    }

    #[tokio::test]
    async fn preflight_accepts_absent_legacy_state_without_seeding_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("staged.db");
        let store = cairn_meta::open(&path, &Default::default()).unwrap();
        let cfg = ring_config(&[(1, 1)]);
        let crypto = build_crypto(&cfg).unwrap();
        let before = key_tables(&path);
        preflight_key_state(&[&store], &crypto, &cfg).await.unwrap();
        assert_eq!(key_tables(&path), before);
        assert!(store.key_ring_states().await.unwrap().is_empty());
        assert_eq!(crypto.seal_count(), 0);
    }

    #[tokio::test]
    async fn preflight_rejects_wrong_or_missing_required_keys_without_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("staged.db");
        let store = cairn_meta::open(&path, &Default::default()).unwrap();
        store
            .key_ring_apply_config(ring_for_state(&ring_config(&[(1, 1)])).unwrap(), 11)
            .await
            .unwrap();
        store.key_ring_sync_seal_count(1, 73).await.unwrap();
        let before = key_tables(&path);
        for (cfg, expected) in [
            (ring_config(&[(1, 2)]), "same-id replacement"),
            (ring_config(&[(2, 2)]), "retire-gate"),
            (Config::default(), "same-id replacement"),
        ] {
            let crypto = build_crypto(&cfg).unwrap();
            let error = preflight_key_state(&[&store], &crypto, &cfg)
                .await
                .expect_err("a recorded key cannot be replaced or prematurely retired");
            assert!(error.contains(expected), "{error}");
            assert_eq!(key_tables(&path), before);
            assert_eq!(crypto.seal_count(), 0);
        }
    }

    #[tokio::test]
    async fn later_shard_key_failure_prevents_earlier_shard_initialization() {
        let first = Arc::new(cairn_meta::open_in_memory().unwrap());
        let second = Arc::new(cairn_meta::open_in_memory().unwrap());
        second
            .key_ring_apply_config(ring_for_state(&ring_config(&[(1, 1)])).unwrap(), 11)
            .await
            .unwrap();
        let cfg = ring_config(&[(1, 2)]);
        let crypto = build_crypto(&cfg).unwrap();
        let error = initialize_key_state(&[first.clone(), second], &crypto, &cfg)
            .await
            .expect_err("all shards must preflight before any binding write");
        assert!(error.contains("shard 1"), "{error}");
        assert!(first.key_ring_states().await.unwrap().is_empty());
        assert_eq!(crypto.seal_count(), 0);
    }
}

#[cfg(test)]
mod sharding_tests {
    use super::*;
    use cairn_types::authz::OwnershipMode;
    use cairn_types::bucket::{Bucket, VersioningState};
    use cairn_types::meta::{OutboxEntry, ReplicationOp, ReplicationStatus};
    use cairn_types::{BucketName, Mutation, ObjectKey, Timestamp, UserId, VersionId};

    fn bucket(name: &str) -> Mutation {
        Mutation::CreateBucket(Box::new(Bucket {
            name: BucketName::parse(name).unwrap(),
            owner_id: UserId("o".to_owned()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".to_owned(),
            compression: None,
        }))
    }

    #[tokio::test]
    async fn incompatible_later_shard_prevents_earlier_shard_mutations() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            data_dir: dir.path().to_path_buf(),
            db_path: dir.path().join("meta.db"),
            meta_shards: 2,
            ..Config::default()
        };
        for index in 0..2 {
            let path = super::shard_db_path(&cfg.db_path, index);
            let connection = rusqlite::Connection::open(&path).unwrap();
            connection.execute_batch("CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at INTEGER NOT NULL);").unwrap();
            if index == 1 {
                connection
                    .execute(
                        "INSERT INTO schema_migrations VALUES (9999, 'future', 0)",
                        [],
                    )
                    .unwrap();
            }
        }
        let before = std::fs::read(&cfg.db_path).unwrap();
        let error = match open_meta(&cfg).await {
            Ok(_) => panic!("future shard admitted"),
            Err(error) => error,
        };
        assert!(error.contains("unsupported metadata schema"), "{error}");
        assert_eq!(std::fs::read(&cfg.db_path).unwrap(), before);
        let connection = rusqlite::Connection::open(&cfg.db_path).unwrap();
        let tables: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(tables, 1, "earlier shard must not apply any migration");
    }

    #[tokio::test]
    async fn open_meta_shards_partition_buckets_across_db_files() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            data_dir: dir.path().to_path_buf(),
            db_path: dir.path().join("meta.db"),
            meta_backend: "sqlite".to_owned(),
            meta_shards: 3,
            ..Config::default()
        };
        assert!(cfg.validate().is_ok());

        let (meta, _oracle, handles) = open_meta(&cfg).await.unwrap();
        assert_eq!(handles.len(), 3, "one WAL-checkpointer handle per shard");

        for name in ["alpha", "bravo", "charlie", "delta", "echo"] {
            meta.submit(bucket(name)).await.unwrap();
        }

        // The router sees every bucket; each shard holds only the buckets that hash to it, with no
        // loss or duplication across the partition.
        assert_eq!(meta.list_buckets(None).await.unwrap().len(), 5);
        let mut total = 0;
        for (i, h) in handles.iter().enumerate() {
            let on_shard = h.list_buckets(None).await.unwrap();
            for b in &on_shard {
                assert_eq!(
                    cairn_meta::shard_for_bucket(b.name.as_str(), 3),
                    i,
                    "bucket {} must live on its hashed shard",
                    b.name.as_str()
                );
            }
            total += on_shard.len();
        }
        assert_eq!(total, 5, "buckets partitioned with no loss or duplication");

        // The sibling shard database files exist on disk.
        assert!(dir.path().join("meta.db").exists());
        assert!(dir.path().join("meta.db.shard1").exists());
        assert!(dir.path().join("meta.db.shard2").exists());
    }

    #[tokio::test]
    async fn startup_replication_recovery_releases_claims_on_every_physical_shard() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            data_dir: dir.path().to_path_buf(),
            db_path: dir.path().join("meta.db"),
            meta_backend: "sqlite".to_owned(),
            meta_shards: 3,
            ..Config::default()
        };
        let (meta, _oracle, handles) = open_meta(&cfg).await.unwrap();

        // Pick one valid bucket name for each physical shard, then enqueue through the router so
        // this fixture exercises exactly the same ownership classification as production.
        let mut bucket_for_shard: Vec<Option<BucketName>> = vec![None; handles.len()];
        for index in 0..1_000 {
            let name = format!("recovery-bucket-{index}");
            let shard = cairn_meta::shard_for_bucket(&name, handles.len());
            if bucket_for_shard[shard].is_none() {
                bucket_for_shard[shard] = Some(BucketName::parse(&name).unwrap());
            }
            if bucket_for_shard.iter().all(Option::is_some) {
                break;
            }
        }
        let bucket_for_shard: Vec<BucketName> = bucket_for_shard
            .into_iter()
            .map(|bucket| bucket.expect("candidate search covers every shard"))
            .collect();

        for (shard, bucket_name) in bucket_for_shard.iter().enumerate() {
            meta.submit(bucket(bucket_name.as_str())).await.unwrap();
            meta.submit(Mutation::EnqueueReplication(Box::new(OutboxEntry {
                claim_token: None,
                id: format!("orphaned-claim-{shard}"),
                bucket: bucket_name.clone(),
                key: ObjectKey::parse("object").unwrap(),
                version_id: VersionId::from_string(format!("version-{shard}")),
                operation: ReplicationOp::ObjectCreate,
                rule_id: "rule".to_owned(),
                target_arn: None,
                attempts: 0,
                next_attempt_at: Timestamp(0),
                status: ReplicationStatus::Pending,
                last_error: None,
                priority: 0,
                lease_until: None,
                enqueued_at: Timestamp(0),
            })))
            .await
            .unwrap();
        }

        let claimed = meta
            .claim_replication_batch(handles.len() as u32, Timestamp(1_000))
            .await
            .unwrap();
        assert_eq!(claimed.len(), handles.len());
        for handle in &handles {
            let counts = handle.replication_counts(None).await.unwrap();
            assert_eq!(counts.claimed, 1);
            assert_eq!(counts.pending, 0);
        }

        // This is the exact pre-bind helper. Its router mutation must broadcast, not route to only
        // shard zero, because cancellation can strand leases on any bucket shard.
        recover_orphaned_replication_claims(meta.as_ref())
            .await
            .unwrap();
        for (shard, handle) in handles.iter().enumerate() {
            let counts = handle.replication_counts(None).await.unwrap();
            assert_eq!(counts.claimed, 0, "shard {shard} retained a stale lease");
            assert_eq!(counts.pending, 1, "shard {shard} was not recovered");
        }
    }
}
