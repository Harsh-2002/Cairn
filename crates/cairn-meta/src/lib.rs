//! `cairn-meta` — the SQLite [`MetadataStore`] implementation: one serialized,
//! group-committing writer plus a pool of read-only WAL connections (ARCH 7.2, 7.3, 11).
//! The metadata commit is the single linearization point of every mutation.

#![forbid(unsafe_code)]

mod apply;
mod archive;
mod baseline;
mod cache;
mod model;
mod oidc;
mod range;
mod replication_upload;
mod schema;
mod shard;
mod storage;
mod store;
mod writer;

use cairn_types::MetaError;
use cairn_types::id::{StoragePath, UploadId};
use cairn_types::traits::ReconcileOracle;
use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;
use rusqlite::Connection;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub use cache::CachedMetadataStore;
pub use range::{prefix_upper_bound, successor};
pub use shard::{ShardHandles, ShardedMetadataStore, ShardedReconcileOracle, shard_for_bucket};
pub use store::{
    KeyHashBindingMatch, KeyRingStateRow, SqliteMetadataStore, classify_key_hash_binding,
};
pub use writer::{CommitSample, WalCheckpointStats, Writer};

/// Prepared-statement cache capacity for every metadata connection (writer and WAL readers).
/// The default rusqlite capacity is 16; the hot apply/read statement set is larger, so leaving
/// the reader pool at 16 evicts hot reads under cache pressure and recompiles them.
const PREPARED_STATEMENT_CACHE_CAPACITY: usize = 64;

/// Highest on-disk schema version understood by this build.
///
/// Restore uses this ceiling to reject a snapshot produced by a newer Cairn binary before it
/// mutates the target node.
#[must_use]
pub fn latest_schema_version() -> i64 {
    schema::latest_version()
}

/// Read an existing database's schema/storage compatibility without running maintenance.
///
/// Used by offline snapshot validation and by the all-shard startup preflight. A missing database
/// is an error; callers creating a new node may skip paths that do not yet exist.
///
/// # Errors
/// Returns an error on unreadable, malformed or unsupported metadata/protocol state.
pub fn validate_database_compatibility(path: &Path) -> Result<i64, MetaError> {
    let connection = Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(model::engine_err)?;
    schema::validate_compatibility(&connection).map_err(model::engine_err)
}

/// Tuning knobs for opening the store (ARCH 28).
#[derive(Debug, Clone)]
pub struct OpenOptions {
    /// `true` => `PRAGMA synchronous=FULL` (durable against power loss); `false` => `NORMAL`.
    pub synchronous_full: bool,
    /// Number of read-only WAL connections (≈ core count).
    pub read_pool_size: u32,
    /// Optional group-commit linger to enlarge batches under bursty load.
    pub group_commit_linger: Option<Duration>,
    /// Busy timeout as defense in depth (the single-writer design makes contention rare).
    pub busy_timeout_ms: u64,
    /// `mmap_size` bytes for read connections.
    pub mmap_bytes: i64,
    /// Negative => KiB of page cache; positive => number of pages (SQLite convention).
    pub cache_size: i64,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self {
            // Library default is the throughput posture (WAL + NORMAL): never corrupts the DB and
            // removes the per-commit fsync (≈1.7× writer throughput on disk); on power loss it loses
            // at most the last uncheckpointed txn, which blob-first ordering downgrades to a
            // reconcile-GC'd orphan blob, not a corrupt store (ARCH 8/30). NOTE: the SERVER overrides
            // this — `CAIRN_META_SYNCHRONOUS` defaults to `full`, so a production node is durable by
            // default; this `false` applies only to direct cairn-meta use (benchmarks/tests).
            synchronous_full: false,
            read_pool_size: 8,
            // None by default: with NORMAL there is no per-commit fsync to amortize, so the
            // opportunistic batch-drain already coalesces concurrent writes and a linger sleep only
            // adds latency. The knob earns its keep under synchronous=FULL (then it batches fsyncs).
            group_commit_linger: None,
            busy_timeout_ms: 5000,
            mmap_bytes: 256 * 1024 * 1024,
            cache_size: -64 * 1024, // 64 MiB
        }
    }
}

fn apply_common_pragmas(conn: &Connection, opts: &OpenOptions) -> rusqlite::Result<()> {
    conn.busy_timeout(Duration::from_millis(opts.busy_timeout_ms))?;
    conn.execute_batch(&format!(
        "PRAGMA foreign_keys=ON;
         PRAGMA temp_store=MEMORY;
         PRAGMA mmap_size={};
         PRAGMA cache_size={};",
        opts.mmap_bytes, opts.cache_size
    ))?;
    Ok(())
}

/// Open (creating if absent) the metadata store at `db_path`, running migrations on the write
/// connection before returning. The parent directory must exist.
///
/// # Errors
/// Returns a [`MetaError`] if the database cannot be opened, configured, or migrated.
pub fn open(db_path: &Path, opts: &OpenOptions) -> Result<SqliteMetadataStore, MetaError> {
    let map = model::engine_err;

    // The single write connection, owned by the writer thread.
    //
    // `wal_autocheckpoint=0` makes the background TRUNCATE checkpointer
    // (`cairn-server::background::checkpoint_loop`, interval + size-triggered) the *sole*
    // checkpointer, so the writer never stalls mid-commit to checkpoint inline. The server's
    // config validation guarantees that loop keeps the WAL bounded (the W3 guardrail).
    // `journal_size_limit` caps the on-disk WAL footprint reclaimed after a checkpoint;
    // `analysis_limit` bounds the cost of the periodic `PRAGMA optimize` so it can never become a
    // writer stall.
    let write_conn = Connection::open(db_path).map_err(map)?;
    schema::validate_compatibility(&write_conn).map_err(map)?;
    write_conn
        .execute_batch(&format!(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous={};
             PRAGMA wal_autocheckpoint=0;
             PRAGMA journal_size_limit={};
             PRAGMA analysis_limit=400;",
            if opts.synchronous_full {
                "FULL"
            } else {
                "NORMAL"
            },
            64 * 1024 * 1024,
        ))
        .map_err(map)?;
    apply_common_pragmas(&write_conn, opts).map_err(map)?;
    // The writer owns this connection for the process lifetime and re-runs a fixed set of hot
    // statements (insert/demote/quota/enqueue) on every mutation, so cache every prepared
    // statement instead of recompiling per call. The capacity covers the distinct hot SQL in
    // `apply.rs` with headroom so the LRU never evicts a hot statement mid-batch (ARCH 30.3).
    write_conn.set_prepared_statement_cache_capacity(PREPARED_STATEMENT_CACHE_CAPACITY);
    // A v44 table rebuild can run for minutes on a large store. Log the starting size and the
    // filesystem headroom before entering it, then the elapsed time and WAL peak after it returns:
    // an operator watching startup can tell a slow migration from a stalled one, and a free-space
    // shortfall is visible before the transaction fails closed.
    let db_bytes = std::fs::metadata(db_path).map(|m| m.len()).unwrap_or(0);
    // The database file does not exist yet on a fresh store; statvfs the containing filesystem.
    let space_path = space_probe_dir(db_path);
    let available_bytes = available_space(space_path);
    if let Some(available) = available_bytes {
        let needed = db_bytes.saturating_mul(3);
        if needed > available {
            tracing::warn!(
                db_bytes,
                available_bytes = available,
                recommended_bytes = needed,
                "free space is below 3x the database size; a table-rebuild migration may need more"
            );
        }
    }
    // `available_bytes` is omitted (an absent `None` field) when the filesystem cannot answer, so an
    // unknown value never reads as a full disk.
    tracing::info!(
        db_bytes,
        available_bytes,
        "metadata schema migration starting"
    );
    let migration_started = Instant::now();
    schema::run_migrations(&write_conn).map_err(map)?;
    let elapsed_seconds = migration_started.elapsed().as_secs_f64();
    let wal_bytes = std::fs::metadata(store::wal_sidecar_path(db_path))
        .map(|m| m.len())
        .unwrap_or(0);
    tracing::info!(
        elapsed_seconds,
        wal_bytes,
        available_bytes = available_space(space_path),
        "metadata schema migration complete"
    );
    let writer = Writer::spawn(write_conn, opts.group_commit_linger, opts.synchronous_full);

    // The read pool: WAL snapshot readers, query-only.
    let opts_for_init = opts.clone();
    let manager = SqliteConnectionManager::file(db_path).with_init(move |c| {
        c.execute_batch("PRAGMA query_only=ON;")?;
        c.set_prepared_statement_cache_capacity(PREPARED_STATEMENT_CACHE_CAPACITY);
        apply_common_pragmas(c, &opts_for_init)?;
        Ok(())
    });
    let pool = Pool::builder()
        .max_size(opts.read_pool_size)
        // SQLite connections are in-process handles: a broken database surfaces on the query
        // itself, so r2d2's per-checkout `SELECT 1` validation is pure overhead on every read.
        .test_on_check_out(false)
        .build(manager)
        .map_err(|e| MetaError::Engine(e.to_string()))?;

    Ok(SqliteMetadataStore {
        writer,
        exchange_stripes: Arc::default(),
        pool,
        read_permits: Arc::new(tokio::sync::Semaphore::new(
            opts.read_pool_size.max(1) as usize
        )),
        db_path: Some(db_path.to_owned()),
    })
}

/// The directory to `statvfs` for a database path. A bare relative path such as `cairn.db` has an
/// empty parent (`Some("")`), which `statvfs` rejects; that means the current directory.
fn space_probe_dir(db_path: &Path) -> &Path {
    match db_path.parent() {
        Some(parent) if parent.as_os_str().is_empty() => Path::new("."),
        Some(parent) => parent,
        None => db_path,
    }
}

/// Unprivileged free bytes on the filesystem holding `path`, when the platform can answer.
#[cfg(unix)]
fn available_space(path: &Path) -> Option<u64> {
    let stat = rustix::fs::statvfs(path).ok()?;
    let fragment = if stat.f_frsize > 0 {
        stat.f_frsize
    } else {
        stat.f_bsize
    };
    Some(stat.f_bavail.saturating_mul(fragment))
}

#[cfg(not(unix))]
fn available_space(_path: &Path) -> Option<u64> {
    None
}

/// Open an in-memory store (shared cache) for tests.
///
/// # Errors
/// Returns a [`MetaError`] on failure.
pub fn open_in_memory() -> Result<SqliteMetadataStore, MetaError> {
    // A uniquely-named shared-cache in-memory DB so the write conn and read pool see the same
    // data. Randomised to isolate concurrent tests.
    let name = format!(
        "file:cairn-mem-{}?mode=memory&cache=shared",
        uuid::Uuid::new_v4().simple()
    );
    let map = model::engine_err;
    let flags = rusqlite::OpenFlags::default() | rusqlite::OpenFlags::SQLITE_OPEN_URI;

    let write_conn = Connection::open_with_flags(&name, flags).map_err(map)?;
    write_conn
        .execute_batch("PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000;")
        .map_err(map)?;
    schema::run_migrations(&write_conn).map_err(map)?;
    let writer = Writer::spawn(write_conn, None, true);

    let manager = SqliteConnectionManager::file(&name)
        .with_flags(flags)
        .with_init(|c| {
            c.set_prepared_statement_cache_capacity(PREPARED_STATEMENT_CACHE_CAPACITY);
            c.execute_batch("PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000;")
        });
    let pool = Pool::builder()
        .max_size(4)
        .test_on_check_out(false)
        .build(manager)
        .map_err(|e| MetaError::Engine(e.to_string()))?;
    Ok(SqliteMetadataStore {
        writer,
        exchange_stripes: Arc::default(),
        pool,
        read_permits: Arc::new(tokio::sync::Semaphore::new(4)),
        db_path: None,
    })
}

impl SqliteMetadataStore {
    /// A reconciliation oracle backed by this store, for the blob store's `reconcile`.
    #[must_use]
    pub fn reconcile_oracle(&self) -> SqliteReconcileOracle {
        SqliteReconcileOracle {
            pool: self.pool.clone(),
            read_permits: Arc::clone(&self.read_permits),
        }
    }
}

/// A [`ReconcileOracle`] answering membership questions against the live metadata.
#[derive(Clone)]
pub struct SqliteReconcileOracle {
    pool: Pool<SqliteConnectionManager>,
    read_permits: Arc<tokio::sync::Semaphore>,
}

impl std::fmt::Debug for SqliteReconcileOracle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteReconcileOracle")
            .finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl ReconcileOracle for SqliteReconcileOracle {
    async fn live_blobs(&self, candidates: &[StoragePath]) -> Result<Vec<bool>, MetaError> {
        let paths: Vec<String> = candidates.iter().map(|p| p.as_str().to_owned()).collect();
        let pool = self.pool.clone();
        let permit = self
            .read_permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| MetaError::Engine(e.to_string()))?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let conn = pool.get().map_err(|e| MetaError::Engine(e.to_string()))?;
            let mut stmt = conn
                .prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM object_versions WHERE storage_path=?1) OR EXISTS(SELECT 1 FROM storage_intent_paths WHERE storage_path=?1) OR EXISTS(SELECT 1 FROM storage_cleanups WHERE storage_path=?1)",
                )
                .map_err(|e| MetaError::Engine(e.to_string()))?;
            paths
                .iter()
                .map(|p| {
                    stmt.query_row([p], |r| r.get::<_, i64>(0))
                        .map(|n| n != 0)
                        .map_err(|e| MetaError::Engine(e.to_string()))
                })
                .collect()
        })
        .await
        .map_err(|e| MetaError::Engine(e.to_string()))?
    }

    async fn live_session(&self, upload: &UploadId) -> Result<bool, MetaError> {
        let id = upload.as_str().to_owned();
        let pool = self.pool.clone();
        let permit = self
            .read_permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| MetaError::Engine(e.to_string()))?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let conn = pool.get().map_err(|e| MetaError::Engine(e.to_string()))?;
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM multipart_uploads WHERE id=?1)",
                [id],
                |r| r.get::<_, i64>(0),
            )
            .map(|n| n != 0)
            .map_err(|e| MetaError::Engine(e.to_string()))
        })
        .await
        .map_err(|e| MetaError::Engine(e.to_string()))?
    }

    async fn live_multipart_parts(
        &self,
        candidates: &[StoragePath],
    ) -> Result<Vec<bool>, MetaError> {
        let paths: Vec<String> = candidates.iter().map(|p| p.as_str().to_owned()).collect();
        let pool = self.pool.clone();
        let permit = self
            .read_permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| MetaError::Engine(e.to_string()))?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let conn = pool.get().map_err(|e| MetaError::Engine(e.to_string()))?;
            let mut stmt = conn
                .prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM multipart_parts WHERE storage_path=?1) OR EXISTS(SELECT 1 FROM storage_intent_paths WHERE storage_path=?1) OR EXISTS(SELECT 1 FROM storage_cleanups WHERE storage_path=?1)",
                )
                .map_err(|e| MetaError::Engine(e.to_string()))?;
            paths
                .iter()
                .map(|path| {
                    stmt.query_row([path], |row| row.get::<_, i64>(0))
                        .map(|count| count != 0)
                        .map_err(|e| MetaError::Engine(e.to_string()))
                })
                .collect()
        })
        .await
        .map_err(|e| MetaError::Engine(e.to_string()))?
    }
}

#[cfg(all(test, unix))]
mod tests {
    #[test]
    fn available_space_reports_a_positive_value_for_a_temp_directory() {
        let dir = tempfile::tempdir().unwrap();
        let free = super::available_space(dir.path()).expect("statvfs answers on a temp directory");
        assert!(free > 0, "free space must be positive: {free}");
    }

    #[test]
    fn bare_relative_db_path_probes_the_current_directory() {
        use std::path::Path;
        let probe = super::space_probe_dir(Path::new("cairn.db"));
        assert_eq!(probe, Path::new("."));
        assert!(
            super::available_space(probe).is_some(),
            "a bare relative db path must still report free space"
        );
        assert_eq!(
            super::space_probe_dir(Path::new("/var/lib/cairn/cairn.db")),
            Path::new("/var/lib/cairn")
        );
        assert_eq!(
            super::space_probe_dir(Path::new("data/cairn.db")),
            Path::new("data")
        );
    }

    #[test]
    fn unknown_free_space_is_none_not_zero() {
        let missing = std::path::Path::new("/nonexistent-cairn-probe-dir/x");
        assert_eq!(super::available_space(missing), None);
    }

    #[tokio::test]
    async fn user_patch_rotation_and_bucket_config_cas_enforce_preconditions() {
        use cairn_types::auth::Role;
        use cairn_types::bucket::{ConfigAspect, ConfigDoc};
        use cairn_types::meta::UserRecord;
        use cairn_types::traits::MetadataStore;
        use cairn_types::{
            BucketName, MetaError, Mutation, MutationOutcome, Timestamp, User, UserId,
        };
        let store = super::open_in_memory().unwrap();
        let user_id = UserId("u1".to_owned());
        store
            .submit(Mutation::CreateUser(Box::new(UserRecord {
                user: User {
                    id: user_id.clone(),
                    display_name: "User One".to_owned(),
                    access_key_id: "key-1".to_owned(),
                    sigv4_access_key_id: None,
                    role: Role::Member,
                    is_active: true,
                    quota_bytes: None,
                    created_at: Timestamp(1),
                    updated_at: Timestamp(10),
                },
                bearer_secret_hash: "initial-hash".to_owned(),
                sigv4_secret_ciphertext: None,
                sigv4_secret_nonce: None,
            })))
            .await
            .unwrap();
        assert!(matches!(
            store
                .submit(Mutation::PatchUser {
                    user_id: user_id.clone(),
                    role: Some(Role::Administrator),
                    is_active: Some(false),
                    updated_at: Timestamp(20),
                    expected_updated_at: Timestamp(10),
                })
                .await,
            Ok(MutationOutcome::Ack)
        ));
        let user = store
            .list_users()
            .await
            .unwrap()
            .into_iter()
            .find(|u| u.id == user_id)
            .unwrap();
        assert_eq!(user.role, Role::Administrator);
        assert!(!user.is_active);
        assert_eq!(user.updated_at, Timestamp(20));
        // Stale patch/rotation preconditions fail and preserve the row.
        assert!(matches!(
            store
                .submit(Mutation::PatchUser {
                    user_id: user_id.clone(),
                    role: Some(Role::Member),
                    is_active: None,
                    updated_at: Timestamp(30),
                    expected_updated_at: Timestamp(10),
                })
                .await,
            Err(MetaError::PreconditionFailed)
        ));
        assert!(matches!(
            store
                .submit(Mutation::RotateUserCredentials {
                    user_id: user_id.clone(),
                    secret_hash: "stale-rotation".to_owned(),
                    updated_at: Timestamp(30),
                    expected_updated_at: Timestamp(20),
                    expected_secret_hash: "wrong-hash".to_owned(),
                })
                .await,
            Err(MetaError::PreconditionFailed)
        ));
        assert!(matches!(
            store
                .submit(Mutation::RotateUserCredentials {
                    user_id: user_id.clone(),
                    secret_hash: "new-hash".to_owned(),
                    updated_at: Timestamp(30),
                    expected_updated_at: Timestamp(20),
                    expected_secret_hash: "initial-hash".to_owned(),
                })
                .await,
            Ok(MutationOutcome::Ack)
        ));
        let creds = store.user_by_bearer_key("key-1").await.unwrap().unwrap();
        assert_eq!(creds.secret_hash, "new-hash");
        // Column-scoped rotation did not reactivate the user.
        assert!(
            !store
                .list_users()
                .await
                .unwrap()
                .into_iter()
                .find(|u| u.id == user_id)
                .unwrap()
                .is_active
        );

        let bucket = BucketName::parse("cas-bucket").unwrap();
        assert!(matches!(
            store
                .submit(Mutation::SetBucketConfigCas {
                    bucket: bucket.clone(),
                    aspect: ConfigAspect::Policy,
                    expected: None,
                    doc: Some(ConfigDoc("v1".to_owned())),
                })
                .await,
            Ok(MutationOutcome::Ack)
        ));
        assert_eq!(
            store
                .get_bucket_config(&bucket, ConfigAspect::Policy)
                .await
                .unwrap(),
            Some(ConfigDoc("v1".to_owned()))
        );
        assert!(matches!(
            store
                .submit(Mutation::SetBucketConfigCas {
                    bucket: bucket.clone(),
                    aspect: ConfigAspect::Policy,
                    expected: Some(ConfigDoc("stale".to_owned())),
                    doc: Some(ConfigDoc("clobber".to_owned())),
                })
                .await,
            Err(MetaError::PreconditionFailed)
        ));
        assert_eq!(
            store
                .get_bucket_config(&bucket, ConfigAspect::Policy)
                .await
                .unwrap(),
            Some(ConfigDoc("v1".to_owned()))
        );
        assert!(matches!(
            store
                .submit(Mutation::SetBucketConfigCas {
                    bucket: bucket.clone(),
                    aspect: ConfigAspect::Policy,
                    expected: Some(ConfigDoc("v1".to_owned())),
                    doc: Some(ConfigDoc("v2".to_owned())),
                })
                .await,
            Ok(MutationOutcome::Ack)
        ));
        assert_eq!(
            store
                .get_bucket_config(&bucket, ConfigAspect::Policy)
                .await
                .unwrap(),
            Some(ConfigDoc("v2".to_owned()))
        );
    }

    #[tokio::test]
    async fn import_job_transitions_are_cas_fenced_by_run_token() {
        use cairn_types::meta::{ImportJobRecord, ImportState};
        use cairn_types::traits::MetadataStore;
        use cairn_types::{MetaError, Mutation, MutationOutcome, Timestamp};
        let store = super::open_in_memory().unwrap();
        store
            .submit(Mutation::CreateImportJob(Box::new(ImportJobRecord {
                id: "job".to_owned(),
                source_endpoint: "https://source.example.test".to_owned(),
                source_region: "us-east-1".to_owned(),
                access_key_id: "ak".to_owned(),
                secret_ciphertext: vec![1],
                secret_nonce: None,
                ca_cert_pem: None,
                insecure_skip_verify: false,
                workers: 1,
                state: ImportState::Pending,
                buckets: Vec::new(),
                objects_done: 0,
                objects_total: 0,
                bytes_done: 0,
                bytes_total: 0,
                last_error: None,
                lease_until: None,
                created_at: Timestamp(1),
                updated_at: Timestamp(1),
            })))
            .await
            .unwrap();
        let claim = |token: &str| Mutation::SetImportJobState {
            id: "job".to_owned(),
            state: ImportState::Running,
            last_error: None,
            lease_until: Some(Timestamp(60_000)),
            updated_at: Timestamp(2),
            allowed_from: vec![ImportState::Pending],
            expected_run_token: None,
            new_run_token: Some(token.to_owned()),
        };
        assert!(matches!(
            store.submit(claim("run-1")).await,
            Ok(MutationOutcome::Ack)
        ));
        assert!(matches!(
            store.submit(claim("run-again")).await,
            Err(MetaError::PreconditionFailed)
        ));
        let progress = |token: &str| Mutation::UpdateImportJobProgress {
            id: "job".to_owned(),
            run_token: token.to_owned(),
            buckets: Vec::new(),
            objects_done: 3,
            objects_total: 3,
            bytes_done: 30,
            bytes_total: 30,
            last_error: None,
            lease_until: Some(Timestamp(60_000)),
            updated_at: Timestamp(3),
        };
        assert!(matches!(
            store.submit(progress("wrong")).await,
            Err(MetaError::PreconditionFailed)
        ));
        assert!(matches!(
            store.submit(progress("run-1")).await,
            Ok(MutationOutcome::Ack)
        ));
        // A final-state write must still present the active token.
        assert!(matches!(
            store
                .submit(Mutation::SetImportJobState {
                    id: "job".to_owned(),
                    state: ImportState::Completed,
                    last_error: None,
                    lease_until: None,
                    updated_at: Timestamp(4),
                    allowed_from: vec![ImportState::Running],
                    expected_run_token: Some("wrong-token".to_owned()),
                    new_run_token: None,
                })
                .await,
            Err(MetaError::PreconditionFailed)
        ));
        // Cancel clears the token; stale progress and completion are rejected.
        assert!(matches!(
            store
                .submit(Mutation::SetImportJobState {
                    id: "job".to_owned(),
                    state: ImportState::Cancelled,
                    last_error: None,
                    lease_until: None,
                    updated_at: Timestamp(4),
                    allowed_from: vec![ImportState::Running],
                    expected_run_token: Some("run-1".to_owned()),
                    new_run_token: None,
                })
                .await,
            Ok(MutationOutcome::Ack)
        ));
        assert!(matches!(
            store.submit(progress("run-1")).await,
            Err(MetaError::PreconditionFailed)
        ));
        assert!(matches!(
            store
                .submit(Mutation::SetImportJobState {
                    id: "job".to_owned(),
                    state: ImportState::Completed,
                    last_error: None,
                    lease_until: None,
                    updated_at: Timestamp(5),
                    allowed_from: vec![ImportState::Running],
                    expected_run_token: Some("run-1".to_owned()),
                    new_run_token: None,
                })
                .await,
            Err(MetaError::PreconditionFailed)
        ));
        // Resume Cancelled -> Pending, claim a second run, and prove run-1 cannot complete it.
        assert!(matches!(
            store
                .submit(Mutation::SetImportJobState {
                    id: "job".to_owned(),
                    state: ImportState::Pending,
                    last_error: None,
                    lease_until: None,
                    updated_at: Timestamp(5),
                    allowed_from: vec![ImportState::Cancelled],
                    expected_run_token: None,
                    new_run_token: None,
                })
                .await,
            Ok(MutationOutcome::Ack)
        ));
        assert!(matches!(
            store.submit(claim("run-2")).await,
            Ok(MutationOutcome::Ack)
        ));
        assert!(matches!(
            store
                .submit(Mutation::SetImportJobState {
                    id: "job".to_owned(),
                    state: ImportState::Completed,
                    last_error: None,
                    lease_until: None,
                    updated_at: Timestamp(6),
                    allowed_from: vec![ImportState::Running],
                    expected_run_token: Some("run-1".to_owned()),
                    new_run_token: None,
                })
                .await,
            Err(MetaError::PreconditionFailed)
        ));
        assert!(matches!(
            store
                .submit(Mutation::SetImportJobState {
                    id: "job".to_owned(),
                    state: ImportState::Completed,
                    last_error: None,
                    lease_until: None,
                    updated_at: Timestamp(6),
                    allowed_from: vec![ImportState::Running],
                    expected_run_token: Some("run-2".to_owned()),
                    new_run_token: None,
                })
                .await,
            Ok(MutationOutcome::Ack)
        ));
    }

    #[tokio::test]
    async fn read_pool_skips_checkout_probe_and_bounds_blocking_readers() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let store = Arc::new(super::open_in_memory().unwrap());
        assert!(
            !store.pool.test_on_check_out(),
            "metadata checkouts must not issue a SELECT 1 validity probe"
        );
        assert_eq!(store.pool.max_size(), 4);
        assert_eq!(store.read_permits.available_permits(), 4);
        let oracle = store.reconcile_oracle();
        assert_eq!(oracle.read_permits.available_permits(), 4);

        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..16 {
            let store = Arc::clone(&store);
            let active = Arc::clone(&active);
            let max_active = Arc::clone(&max_active);
            tasks.push(tokio::spawn(async move {
                store
                    .with_read(move |_conn| {
                        let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                        max_active.fetch_max(now, Ordering::SeqCst);
                        std::thread::sleep(std::time::Duration::from_millis(20));
                        active.fetch_sub(1, Ordering::SeqCst);
                        Ok(())
                    })
                    .await
                    .unwrap();
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        assert!(
            max_active.load(Ordering::SeqCst) <= 4,
            "at most the read-pool size may occupy blocking threads: {}",
            max_active.load(Ordering::SeqCst)
        );
    }

    /// Audit PERF-04: reader-pool connections carry the raised prepared-statement cache, so a
    /// working set larger than rusqlite's default 16 stays resident and is reused (Run count
    /// increments, RePrepare stays zero) instead of being evicted and recompiled.
    #[test]
    fn reader_pool_connections_keep_more_than_16_prepared_statements_cached() {
        use rusqlite::StatementStatus;
        let store = super::open_in_memory().unwrap();
        let conn = store.pool.get().unwrap();
        for i in 0..32 {
            let mut stmt = conn.prepare_cached(&format!("SELECT {i}")).unwrap();
            let value: i64 = stmt.query_row([], |row| row.get(0)).unwrap();
            assert_eq!(value, i);
        }
        let mut first = conn.prepare_cached("SELECT 0").unwrap();
        let value: i64 = first.query_row([], |row| row.get(0)).unwrap();
        assert_eq!(value, 0);
        assert_eq!(
            first.get_status(StatementStatus::Run),
            2,
            "the first cached statement must still be resident after 32 more prepares"
        );
        assert_eq!(first.get_status(StatementStatus::RePrepare), 0);
    }
}
