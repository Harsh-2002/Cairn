//! [`SqliteMetadataStore`]: writes go through the single group-committing [`Writer`]; reads
//! run on the blocking pool against the WAL read-connection pool, never contending with the
//! writer. Listing is a half-open range seek with an efficient delimiter skip-scan.

use crate::model::{self, engine_err};
use crate::range::{prefix_upper_bound, successor};
use crate::writer::{CommitSample, WalCheckpointStats, Writer, WriterStageSample};
use cairn_types::MetaError;
use cairn_types::authz::PublicAccessBlock;
use cairn_types::bucket::{Bucket, ConfigAspect, ConfigDoc};
use cairn_types::id::{BucketName, ObjectKey, StoragePath, UploadId, UserId, VersionId};
use cairn_types::meta::{
    ActivityEntry, BucketCounts, BucketRequestCount, ImportJob, ImportJobListQuery, ImportJobPage,
    ImportJobRecord, ImportState, LATENCY_BUCKETS, ListPage, ListQuery, MetricsRange,
    MultipartCleanup, MultipartReservation, MultipartSession, Mutation, MutationOutcome,
    ObjectSummary, OpCount, OutboxEntry, PartRecord, ReplicationCounts, ReplicationStatus,
    ReplicationTargetCounts, RequestMetricsSeries, SessionCredentialSummary, ShareLookupHash,
    ShareRow, StatusCount, StoreCounts, TagSummary, TaggedObject, TimePoint, User,
    UserSessionCredentials, UserSigV4Credentials, UserWithBearerHash, WebhookEntry,
    latency_quantile_ms,
};
use cairn_types::object::ObjectVersionRow;
use cairn_types::time::Timestamp;
use cairn_types::traits::MetadataStore;
use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;
use rusqlite::{Connection, OptionalExtension, params};
use std::sync::{Arc, OnceLock};
use tokio::sync::{OwnedRwLockWriteGuard, RwLock};

type ExchangeStripes = Box<[Arc<RwLock<()>>]>;

const LIST_BATCH: usize = 1024;
/// Constant-row query used by readiness to exercise a real read-pool connection without touching
/// application tables. Keep this independent of metadata cardinality.
const READ_PROBE_SQL: &str = "SELECT 1";

/// Hex width of the SHA-256 master-key identity stored for every new/updated binding.
const FULL_KEY_HASH_HEX_LEN: usize = 64;
/// Hex width used by Cairn versions that stored only a display prefix.
const LEGACY_KEY_HASH_HEX_LEN: usize = 8;

/// How a persisted master-key identity relates to the configured full SHA-256 hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyHashBindingMatch {
    /// The durable row already contains the exact 64-hex SHA-256 hash.
    Exact,
    /// The durable row contains a matching legacy eight-hex prefix and must be upgraded.
    LegacyPrefix,
    /// The row is malformed or identifies different key material.
    Mismatch,
}

fn is_lower_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// Classify a persisted key hash against a configured full SHA-256 binding.
///
/// Only the historical eight-hex representation receives prefix compatibility. Once a Writer
/// upgrades that row to 64 hex, all later comparisons are exact, so a different full hash sharing
/// the old prefix cannot replace it.
#[must_use]
pub fn classify_key_hash_binding(stored: &str, configured_full: &str) -> KeyHashBindingMatch {
    if !is_lower_hex(configured_full, FULL_KEY_HASH_HEX_LEN) {
        return KeyHashBindingMatch::Mismatch;
    }
    if stored == configured_full {
        return KeyHashBindingMatch::Exact;
    }
    if is_lower_hex(stored, LEGACY_KEY_HASH_HEX_LEN) && configured_full.starts_with(stored) {
        return KeyHashBindingMatch::LegacyPrefix;
    }
    KeyHashBindingMatch::Mismatch
}

/// The claim-lease length for replication-outbox entries: a claimed entry whose lease elapses
/// (a stalled worker) becomes eligible for re-claim after this many seconds.
const REPLICATION_LEASE_SECS: i64 = 300;

/// The SQLite-backed metadata store.
#[derive(Clone)]
pub struct SqliteMetadataStore {
    pub(crate) writer: Writer,
    pub(crate) exchange_stripes: Arc<OnceLock<ExchangeStripes>>,
    pub(crate) pool: Pool<SqliteConnectionManager>,
    /// Async checkout budget matching the read pool size. Acquired before `spawn_blocking` so a
    /// burst of metadata reads waits on a worker future rather than occupying the shared blocking
    /// pool (blob file I/O) while queued on a pooled connection.
    pub(crate) read_permits: Arc<tokio::sync::Semaphore>,
    /// The on-disk database path, used to stat the `-wal` sidecar. `None` for in-memory stores.
    pub(crate) db_path: Option<std::path::PathBuf>,
}

impl std::fmt::Debug for SqliteMetadataStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteMetadataStore")
            .finish_non_exhaustive()
    }
}

impl SqliteMetadataStore {
    /// Enable bounded bucket fences before admitting requests on an eviction-capable node.
    pub fn enable_archive_fences(&self) {
        self.exchange_stripes
            .get_or_init(|| (0..256).map(|_| Arc::new(RwLock::new(()))).collect());
    }

    /// Exclude changes to archive eligibility from the last check through directory sync.
    /// A busy stripe defers the scanner, never a queued Writer transaction. Move the
    /// returned guard into the physical I/O lease so cancellation cannot release it early.
    ///
    /// # Errors
    /// Returns an error if fencing is disabled or the Writer cannot drain earlier changes.
    pub async fn try_archive_exchange(
        &self,
        bucket: &BucketName,
    ) -> Result<Option<OwnedRwLockWriteGuard<()>>, MetaError> {
        let stripes = self
            .exchange_stripes
            .get()
            .ok_or(MetaError::InvalidBucketState)?;
        let index = crate::shard_for_bucket(bucket.as_str(), stripes.len());
        let Ok(guard) = stripes[index].clone().try_write_owned() else {
            return Ok(None);
        };
        // A cancelled submitter may have dropped its read guard *after* enqueue.
        // This FIFO probe makes those writes visible before re-reading eligibility.
        self.writer.probe().await?;
        Ok(Some(guard))
    }

    fn eligibility_stripe(&self, mutation: &Mutation) -> Option<&RwLock<()>> {
        let stripes = self.exchange_stripes.get()?;
        let bucket = match mutation {
            Mutation::SetBucketConfig { bucket, aspect, .. }
            | Mutation::SetBucketConfigCas { bucket, aspect, .. }
            | Mutation::CompareAndSetBucketConfig { bucket, aspect, .. }
                if matches!(
                    aspect,
                    ConfigAspect::Lifecycle
                        | ConfigAspect::Replication
                        | ConfigAspect::ReplicationTargets
                        | ConfigAspect::ObjectLock
                ) =>
            {
                bucket
            }
            Mutation::SetVersioning { bucket, .. }
            | Mutation::UpdateObjectLockConfiguration { bucket, .. }
            | Mutation::GuardObjectVersion { bucket, .. }
            | Mutation::SetObjectRetention { bucket, .. }
            | Mutation::SetObjectLegalHold { bucket, .. }
            | Mutation::PutObjectTags { bucket, .. }
            | Mutation::DeleteObjectTags { bucket, .. }
            | Mutation::RequeueReplicationVersions { bucket, .. }
            | Mutation::DeleteBucket(bucket) => bucket,
            Mutation::EnqueueReplication(entry) => &entry.bucket,
            _ => return None,
        };
        Some(&stripes[crate::shard_for_bucket(bucket.as_str(), stripes.len())])
    }

    /// Run a truncating WAL checkpoint on the writer thread (ARCH 8.4/11.2).
    ///
    /// The writer owns the only write connection, so the checkpoint is submitted to it as a
    /// control message and runs serialized with mutations. Returns the checkpoint's frame
    /// counts: whether it found the WAL `busy` with a reader, the total `log_frames`, and the
    /// `checkpointed_frames` that were moved into the database file.
    ///
    /// # Errors
    /// Returns a [`MetaError`] if the writer has shut down or the checkpoint PRAGMA fails.
    pub async fn checkpoint(&self) -> Result<WalCheckpointStats, MetaError> {
        self.writer.checkpoint().await
    }

    /// Run a final truncating checkpoint and wait until every connection owned by this store is
    /// closed.
    ///
    /// This consumes the store and is only for offline database-generation replacement. The
    /// caller must ensure that no clone of this store exists.
    ///
    /// # Errors
    /// Returns a [`MetaError`] if the writer is closed or SQLite cannot run the checkpoint.
    pub async fn checkpoint_and_close(self) -> Result<WalCheckpointStats, MetaError> {
        let Self {
            writer,
            exchange_stripes: _,
            pool,
            db_path: _,
            read_permits: _,
        } = self;
        drop(pool);
        writer.checkpoint_and_shutdown().await
    }

    /// Create a transactionally consistent SQLite snapshot with `VACUUM INTO`.
    ///
    /// The command runs on the existing single writer connection through its serialized control
    /// seam; callers must not open a second source write connection for backup. SQLite requires the
    /// destination not to exist. The path is bound as a SQL parameter rather than interpolated.
    ///
    /// # Errors
    /// Returns [`MetaError`] when the path is not UTF-8, the writer is closed, the destination
    /// exists, or SQLite cannot create the snapshot.
    pub async fn vacuum_into_snapshot(
        &self,
        destination: std::path::PathBuf,
    ) -> Result<(), MetaError> {
        let destination = destination.into_os_string().into_string().map_err(|_| {
            MetaError::Engine("SQLite snapshot destination must be valid UTF-8".to_owned())
        })?;
        self.writer
            .run_exec(move |conn| {
                conn.execute("VACUUM INTO ?1", params![destination])
                    .map_err(engine_err)?;
                Ok(())
            })
            .await
    }

    /// The current size in bytes of the write-ahead log (`-wal`) sidecar file.
    ///
    /// Returns `0` for an in-memory store, or when the `-wal` file is absent (e.g. just after a
    /// truncating checkpoint, or before the first write). Stating the path is a fast `metadata`
    /// call run off the writer thread.
    ///
    /// # Errors
    /// Returns a [`MetaError`] if the `-wal` file exists but cannot be stat-ed.
    pub async fn wal_size_bytes(&self) -> Result<u64, MetaError> {
        let Some(db_path) = self.db_path.clone() else {
            return Ok(0);
        };
        let wal_path = wal_sidecar_path(&db_path);
        tokio::task::spawn_blocking(move || match std::fs::metadata(&wal_path) {
            Ok(meta) => Ok(meta.len()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(e) => Err(MetaError::Engine(e.to_string())),
        })
        .await
        .map_err(|e| MetaError::Engine(e.to_string()))?
    }

    /// The current inbound write-queue depth: mutations submitted to the single writer but not yet
    /// pulled into a commit batch (ARCH 26.2). Published as `cairn_writer_queue_depth`; a sustained
    /// nonzero value means writes are arriving faster than the writer can commit them.
    #[must_use]
    pub fn writer_queue_depth(&self) -> usize {
        self.writer.queue_depth()
    }

    /// Pause or resume admission of new metadata mutations. The server's WAL checkpointer uses
    /// this as its write-side backpressure gate when a reader prevents the log from truncating.
    pub fn set_writes_paused(&self, paused: bool) {
        self.writer.set_writes_paused(paused);
    }

    /// Drain the writer's per-commit samples buffered since the last call (ARCH 26.2). The server
    /// records each into the `cairn_writer_commit_seconds` and `cairn_writer_batch_size` histograms
    /// on its metrics tick — the same expose-and-mirror shape as `writer_queue_depth`, since this
    /// crate takes no `metrics` dependency. Only the concrete sqlite store exposes the writer
    /// handle; libSQL/Turso self-manage and report no such histograms.
    #[must_use]
    pub fn drain_writer_commit_samples(&self) -> Vec<CommitSample> {
        self.writer.drain_commit_samples()
    }

    /// Drain fixed-cardinality, bounded writer-stage observations (ARCH 26.2).
    #[must_use]
    pub fn drain_writer_stage_samples(&self) -> Vec<WriterStageSample> {
        self.writer.drain_stage_samples()
    }

    /// Cumulative completed-stage observations evicted before metrics collection.
    #[must_use]
    pub fn dropped_writer_stage_samples(&self) -> u64 {
        self.writer.dropped_stage_samples()
    }

    /// Probe that the single writer is responsive (its thread is draining the queue). Used by the
    /// readiness check so `/readyz` does not report ready while the writer is wedged. Cheap: a
    /// control message acked on the writer thread, no database work.
    ///
    /// # Errors
    /// Returns a [`MetaError`] if the writer has shut down.
    pub async fn writer_probe(&self) -> Result<(), MetaError> {
        self.writer.probe().await
    }

    /// Run a read closure on the blocking pool with a pooled read connection.
    pub(crate) async fn with_read<F, T>(&self, f: F) -> Result<T, MetaError>
    where
        F: FnOnce(&Connection) -> Result<T, MetaError> + Send + 'static,
        T: Send + 'static,
    {
        let permit = self
            .read_permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| MetaError::Engine(e.to_string()))?;
        let pool = self.pool.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let conn = pool.get().map_err(|e| MetaError::Engine(e.to_string()))?;
            f(&conn)
        })
        .await
        .map_err(|e| MetaError::Engine(e.to_string()))?
    }

    // --- master-key re-wrap support (audit #29, Phase D/E; sqlite-only) ---
    // (see `RewrapUserRow` below)

    /// Page `(object_version_pk, sse_descriptor)` for rows carrying an SSE descriptor, after
    /// `cursor` (exclusive), ordered by PK so the cursor advances deterministically.
    pub async fn rewrap_sse_page(
        &self,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<Vec<(String, String)>, MetaError> {
        self.with_read(move |conn| {
            let cur = cursor.unwrap_or_default();
            conn.prepare_cached(
                "SELECT id, sse_descriptor FROM object_versions
                 WHERE sse_descriptor IS NOT NULL AND id > ?1 ORDER BY id LIMIT ?2",
            )
            .map_err(engine_err)?
            .query_map(params![cur, limit], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(engine_err)?
            .collect::<rusqlite::Result<Vec<(String, String)>>>()
            .map_err(engine_err)
        })
        .await
    }

    /// Replace one object version's SSE descriptor with its re-wrapped form, but ONLY if the stored
    /// descriptor still equals what the worker read (`expected`). The compare-and-swap closes the
    /// re-wrap lost-update window: if anything changed the row meanwhile, the update is a no-op and
    /// returns `false` rather than clobbering the newer value (audit #29). Returns whether a row was
    /// updated.
    pub async fn rewrap_set_sse(
        &self,
        version_pk: String,
        expected: String,
        descriptor: String,
    ) -> Result<bool, MetaError> {
        self.writer
            .run_exec(move |conn| {
                let n = conn
                    .execute(
                        "UPDATE object_versions SET sse_descriptor=?1 WHERE id=?2 AND sse_descriptor=?3",
                        params![descriptor, version_pk, expected],
                    )
                    .map_err(engine_err)?;
                Ok(n > 0)
            })
            .await
    }

    /// Page `(user_id, ciphertext, nonce_opt)` for users with a sealed SigV4 secret, after
    /// `cursor` (exclusive).
    pub async fn rewrap_users_page(
        &self,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<Vec<RewrapUserRow>, MetaError> {
        self.with_read(move |conn| {
            let cur = cursor.unwrap_or_default();
            conn.prepare_cached(
                "SELECT id, sigv4_secret_ciphertext, sigv4_secret_nonce FROM users
                 WHERE sigv4_secret_ciphertext IS NOT NULL AND id > ?1 ORDER BY id LIMIT ?2",
            )
            .map_err(engine_err)?
            .query_map(params![cur, limit], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .map_err(engine_err)?
            .collect::<rusqlite::Result<Vec<(String, Vec<u8>, Option<Vec<u8>>)>>>()
            .map_err(engine_err)
        })
        .await
    }

    /// Replace one user's SigV4 secret ciphertext with its re-wrapped form (NULLing the legacy
    /// nonce), but ONLY if the stored ciphertext still equals what the worker read (`expected`). The
    /// compare-and-swap closes the lost-update window where a concurrent credential rotation would
    /// otherwise be reverted by the re-wrap write (audit #29). Returns whether a row was updated.
    pub async fn rewrap_set_user_sigv4(
        &self,
        user_id: String,
        expected: Vec<u8>,
        ciphertext: Vec<u8>,
    ) -> Result<bool, MetaError> {
        self.writer
            .run_exec(move |conn| {
                let n = conn
                    .execute(
                        "UPDATE users SET sigv4_secret_ciphertext=?1, sigv4_secret_nonce=NULL
                         WHERE id=?2 AND sigv4_secret_ciphertext=?3",
                        params![ciphertext, user_id, expected],
                    )
                    .map_err(engine_err)?;
                Ok(n > 0)
            })
            .await
    }

    /// Page temporary-session secrets after `cursor` (exclusive), ordered by access-key id.
    ///
    /// Session secrets are a durable master-key envelope stream just like long-lived user SigV4
    /// secrets. The re-wrap worker must cover even credentials near expiry: expiry makes a row
    /// unusable for authentication, but it does not remove the old-key ciphertext from metadata.
    pub async fn rewrap_session_credentials_page(
        &self,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<Vec<RewrapSealedRow>, MetaError> {
        self.with_read(move |conn| {
            let cur = cursor.unwrap_or_default();
            conn.prepare_cached(
                "SELECT access_key_id, secret_ciphertext, secret_nonce
                 FROM session_credentials
                 WHERE access_key_id > ?1
                 ORDER BY access_key_id
                 LIMIT ?2",
            )
            .map_err(engine_err)?
            .query_map(params![cur, limit], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .map_err(engine_err)?
            .collect::<rusqlite::Result<Vec<RewrapSealedRow>>>()
            .map_err(engine_err)
        })
        .await
    }

    /// Compare-and-swap one temporary-session secret onto the active master key.
    ///
    /// The legacy nonce column is cleared for a CRK1 envelope. A concurrent revoke/expiry sweep
    /// wins by making this update a no-op; the caller then keeps the stream incomplete until a
    /// later clean pass.
    pub async fn rewrap_set_session_credential(
        &self,
        access_key_id: String,
        expected: Vec<u8>,
        ciphertext: Vec<u8>,
    ) -> Result<bool, MetaError> {
        self.writer
            .run_exec(move |conn| {
                let n = conn
                    .execute(
                        "UPDATE session_credentials
                         SET secret_ciphertext=?1, secret_nonce=NULL
                         WHERE access_key_id=?2 AND secret_ciphertext=?3",
                        params![ciphertext, access_key_id, expected],
                    )
                    .map_err(engine_err)?;
                Ok(n > 0)
            })
            .await
    }

    /// Page S3-import source secrets after `cursor` (exclusive), ordered by job id.
    ///
    /// Every durable job state is included. A completed/failed/cancelled job still carries its
    /// sealed source credential until retention pruning deletes the row, so excluding terminal
    /// history would make key retirement unsafe during that retention window.
    pub async fn rewrap_import_jobs_page(
        &self,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<Vec<RewrapSealedRow>, MetaError> {
        self.with_read(move |conn| {
            let cur = cursor.unwrap_or_default();
            conn.prepare_cached(
                "SELECT id, secret_ciphertext, secret_nonce
                 FROM import_jobs
                 WHERE id > ?1
                 ORDER BY id
                 LIMIT ?2",
            )
            .map_err(engine_err)?
            .query_map(params![cur, limit], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .map_err(engine_err)?
            .collect::<rusqlite::Result<Vec<RewrapSealedRow>>>()
            .map_err(engine_err)
        })
        .await
    }

    /// Compare-and-swap one import source secret onto the active master key.
    pub async fn rewrap_set_import_job_secret(
        &self,
        id: String,
        expected: Vec<u8>,
        ciphertext: Vec<u8>,
    ) -> Result<bool, MetaError> {
        self.writer
            .run_exec(move |conn| {
                let n = conn
                    .execute(
                        "UPDATE import_jobs
                         SET secret_ciphertext=?1, secret_nonce=NULL
                         WHERE id=?2 AND secret_ciphertext=?3",
                        params![ciphertext, id, expected],
                    )
                    .map_err(engine_err)?;
                Ok(n > 0)
            })
            .await
    }

    /// Compare-and-swap a bucket-config aspect document: replace `aspect`'s doc with `new_doc` only
    /// if it still equals `expected`. Used by the re-wrap worker to update re-sealed replication
    /// targets without clobbering a concurrently-edited target list (audit #29). Returns whether a
    /// row was updated.
    pub async fn rewrap_set_bucket_config_cas(
        &self,
        bucket: String,
        aspect: ConfigAspect,
        expected: String,
        new_doc: String,
    ) -> Result<bool, MetaError> {
        let aspect_s = crate::apply::aspect_str(aspect);
        self.writer
            .run_exec(move |conn| {
                let n = conn
                    .execute(
                        "UPDATE bucket_config SET doc=?1 WHERE bucket_name=?2 AND aspect=?3 AND doc=?4",
                        params![new_doc, bucket, aspect_s, expected],
                    )
                    .map_err(engine_err)?;
                Ok(n > 0)
            })
            .await
    }

    /// The resume cursor for `stream`'s in-flight re-wrap pass (None = no pass mid-flight). This is
    /// only for resumability — it does NOT signal completion; see [`rewrap_done_active_ids`] for
    /// that (a NULL cursor means "not started" just as much as "finished", audit #29).
    ///
    /// [`rewrap_done_active_ids`]: Self::rewrap_done_active_ids
    pub async fn rewrap_cursor(&self, stream: String) -> Result<Option<String>, MetaError> {
        self.with_read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT cursor FROM rewrap_progress WHERE stream=?1",
                    params![stream],
                    |r| r.get::<_, Option<String>>(0),
                )
                .optional()
                .map_err(engine_err)?
                .flatten())
        })
        .await
    }

    /// Upsert the re-wrap cursor + accumulate the row counters for `stream`.
    pub async fn rewrap_set_progress(
        &self,
        stream: String,
        cursor: Option<String>,
        rows_done_delta: u64,
        rows_failed_delta: u64,
        now: i64,
    ) -> Result<(), MetaError> {
        self.writer
            .run_exec(move |conn| {
                conn.execute(
                    "INSERT INTO rewrap_progress (stream, cursor, rows_done, rows_failed, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(stream) DO UPDATE SET
                       cursor=excluded.cursor,
                       rows_done=rows_done+excluded.rows_done,
                       rows_failed=rows_failed+excluded.rows_failed,
                       updated_at=excluded.updated_at",
                    params![
                        stream,
                        cursor,
                        rows_done_delta as i64,
                        rows_failed_delta as i64,
                        now
                    ],
                )
                .map_err(engine_err)?;
                Ok(())
            })
            .await
    }

    /// Record the end of a re-wrap pass for `stream`: clear the resume cursor and set the active
    /// key id the pass completed under — `done_active_id` is the active id ONLY when a full,
    /// failure-free pass actually re-sealed (or confirmed) every row under it, else 0 (audit #29).
    /// Upserts, so a stream whose table held zero rows still records completion.
    pub async fn rewrap_finish_pass(
        &self,
        stream: String,
        done_active_id: u16,
        now: i64,
    ) -> Result<(), MetaError> {
        self.writer
            .run_exec(move |conn| {
                conn.execute(
                    "INSERT INTO rewrap_progress (stream, cursor, rows_done, rows_failed, updated_at, done_active_id)
                     VALUES (?1, NULL, 0, 0, ?2, ?3)
                     ON CONFLICT(stream) DO UPDATE SET cursor=NULL, updated_at=?2, done_active_id=?3",
                    params![stream, now, done_active_id as i64],
                )
                .map_err(engine_err)?;
                Ok(())
            })
            .await
    }

    /// The active key id under which each stream's last full re-wrap pass completed (0 = none yet).
    /// The crypto-status endpoint compares these against the live active id, on every shard, to
    /// decide whether a retired key's data is fully re-wrapped (audit #29).
    pub async fn rewrap_done_active_ids(&self) -> Result<Vec<(String, u16)>, MetaError> {
        self.with_read(|conn| {
            conn.prepare_cached("SELECT stream, done_active_id FROM rewrap_progress")
                .map_err(engine_err)?
                .query_map([], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? as u16))
                })
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<(String, u16)>>>()
                .map_err(engine_err)
        })
        .await
    }

    /// Apply the configured full-SHA-256 key-ring bindings without ever rebinding an existing id.
    ///
    /// `key_hash` is a 64-hex durable identity binding, not mutable display metadata. Every
    /// existing id is checked before the transaction writes anything; a mismatch returns
    /// [`MetaError::Conflict`] and rolls the transaction back, preserving the original hash. A
    /// matching historical eight-hex prefix is atomically upgraded to the full hash through this
    /// Writer transaction. Once full, every comparison is exact. Only `is_active` may otherwise
    /// change. The server also preflights every shard before calling this method, so a mismatch or
    /// read failure on a later shard cannot leave an earlier shard partially seeded. If a later
    /// shard's phase-two write fails, a retry safely accepts both already-full and still-legacy
    /// matching rows.
    pub async fn key_ring_apply_config(
        &self,
        ring: Vec<(u16, String, bool)>,
        now: i64,
    ) -> Result<(), MetaError> {
        self.writer
            .run_exec(move |conn| {
                let tx = conn.unchecked_transaction().map_err(engine_err)?;
                let mut legacy_upgrades = Vec::new();
                for (id, key_hash, _) in &ring {
                    if !is_lower_hex(key_hash, FULL_KEY_HASH_HEX_LEN) {
                        return Err(MetaError::Conflict);
                    }
                    let existing = tx
                        .query_row(
                            "SELECT key_hash FROM key_ring_state WHERE id=?1",
                            params![i64::from(*id)],
                            |row| row.get::<_, String>(0),
                        )
                        .optional()
                        .map_err(engine_err)?;
                    if let Some(stored) = existing {
                        match classify_key_hash_binding(&stored, key_hash) {
                            KeyHashBindingMatch::Exact => {}
                            KeyHashBindingMatch::LegacyPrefix => {
                                legacy_upgrades.push((*id, stored, key_hash.clone()));
                            }
                            KeyHashBindingMatch::Mismatch => return Err(MetaError::Conflict),
                        }
                    }
                }
                for (id, legacy_hash, full_hash) in legacy_upgrades {
                    let changed = tx
                        .execute(
                            "UPDATE key_ring_state SET key_hash=?2 WHERE id=?1 AND key_hash=?3",
                            params![i64::from(id), full_hash, legacy_hash],
                        )
                        .map_err(engine_err)?;
                    if changed != 1 {
                        return Err(MetaError::Conflict);
                    }
                }
                tx.execute("UPDATE key_ring_state SET is_active=0", [])
                    .map_err(engine_err)?;
                for (id, key_hash, is_active) in ring {
                    tx.execute(
                        "INSERT INTO key_ring_state (id, key_hash, is_active, created_at)
                         VALUES (?1, ?2, ?3, ?4)
                         ON CONFLICT(id) DO UPDATE SET is_active=excluded.is_active",
                        params![i64::from(id), key_hash, is_active as i64, now],
                    )
                    .map_err(engine_err)?;
                }
                tx.commit().map_err(engine_err)?;
                Ok(())
            })
            .await
    }

    /// Sync the high-water seal count for a key (Phase E durable counter).
    pub async fn key_ring_sync_seal_count(&self, id: u16, count: u64) -> Result<(), MetaError> {
        self.writer
            .run_exec(move |conn| {
                conn.execute(
                    "UPDATE key_ring_state SET sealed_count=MAX(sealed_count, ?2) WHERE id=?1",
                    params![id, count as i64],
                )
                .map_err(engine_err)?;
                Ok(())
            })
            .await
    }

    /// Read all ring-state rows (for the crypto-status endpoint + startup priming).
    pub async fn key_ring_states(&self) -> Result<Vec<KeyRingStateRow>, MetaError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT id, key_hash, is_active, sealed_count, created_at
                 FROM key_ring_state ORDER BY id",
            )
            .map_err(engine_err)?
            .query_map([], |r| {
                Ok(KeyRingStateRow {
                    id: r.get::<_, i64>(0)? as u16,
                    key_hash: r.get(1)?,
                    is_active: r.get::<_, i64>(2)? != 0,
                    sealed_count: r.get::<_, i64>(3)? as u64,
                    created_at: r.get(4)?,
                })
            })
            .map_err(engine_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(engine_err)
        })
        .await
    }
}

/// One paged user row for the re-wrap worker: `(user_id, ciphertext, nonce_opt)` (audit #29).
pub type RewrapUserRow = (String, Vec<u8>, Option<Vec<u8>>);

/// One paged durable sealed-secret row: `(primary_key, ciphertext, legacy_nonce_opt)`.
pub type RewrapSealedRow = (String, Vec<u8>, Option<Vec<u8>>);

/// A row of `key_ring_state` for the crypto-status endpoint (audit #29).
#[derive(Debug, Clone)]
pub struct KeyRingStateRow {
    /// Ring id.
    pub id: u16,
    /// Full 64-hex SHA-256(key) durable identity (never key material).
    ///
    /// A legacy database may expose an eight-hex prefix only during startup preflight; the Writer
    /// upgrades it before the server can bind listeners. APIs abbreviate this value separately.
    pub key_hash: String,
    /// Whether this is the active (sealing) key.
    pub is_active: bool,
    /// High-water seal count synced from the active key's in-process counter.
    pub sealed_count: u64,
    /// Wall-clock millis the row was first seen.
    pub created_at: i64,
}

/// SQLite names the write-ahead log sidecar `<database>-wal`; build that path.
pub(crate) fn wal_sidecar_path(db_path: &std::path::Path) -> std::path::PathBuf {
    let mut name = db_path.as_os_str().to_owned();
    name.push("-wal");
    std::path::PathBuf::from(name)
}

/// Turn an EXCLUSIVE resume marker into the inclusive lower bound to seek from.
///
/// The marker names the last *entry* the client saw. Under a delimiter that entry may be a
/// rolled-up CommonPrefix rather than a key, and the whole group was then already returned — so the
/// resume must jump PAST the group instead of landing on its first member, or every page boundary
/// re-emits the group and pagination cannot advance.
///
/// The marker names a group exactly when it equals the CommonPrefix its own key would roll up to.
/// Testing that (rather than "ends with the delimiter") keeps a legitimate *key* that happens to end
/// in the delimiter — the classic `photos/` folder-marker object, listed under `prefix=photos/`
/// where nothing rolls up — an ordinary exclusive key marker. Returns `None` when no finite bound
/// exists above the group, meaning nothing can follow it.
fn seek_after(prefix: &str, delimiter: Option<&str>, marker: &str) -> Option<String> {
    if let Some(delim) = delimiter.filter(|d| !d.is_empty())
        && let Some(rest) = marker.strip_prefix(prefix)
        && let Some(idx) = rest.find(delim)
    {
        let cp = format!("{}{}{}", prefix, &rest[..idx], delim);
        if cp == marker {
            return prefix_upper_bound(marker);
        }
    }
    Some(successor(marker))
}

/// Usable rows per SQL batch when the page still needs `remaining` output entries.
///
/// Demand-sized so a one- or ten-key page does not decode and discard a full `LIST_BATCH` of rows.
/// Clamped to at least one row because a delimiter collapse can fill the page exactly and the next
/// batch still has to probe for the truncation lookahead. `LIST_BATCH` stays the hard ceiling.
fn list_batch_size(remaining: usize) -> usize {
    remaining.clamp(1, LIST_BATCH)
}

/// The efficient listing implementation: half-open range seek with delimiter skip-scan.
///
/// Two resume channels, with deliberately different semantics:
/// * `cursor` is an INCLUSIVE lower bound (the first key not yet returned). It carries the opaque
///   v2 continuation token and every internal paging loop, and — paired with `version_id_marker` —
///   the S3 `key-marker`+`version-id-marker` pair, which resumes *within* a multi-version key.
/// * `start_after` is EXCLUSIVE: it names the last entry the client already saw. It carries S3's
///   `start-after` and `marker` (v1) and the unpaired `key-marker`, all of which S3 defines as
///   "start listing AFTER this specified key".
fn list_impl(
    conn: &Connection,
    bucket: &str,
    query: &ListQuery,
    latest_only: bool,
) -> Result<ListPage<ObjectSummary>, MetaError> {
    let prefix = query.prefix.clone().unwrap_or_default();
    let upper = prefix_upper_bound(&prefix);
    let limit = query.limit.max(1) as usize;

    // Inclusive lower bound = max(prefix, cursor, seek_after(start_after)).
    let mut seek = prefix.clone();
    if let Some(c) = &query.cursor
        && c.as_str() > seek.as_str()
    {
        seek = c.clone();
    }
    if let Some(sa) = &query.start_after {
        match seek_after(&prefix, query.delimiter.as_deref(), sa) {
            Some(s) if s > seek => seek = s,
            Some(_) => {}
            // No finite bound above the marker's group: nothing can follow it.
            None => return Ok(ListPage::default()),
        }
    }

    // For version listings, a version-id marker resumes strictly after `(cursor_key, marker)`
    // within the marker key. Versions sort `version_id DESC`, so entries already returned for that
    // key have `version_id >= marker`. The pair is pushed into every SQL batch below: filtering it
    // after `LIMIT` can fill a whole batch with already-returned versions when one key has deep
    // history, leaving the listing unable to advance.
    let vid_marker = if latest_only {
        None
    } else {
        query
            .version_id_marker
            .as_deref()
            .zip(query.cursor.as_deref())
            .map(|(vid, key)| (key.to_owned(), vid.to_owned()))
    };

    // A current listing of a bucket that has ever held versions seeks the slim current-version
    // index (v45) so it reads one row per key rather than every historical version. An
    // unversioned bucket holds exactly one row per key, where the clustered scan is already one
    // read per row and the index would only add a lookup.
    let current_index = latest_only && bucket_has_history(conn, bucket)?;

    let mut page: ListPage<ObjectSummary> = ListPage::default();
    let mut seen_cp = std::collections::HashSet::new();

    'outer: loop {
        // Demand-sized batch: fetch only what this page still needs, plus one lookahead row. The
        // `+ 1` is what distinguishes "exactly filled" from "more rows exist" — a page filled by
        // exactly `batch` rows is truncated only if that extra row came back. The lookahead is
        // therefore *processed* too (and only ever seen by the fullness check, which runs before
        // every push, so it can never over-fill the page). A delimiter collapse can fill the page
        // (or consume fewer entries than rows) without filling `batch`, so the outer loop keeps
        // re-seeking from the advanced `seek` until the page is full or the range is exhausted.
        // `batch + 1` never exceeds `LIST_BATCH + 1`.
        let remaining = limit.saturating_sub(page.items.len() + page.common_prefixes.len());
        let batch = list_batch_size(remaining);
        let rows = fetch_rows(
            conn,
            bucket,
            &seek,
            upper.as_deref(),
            latest_only,
            current_index,
            vid_marker
                .as_ref()
                .map(|(key, version)| (key.as_str(), version.as_str())),
            query.visible_at,
            batch + 1,
        )?;
        if rows.is_empty() {
            break;
        }
        let mut exhausted = rows.len() <= batch;
        for summary in rows.into_iter().take(batch + 1) {
            let key = summary.key.as_str().to_owned();
            // An empty delimiter is "no delimiter" (S3): guard against `"".find` matching at 0.
            let cp = if let Some(delim) = query.delimiter.as_deref().filter(|d| !d.is_empty()) {
                let rest = &key[prefix.len()..];
                rest.find(delim)
                    .map(|idx| format!("{}{}{}", prefix, &rest[..idx], delim))
            } else {
                None
            };
            if let Some(cp) = &cp
                && seen_cp.contains(cp)
            {
                // A prefetched row from a group already emitted on this page: it cannot produce
                // a new result, so never let it trigger truncation or a misleading next cursor.
                continue;
            }
            if page.items.len() + page.common_prefixes.len() >= limit {
                page.truncated = true;
                if latest_only {
                    // Current-object listing (one row per key): resume at the first unreturned key.
                    page.next_cursor = Some(summary.key.as_str().to_owned());
                } else {
                    // Version listing. Which entry ended the page? CommonPrefixes and keys
                    // interleave in ONE ascending sequence (a group sorts at the position of its
                    // first member), so the greater of the two tails is the later-emitted one.
                    let last_item = page
                        .items
                        .last()
                        .map(|i| (i.key.as_str().to_owned(), i.version_id.as_str().to_owned()));
                    let last_cp = page.common_prefixes.last().cloned();
                    let cp_ended_the_page = match (&last_item, &last_cp) {
                        (Some((k, _)), Some(cp)) => cp.as_str() > k.as_str(),
                        (None, Some(_)) => true,
                        _ => false,
                    };
                    if cp_ended_the_page {
                        // Ended on a rolled-up group: resume with a BARE key marker naming that
                        // prefix. An unpaired marker is exclusive and skips the whole group (see
                        // the `start_after` seek above), so no version under it is returned twice.
                        page.next_cursor = last_cp;
                    } else if let Some((key, version)) = last_item {
                        // Ended on a key: resume at the LAST RETURNED (key, version_id). The next
                        // page re-seeks that key and the version-id marker skips the versions
                        // already returned (`version_id >= marker`), so paging within a
                        // multi-version key is gap-free and duplicate-free.
                        page.next_cursor = Some(key);
                        page.next_version_id_marker = Some(version);
                    } else {
                        page.next_cursor = Some(summary.key.as_str().to_owned());
                    }
                }
                break 'outer;
            }
            if let Some(cp) = cp {
                seen_cp.insert(cp.clone());
                page.common_prefixes.push(cp.clone());
                // Skip every key under this common prefix, including the remaining prefetched
                // rows of this batch: advance the SQL seek past the group and keep consuming the
                // rows already in hand instead of re-querying after every prefix.
                match prefix_upper_bound(&cp) {
                    Some(next) => seek = next,
                    None => {
                        exhausted = true;
                        break;
                    }
                }
                continue;
            }
            seek = successor(&key);
            page.items.push(summary);
        }
        if exhausted {
            break;
        }
    }
    Ok(page)
}

#[cfg(test)]
thread_local! {
    static FETCH_ROWS_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal listing helper; parameters mirror the SQL paging shape"
)]
fn fetch_rows(
    conn: &Connection,
    bucket: &str,
    seek: &str,
    upper: Option<&str>,
    latest_only: bool,
    current_index: bool,
    version_marker: Option<(&str, &str)>,
    visible_at: Option<Timestamp>,
    limit: usize,
) -> Result<Vec<ObjectSummary>, MetaError> {
    #[cfg(test)]
    FETCH_ROWS_CALLS.with(|calls| calls.set(calls.get() + 1));
    let visible_at = visible_at.map_or(i64::MAX, Timestamp::as_millis);
    let mut sql = String::from(
        "SELECT key, version_id, is_latest, is_delete_marker, etag, size_logical, updated_at, \
         storage_class, owner_id, id, expire_at FROM object_versions",
    );
    if current_index {
        sql.push_str(" INDEXED BY idx_object_versions_current");
    }
    sql.push_str(" WHERE bucket_name = ?1 AND key >= ?2");
    if latest_only {
        sql.push_str(" AND is_latest = 1 AND is_delete_marker = 0");
    }
    if upper.is_some() {
        sql.push_str(" AND key < ?3");
    }
    if version_marker.is_some() {
        // Resume after the ordered `(key ASC, version_id DESC)` pair before LIMIT is applied.
        // `key >= ?2` retains the prefix/range seek; this predicate removes the returned prefix of
        // the marker key while leaving every later key eligible.
        sql.push_str(" AND (key > ?5 OR (key = ?5 AND version_id < ?6))");
    }
    let visible_param = if version_marker.is_some() { "?7" } else { "?5" };
    sql.push_str(&format!(
        " AND (expire_at IS NULL OR expire_at > {visible_param})"
    ));
    if latest_only {
        sql.push_str(" ORDER BY key ASC");
    } else {
        sql.push_str(" ORDER BY key ASC, version_id DESC");
    }
    sql.push_str(" LIMIT ?4");

    let mut stmt = conn.prepare_cached(&sql).map_err(engine_err)?;
    let limit = limit as i64;
    let map = model::object_summary_from_row;
    let rows = match (upper, version_marker) {
        (Some(ub), Some((key, version))) => stmt.query_map(
            params![bucket, seek, ub, limit, key, version, visible_at],
            map,
        ),
        (None, Some((key, version))) => stmt.query_map(
            params![
                bucket,
                seek,
                rusqlite::types::Null,
                limit,
                key,
                version,
                visible_at
            ],
            map,
        ),
        (Some(ub), None) => stmt.query_map(params![bucket, seek, ub, limit, visible_at], map),
        (None, None) => stmt.query_map(
            params![bucket, seek, rusqlite::types::Null, limit, visible_at],
            map,
        ),
    }
    .map_err(engine_err)?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(engine_err)
}

/// Whether a bucket is, or has been, versioned, so a key may carry historical versions. A
/// suspended bucket keeps the versions written while it was enabled. A bucket that no longer
/// exists lists nothing either way.
fn bucket_has_history(conn: &Connection, bucket: &str) -> Result<bool, MetaError> {
    conn.prepare_cached("SELECT versioning_state FROM buckets WHERE name = ?1")
        .map_err(engine_err)?
        .query_row(params![bucket], |r| r.get::<_, String>(0))
        .optional()
        .map_err(engine_err)
        .map(|state| state.is_some_and(|state| state != "unversioned"))
}

#[async_trait::async_trait]
impl MetadataStore for SqliteMetadataStore {
    async fn storage_baseline_states(
        &self,
    ) -> Result<Vec<cairn_types::storage_baseline::StorageBaselineState>, MetaError> {
        self.with_read(|conn| Ok(vec![crate::baseline::state(conn)?]))
            .await
    }
    async fn storage_baseline_pending(
        &self,
    ) -> Result<cairn_types::storage_baseline::StorageBaselinePending, MetaError> {
        self.with_read(crate::baseline::pending).await
    }
    async fn storage_path_owners(
        &self,
        paths: &[StoragePath],
    ) -> Result<Vec<cairn_types::storage_baseline::StoragePathOwnership>, MetaError> {
        if paths.len() > cairn_types::storage_baseline::STORAGE_BASELINE_PAGE_LIMIT {
            return Err(MetaError::Engine(
                "storage ownership page exceeds bound".into(),
            ));
        }
        let paths = paths.to_vec();
        self.with_read(move |conn| crate::baseline::owners(conn, &paths))
            .await
    }
    async fn enumerate_storage_authority(
        &self,
        cursor: Option<&cairn_types::storage_baseline::StorageAuthorityCursor>,
        limit: u32,
    ) -> Result<cairn_types::storage_baseline::StorageAuthorityPage, MetaError> {
        let cursor = cursor.cloned();
        self.with_read(move |conn| crate::baseline::authority(conn, cursor.as_ref(), limit))
            .await
    }

    async fn submit(&self, mutation: Mutation) -> Result<MutationOutcome, MetaError> {
        let _guard = match self.eligibility_stripe(&mutation) {
            Some(stripe) => Some(stripe.read().await),
            None => None,
        };
        self.writer.submit(mutation).await
    }

    async fn submit_shared(
        &self,
        mutation: std::sync::Arc<Mutation>,
    ) -> Result<MutationOutcome, MetaError> {
        let _guard = match self.eligibility_stripe(&mutation) {
            Some(stripe) => Some(stripe.read().await),
            None => None,
        };
        self.writer.submit_shared(mutation).await
    }

    async fn read_probe(&self) -> Result<(), MetaError> {
        self.with_read(|conn| {
            conn.query_row(READ_PROBE_SQL, [], |_| Ok(()))
                .map_err(engine_err)
        })
        .await
    }

    async fn get_bucket(&self, name: &BucketName) -> Result<Option<Bucket>, MetaError> {
        let name = name.as_str().to_owned();
        self.with_read(move |conn| {
            // Hot on every authenticated request: a cached statement avoids re-parsing the bucket
            // row projection (and re-mapping its column names) per request.
            conn.prepare_cached("SELECT * FROM buckets WHERE name=?1")
                .map_err(engine_err)?
                .query_row(params![name], model::bucket_from_row)
                .optional()
                .map_err(engine_err)
        })
        .await
    }

    async fn list_buckets(&self, owner: Option<&UserId>) -> Result<Vec<Bucket>, MetaError> {
        let owner = owner.map(|o| o.0.clone());
        self.with_read(move |conn| {
            let (sql, bind): (&str, Vec<String>) = match &owner {
                Some(o) => (
                    "SELECT * FROM buckets WHERE owner_id=?1 ORDER BY name",
                    vec![o.clone()],
                ),
                None => ("SELECT * FROM buckets ORDER BY name", vec![]),
            };
            let mut stmt = conn.prepare_cached(sql).map_err(engine_err)?;
            let rows = stmt
                .query_map(rusqlite::params_from_iter(bind), model::bucket_from_row)
                .map_err(engine_err)?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)
        })
        .await
    }

    async fn get_bucket_config(
        &self,
        name: &BucketName,
        aspect: ConfigAspect,
    ) -> Result<Option<ConfigDoc>, MetaError> {
        let name = name.as_str().to_owned();
        let aspect = crate::apply::aspect_str(aspect);
        self.with_read(move |conn| {
            // Authorization reads several aspects per request; re-preparing this projection every
            // time was a measurable share of GET CPU.
            conn.prepare_cached("SELECT doc FROM bucket_config WHERE bucket_name=?1 AND aspect=?2")
                .map_err(engine_err)?
                .query_row(params![name, aspect], |r| r.get::<_, String>(0))
                .optional()
                .map_err(engine_err)
                .map(|o| o.map(ConfigDoc))
        })
        .await
    }

    async fn get_account_public_access_block(&self) -> Result<PublicAccessBlock, MetaError> {
        self.with_read(move |conn| {
            let v: Option<String> = conn
                .prepare_cached("SELECT v FROM account_config WHERE k='public_access_block'")
                .map_err(engine_err)?
                .query_row([], |r| r.get(0))
                .optional()
                .map_err(engine_err)?;
            // Fail CLOSED on a present-but-unparseable value: the all-false default disables every
            // account-wide public-access restriction, so silently returning it on a corrupt row would
            // quietly turn the guardrail OFF (audit 2026-07). A row that is absent (no BPA configured)
            // still returns the default; only a corrupt stored value errors, so authorization denies
            // rather than opens.
            match v {
                None => Ok(PublicAccessBlock::default()),
                Some(s) => serde_json::from_str(&s).map_err(|e| {
                    MetaError::Engine(format!("corrupt account public_access_block: {e}"))
                }),
            }
        })
        .await
    }

    async fn get_bucket_quota(&self, bucket: &BucketName) -> Result<Option<u64>, MetaError> {
        let name = bucket.as_str().to_owned();
        self.with_read(move |conn| {
            // `quota_bytes` is a nullable column added in migration v2; the outer `Option`
            // distinguishes "no such bucket", the inner `Option` distinguishes "no quota set".
            let quota: Option<Option<i64>> = conn
                .prepare_cached("SELECT quota_bytes FROM buckets WHERE name=?1")
                .map_err(engine_err)?
                .query_row(params![name], |r| r.get(0))
                .optional()
                .map_err(engine_err)?;
            // Both "no such bucket" and "quota NULL" present to the reader as "no quota". A stored
            // negative is clamped to 0 defensively (writes only ever store non-negative values).
            Ok(quota.flatten().map(|q| q.max(0) as u64))
        })
        .await
    }

    async fn get_user_quota(&self, user: &UserId) -> Result<Option<u64>, MetaError> {
        let id = user.0.clone();
        self.with_read(move |conn| {
            let quota: Option<i64> = conn
                .prepare_cached("SELECT quota_bytes FROM users WHERE id=?1")
                .map_err(engine_err)?
                .query_row(params![id], |r| r.get(0))
                .optional()
                .map_err(engine_err)?
                .flatten();
            // "no such user" and "quota NULL" both present as "no quota"; clamp a stored negative.
            Ok(quota.map(|q| q.max(0) as u64))
        })
        .await
    }

    async fn is_bucket_empty(&self, name: &BucketName) -> Result<bool, MetaError> {
        let name = name.as_str().to_owned();
        self.with_read(move |conn| {
            let exists: bool = conn
                .query_row(
                    // Empty means NO object_versions rows (any version or delete marker) AND no
                    // in-progress multipart uploads — so S3 DeleteBucket correctly refuses a bucket
                    // that still holds version history OR a live upload (audit #3; multipart added
                    // 2026-07: a bucket with staged-but-uncompleted parts must not be deletable, or
                    // the session rows and their part blobs leak).
                    "SELECT EXISTS(SELECT 1 FROM object_versions WHERE bucket_name=?1) \
                          OR EXISTS(SELECT 1 FROM multipart_uploads WHERE bucket_name=?1)",
                    params![name],
                    |r| r.get::<_, i64>(0),
                )
                .map_err(engine_err)?
                != 0;
            Ok(!exists)
        })
        .await
    }

    async fn current_version(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
    ) -> Result<Option<ObjectVersionRow>, MetaError> {
        let (b, k) = (bucket.as_str().to_owned(), key.as_str().to_owned());
        self.with_read(move |conn| {
            conn.prepare_cached(
                "SELECT * FROM object_versions INDEXED BY idx_object_versions_current
                 WHERE bucket_name=?1 AND key=?2 AND is_latest=1",
            )
            .map_err(engine_err)?
            .query_row(params![b, k], model::object_version_from_row)
            .optional()
            .map_err(engine_err)
        })
        .await
    }

    async fn get_version(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<Option<ObjectVersionRow>, MetaError> {
        let (b, k, v) = (
            bucket.as_str().to_owned(),
            key.as_str().to_owned(),
            version.as_str().to_owned(),
        );
        self.with_read(move |conn| {
            conn.prepare_cached(
                "SELECT * FROM object_versions WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
            )
            .map_err(engine_err)?
            .query_row(params![b, k, v], model::object_version_from_row)
            .optional()
            .map_err(engine_err)
        })
        .await
    }

    async fn list_current(
        &self,
        bucket: &BucketName,
        query: &ListQuery,
    ) -> Result<ListPage<ObjectSummary>, MetaError> {
        let (b, q) = (bucket.as_str().to_owned(), query.clone());
        self.with_read(move |conn| list_impl(conn, &b, &q, true))
            .await
    }

    async fn list_versions(
        &self,
        bucket: &BucketName,
        query: &ListQuery,
    ) -> Result<ListPage<ObjectSummary>, MetaError> {
        let (b, q) = (bucket.as_str().to_owned(), query.clone());
        self.with_read(move |conn| list_impl(conn, &b, &q, false))
            .await
    }

    async fn enumerate_storage_paths(
        &self,
        bucket: &BucketName,
        cursor: Option<&str>,
        batch: u32,
    ) -> Result<ListPage<StoragePath>, MetaError> {
        let (b, cursor) = (bucket.as_str().to_owned(), cursor.unwrap_or("").to_owned());
        self.with_read(move |conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT storage_path FROM object_versions
                     WHERE bucket_name=?1 AND storage_path IS NOT NULL AND storage_path > ?2
                     ORDER BY storage_path LIMIT ?3",
                )
                .map_err(engine_err)?;
            let rows = stmt
                .query_map(params![b, cursor, i64::from(batch) + 1], |r| {
                    r.get::<_, String>(0)
                })
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)?;
            let truncated = rows.len() > batch as usize;
            let mut items: Vec<String> = rows;
            items.truncate(batch as usize);
            let next_cursor = if truncated {
                items.last().cloned()
            } else {
                None
            };
            Ok(ListPage {
                items: items.into_iter().map(StoragePath::from_string).collect(),
                common_prefixes: Vec::new(),
                next_cursor,
                next_version_id_marker: None,
                truncated,
            })
        })
        .await
    }

    async fn get_object_tags(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<Vec<(String, String)>, MetaError> {
        let (b, k, v) = (
            bucket.as_str().to_owned(),
            key.as_str().to_owned(),
            version.as_str().to_owned(),
        );
        self.with_read(move |conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT tag_key, tag_value FROM object_tags WHERE bucket_name=?1 AND key=?2 AND version_id=?3 ORDER BY tag_key",
                )
                .map_err(engine_err)?;
            let rows = stmt
                .query_map(params![b, k, v], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)?;
            Ok(rows)
        })
        .await
    }

    async fn get_object_lock(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<cairn_types::object::ObjectLockState, MetaError> {
        let (b, k, v) = (
            bucket.as_str().to_owned(),
            key.as_str().to_owned(),
            version.as_str().to_owned(),
        );
        self.with_read(move |conn| {
            let row: Option<(Option<String>, Option<i64>, i64)> = conn
                .prepare_cached(
                    "SELECT lock_mode, retain_until, legal_hold FROM object_locks WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
                )
                .map_err(engine_err)?
                .query_row(params![b, k, v], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .optional()
                .map_err(engine_err)?;
            Ok(match row {
                Some((mode, until, legal_hold)) => {
                    crate::model::object_lock_state_from_columns(mode, until, legal_hold)?
                }
                None => cairn_types::object::ObjectLockState::default(),
            })
        })
        .await
    }

    async fn get_multipart(
        &self,
        upload: &UploadId,
    ) -> Result<Option<MultipartSession>, MetaError> {
        let id = upload.as_str().to_owned();
        self.with_read(move |conn| {
            conn.prepare_cached("SELECT * FROM multipart_uploads WHERE id=?1")
                .map_err(engine_err)?
                .query_row(params![id], model::multipart_from_row)
                .optional()
                .map_err(engine_err)
        })
        .await
    }

    async fn list_parts(
        &self,
        upload: &UploadId,
        part_number_marker: u16,
        limit: u32,
    ) -> Result<ListPage<PartRecord>, MetaError> {
        let id = upload.as_str().to_owned();
        self.with_read(move |conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT * FROM multipart_parts WHERE upload_id=?1 AND part_number>?2 ORDER BY part_number LIMIT ?3",
                )
                .map_err(engine_err)?;
            let rows = stmt
                .query_map(params![id, part_number_marker, i64::from(limit) + 1], model::part_from_row)
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)?;
            let truncated = rows.len() > limit as usize;
            let mut items = rows;
            items.truncate(limit as usize);
            let next_cursor = if truncated { items.last().map(|p| p.part_number.to_string()) } else { None };
            Ok(ListPage { items, common_prefixes: Vec::new(), next_cursor, next_version_id_marker: None, truncated })
        })
        .await
    }

    async fn list_multipart_uploads(
        &self,
        bucket: &BucketName,
        query: &ListQuery,
    ) -> Result<ListPage<MultipartSession>, MetaError> {
        let (b, q) = (bucket.as_str().to_owned(), query.clone());
        self.with_read(move |conn| {
            let prefix = q.prefix.clone().unwrap_or_default();
            let upper = prefix_upper_bound(&prefix);
            // S3 pages this listing on the (key-marker, upload-id-marker) PAIR, and rows sort by
            // (key, upload id) — `id` IS the upload id. A key-marker alone skips that key entirely
            // ("only keys lexicographically greater than the marker are listed"); paired with an
            // upload-id-marker it resumes mid-key, which is the only way past a key holding more
            // than `max-uploads` concurrent sessions.
            //
            // The filter is `>=`, not `>`: a marker EQUAL to the prefix is a legitimate resume
            // point (the truncation boundary landed on the key that IS the prefix) and must be
            // kept. Dropping it discarded the upload-id-marker with it — gated on the key-marker
            // below — so a prefix-matching key holding more than `max-uploads` sessions re-served
            // page 1 forever (issue #2). Only a marker strictly BELOW the prefix is a no-op: the
            // seek starts at the prefix regardless.
            let key_marker = q
                .cursor
                .as_deref()
                .filter(|c| *c >= prefix.as_str())
                .map(str::to_owned);
            let upload_marker = key_marker.as_ref().and(q.version_id_marker.clone());
            // Inclusive lower bound for the index seek; the tuple predicate below does the exclusion.
            let seek = key_marker.clone().unwrap_or_else(|| prefix.clone());
            let limit = q.limit.max(1) as usize;
            // Half-open `prefix_upper_bound` seek like the other listings, fetching one extra row to
            // detect truncation.
            let mut sql = String::from(
                "SELECT * FROM multipart_uploads WHERE bucket_name=?1 AND status='active' AND key>=?2",
            );
            let mut args: Vec<rusqlite::types::Value> = vec![b.into(), seek.into()];
            if let Some(ub) = &upper {
                args.push(ub.clone().into());
                sql.push_str(&format!(" AND key<?{}", args.len()));
            }
            match (&key_marker, &upload_marker) {
                (Some(km), Some(uim)) => {
                    args.push(km.clone().into());
                    let i = args.len();
                    args.push(uim.clone().into());
                    let j = args.len();
                    sql.push_str(&format!(" AND (key>?{i} OR (key=?{i} AND id>?{j}))"));
                }
                (Some(km), None) => {
                    args.push(km.clone().into());
                    sql.push_str(&format!(" AND key>?{}", args.len()));
                }
                (None, _) => {}
            }
            args.push(((limit + 1) as i64).into());
            sql.push_str(&format!(" ORDER BY key, id LIMIT ?{}", args.len()));
            let mut stmt = conn.prepare_cached(&sql).map_err(engine_err)?;
            let rows = stmt
                .query_map(rusqlite::params_from_iter(args), model::multipart_from_row)
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)?;
            let mut items: Vec<MultipartSession> = rows;
            let truncated = items.len() > limit;
            items.truncate(limit);
            // The next page resumes strictly after the last returned (key, upload id), so paging
            // within a multi-upload key is gap-free and duplicate-free.
            let (next_cursor, next_upload_marker) = match (truncated, items.last()) {
                (true, Some(s)) => (
                    Some(s.key.as_str().to_owned()),
                    Some(s.upload_id.as_str().to_owned()),
                ),
                _ => (None, None),
            };
            Ok(ListPage { items, common_prefixes: Vec::new(), next_cursor, next_version_id_marker: next_upload_marker, truncated })
        })
        .await
    }

    async fn enumerate_stale_sessions(
        &self,
        older_than: Timestamp,
        batch: u32,
    ) -> Result<Vec<MultipartSession>, MetaError> {
        let batch = batch.clamp(1, 1_000);
        self.with_read(move |conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT * FROM multipart_uploads
                     WHERE status='active' AND updated_at < ?1
                     ORDER BY updated_at, id LIMIT ?2",
                )
                .map_err(engine_err)?;
            stmt.query_map(
                params![older_than.0, i64::from(batch)],
                model::multipart_from_row,
            )
            .map_err(engine_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(engine_err)
        })
        .await
    }

    async fn enumerate_stale_multipart_reservations(
        &self,
        older_than: Timestamp,
        batch: u32,
    ) -> Result<Vec<MultipartReservation>, MetaError> {
        let batch = batch.clamp(1, 1_000);
        self.with_read(move |conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT * FROM multipart_part_reservations AS r
                     WHERE created_at < ?1 AND NOT EXISTS (SELECT 1 FROM storage_write_intents WHERE reservation_id=r.attempt_id)
                     ORDER BY created_at, attempt_id LIMIT ?2",
                )
                .map_err(engine_err)?;
            stmt.query_map(
                params![older_than.0, i64::from(batch)],
                model::multipart_reservation_from_row,
            )
            .map_err(engine_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(engine_err)
        })
        .await
    }

    async fn list_multipart_cleanups(
        &self,
        limit: u32,
    ) -> Result<Vec<MultipartCleanup>, MetaError> {
        let limit = limit.clamp(1, 1_000);
        self.with_read(move |conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT * FROM multipart_staging_cleanups WHERE storage_protocol=1
                     ORDER BY storage_path IS NULL, created_at, id LIMIT ?1",
                )
                .map_err(engine_err)?;
            stmt.query_map(params![i64::from(limit)], model::multipart_cleanup_from_row)
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)
        })
        .await
    }

    async fn object_replication_status(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<Option<ReplicationStatus>, MetaError> {
        let (b, k, v) = (
            bucket.as_str().to_owned(),
            key.as_str().to_owned(),
            version.as_str().to_owned(),
        );
        self.with_read(move |conn| {
            let s: Option<String> = conn
                .prepare_cached(
                    "SELECT replication_status FROM object_versions WHERE bucket_name=?1 AND key=?2 AND version_id=?3",
                )
                .map_err(engine_err)?
                .query_row(params![b, k, v], |r| r.get(0))
                .optional()
                .map_err(engine_err)?
                .flatten();
            Ok(s.map(|s| model::repl_status_from(&s)))
        })
        .await
    }

    async fn has_unreplicated_predecessor(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        before: &VersionId,
        target: Option<&str>,
    ) -> Result<bool, MetaError> {
        let (b, k, v) = (
            bucket.as_str().to_owned(),
            key.as_str().to_owned(),
            before.as_str().to_owned(),
        );
        let t = target.map(str::to_owned);
        self.with_read(move |conn| {
            // version_id is uuidv7 (time-ordered), so a strictly-lower id is an earlier write.
            // An earlier version still `pending`/`claimed` is owed to the destination and must ship
            // first (preserve write order). A `failed` predecessor is *settled* — it is terminal and
            // will not ship without an operator retry — so it must NOT block newer versions forever:
            // we treat it like a completed one here and let successors proceed (best-effort /
            // at-least-once, ARCH 20.4). The destination may then carry a newer version while an
            // older one is permanently missing, which is the documented eventual-consistency
            // contract; the alternative (a terminal failure silently freezing a key+target forever)
            // is worse. Scoped to the entry's own target (`target_arn IS ?4` is null-safe so the
            // legacy unstamped/env path matches NULL), so a slow target never blocks a healthy one.
            let exists: bool = conn
                .prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM replication_outbox \
                     WHERE bucket_name=?1 AND key=?2 AND version_id<?3 AND target_arn IS ?4 \
                     AND status NOT IN ('completed','failed'))",
                )
                .map_err(engine_err)?
                .query_row(params![b, k, v, t], |r| r.get(0))
                .map_err(engine_err)?;
            Ok(exists)
        })
        .await
    }

    async fn claim_replication_batch(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<OutboxEntry>, MetaError> {
        // Claiming is a write (it marks entries `claimed` with a lease), routed through the
        // single writer so the select-and-mark is atomic against other workers.
        let outcome = self
            .submit(Mutation::ClaimReplicationBatch {
                limit,
                now,
                lease_secs: REPLICATION_LEASE_SECS,
            })
            .await?;
        match outcome {
            MutationOutcome::ReplicationBatch(entries) => Ok(entries),
            other => Err(MetaError::Engine(format!(
                "unexpected outcome for ClaimReplicationBatch: {other:?}"
            ))),
        }
    }

    async fn list_due_replication(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<OutboxEntry>, MetaError> {
        // Read-only mirror of the claim predicate (pending, or claimed with an expired lease, that
        // has reached its next-attempt time), ordered as the claim orders. No mutation.
        self.with_read(move |conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT * FROM replication_outbox \
                     WHERE next_attempt_at<=?1 \
                       AND (status='pending' OR (status='claimed' AND lease_until<?1)) \
                     ORDER BY priority DESC, next_attempt_at LIMIT ?2",
                )
                .map_err(engine_err)?;
            stmt.query_map(params![now.0, i64::from(limit)], model::outbox_from_row)
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)
        })
        .await
    }

    async fn list_failed_replication(&self, limit: u32) -> Result<Vec<OutboxEntry>, MetaError> {
        // Terminal entries are those the engine marked `status='failed'` (retries exhausted, no
        // further attempt scheduled — see `MarkReplicationFailed { next_attempt_at: None }`). The
        // `idx_outbox_status_next` index serves this status-prefixed range. Most-recently-due first.
        self.with_read(move |conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT * FROM replication_outbox WHERE status='failed' ORDER BY next_attempt_at DESC LIMIT ?1",
                )
                .map_err(engine_err)?;
            stmt.query_map(params![i64::from(limit)], model::outbox_from_row)
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)
        })
        .await
    }

    async fn replication_counts(
        &self,
        bucket: Option<&BucketName>,
    ) -> Result<ReplicationCounts, MetaError> {
        let b = bucket.map(|x| x.as_str().to_owned());
        self.with_read(move |conn| {
            let mut counts = ReplicationCounts::default();
            // Totals by status — one indexed GROUP BY. `?1 IS NULL` makes the bucket filter optional.
            let mut stmt = conn
                .prepare_cached(
                    "SELECT status, COUNT(*) FROM replication_outbox \
                     WHERE status IN ('pending','claimed','failed') \
                       AND (?1 IS NULL OR bucket_name = ?1) GROUP BY status",
                )
                .map_err(engine_err)?;
            let rows = stmt
                .query_map(params![b], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? as u64))
                })
                .map_err(engine_err)?;
            for row in rows {
                let (status, n) = row.map_err(engine_err)?;
                match status.as_str() {
                    "pending" => counts.pending = n,
                    "claimed" => counts.claimed = n,
                    "failed" => counts.failed = n,
                    _ => {}
                }
            }
            drop(stmt);
            // Completed rows are retained for the retention window but are not active work.
            // Count them on the status index instead of scanning the whole outbox.
            counts.completed = conn
                .prepare_cached(
                    "SELECT COUNT(*) FROM replication_outbox \
                     WHERE status='completed' AND (?1 IS NULL OR bucket_name = ?1)",
                )
                .map_err(engine_err)?
                .query_row(params![b], |r| r.get::<_, i64>(0))
                .map_err(engine_err)? as u64;
            // Per-target waiting/active/failed breakdown (idle targets are dropped below).
            let mut stmt = conn
                .prepare_cached(
                    "SELECT target_arn, \
                     SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END), \
                     SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END), \
                     SUM(CASE WHEN status='claimed' THEN 1 ELSE 0 END) \
                     FROM replication_outbox \
                     WHERE status IN ('pending','claimed','failed') \
                       AND (?1 IS NULL OR bucket_name = ?1) \
                     GROUP BY target_arn",
                )
                .map_err(engine_err)?;
            let rows = stmt
                .query_map(params![b], |r| {
                    Ok((
                        r.get::<_, Option<String>>(0)?,
                        r.get::<_, i64>(1)? as u64,
                        r.get::<_, i64>(2)? as u64,
                        r.get::<_, i64>(3)? as u64,
                    ))
                })
                .map_err(engine_err)?;
            for row in rows {
                let (target_arn, pending, failed, claimed) = row.map_err(engine_err)?;
                if pending > 0 || claimed > 0 || failed > 0 {
                    counts.by_target.push(ReplicationTargetCounts {
                        target_arn,
                        pending,
                        claimed,
                        failed,
                    });
                }
            }
            // Oldest still-pending enqueue time (0 = none / all pre-migration unknowns).
            counts.oldest_pending_at_ms = conn
                .query_row(
                    "SELECT COALESCE(MIN(NULLIF(enqueued_at, 0)), 0) FROM replication_outbox \
                     WHERE status='pending' AND (?1 IS NULL OR bucket_name = ?1)",
                    params![b],
                    |r| r.get(0),
                )
                .map_err(engine_err)?;
            Ok(counts)
        })
        .await
    }

    async fn claim_webhook_batch(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<WebhookEntry>, MetaError> {
        let outcome = self
            .submit(Mutation::ClaimWebhookBatch {
                limit,
                now,
                lease_secs: REPLICATION_LEASE_SECS,
            })
            .await?;
        match outcome {
            MutationOutcome::WebhookBatch(entries) => Ok(entries),
            other => Err(MetaError::Engine(format!(
                "unexpected outcome for ClaimWebhookBatch: {other:?}"
            ))),
        }
    }
    async fn list_due_webhooks(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<WebhookEntry>, MetaError> {
        self.with_read(move |conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT * FROM events_outbox \
                     WHERE next_attempt_at<=?1 \
                       AND (status='pending' OR (status='claimed' AND lease_until<?1)) \
                     ORDER BY priority DESC, next_attempt_at LIMIT ?2",
                )
                .map_err(engine_err)?;
            stmt.query_map(params![now.0, i64::from(limit)], model::webhook_from_row)
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)
        })
        .await
    }
    async fn list_failed_webhooks(&self, limit: u32) -> Result<Vec<WebhookEntry>, MetaError> {
        self.with_read(move |conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT * FROM events_outbox WHERE status='failed' ORDER BY next_attempt_at DESC LIMIT ?1",
                )
                .map_err(engine_err)?;
            stmt.query_map(params![i64::from(limit)], model::webhook_from_row)
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)
        })
        .await
    }

    async fn user_by_bearer_key(
        &self,
        access_key_id: &str,
    ) -> Result<Option<UserWithBearerHash>, MetaError> {
        let id = access_key_id.to_owned();
        self.with_read(move |conn| {
            conn.query_row(
                "SELECT * FROM users WHERE access_key_id=?1",
                params![id],
                model::user_with_bearer_from_row,
            )
            .optional()
            .map_err(engine_err)
        })
        .await
    }

    async fn user_by_sigv4_key(
        &self,
        access_key_id: &str,
    ) -> Result<Option<UserSigV4Credentials>, MetaError> {
        let id = access_key_id.to_owned();
        self.with_read(move |conn| {
            conn.query_row(
                "SELECT * FROM users WHERE sigv4_access_key_id=?1",
                params![id],
                model::user_sigv4_from_row,
            )
            .optional()
            .map_err(engine_err)
            .map(Option::flatten)
        })
        .await
    }

    async fn user_by_session_key(
        &self,
        access_key_id: &str,
    ) -> Result<Option<UserSessionCredentials>, MetaError> {
        let id = access_key_id.to_owned();
        self.with_read(move |conn| {
            conn.query_row(
                "SELECT s.parent_user_id, s.secret_ciphertext, s.secret_nonce, \
                        s.session_token_hash, s.inline_policy, s.expires_at, \
                        u.display_name, u.is_active \
                 FROM session_credentials s \
                 LEFT JOIN users u ON u.id = s.parent_user_id \
                 WHERE s.access_key_id = ?1",
                params![id],
                |r| {
                    Ok(UserSessionCredentials {
                        parent_user_id: UserId(r.get::<_, String>(0)?),
                        secret_ciphertext: r.get::<_, Vec<u8>>(1)?,
                        secret_nonce: r.get::<_, Option<Vec<u8>>>(2)?.unwrap_or_default(),
                        session_token_hash: r.get::<_, String>(3)?,
                        inline_policy: r.get::<_, Option<String>>(4)?,
                        expires_at: Timestamp(r.get::<_, i64>(5)?),
                        parent_display_name: r.get::<_, Option<String>>(6)?.unwrap_or_default(),
                        // A session whose parent row is gone (LEFT JOIN NULL) is treated as inactive.
                        parent_is_active: r.get::<_, Option<i64>>(7)?.unwrap_or(0) != 0,
                    })
                },
            )
            .optional()
            .map_err(engine_err)
        })
        .await
    }

    async fn list_session_credentials(
        &self,
        now: Timestamp,
    ) -> Result<Vec<SessionCredentialSummary>, MetaError> {
        self.with_read(move |conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT access_key_id, parent_user_id, inline_policy, created_at, expires_at \
                     FROM session_credentials WHERE expires_at > ?1 ORDER BY created_at DESC",
                )
                .map_err(engine_err)?;
            let rows = stmt
                .query_map(params![now.0], |r| {
                    Ok(SessionCredentialSummary {
                        access_key_id: r.get::<_, String>(0)?,
                        parent_user_id: UserId(r.get::<_, String>(1)?),
                        has_inline_policy: r.get::<_, Option<String>>(2)?.is_some(),
                        created_at: Timestamp(r.get::<_, i64>(3)?),
                        expires_at: Timestamp(r.get::<_, i64>(4)?),
                    })
                })
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)?;
            Ok(rows)
        })
        .await
    }

    async fn oidc_config(&self) -> Result<Option<cairn_types::meta::OidcConfigRecord>, MetaError> {
        self.with_read(crate::oidc::config).await
    }

    async fn oidc_identity(
        &self,
        issuer: &str,
        subject: &str,
    ) -> Result<Option<cairn_types::meta::OidcIdentity>, MetaError> {
        let issuer = issuer.to_owned();
        let subject = subject.to_owned();
        self.with_read(move |conn| crate::oidc::identity(conn, &issuer, &subject))
            .await
    }

    async fn oidc_session_user(
        &self,
        token_hash: &str,
        now: Timestamp,
    ) -> Result<Option<cairn_types::meta::OidcSessionUser>, MetaError> {
        let token_hash = token_hash.to_owned();
        self.with_read(move |conn| crate::oidc::session_user(conn, &token_hash, now))
            .await
    }

    async fn count_users(&self) -> Result<u64, MetaError> {
        self.with_read(move |conn| {
            conn.query_row("SELECT COUNT(*) FROM users", [], |r| r.get::<_, i64>(0))
                .map_err(engine_err)
                .map(|n| n as u64)
        })
        .await
    }

    async fn list_users(&self) -> Result<Vec<User>, MetaError> {
        self.with_read(move |conn| {
            let mut stmt = conn
                .prepare_cached("SELECT * FROM users ORDER BY created_at")
                .map_err(engine_err)?;
            stmt.query_map([], model::user_from_row)
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)
        })
        .await
    }

    async fn get_user_policy(&self, user_id: &UserId) -> Result<Option<String>, MetaError> {
        let id = user_id.0.as_str().to_owned();
        self.with_read(move |conn| {
            conn.query_row("SELECT policy FROM users WHERE id=?1", params![id], |r| {
                r.get::<_, Option<String>>(0)
            })
            .optional()
            .map(Option::flatten)
            .map_err(engine_err)
        })
        .await
    }

    async fn list_import_jobs(
        &self,
        query: &ImportJobListQuery,
    ) -> Result<ImportJobPage, MetaError> {
        let query = query.clone();
        self.with_read(move |conn| {
            // Explicitly excludes secret_ciphertext/secret_nonce so a secret can never be read back.
            // Fetch one look-ahead row to derive a keyset cursor without a COUNT/table scan.
            const COLS: &str = "id, source_endpoint, source_region, access_key_id, ca_cert_pem, \
                insecure_skip_verify, workers, state, objects_done, objects_total, bytes_done, \
                bytes_total, last_error, created_at, updated_at";
            let limit = query.bounded_limit();
            let fetch = i64::from(limit) + 1;
            let jobs = if let Some(cursor) = query.cursor {
                let mut stmt = conn
                    .prepare_cached(&format!(
                        "SELECT {COLS} FROM import_jobs \
                         WHERE created_at < ?1 OR (created_at = ?1 AND id < ?2) \
                         ORDER BY created_at DESC, id DESC LIMIT ?3"
                    ))
                    .map_err(engine_err)?;
                stmt.query_map(
                    params![cursor.created_at.0, cursor.id, fetch],
                    model::import_job_summary_from_row,
                )
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)?
            } else {
                let mut stmt = conn
                    .prepare_cached(&format!(
                        "SELECT {COLS} FROM import_jobs \
                         ORDER BY created_at DESC, id DESC LIMIT ?1"
                    ))
                    .map_err(engine_err)?;
                stmt.query_map(params![fetch], model::import_job_summary_from_row)
                    .map_err(engine_err)?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(engine_err)?
            };
            Ok(ImportJobPage::from_overfetch(jobs, limit))
        })
        .await
    }

    async fn next_import_job_id(&self, state: ImportState) -> Result<Option<String>, MetaError> {
        let state = model::import_state_str(state).to_owned();
        self.with_read(move |conn| {
            conn.query_row(
                "SELECT id FROM import_jobs WHERE state=?1 \
                 ORDER BY created_at ASC, id ASC LIMIT 1",
                params![state],
                |row| row.get(0),
            )
            .optional()
            .map_err(engine_err)
        })
        .await
    }

    async fn expired_running_import_job_ids(
        &self,
        now: Timestamp,
    ) -> Result<Vec<String>, MetaError> {
        let state = model::import_state_str(ImportState::Running).to_owned();
        self.with_read(move |conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT id FROM import_jobs \
                     WHERE state=?1 AND lease_until IS NOT NULL AND lease_until < ?2 \
                     ORDER BY created_at ASC, id ASC",
                )
                .map_err(engine_err)?;
            stmt.query_map(params![state, now.0], |row| row.get(0))
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<String>>>()
                .map_err(engine_err)
        })
        .await
    }

    async fn get_import_job(&self, id: &str) -> Result<Option<ImportJob>, MetaError> {
        let id = id.to_owned();
        self.with_read(move |conn| {
            conn.query_row(
                "SELECT id, source_endpoint, source_region, access_key_id, ca_cert_pem, \
                 insecure_skip_verify, workers, state, buckets_json, objects_done, objects_total, \
                 bytes_done, bytes_total, last_error, created_at, updated_at \
                 FROM import_jobs WHERE id=?1",
                params![id],
                model::import_job_from_row,
            )
            .optional()
            .map_err(engine_err)
        })
        .await
    }

    async fn get_import_job_record(&self, id: &str) -> Result<Option<ImportJobRecord>, MetaError> {
        let id = id.to_owned();
        self.with_read(move |conn| {
            conn.query_row(
                "SELECT * FROM import_jobs WHERE id=?1",
                params![id],
                model::import_job_record_from_row,
            )
            .optional()
            .map_err(engine_err)
        })
        .await
    }

    async fn list_activity(&self, limit: u32) -> Result<Vec<ActivityEntry>, MetaError> {
        self.with_read(move |conn| {
            let mut stmt = conn
                .prepare_cached("SELECT * FROM activity ORDER BY at DESC LIMIT ?1")
                .map_err(engine_err)?;
            stmt.query_map(params![i64::from(limit)], model::activity_from_row)
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)
        })
        .await
    }

    async fn get_share_by_id(&self, id: &str) -> Result<Option<ShareRow>, MetaError> {
        let id = id.to_owned();
        self.with_read(move |conn| {
            conn.query_row(
                "SELECT * FROM object_shares WHERE id=?1",
                params![id],
                model::share_from_row,
            )
            .optional()
            .map_err(engine_err)
        })
        .await
    }

    async fn get_share_by_token_hash(
        &self,
        token_hash: &ShareLookupHash,
    ) -> Result<Option<ShareRow>, MetaError> {
        let token_hash = token_hash.as_bytes().to_vec();
        self.with_read(move |conn| {
            conn.query_row(
                "SELECT * FROM object_shares WHERE token_hash=?1",
                params![token_hash],
                model::share_from_row,
            )
            .optional()
            .map_err(engine_err)
        })
        .await
    }

    async fn list_shares(
        &self,
        bucket: &BucketName,
        key: Option<&ObjectKey>,
    ) -> Result<Vec<ShareRow>, MetaError> {
        let bucket = bucket.as_str().to_owned();
        let key = key.map(|k| k.as_str().to_owned());
        self.with_read(move |conn| match key {
            Some(k) => {
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT * FROM object_shares WHERE bucket_name=?1 AND key=?2 ORDER BY created_at DESC",
                    )
                    .map_err(engine_err)?;
                stmt.query_map(params![bucket, k], model::share_from_row)
                    .map_err(engine_err)?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(engine_err)
            }
            None => {
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT * FROM object_shares WHERE bucket_name=?1 ORDER BY created_at DESC",
                    )
                    .map_err(engine_err)?;
                stmt.query_map(params![bucket], model::share_from_row)
                    .map_err(engine_err)?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(engine_err)
            }
        })
        .await
    }

    async fn list_tag_summary(
        &self,
        bucket: Option<&BucketName>,
    ) -> Result<Vec<TagSummary>, MetaError> {
        let bucket = bucket.map(|b| b.as_str().to_owned());
        self.with_read(move |conn| {
            // Join to the current version so the count is of live objects, not historical versions.
            // `?1 IS NULL` makes the bucket filter optional in a single prepared statement.
            let mut stmt = conn
                .prepare_cached(
                    "SELECT ot.tag_key, ot.tag_value, COUNT(*) AS c
                     FROM object_tags ot
                     JOIN object_versions ov
                       ON ov.bucket_name = ot.bucket_name AND ov.key = ot.key
                          AND ov.version_id = ot.version_id
                     WHERE ov.is_latest = 1 AND ov.is_delete_marker = 0
                       AND (?1 IS NULL OR ot.bucket_name = ?1)
                     GROUP BY ot.tag_key, ot.tag_value
                     ORDER BY c DESC, ot.tag_key, ot.tag_value",
                )
                .map_err(engine_err)?;
            stmt.query_map(params![bucket], |r| {
                Ok(TagSummary {
                    tag_key: r.get(0)?,
                    tag_value: r.get(1)?,
                    object_count: r.get::<_, i64>(2)? as u64,
                })
            })
            .map_err(engine_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(engine_err)
        })
        .await
    }

    async fn list_objects_by_tag(
        &self,
        bucket: Option<&BucketName>,
        tag_key: &str,
        tag_value: &str,
        limit: u32,
    ) -> Result<Vec<TaggedObject>, MetaError> {
        let bucket = bucket.map(|b| b.as_str().to_owned());
        let (tag_key, tag_value) = (tag_key.to_owned(), tag_value.to_owned());
        self.with_read(move |conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT ot.bucket_name, ot.key, ot.version_id, ov.size_logical, ov.updated_at
                     FROM object_tags ot
                     JOIN object_versions ov
                       ON ov.bucket_name = ot.bucket_name AND ov.key = ot.key
                          AND ov.version_id = ot.version_id
                     WHERE ot.tag_key = ?1 AND ot.tag_value = ?2
                       AND ov.is_latest = 1 AND ov.is_delete_marker = 0
                       AND (?3 IS NULL OR ot.bucket_name = ?3)
                     ORDER BY ot.bucket_name, ot.key
                     LIMIT ?4",
                )
                .map_err(engine_err)?;
            stmt.query_map(params![tag_key, tag_value, bucket, limit], |r| {
                Ok(TaggedObject {
                    bucket: r.get(0)?,
                    key: r.get(1)?,
                    version_id: r.get(2)?,
                    size: r.get::<_, i64>(3)? as u64,
                    last_modified: Timestamp(r.get::<_, i64>(4)?),
                })
            })
            .map_err(engine_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(engine_err)
        })
        .await
    }

    async fn aggregate_counts(&self) -> Result<StoreCounts, MetaError> {
        self.with_read(move |conn| {
            let buckets: i64 = conn
                .query_row("SELECT COUNT(*) FROM buckets", [], |r| r.get(0))
                .map_err(engine_err)?;
            // Versions and byte totals come from the maintained roll-up (O(buckets)), not a scan of
            // every object version (Phase 2.1).
            let (versions, logical, physical): (i64, i64, i64) = conn
                .query_row(
                    "SELECT COALESCE(SUM(versions),0), COALESCE(SUM(logical_bytes),0),
                            COALESCE(SUM(physical_bytes),0)
                     FROM bucket_stats",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .map_err(engine_err)?;
            // Current visibility is maintained in the same writer savepoint (schema v34).
            let objects: i64 = conn
                .query_row(
                    "SELECT COALESCE(SUM(objects),0) FROM bucket_stats",
                    [],
                    |r| r.get(0),
                )
                .map_err(engine_err)?;
            Ok(StoreCounts {
                buckets: buckets as u64,
                objects: objects as u64,
                versions: versions as u64,
                logical_bytes: logical as u64,
                physical_bytes: physical as u64,
            })
        })
        .await
    }

    async fn bucket_counts(&self) -> Result<Vec<BucketCounts>, MetaError> {
        self.with_read(move |conn| {
            // All counts use maintained roll-ups; the LEFT JOIN includes empty buckets.
            let mut stmt = conn
                .prepare_cached(
                    "SELECT b.name,
                        COALESCE(s.objects, 0),
                        COALESCE(s.logical_bytes, 0),
                        COALESCE(s.physical_bytes, 0)
                     FROM buckets b
                     LEFT JOIN bucket_stats s ON s.bucket_name = b.name
                     ORDER BY b.name",
                )
                .map_err(engine_err)?;
            stmt.query_map([], |r| {
                let (objects, logical, physical): (i64, i64, i64) =
                    (r.get(1)?, r.get(2)?, r.get(3)?);
                Ok(BucketCounts {
                    bucket: r.get(0)?,
                    objects: objects as u64,
                    logical_bytes: logical as u64,
                    physical_bytes: physical as u64,
                })
            })
            .map_err(engine_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(engine_err)
        })
        .await
    }

    async fn query_request_metrics(
        &self,
        range: MetricsRange,
        now_secs: i64,
    ) -> Result<RequestMetricsSeries, MetaError> {
        let since = range.since_secs(now_secs);
        let window = range.window_secs().max(1);
        self.with_read(move |conn| {
            // Timeline: re-bucket the rollup into the range's downsampling window, carrying errors,
            // bytes, and average latency per window so one series drives every time chart.
            let mut stmt = conn
                .prepare_cached(
                    "SELECT (ts_bucket / ?2) * ?2 AS w,
                        COALESCE(SUM(count),0),
                        COALESCE(SUM(CASE WHEN status_class IN ('4xx','5xx') THEN count ELSE 0 END),0),
                        COALESCE(SUM(bytes_in),0), COALESCE(SUM(bytes_out),0),
                        COALESCE(SUM(lat_sum_ms),0)
                     FROM request_metrics WHERE ts_bucket >= ?1
                     GROUP BY w ORDER BY w",
                )
                .map_err(engine_err)?;
            let timeline: Vec<TimePoint> = stmt
                .query_map(params![since, window], |r| {
                    let count: i64 = r.get(1)?;
                    let lat_sum: i64 = r.get(5)?;
                    Ok(TimePoint {
                        ts: r.get(0)?,
                        count: count as u64,
                        errors: r.get::<_, i64>(2)? as u64,
                        bytes_in: r.get::<_, i64>(3)? as u64,
                        bytes_out: r.get::<_, i64>(4)? as u64,
                        latency_avg_ms: if count > 0 { (lat_sum / count) as u64 } else { 0 },
                    })
                })
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)?;

            // Breakdown by operation: count, bytes, average latency; descending by count.
            let mut stmt = conn
                .prepare_cached(
                    "SELECT operation, COALESCE(SUM(count),0) AS c,
                        COALESCE(SUM(bytes_in + bytes_out),0), COALESCE(SUM(lat_sum_ms),0)
                     FROM request_metrics WHERE ts_bucket >= ?1
                     GROUP BY operation ORDER BY c DESC",
                )
                .map_err(engine_err)?;
            let by_operation = stmt
                .query_map(params![since], |r| {
                    let count: i64 = r.get(1)?;
                    let lat_sum: i64 = r.get(3)?;
                    Ok(OpCount {
                        operation: r.get(0)?,
                        count: count as u64,
                        bytes: r.get::<_, i64>(2)? as u64,
                        latency_avg_ms: if count > 0 { (lat_sum / count) as u64 } else { 0 },
                    })
                })
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)?;

            // Most-active buckets (excluding the non-bucket sentinel), top 10.
            let mut stmt = conn
                .prepare_cached(
                    "SELECT bucket_name, COALESCE(SUM(count),0) AS c,
                        COALESCE(SUM(bytes_in + bytes_out),0)
                     FROM request_metrics WHERE ts_bucket >= ?1 AND bucket_name <> ''
                     GROUP BY bucket_name ORDER BY c DESC LIMIT 10",
                )
                .map_err(engine_err)?;
            let top_buckets = stmt
                .query_map(params![since], |r| {
                    Ok(BucketRequestCount {
                        bucket: r.get(0)?,
                        count: r.get::<_, i64>(1)? as u64,
                        bytes: r.get::<_, i64>(2)? as u64,
                    })
                })
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)?;

            // Top buckets by bytes transferred (in + out) — a different ranking than by count: a
            // backup target with one huge PUT outranks a chatty metadata bucket, so the "by data"
            // panel must rank on bytes directly rather than re-sorting the by-count top-N.
            let mut stmt = conn
                .prepare_cached(
                    "SELECT bucket_name, COALESCE(SUM(count),0),
                        COALESCE(SUM(bytes_in + bytes_out),0) AS b
                     FROM request_metrics WHERE ts_bucket >= ?1 AND bucket_name <> ''
                     GROUP BY bucket_name ORDER BY b DESC LIMIT 10",
                )
                .map_err(engine_err)?;
            let top_buckets_by_bytes = stmt
                .query_map(params![since], |r| {
                    Ok(BucketRequestCount {
                        bucket: r.get(0)?,
                        count: r.get::<_, i64>(1)? as u64,
                        bytes: r.get::<_, i64>(2)? as u64,
                    })
                })
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)?;

            // Breakdown by HTTP status class.
            let mut stmt = conn
                .prepare_cached(
                    "SELECT status_class, COALESCE(SUM(count),0) AS c
                     FROM request_metrics WHERE ts_bucket >= ?1
                     GROUP BY status_class ORDER BY c DESC",
                )
                .map_err(engine_err)?;
            let by_status = stmt
                .query_map(params![since], |r| {
                    Ok(StatusCount {
                        status_class: r.get(0)?,
                        count: r.get::<_, i64>(1)? as u64,
                    })
                })
                .map_err(engine_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(engine_err)?;

            // Range-wide totals + the latency histogram (for the average and p95).
            let (total_bytes_in, total_bytes_out, lat_sum, hist) = conn
                .query_row(
                    "SELECT COALESCE(SUM(bytes_in),0), COALESCE(SUM(bytes_out),0),
                        COALESCE(SUM(lat_sum_ms),0),
                        COALESCE(SUM(lat_le_5),0), COALESCE(SUM(lat_le_20),0),
                        COALESCE(SUM(lat_le_50),0), COALESCE(SUM(lat_le_200),0),
                        COALESCE(SUM(lat_le_1000),0), COALESCE(SUM(lat_gt_1000),0)
                     FROM request_metrics WHERE ts_bucket >= ?1",
                    params![since],
                    |r| {
                        let hist: [u64; LATENCY_BUCKETS] = [
                            r.get::<_, i64>(3)? as u64,
                            r.get::<_, i64>(4)? as u64,
                            r.get::<_, i64>(5)? as u64,
                            r.get::<_, i64>(6)? as u64,
                            r.get::<_, i64>(7)? as u64,
                            r.get::<_, i64>(8)? as u64,
                        ];
                        Ok((
                            r.get::<_, i64>(0)? as u64,
                            r.get::<_, i64>(1)? as u64,
                            r.get::<_, i64>(2)? as u64,
                            hist,
                        ))
                    },
                )
                .map_err(engine_err)?;

            // Distinct buckets that saw traffic (excluding the non-bucket sentinel).
            let active_buckets: i64 = conn
                .query_row(
                    "SELECT COUNT(DISTINCT bucket_name) FROM request_metrics
                     WHERE ts_bucket >= ?1 AND bucket_name <> ''",
                    params![since],
                    |r| r.get(0),
                )
                .map_err(engine_err)?;

            let total: u64 = by_operation.iter().map(|o| o.count).sum();
            let total_errors: u64 = timeline.iter().map(|p| p.errors).sum();
            let peak_window_count = timeline.iter().map(|p| p.count).max().unwrap_or(0);
            Ok(RequestMetricsSeries {
                timeline,
                by_operation,
                top_buckets,
                top_buckets_by_bytes,
                by_status,
                total,
                total_errors,
                total_bytes_in,
                total_bytes_out,
                latency_avg_ms: lat_sum.checked_div(total).unwrap_or(0),
                latency_p95_ms: latency_quantile_ms(&hist, 0.95),
                peak_window_count,
                active_buckets: active_buckets as u64,
                window_secs: window,
            })
        })
        .await
    }
}

#[cfg(test)]
mod archive_fence_tests {
    use super::*;
    use cairn_types::authz::OwnershipMode;
    use cairn_types::bucket::VersioningState;
    use cairn_types::storage::{StorageToken, io::StorageIoWatch};
    use std::task::{Context, Waker};

    #[tokio::test]
    async fn archive_exchange_fences_policy_changes_until_detached_io_finishes() {
        let store = crate::open_in_memory().unwrap();
        let peer = store.clone();
        let name = BucketName::parse("archive-fence").unwrap();
        let bucket = Bucket::new(
            name.clone(),
            UserId::generate(),
            Timestamp(1),
            VersioningState::Enabled,
            OwnershipMode::BucketOwnerEnforced,
            "us-east-1",
            None,
        );
        store
            .submit(Mutation::CreateBucket(Box::new(bucket)))
            .await
            .unwrap();
        assert!(store.try_archive_exchange(&name).await.is_err());
        store.enable_archive_fences();
        let guard = store.try_archive_exchange(&name).await.unwrap().unwrap();
        let (_, owner) = StorageIoWatch::new(
            StorageToken::generate(),
            StorageToken::generate(),
            Arc::new(guard),
        );
        let physical_io = owner.try_child().unwrap();
        drop(owner);
        assert!(peer.try_archive_exchange(&name).await.unwrap().is_none());

        let config = |aspect| Mutation::SetBucketConfig {
            bucket: name.clone(),
            aspect,
            doc: Some(ConfigDoc("{}".into())),
        };
        let mut replication = peer.submit_shared(Arc::new(config(ConfigAspect::Replication)));
        let mut suspend = store.submit(Mutation::SetVersioning {
            bucket: name.clone(),
            state: VersioningState::Suspended,
        });
        let mut cx = Context::from_waker(Waker::noop());
        assert!(replication.as_mut().poll(&mut cx).is_pending());
        assert!(suspend.as_mut().poll(&mut cx).is_pending());
        // The Writer itself must remain usable while an exchange has stalled.
        store.submit(config(ConfigAspect::Cors)).await.unwrap();
        assert!(
            store
                .get_bucket_config(&name, ConfigAspect::Replication)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store.get_bucket(&name).await.unwrap().unwrap().versioning,
            VersioningState::Enabled
        );
        drop(physical_io);
        replication.await.unwrap();
        suspend.await.unwrap();
        assert!(
            store
                .get_bucket_config(&name, ConfigAspect::Replication)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(
            store.get_bucket(&name).await.unwrap().unwrap().versioning,
            VersioningState::Suspended
        );
    }
}

#[cfg(test)]
mod key_hash_binding_tests {
    use super::*;

    async fn seed_legacy_binding(
        store: &SqliteMetadataStore,
        id: u16,
        legacy_hash: &str,
        created_at: i64,
    ) {
        let legacy_hash = legacy_hash.to_owned();
        store
            .writer
            .run_exec(move |conn| {
                conn.execute(
                    "INSERT INTO key_ring_state (id, key_hash, is_active, created_at)
                     VALUES (?1, ?2, 1, ?3)",
                    params![i64::from(id), legacy_hash, created_at],
                )
                .map_err(engine_err)?;
                Ok(())
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn matching_legacy_prefix_is_atomically_upgraded_and_retry_safe() {
        let store = crate::open_in_memory().unwrap();
        let full_hash = format!("deadbeef{}", "11".repeat(28));
        assert_eq!(full_hash.len(), FULL_KEY_HASH_HEX_LEN);
        seed_legacy_binding(&store, 7, "deadbeef", 10).await;

        store
            .key_ring_apply_config(vec![(7, full_hash.clone(), true)], 20)
            .await
            .unwrap();
        let upgraded = store.key_ring_states().await.unwrap();
        assert_eq!(upgraded[0].key_hash, full_hash);
        assert_eq!(
            upgraded[0].created_at, 10,
            "upgrading the identity must preserve when the id was first bound"
        );

        // A cross-shard phase-two failure can leave this shard already upgraded while another is
        // still legacy. Retrying the already-full shard is an exact, idempotent match.
        store
            .key_ring_apply_config(vec![(7, full_hash.clone(), true)], 30)
            .await
            .unwrap();
        let retried = store.key_ring_states().await.unwrap();
        assert_eq!(retried[0].key_hash, full_hash);
        assert_eq!(retried[0].created_at, 10);
    }

    #[tokio::test]
    async fn same_legacy_prefix_cannot_replace_the_full_binding_after_upgrade() {
        let store = crate::open_in_memory().unwrap();
        let first_full = format!("deadbeef{}", "11".repeat(28));
        let colliding_prefix = format!("deadbeef{}", "22".repeat(28));
        seed_legacy_binding(&store, 7, "deadbeef", 10).await;

        store
            .key_ring_apply_config(vec![(7, first_full.clone(), true)], 20)
            .await
            .unwrap();
        let err = store
            .key_ring_apply_config(vec![(7, colliding_prefix, true)], 30)
            .await
            .expect_err("a full binding must compare all 256 bits after legacy upgrade");
        assert!(matches!(err, MetaError::Conflict));

        let states = store.key_ring_states().await.unwrap();
        assert_eq!(
            states[0].key_hash, first_full,
            "the rejected same-prefix replacement must preserve the upgraded full identity"
        );
        assert_eq!(states[0].created_at, 10);
    }
}

#[cfg(test)]
mod listing_batch_tests {
    use super::*;
    use cairn_types::authz::OwnershipMode;
    use cairn_types::bucket::VersioningState;
    use cairn_types::meta::{InitialObjectState, Precondition};
    use cairn_types::object::{CompressionDescriptor, ETag, ObjectVersionRow, StorageClass};
    use cairn_types::testing::FixtureMetadataStore;

    fn row(bucket: &BucketName, key: &str) -> ObjectVersionRow {
        ObjectVersionRow {
            id: uuid::Uuid::new_v4().simple().to_string(),
            bucket: bucket.clone(),
            key: ObjectKey::parse(key).unwrap(),
            version_id: VersionId::null(),
            is_latest: true,
            is_delete_marker: false,
            size_logical: 1,
            size_physical: 1,
            etag: ETag::from_string("e".to_owned()),
            content_type: "application/octet-stream".to_owned(),
            content_encoding: None,
            cache_control: None,
            content_disposition: None,
            content_language: None,
            expires: None,
            expire_at: None,
            storage_path: Some(StoragePath::generate(bucket)),
            compression: CompressionDescriptor::Uncompressed,
            storage_class: StorageClass::Standard,
            cold_locator: None,
            owner_id: UserId::generate(),
            user_metadata: Vec::new(),
            acl: None,
            checksums: Vec::new(),
            sse_descriptor: None,
            replication_status: None,
            internal_blake3: None,
            internal_sha256: None,
            replicated_at: None,
            created_at: Timestamp(1),
            updated_at: Timestamp(1),
            multipart_parts: None,
        }
    }

    /// One bucket seeded with one current version per key.
    async fn seeded_store(keys: &[String]) -> (SqliteMetadataStore, BucketName) {
        let store = crate::open_in_memory().unwrap();
        let fixture = store.begin_fixture().await.unwrap();
        let bucket = BucketName::parse("batch-bkt").unwrap();
        store
            .submit(Mutation::CreateBucket(Box::new(Bucket {
                name: bucket.clone(),
                owner_id: UserId::generate(),
                created_at: Timestamp(1),
                incarnation_id: cairn_types::BucketIncarnationId::generate(),
                versioning: VersioningState::Enabled,
                ownership_mode: OwnershipMode::BucketOwnerEnforced,
                region: "us-east-1".to_owned(),
                compression: None,
            })))
            .await
            .unwrap();
        for key in keys {
            store
                .submit_fixture(
                    &fixture,
                    Mutation::PutObjectVersion {
                        row: Box::new(row(&bucket, key)),
                        precondition: Precondition::default(),
                        initial_state: InitialObjectState::default(),
                        replication: Vec::new(),
                    },
                )
                .await
                .unwrap();
        }
        (store, bucket)
    }

    /// Page `list_current` to exhaustion at `limit`, returning the flattened item keys, the
    /// common prefixes in listing order, and the number of pages served.
    async fn drain(
        store: &SqliteMetadataStore,
        bucket: &BucketName,
        delimiter: Option<&str>,
        limit: u32,
    ) -> (Vec<String>, Vec<String>, usize) {
        let mut items = Vec::new();
        let mut common_prefixes = Vec::new();
        let mut cursor: Option<String> = None;
        let mut pages = 0usize;
        loop {
            let page = store
                .list_current(
                    bucket,
                    &ListQuery {
                        delimiter: delimiter.map(str::to_owned),
                        cursor: cursor.clone(),
                        limit,
                        ..ListQuery::default()
                    },
                )
                .await
                .unwrap();
            pages += 1;
            assert!(
                page.items.len() + page.common_prefixes.len() <= limit as usize,
                "page exceeded the requested limit"
            );
            items.extend(page.items.iter().map(|i| i.key.as_str().to_owned()));
            common_prefixes.extend(page.common_prefixes.iter().cloned());
            if !page.truncated {
                break;
            }
            cursor = page.next_cursor.clone();
            assert!(cursor.is_some(), "a truncated page must carry a cursor");
        }
        (items, common_prefixes, pages)
    }

    #[test]
    fn batch_size_is_demand_sized_with_one_lookahead_row() {
        // The old fixed batch decoded 1,025 rows for a 5-key page; the demand-sized batch asks
        // for the 5 entries still needed plus exactly one lookahead row.
        assert_eq!(list_batch_size(1) + 1, 2);
        assert_eq!(list_batch_size(5) + 1, 6);
        assert_eq!(list_batch_size(10) + 1, 11);
        // A full page still caps at LIST_BATCH usable rows (+ the lookahead).
        assert_eq!(list_batch_size(LIST_BATCH), LIST_BATCH);
        assert_eq!(list_batch_size(usize::MAX), LIST_BATCH);
        // A page already filled by a delimiter collapse still probes one row for truncation.
        assert_eq!(list_batch_size(0), 1);
    }

    /// v45 regression: on a versioned bucket every key keeps its history, and the current-version
    /// lookup and the current listing must still return exactly the newest version of each key
    /// through the slim current-version index, at every page size.
    #[tokio::test]
    async fn deep_version_history_lists_and_reads_only_current_versions() {
        let keys: Vec<String> = (0..12).map(|i| format!("deep-{i:02}")).collect();
        let (store, bucket) = seeded_store(&[]).await;
        let fixture = store.begin_fixture().await.unwrap();
        let mut newest = std::collections::BTreeMap::new();
        for round in 0..40 {
            for key in &keys {
                let mut version = row(&bucket, key);
                version.version_id = VersionId::generate();
                version.updated_at = Timestamp(round + 2);
                newest.insert(key.clone(), version.version_id.as_str().to_owned());
                store
                    .submit_fixture(
                        &fixture,
                        Mutation::PutObjectVersion {
                            row: Box::new(version),
                            precondition: Precondition::default(),
                            initial_state: InitialObjectState::default(),
                            replication: Vec::new(),
                        },
                    )
                    .await
                    .unwrap();
            }
        }

        for key in &keys {
            let current = store
                .current_version(&bucket, &ObjectKey::parse(key).unwrap())
                .await
                .unwrap()
                .expect("every key has a current version");
            assert_eq!(current.version_id.as_str(), newest[key]);
            assert!(current.is_latest);
        }
        for limit in [1, 5, 1000] {
            let (items, prefixes, _) = drain(&store, &bucket, None, limit).await;
            assert_eq!(items, keys, "one entry per key at limit {limit}");
            assert!(prefixes.is_empty());
        }
        let page = store
            .list_current(
                &bucket,
                &ListQuery {
                    limit: 1000,
                    ..ListQuery::default()
                },
            )
            .await
            .unwrap();
        for item in &page.items {
            assert_eq!(item.version_id.as_str(), newest[item.key.as_str()]);
        }
        let versions = store
            .list_versions(
                &bucket,
                &ListQuery {
                    limit: 1000,
                    ..ListQuery::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(versions.items.len(), keys.len() * 40, "history is retained");
    }

    #[tokio::test]
    async fn small_page_is_demand_sized_and_drains_without_gaps() {
        let keys: Vec<String> = (0..40).map(|i| format!("key-{i:02}")).collect();
        let (store, bucket) = seeded_store(&keys).await;

        let first = store
            .list_current(
                &bucket,
                &ListQuery {
                    limit: 5,
                    ..ListQuery::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            first.items.len(),
            5,
            "a 5-key page must return exactly 5 objects, not a collapsed prefix"
        );
        assert!(first.truncated, "40 keys cannot fit in a 5-key page");
        assert_eq!(
            first
                .items
                .iter()
                .map(|i| i.key.as_str())
                .collect::<Vec<_>>(),
            keys[..5].iter().map(String::as_str).collect::<Vec<_>>()
        );

        let (drained, prefixes, pages) = drain(&store, &bucket, None, 5).await;
        assert!(prefixes.is_empty());
        assert_eq!(
            drained, keys,
            "cursor paging must return every key exactly once, in order, with no gaps or duplicates"
        );
        assert_eq!(pages, 8, "40 keys at 5 per page is 8 pages");
    }

    #[tokio::test]
    async fn delimiter_collapse_still_fills_the_page_across_batches() {
        // The first 20 keys all collapse into one common prefix; the remaining 20 are direct items.
        let mut keys: Vec<String> = (0..20).map(|i| format!("group/{i:02}")).collect();
        keys.extend((0..20).map(|i| format!("z{i:02}")));
        let (store, bucket) = seeded_store(&keys).await;

        let first = store
            .list_current(
                &bucket,
                &ListQuery {
                    delimiter: Some("/".to_owned()),
                    limit: 5,
                    ..ListQuery::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(first.common_prefixes, vec!["group/".to_owned()]);
        assert_eq!(
            first
                .items
                .iter()
                .map(|i| i.key.as_str())
                .collect::<Vec<_>>(),
            vec!["z00", "z01", "z02", "z03"],
            "the collapsed prefix consumes one entry, so the rest of the page fills with items"
        );
        assert!(
            first.truncated,
            "a page filled while more keys remain must be truncated"
        );

        let expected_items: Vec<String> = (0..20).map(|i| format!("z{i:02}")).collect();
        let (drained, prefixes, pages) = drain(&store, &bucket, Some("/"), 5).await;
        assert_eq!(
            prefixes,
            vec!["group/".to_owned()],
            "the collapsed group must be returned exactly once"
        );
        assert_eq!(
            drained, expected_items,
            "no key under the collapsed prefix may leak into the item stream"
        );
        assert!(
            pages > 1,
            "the delimiter case must page through every batch"
        );
    }

    #[test]
    fn thousand_prefix_delimiter_page_is_one_linear_batch() {
        // 1000 delimiter groups (one key each) plus one lookahead item: the page must collapse
        // every group from one prefetched batch instead of re-querying after every prefix.
        let conn = Connection::open_in_memory().unwrap();
        crate::schema::run_migrations(&conn).unwrap();
        conn.execute(
            "INSERT INTO buckets
             (name, owner_id, created_at, versioning_state, ownership_mode, region, incarnation_id)
             VALUES ('b', 'owner', 1, 'unversioned', 'bucket_owner_enforced', 'us-east-1',
                     '0123456789abcdef0123456789abcdef')",
            [],
        )
        .unwrap();
        for i in 0..1000 {
            conn.execute(
                "INSERT INTO object_versions
                 (id, bucket_name, key, version_id, is_latest, is_delete_marker, size_logical,
                  size_physical, etag, content_type, compression, storage_class, owner_id,
                  user_metadata, checksums, created_at, updated_at)
                 VALUES (?1, 'b', ?2, 'null', 1, 0, 1, 1, 'e', 'text/plain', 'Uncompressed',
                         'Standard', 'owner', '[]', '[]', 1, 1)",
                rusqlite::params![format!("row-{i:04}"), format!("p{i:04}/leaf")],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO object_versions
             (id, bucket_name, key, version_id, is_latest, is_delete_marker, size_logical,
              size_physical, etag, content_type, compression, storage_class, owner_id,
              user_metadata, checksums, created_at, updated_at)
             VALUES ('tail', 'b', 'zzz', 'null', 1, 0, 1, 1, 'e', 'text/plain', 'Uncompressed',
                     'Standard', 'owner', '[]', '[]', 1, 1)",
            [],
        )
        .unwrap();
        FETCH_ROWS_CALLS.with(|calls| calls.set(0));
        let page = list_impl(
            &conn,
            "b",
            &ListQuery {
                delimiter: Some("/".to_owned()),
                limit: 1000,
                ..ListQuery::default()
            },
            true,
        )
        .unwrap();
        assert_eq!(page.common_prefixes.len(), 1000);
        assert!(page.items.is_empty());
        assert!(page.truncated);
        assert_eq!(
            FETCH_ROWS_CALLS.with(std::cell::Cell::get),
            1,
            "all 1000 prefixes must be collapsed from the single prefetched batch"
        );
    }
}
