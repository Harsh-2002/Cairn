//! The trait spine (ARCH 12). The protocol and control layers depend only on these
//! interfaces; every concrete backend (`cairn-meta`, `cairn-blob`, `cairn-crypto`,
//! `cairn-auth`, `cairn-authz`, `cairn-replication`) is replaceable, and the whole engine
//! is unit-testable against the in-memory doubles in [`crate::testing`].
//!
//! Async methods use `#[async_trait]` so the traits stay object-safe (dyn-compatible) and
//! their futures are `Send` on the multi-threaded runtime; the per-call boxing is negligible
//! against disk/network I/O. Zero-copy of object *bytes* is handled by the [`BlobReadHandle`]
//! fast-path hint, not by the control-flow futures.

use crate::auth::{AuthOutcome, RequestView};
use crate::authz::{AuthzInput, Decision, PublicAccessBlock};
use crate::blob::{
    BlobCipher, BlobProbe, BlobReadHandle, ByteRange, PartRef, ReconcileOpts, ReconcileReport,
    StageOptions, StagedBlob, StagedPart,
};
use crate::bucket::{Bucket, ConfigAspect, ConfigDoc};
use crate::crypto::{Nonce, Sealed, Signature};
use crate::error::{BlobError, CryptoError, MetaError, ReplicationError};
use crate::id::{BucketName, ObjectKey, StoragePath, UploadId, UserId, VersionId};
use crate::meta::{
    ActivityEntry, BucketCounts, ImportJob, ImportJobListQuery, ImportJobPage, ImportJobRecord,
    ImportState, ListPage, ListQuery, MetricsRange, MultipartCleanup, MultipartReservation,
    MultipartSession, Mutation, MutationOutcome, ObjectSummary, OutboxEntry, PartRecord,
    ReplicationCounts, ReplicationStatus, RequestMetricsSeries, SessionCredentialSummary,
    ShareLookupHash, ShareRow, StoreCounts, TagSummary, TaggedObject, User, UserSessionCredentials,
    UserSigV4Credentials, UserWithBearerHash, WebhookEntry,
};
use crate::object::{ChecksumSet, CompressionDescriptor, ObjectVersionRow};
use crate::replication::ReplicatedObject;
use crate::secret::SecretKey32;
use crate::time::Timestamp;
use async_trait::async_trait;
use std::sync::Arc;
use zeroize::Zeroizing;

/// The blob store owns object bytes on some medium and knows nothing of S3, identity, or
/// metadata. The local-filesystem implementation lives in `cairn-blob` and is the only place
/// that performs filesystem syscalls; the durable commit sequence (fsync file → rename →
/// fsync dir) is its invariant.
#[async_trait]
pub trait BlobStore: Send + Sync {
    /// Select every possible physical name without performing I/O. The returned plan is consumed
    /// only after the canonical Writer acknowledges its exact durable admission.
    fn plan_write(
        &self,
        bucket: BucketName,
        generation: crate::storage::StorageToken,
        target: crate::storage::StorageWriteTarget,
    ) -> Result<crate::storage::PlannedStorageWrite, BlobError> {
        crate::storage::PlannedStorageWrite::new(bucket, generation, target)
            .map_err(|error| BlobError::Io(error.to_string()))
    }

    /// Report this backend's read allocation/frame bounds from authoritative object metadata,
    /// without opening the body or resolving a key. Callers reserve this allowance before
    /// `open_raw_guarded`; the backend must keep it valid through probe, queued work and streaming.
    /// Invalid or unsupported geometry fails before admission rather than lowering the bound.
    fn read_memory_bound(
        &self,
        compression: &CompressionDescriptor,
        encrypted: bool,
        logical_len: u64,
    ) -> Result<crate::blob::ReadMemoryBound, BlobError>;

    /// Stage a single object durably from a body stream, computing the plaintext MD5 and any
    /// requested checksums, applying compression, and enforcing the size ceiling. On `Ok` the
    /// blob is durable. Writes no metadata; does not verify client checksums.
    async fn stage(
        &self,
        permit: crate::storage::ObjectCreationPermit,
        body: crate::BodyStream,
        opts: StageOptions,
    ) -> Result<StagedBlob, BlobError>;

    /// Open a committed blob for reading, transparently decompressing and — when `cipher` is
    /// [`BlobCipher::LegacyV2`] or [`BlobCipher::AuthenticatedV3`] — transparently decrypting each
    /// AES-256-GCM block with the supplied raw 32-byte data-encryption key, optionally for a range
    /// expressed in logical (plaintext) coordinates.
    ///
    /// This is the **one** reader: there is no DEK-less `open`. The caller MUST name the cipher —
    /// [`BlobCipher::KnownPlaintext`] for a blob written in the clear, or one of the two named
    /// encrypted formats for ciphertext. That is deliberate. The former `open` forwarded to a DEK
    /// of `None`, so any
    /// caller that forgot the key streamed an encrypted container's raw ciphertext as if it were
    /// the plaintext body — silently, at exactly the plaintext length (it is how replication and
    /// the integrity scrub shipped ciphertext). Requiring the cipher by name removes that footgun.
    ///
    /// **Fail-closed (ARCH 27, SSE-S3):** a wrong DEK/format fails with
    /// [`BlobError::Corruption`] rather than yielding plaintext or ciphertext. A
    /// [`BlobCipher::KnownPlaintext`] read requires physical length to equal this call's trusted
    /// logical length; that catches the ordinary encrypted/uncompressed layout without sniffing
    /// and rejecting legitimate arbitrary plaintext bytes that happen to form a CRNB file.
    ///
    /// `compression` is the object version's stored compression descriptor, the source of truth
    /// for whether the blob is a self-describing CRNB block container. The reader trusts it (and
    /// the cipher — encryption also uses the container) rather than sniffing the trailer magic,
    /// which an uncompressed object's bytes can collide with (audit #18).
    ///
    /// `expected_logical_len` is the trusted plaintext size from the object-version row (or
    /// [`PartRef::size`] for multipart assembly). Legacy encrypted v2 did not authenticate its
    /// trailer/index, so the reader requires their logical total to equal this value before serving
    /// bytes. It must never be derived from the CRNB file itself.
    async fn open_raw(
        &self,
        path: &StoragePath,
        range: Option<ByteRange>,
        cipher: BlobCipher,
        compression: &CompressionDescriptor,
        expected_logical_len: u64,
    ) -> Result<BlobReadHandle, BlobError>;

    /// Open a read while retaining the caller's buffer reservation. A backend that starts work
    /// outside this future must override this method and retain a lease clone in that work until
    /// it exits; merely dropping the returned stream cannot cancel blocking I/O.
    async fn open_raw_guarded(
        &self,
        path: &StoragePath,
        range: Option<ByteRange>,
        cipher: BlobCipher,
        compression: &CompressionDescriptor,
        expected_logical_len: u64,
        lease: crate::blob::ReadBufferLease,
    ) -> Result<BlobReadHandle, BlobError> {
        let mut handle = self
            .open_raw(path, range, cipher, compression, expected_logical_len)
            .await?;
        handle.body = lease.hold_stream(handle.body);
        Ok(handle)
    }

    /// Cheaply answer whether a committed blob is PRESENT, plus basic framing — WITHOUT a DEK and
    /// WITHOUT decrypting. It stats the file / reads the fixed container header only; it never
    /// opens the body. Contract: a well-formed *encrypted* blob returns `Ok` (present), NOT
    /// [`BlobError::Corruption`] — presence is not decryptability. An absent blob is
    /// [`BlobError::NotFound`]; a real I/O failure is the corresponding `BlobError`.
    ///
    /// This is the presence probe the integrity `--repair` pass needs: it must distinguish a
    /// dangling row (blob missing) from a healthy encrypted object it holds no key for, and
    /// `open_raw` cannot serve that — a DEK-less open of an encrypted blob fails closed by design.
    async fn probe(&self, path: &StoragePath) -> Result<BlobProbe, BlobError>;

    /// Confirm the admitted names have no remaining kernel writer. The caller first drains its
    /// cancelled I/O watch, or holds exclusive restart ownership after the previous process exited.
    /// A missing name alone is insufficient unless no old namespace operation can still create it.
    async fn confirm_storage_quiescence(
        &self,
        plan: &crate::storage::StorageWritePlan,
        lease: crate::storage::io::StorageIoLease,
    ) -> Result<(), BlobError>;

    /// Reclaim one Writer-claimed immutable path and synchronize its absence, including the
    /// surviving ancestor after parent removal. Errors preserve debt and multipart quota.
    async fn cleanup_storage(
        &self,
        cleanup: &crate::storage::StorageCleanup,
        lease: crate::storage::io::StorageIoLease,
    ) -> Result<(), BlobError>;

    /// Stage one multipart part durably, reporting its plaintext size, MD5, and any supplementary
    /// `checksums` computed over the plaintext (empty when `checksums` is empty). The caller
    /// validates the returned checksums against any client-supplied `x-amz-checksum-*` header and
    /// persists the per-part value for composite/full-object composition at completion. When
    /// `encryption` is `Some`, the part is staged as a CRNB `VERSION_ENCRYPTED` blob under that DEK
    /// (ARCH 27); the MD5/checksums are still computed over the plaintext, so the ETag basis is
    /// unchanged. `None` stages the part in the clear (legacy).
    #[allow(clippy::too_many_arguments)]
    async fn stage_part(
        &self,
        permit: crate::storage::StorageCreationPermit,
        body: crate::BodyStream,
        checksums: ChecksumSet,
        size_ceiling: u64,
        encryption: Option<SecretKey32>,
    ) -> Result<StagedPart, BlobError>;

    /// Assemble ordered parts into one durably-committed blob, applying compression during
    /// the assembly pass.
    async fn assemble(
        &self,
        permit: crate::storage::StorageCreationPermit,
        parts: &[PartRef],
        opts: StageOptions,
    ) -> Result<StagedBlob, BlobError>;

    /// Rewrite the already-staged object's durable metadata record (inline trailer for plaintext
    /// objects, `.meta` sidecar otherwise) with the final commit-time record after staging and
    /// hash validation, before acknowledgement/publication. The plan must name an existing
    /// ordinary object write and `record` must identity-match the staged file. Backends without a
    /// durable metadata record may accept this as a no-op.
    async fn finalize_object_metadata(
        &self,
        _plan: &crate::storage::StorageWritePlan,
        _record: &crate::storage::ObjectMetadataRecord,
        _lease: crate::storage::io::StorageIoLease,
    ) -> Result<(), BlobError> {
        Ok(())
    }

    /// Reconcile under exclusive maintenance ownership, retaining `lease` through actual I/O.
    /// Streams the filesystem in bounded pages. The oracle protects authoritative references,
    /// unfinished intents and exact cleanup debt; scans never bypass journal retirement.
    async fn reconcile(
        &self,
        oracle: &dyn ReconcileOracle,
        opts: ReconcileOpts,
        lease: crate::storage::io::StorageIoLease,
    ) -> Result<ReconcileReport, BlobError>;

    /// Validate the complete supported namespace in bounded pages and durably classify every
    /// storage file through the existing Writer. All physical shards must hold the exact run.
    /// This phase never unlinks files or prunes directories; errors preserve unknown artifacts.
    async fn classify_storage_baseline(
        &self,
        _meta: &dyn MetadataStore,
        _opts: &crate::blob::StorageBaselineOptions,
        _lease: crate::storage::io::StorageIoLease,
    ) -> Result<crate::blob::StorageClassificationReport, BlobError> {
        Err(BlobError::Io(
            "storage baseline classification is unavailable".into(),
        ))
    }

    /// After exact cleanup, prove every authoritative object/history/part path exists beneath the
    /// same opened root, then strictly verify and sync the remaining namespace child-first.
    /// No current intent, intent path, exact debt or native quota debt may remain. The returned
    /// proof retains the classification and node lifetime; legacy accounting remains held.
    async fn verify_storage_baseline(
        &self,
        _meta: &dyn MetadataStore,
        _opts: &crate::blob::StorageBaselineOptions,
        _classification: &crate::blob::StorageClassificationReport,
        _lease: crate::storage::io::StorageIoLease,
    ) -> Result<crate::blob::StorageBaselineProof, BlobError> {
        Err(BlobError::Io(
            "storage baseline verification is unavailable".into(),
        ))
    }
}

/// A bounded membership oracle for reconciliation: tells the blob store which storage paths
/// and upload sessions the metadata still references, without materializing the keyspace.
#[async_trait]
pub trait ReconcileOracle: Send + Sync {
    /// For each candidate path, whether a metadata row references it.
    async fn live_blobs(&self, candidates: &[StoragePath]) -> Result<Vec<bool>, MetaError>;

    /// Whether an upload session still exists.
    async fn live_session(&self, upload: &UploadId) -> Result<bool, MetaError>;

    /// For each candidate multipart-part path, whether a committed part row references it.
    async fn live_multipart_parts(
        &self,
        candidates: &[StoragePath],
    ) -> Result<Vec<bool>, MetaError>;
}

/// The source-of-truth metadata store. All writes go through [`submit`](MetadataStore::submit)
/// (the single group-committing writer); all reads use the snapshot read pool. Every
/// enumeration is paged and bounded.
#[async_trait]
pub trait MetadataStore: Send + Sync {
    /// Uncached, one state per physical database; never inferred from bucket enumeration.
    async fn storage_baseline_states(
        &self,
    ) -> Result<Vec<crate::storage_baseline::StorageBaselineState>, MetaError> {
        Err(MetaError::Engine(
            "storage baseline state is unavailable".into(),
        ))
    }
    /// Unconditional EXISTS over all journal/accounting rows, including claimed and protected work.
    async fn storage_baseline_pending(
        &self,
    ) -> Result<crate::storage_baseline::StorageBaselinePending, MetaError> {
        Err(MetaError::Engine(
            "storage baseline pending state is unavailable".into(),
        ))
    }
    /// At most 128 exact paths, aligned to input order. Any conflicting retained owner is an error.
    async fn storage_path_owners(
        &self,
        _paths: &[StoragePath],
    ) -> Result<Vec<crate::storage_baseline::StoragePathOwnership>, MetaError> {
        Err(MetaError::Engine(
            "storage path ownership is unavailable".into(),
        ))
    }
    /// Bounded keyset pagination over every local object version and live multipart part.
    async fn enumerate_storage_authority(
        &self,
        _cursor: Option<&crate::storage_baseline::StorageAuthorityCursor>,
        _limit: u32,
    ) -> Result<crate::storage_baseline::StorageAuthorityPage, MetaError> {
        Err(MetaError::Engine(
            "storage authority enumeration is unavailable".into(),
        ))
    }

    /// Submit a mutation to the group-committing writer. The returned future resolves only
    /// after the batch containing this mutation has been made durable.
    async fn submit(&self, mutation: Mutation) -> Result<MutationOutcome, MetaError>;

    /// Submit a shared mutation to the group-committing writer without deep-cloning it.
    ///
    /// The default keeps compatibility for implementations that only provide [`submit`](Self::submit)
    /// by cloning the mutation once and delegating. Production stores override this to apply the
    /// borrowed mutation directly; the protocol overlay keeps one `Arc<Mutation>` per acknowledged
    /// write so success and retry paths clone only the reference (PERF-16).
    async fn submit_shared(&self, mutation: Arc<Mutation>) -> Result<MutationOutcome, MetaError> {
        self.submit((*mutation).clone()).await
    }

    /// Probe the snapshot-read path with a constant-cost query.
    ///
    /// This is the readiness seam: concrete stores must check out a real read-pool connection and
    /// execute a trivial query that does not enumerate application rows. Decorators must forward it
    /// without caching, and a sharded store must probe every bounded shard. Its cost must remain
    /// independent of bucket and object counts.
    async fn read_probe(&self) -> Result<(), MetaError>;

    // --- buckets ---
    /// Look up a bucket.
    async fn get_bucket(&self, name: &BucketName) -> Result<Option<Bucket>, MetaError>;
    /// List buckets, optionally only those owned by `owner`.
    async fn list_buckets(&self, owner: Option<&UserId>) -> Result<Vec<Bucket>, MetaError>;
    /// Get a bucket configuration aspect document.
    async fn get_bucket_config(
        &self,
        name: &BucketName,
        aspect: ConfigAspect,
    ) -> Result<Option<ConfigDoc>, MetaError>;
    /// Get the bucket's policy as a typed [`Policy`](crate::Policy). The default parses the raw
    /// config document; the read-through metadata cache overrides this with a typed cached form
    /// invalidated in lockstep with the config aspect.
    async fn get_bucket_policy(
        &self,
        name: &BucketName,
    ) -> Result<Option<crate::Policy>, MetaError> {
        let Some(doc) = self.get_bucket_config(name, ConfigAspect::Policy).await? else {
            return Ok(None);
        };
        crate::policy::parse_policy(&doc.0)
            .map(Some)
            .map_err(|error| MetaError::Engine(format!("invalid stored bucket policy: {error}")))
    }
    /// Get the bucket's ACL as a typed [`Acl`](crate::Acl), or `None` when unset.
    async fn get_bucket_acl(&self, name: &BucketName) -> Result<Option<crate::Acl>, MetaError> {
        let Some(doc) = self.get_bucket_config(name, ConfigAspect::Acl).await? else {
            return Ok(None);
        };
        serde_json::from_str(&doc.0)
            .map(Some)
            .map_err(|error| MetaError::Engine(format!("invalid stored bucket ACL: {error}")))
    }
    /// Get the bucket-level Block Public Access configuration, or `None` when unset.
    async fn get_bucket_public_access_block(
        &self,
        name: &BucketName,
    ) -> Result<Option<PublicAccessBlock>, MetaError> {
        let Some(doc) = self
            .get_bucket_config(name, ConfigAspect::PublicAccessBlock)
            .await?
        else {
            return Ok(None);
        };
        serde_json::from_str(&doc.0).map(Some).map_err(|error| {
            MetaError::Engine(format!(
                "invalid stored public access block config: {error}"
            ))
        })
    }
    /// Get the account-wide Block Public Access singleton.
    async fn get_account_public_access_block(&self) -> Result<PublicAccessBlock, MetaError>;
    /// Whether the bucket has no current objects (for delete).
    async fn is_bucket_empty(&self, name: &BucketName) -> Result<bool, MetaError>;

    // --- object versions ---
    /// Get the current version of a key (None if absent or hidden by a delete marker handled
    /// by the caller).
    async fn current_version(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
    ) -> Result<Option<ObjectVersionRow>, MetaError>;
    /// Get a specific version.
    async fn get_version(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<Option<ObjectVersionRow>, MetaError>;
    /// Page current objects under a prefix (half-open range seek), excluding delete markers.
    /// Each summary carries the internal immutable metadata-row identity used by maintenance
    /// compare-and-delete; external serializers omit it.
    async fn list_current(
        &self,
        bucket: &BucketName,
        query: &ListQuery,
    ) -> Result<ListPage<ObjectSummary>, MetaError>;
    /// Page all versions and delete markers under a prefix, with the same internal row identity.
    async fn list_versions(
        &self,
        bucket: &BucketName,
        query: &ListQuery,
    ) -> Result<ListPage<ObjectSummary>, MetaError>;
    /// Page storage paths for reconciliation and force-empty (bounded).
    async fn enumerate_storage_paths(
        &self,
        bucket: &BucketName,
        cursor: Option<&str>,
        batch: u32,
    ) -> Result<ListPage<StoragePath>, MetaError>;
    /// Get an object version's tags.
    async fn get_object_tags(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<Vec<(String, String)>, MetaError>;
    /// Get the Object Lock state (retention + legal hold) of one object version, or the default
    /// (no retention, no legal hold) when none is set.
    async fn get_object_lock(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<crate::object::ObjectLockState, MetaError>;

    // --- multipart ---
    /// Get a multipart session.
    async fn get_multipart(&self, upload: &UploadId)
    -> Result<Option<MultipartSession>, MetaError>;
    /// List a session's parts (after `part_number_marker`).
    async fn list_parts(
        &self,
        upload: &UploadId,
        part_number_marker: u16,
        limit: u32,
    ) -> Result<ListPage<PartRecord>, MetaError>;
    /// List active multipart uploads under a prefix.
    async fn list_multipart_uploads(
        &self,
        bucket: &BucketName,
        query: &ListQuery,
    ) -> Result<ListPage<MultipartSession>, MetaError>;
    /// Page sessions older than `older_than` for the sweeper.
    async fn enumerate_stale_sessions(
        &self,
        older_than: Timestamp,
        batch: u32,
    ) -> Result<Vec<MultipartSession>, MetaError>;
    /// Page abandoned pre-stage part reservations older than `older_than`.
    async fn enumerate_stale_multipart_reservations(
        &self,
        older_than: Timestamp,
        batch: u32,
    ) -> Result<Vec<MultipartReservation>, MetaError>;
    /// List pending filesystem cleanup debts, exact paths first, under a hard row bound.
    async fn list_multipart_cleanups(&self, limit: u32)
    -> Result<Vec<MultipartCleanup>, MetaError>;

    // --- replication ---
    /// Get an object version's replication status.
    async fn object_replication_status(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<Option<ReplicationStatus>, MetaError>;
    /// Whether the outbox holds an earlier (lower `version_id`, i.e. created-before, since
    /// version ids are time-ordered uuidv7) entry for the same `(bucket, key, target)` that has not
    /// yet completed replication. The replication engine consults this before shipping an entry so
    /// it can defer a later version whose predecessor is still in flight in a *separate* drain batch,
    /// preserving per-key write order **per target** at the destination across batches (audit #9).
    /// `target` scopes the check to the entry's own destination ARN (`None` = the legacy env
    /// single-target path), so under fan-out a slow target never blocks a healthy one for the same
    /// key. Completed entries keep their outbox row with `status='completed'`, so they are excluded.
    async fn has_unreplicated_predecessor(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        before: &VersionId,
        target: Option<&str>,
    ) -> Result<bool, MetaError>;
    /// Claim a batch of due replication entries (a write; routed through the writer
    /// internally by the implementation, exposed here for the worker pool). Claiming marks the
    /// entries `Claimed` with a five-minute lease and a fresh exact attempt token. Settlement
    /// and renewal must present that token while the lease remains valid; re-claim invalidates
    /// earlier workers. The engine renews active and waiting entries every 60 seconds.
    async fn claim_replication_batch(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<OutboxEntry>, MetaError>;
    /// Read-only peek of the replication entries that are due (claimable) as of `now`, without
    /// claiming them. Used for observability — the per-bucket replication status view and tests —
    /// where a non-mutating probe is required.
    async fn list_due_replication(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<OutboxEntry>, MetaError>;
    /// List replication-outbox entries the engine has marked terminal/failed (status `Failed`,
    /// i.e. retries exhausted with no further attempt scheduled), most recently due first, up to
    /// `limit`. The control plane surfaces these for operator attention (ARCH 20.5/22.2).
    async fn list_failed_replication(&self, limit: u32) -> Result<Vec<OutboxEntry>, MetaError>;
    /// Aggregate replication-outbox counts in a single indexed pass — totals by status, a per-target
    /// pending/failed breakdown, and the oldest still-pending entry's enqueue time (for true lag).
    /// Unlike counting a `list_*` result this is never bounded by a page limit, so it does not
    /// under-report on a busy node. `bucket` scopes to one source bucket; `None` is store-wide.
    async fn replication_counts(
        &self,
        bucket: Option<&BucketName>,
    ) -> Result<ReplicationCounts, MetaError>;

    // --- webhook event-notification outbox (mirrors the replication outbox) ---
    /// Atomically claim a batch of due webhook-notification entries (a write routed through the
    /// writer; the select-and-mark is one transaction so one worker's claim is exclusive).
    ///
    /// Single-worker prerequisite (NV-02): the claim lease has no owner token or fencing
    /// generation. Only one sequential webhook delivery loop per metadata store is supported until
    /// claim-token fencing is implemented; see `Mutation::ClaimWebhookBatch`.
    async fn claim_webhook_batch(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<WebhookEntry>, MetaError>;
    /// Read-only peek of the webhook entries due as of `now`, for observability/tests.
    async fn list_due_webhooks(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<WebhookEntry>, MetaError>;
    /// List webhook-outbox entries that exhausted their retry budget (status `Failed`), most
    /// recently due first, up to `limit`, for operator attention.
    async fn list_failed_webhooks(&self, limit: u32) -> Result<Vec<WebhookEntry>, MetaError>;

    // --- bucket quota ---
    /// Read a bucket's optional byte quota (`buckets.quota_bytes`), `None` when the bucket has
    /// no quota set. The quota is enforced inside the writer's commit transaction (ARCH 27.5);
    /// this reader exposes the configured value to the control plane.
    async fn get_bucket_quota(&self, bucket: &BucketName) -> Result<Option<u64>, MetaError>;

    // --- user quota ---
    /// Read a user's optional byte quota (`users.quota_bytes`), `None` when the user has no quota
    /// set. The quota is enforced inside the writer's commit transaction (ARCH 27.5); the
    /// asynchronous object-publication path reads it before acknowledging, so an owner with a
    /// quota always takes the synchronous publication path.
    async fn get_user_quota(&self, user: &UserId) -> Result<Option<u64>, MetaError>;

    // --- users ---
    /// Look up a user by Bearer access-key id (returns the stored secret hash).
    async fn user_by_bearer_key(
        &self,
        access_key_id: &str,
    ) -> Result<Option<UserWithBearerHash>, MetaError>;
    /// Look up a user by SigV4 access-key id (returns the encrypted secret).
    async fn user_by_sigv4_key(
        &self,
        access_key_id: &str,
    ) -> Result<Option<UserSigV4Credentials>, MetaError>;
    /// Look up a temporary STS-style session credential by its access-key id, joining the parent
    /// user's identity. Returns `None` when the key is not a session credential (the authenticator
    /// then treats it as an unknown key). The caller validates the token + expiry and fails closed.
    async fn user_by_session_key(
        &self,
        access_key_id: &str,
    ) -> Result<Option<UserSessionCredentials>, MetaError>;
    /// List active (not-yet-expired as of `now`) session credentials, newest first, as non-secret
    /// summaries — for the console's "active sessions" view. Carries no secret/token material.
    async fn list_session_credentials(
        &self,
        now: Timestamp,
    ) -> Result<Vec<SessionCredentialSummary>, MetaError>;
    /// Count users (for bootstrap gating).
    async fn count_users(&self) -> Result<u64, MetaError>;

    /// Read the account-global database configuration directly, bypassing caches.
    async fn oidc_config(&self) -> Result<Option<crate::meta::OidcConfigRecord>, MetaError>;

    /// Read an identity by its exact provider issuer and subject.
    async fn oidc_identity(
        &self,
        issuer: &str,
        subject: &str,
    ) -> Result<Option<crate::meta::OidcIdentity>, MetaError>;

    /// Read an unexpired console session, joining the current active administrator and policy.
    /// The result must never be cached.
    async fn oidc_session_user(
        &self,
        token_hash: &str,
        now: Timestamp,
    ) -> Result<Option<crate::meta::OidcSessionUser>, MetaError>;
    /// List all users.
    async fn list_users(&self) -> Result<Vec<User>, MetaError>;
    /// Fetch a user's attached identity-policy JSON document, or `None` if the user has none (or
    /// does not exist). The raw stored JSON is returned; the caller parses/validates it.
    async fn get_user_policy(&self, user_id: &UserId) -> Result<Option<String>, MetaError>;

    // --- import jobs (ARCH 27) ---
    /// List one bounded, keyset-paginated page of S3 import-job summaries. Neither the source
    /// secret (ciphertext/nonce) nor per-bucket `buckets_json` is selected. Results have stable
    /// `(created_at DESC, id DESC)` ordering.
    async fn list_import_jobs(
        &self,
        query: &ImportJobListQuery,
    ) -> Result<ImportJobPage, MetaError>;
    /// Select only the id of the oldest job in `state`, or `None` when none exists.
    ///
    /// This constant-row, indexed read is the scheduler/recovery primitive: it deliberately does
    /// not select or decode `buckets_json`, so terminal history cannot amplify worker memory.
    async fn next_import_job_id(&self, state: ImportState) -> Result<Option<String>, MetaError>;
    /// Return ids of `Running` import jobs whose lease is set and strictly older than `now`, in
    /// `(created_at ASC, id ASC)` order. Used by the periodic stale-lease reaper (NV-05).
    async fn expired_running_import_job_ids(
        &self,
        now: Timestamp,
    ) -> Result<Vec<String>, MetaError>;
    /// Fetch a single import job by id (secret-free), or `None` if no such job exists.
    async fn get_import_job(&self, id: &str) -> Result<Option<ImportJob>, MetaError>;
    /// Fetch a single import job's **full record**, including the sealed source secret and per-bucket
    /// resume cursors. For the trusted, server-internal import worker ONLY (it opens the secret to
    /// dial the source and resumes from the cursors) — never reachable through the management API,
    /// which uses the secret-free [`get_import_job`](Self::get_import_job).
    async fn get_import_job_record(&self, id: &str) -> Result<Option<ImportJobRecord>, MetaError>;

    // --- object shares (ARCH 15.8) ---
    /// Fetch a share by its stable, non-secret management id.
    async fn get_share_by_id(&self, id: &str) -> Result<Option<ShareRow>, MetaError>;
    /// Fetch a share by the fixed-width lookup hash derived from its bearer token. Redemption uses
    /// this indexed equality lookup and then checks revoked/expired state.
    async fn get_share_by_token_hash(
        &self,
        token_hash: &ShareLookupHash,
    ) -> Result<Option<ShareRow>, MetaError>;
    /// List a bucket's shares (most recent first), optionally narrowed to a single key.
    async fn list_shares(
        &self,
        bucket: &BucketName,
        key: Option<&ObjectKey>,
    ) -> Result<Vec<ShareRow>, MetaError>;

    // --- object tag browsing (ARCH 17.2) ---
    /// Summarize the distinct object tags in use (each `key=value` with a current-object count),
    /// descending by count. Scoped to `bucket` when set, else across all buckets.
    async fn list_tag_summary(
        &self,
        bucket: Option<&BucketName>,
    ) -> Result<Vec<TagSummary>, MetaError>;
    /// List the current objects (latest, non-delete-marker) carrying the exact `tag_key=tag_value`,
    /// up to `limit`. Scoped to `bucket` when set, else across all buckets.
    async fn list_objects_by_tag(
        &self,
        bucket: Option<&BucketName>,
        tag_key: &str,
        tag_value: &str,
        limit: u32,
    ) -> Result<Vec<TaggedObject>, MetaError>;

    // --- audit & aggregates ---
    /// List recent activity (most recent first), up to `limit`.
    async fn list_activity(&self, limit: u32) -> Result<Vec<ActivityEntry>, MetaError>;
    /// Aggregate store counts.
    async fn aggregate_counts(&self) -> Result<StoreCounts, MetaError>;
    /// Per-bucket aggregate counts (sorted by bucket name); empty buckets appear with zeros.
    async fn bucket_counts(&self) -> Result<Vec<BucketCounts>, MetaError>;

    // --- request metrics (usage analytics, ARCH 26.5) ---
    /// Query the request-metrics rollup for the given range, downsampling the timeline into the
    /// range's window. `now_secs` is the current epoch-seconds reference for the lower bound.
    async fn query_request_metrics(
        &self,
        range: MetricsRange,
        now_secs: i64,
    ) -> Result<RequestMetricsSeries, MetaError>;
}

/// An authenticator examines a library-neutral request view and yields one of three
/// outcomes. Implementations are composed into an ordered chain whose first applicable
/// outcome decides (ARCH 12.3, 14).
#[async_trait]
pub trait Authenticator: Send + Sync {
    /// Attempt authentication.
    async fn authenticate(&self, view: &RequestView<'_>) -> AuthOutcome;
}

/// The authorization engine: a pure function from fetched inputs to an allow/deny decision,
/// with the fixed evaluation order of ARCH 15.3. No I/O.
pub trait AuthorizationEngine: Send + Sync {
    /// Evaluate a request.
    fn evaluate(&self, input: &AuthzInput) -> Decision;
}

/// A replication destination abstracted as an S3-compatible client. A fake sink in tests
/// records intents and can simulate retryable/terminal failures.
#[async_trait]
pub trait ReplicationSink: Send + Sync {
    /// Put an object with its metadata, tags, and ACL as the rule dictates.
    async fn put_object(&self, object: ReplicatedObject<'_>) -> Result<(), ReplicationError>;

    /// Propagate a deletion or delete marker.
    async fn delete_marker(
        &self,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<(), ReplicationError>;
}

/// The cryptography facility: envelope encryption of secrets at rest and constant-time
/// comparison. Key handling is isolated here.
pub trait Crypto: Send + Sync {
    /// Envelope-encrypt a secret under the ACTIVE master key, returning a self-describing `CRK1`
    /// envelope in `Sealed.ciphertext` (`magic ‖ key_id ‖ nonce ‖ ct‖tag`, audit #29). The nonce
    /// is *inside* the envelope; `Sealed.nonce` is set to the same bytes for source-compat but
    /// callers persisting a `CRK1` envelope MUST store only `Sealed.ciphertext` and leave any
    /// separate nonce column empty/NULL.
    fn seal(&self, plaintext: &[u8]) -> Result<Sealed, CryptoError>;
    /// Decrypt a sealed secret (plaintext returned in a zeroizing container). Routes by content: a
    /// `CRK1`-magic `ciphertext` parses its own key_id + nonce and ignores `nonce`; a legacy blob
    /// (no magic) decrypts under the legacy key using the separate `nonce`. A missing key id or any
    /// tag/AAD failure is a hard error (fail-closed), never a fallback.
    fn open(&self, ciphertext: &[u8], nonce: &Nonce) -> Result<Zeroizing<Vec<u8>>, CryptoError>;
    /// Constant-time byte comparison.
    fn ct_eq(&self, a: &[u8], b: &[u8]) -> bool;
    /// The ring id new seals use. Defaulted to `1` so test doubles need no change (audit #29).
    fn active_key_id(&self) -> u16 {
        1
    }
}

/// The clock, injected wherever time governs behaviour so it is tested deterministically.
pub trait Clock: Send + Sync {
    /// The current time.
    fn now(&self) -> Timestamp;
}

/// Signing and verification of Cairn's signed public-read URLs (a Cairn extension).
pub trait PublicUrl: Send + Sync {
    /// Sign a public-read URL over the method, escaped path, and expiry.
    fn sign(&self, method: &str, escaped_path: &str, expiry: Timestamp) -> Signature;
    /// Verify a signed public-read URL in constant time, including the expiry check.
    fn verify(
        &self,
        method: &str,
        escaped_path: &str,
        expiry: Timestamp,
        signature: &Signature,
        now: Timestamp,
    ) -> bool;
}
