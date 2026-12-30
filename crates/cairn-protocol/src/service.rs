//! The S3 service: dispatch and the core request lifecycles (ARCH 21) for buckets and
//! objects. Handlers depend only on the trait spine; the authorization wiring here is the
//! owner/admin baseline (the full policy/ACL/anonymous pipeline lands in Wave 3).

use crate::chunked::{ChunkDecoder, ChunkVerifier, decode_stream};
use crate::error_map::error_response;
use crate::httpdate::{http_date, parse_http_date};
use crate::keyprovider::{KeyProvider, LocalRingProvider};
use crate::object_ttl::{self, TtlSpec};
use crate::overlay::Overlay;
use crate::put_timing::{PutStage, PutTiming, PutTimings};
use crate::request::{S3Body, S3Request, S3Response};
use crate::storage_write::{PreparedStorageWrite, StorageWriteGuard, StorageWriteRuntime};
use base64::Engine;
use cairn_types::SecretKey32;
use cairn_types::archive::{ArchiveState, RestoreState, restore_expiry};
use cairn_types::auth::{AuthMethod, Principal, RequesterClass, Role};
use cairn_types::authz::{
    Acl, Action, AuthzInput, Decision, Grant, Grantee, OwnershipMode, Permission,
    PublicAccessBlock, RequestContext, Resource,
};
use cairn_types::blob::{
    BlobReadHandle, ByteRange, ContentRange, PartRef, ReadBufferLease, StageOptions,
};
use cairn_types::bucket::{
    Bucket, ConfigAspect, ConfigDoc, ObjectLockConfiguration, ObjectTtlConfig, VersioningState,
};
use cairn_types::error::Error;
use cairn_types::id::{
    BucketName, MultipartClaimToken, ObjectKey, StoragePath, UploadId, VersionId,
};
use cairn_types::meta::{
    ClaimOutcome, IfNoneMatch, InitialObjectState, ListPage, ListQuery, MultipartLimits,
    MultipartSession, MultipartTerminalOutcome, Mutation, MutationOutcome, ObjectSummary,
    OutboxEntry, Precondition, ReplicationOp, WebhookEntry, WebhookStatus,
};
use cairn_types::notification::{EventKind, NotificationConfig};
use cairn_types::object::{
    ChecksumAlgorithm, ChecksumSet, ChecksumValue, CompressionDescriptor, ETag,
    ExplicitObjectLockIntent, GovernanceBypass, MultipartPartRecord, ObjectRetention,
    ObjectVersionRow, StorageClass,
};
use cairn_types::sse::{SseDescriptor, SseMode};
use cairn_types::storage::io::StorageIoLease;
use cairn_types::storage::{
    ObjectCreationPermit, ObjectMetadataRecord, ObjectMetadataSeed, StorageAdmission,
    StorageCreationPermit, StorageWritePlan, StorageWriteTarget,
};
use cairn_types::time::Timestamp;
use cairn_types::traits::{AuthorizationEngine, BlobStore, Clock, Crypto, MetadataStore};
use cairn_types::{WriteFence, WriteFenceGuard};
use cairn_xml::{ObjectAttributesSelection, ObjectPartsPage};
use http::{Method, StatusCode};
use std::sync::Arc;

type Result<T> = std::result::Result<T, Error>;

/// The S3 data-plane service, using the canonical trait spine for every operation.
/// The assembly inputs derived from a validated requested-part list.
type MultipartCompletionParts = (Vec<PartRef>, Vec<String>, Vec<Option<ChecksumValue>>);

#[derive(Clone)]
pub struct S3Service {
    meta: Arc<dyn MetadataStore>,
    blob: Arc<dyn BlobStore>,
    authz: Arc<dyn AuthorizationEngine>,
    clock: Arc<dyn Clock>,
    /// The cryptography facility, used to wrap (seal) and unwrap (open) per-object SSE-S3
    /// data-encryption keys under the master key (ARCH 27).
    crypto: Arc<dyn Crypto>,
    /// Resolves an SSE-KMS key id to its DEK-sealing crypto and validates a requested key id against
    /// the `CAIRN_KMS_KEY_IDS` allow-list (ARCH 27, Increment 2). The default is a
    /// [`LocalRingProvider`] over the master ring with no allow-list (accept-all); the server wires a
    /// configured one via [`with_key_provider`](Self::with_key_provider).
    key_provider: Arc<dyn KeyProvider>,
    region: String,
    max_object_size: u64,
    multipart_limits: MultipartLimits,
    /// Whether every committed object is transparently encrypted at rest even when the client did
    /// not ask for SSE and no bucket default applies (`CAIRN_ENCRYPT_AT_REST`, ARCH 27). When set,
    /// `resolve_object_encryption` mints an `AtRest` DEK for an otherwise-plaintext write — stored
    /// encrypted, but advertised as nothing. Off by default; wired via
    /// [`with_encrypt_at_rest`](Self::with_encrypt_at_rest).
    encrypt_at_rest: bool,
    /// Invoked after a write commits replication outbox entries, so the replication worker drains
    /// within milliseconds instead of waiting out its poll interval. A runtime-agnostic wake
    /// callback (the server wires it to its drain notifier), keeping this crate free of any async
    /// runtime dependency. Best-effort and optional: when unset (e.g. in unit tests) the worker
    /// still drains on its heartbeat. See [`with_replication_wake`](Self::with_replication_wake).
    replication_wake: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Required physical admission and retained recovery context for all object/part writes.
    storage_runtime: Option<StorageWriteRuntime>,
    /// Bounded one-in-32 ordinary PUT response-path samples shared by service clones.
    put_timings: Arc<PutTimings>,
    /// Acknowledged object writes whose index fold is still pending.
    overlay: Option<Arc<Overlay>>,
    /// Identity of the qualified archive destination accepted for transitions and restores.
    archive_target: Option<String>,
    /// Keeps an expiring restore stable until its reader has opened the payload.
    archive_read_fence: Option<Arc<WriteFence>>,
    /// In-process bucket/user write fence shared with the management plane so overlay-fast
    /// acknowledgements cannot race bucket delete/recreate or quota changes (STO-04).
    fence: Arc<WriteFence>,
}

impl std::fmt::Debug for S3Service {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Service")
            .field("region", &self.region)
            .finish_non_exhaustive()
    }
}

impl S3Service {
    /// Construct the service.
    pub fn new(
        meta: Arc<dyn MetadataStore>,
        blob: Arc<dyn BlobStore>,
        authz: Arc<dyn AuthorizationEngine>,
        clock: Arc<dyn Clock>,
        crypto: Arc<dyn Crypto>,
        region: String,
        max_object_size: u64,
    ) -> Self {
        // Default SSE-KMS provider: the master ring with no allow-list (accept any key id). The
        // server overrides this with a `CAIRN_KMS_KEY_IDS`-configured provider via `with_key_provider`.
        let key_provider: Arc<dyn KeyProvider> =
            Arc::new(LocalRingProvider::new(crypto.clone(), None));
        Self {
            meta,
            blob,
            authz,
            clock,
            crypto,
            key_provider,
            region,
            max_object_size,
            multipart_limits: MultipartLimits::default(),
            encrypt_at_rest: false,
            replication_wake: None,
            storage_runtime: None,
            put_timings: Arc::new(PutTimings::default()),
            overlay: None,
            archive_target: None,
            archive_read_fence: None,
            fence: Arc::new(WriteFence::new()),
        }
    }

    /// Enable archive transitions and restore requests for the named archive destination.
    #[must_use]
    pub fn with_archive_target(mut self, target: Option<String>) -> Self {
        if target.is_some() {
            self.archive_read_fence
                .get_or_insert_with(|| Arc::new(WriteFence::new()));
        } else {
            self.archive_read_fence = None;
        }
        self.archive_target = target;
        self
    }

    /// Exclude restored payload opens while revoking access and replacing the payload.
    /// Keep the guard through the exchange's actual I/O lifetime.
    pub async fn fence_archive_reclamation(&self, bucket: &BucketName) -> Option<WriteFenceGuard> {
        let fence = self.archive_read_fence.as_ref()?;
        Some(fence.write_bucket(bucket.as_str()).await)
    }

    /// Set the SSE-KMS [`KeyProvider`] (ARCH 27): resolves a KMS key id to its DEK-sealing crypto and
    /// enforces the `CAIRN_KMS_KEY_IDS` allow-list. Defaults to a master-ring [`LocalRingProvider`]
    /// with no allow-list.
    #[must_use]
    pub fn with_key_provider(mut self, provider: Arc<dyn KeyProvider>) -> Self {
        self.key_provider = provider;
        self
    }

    /// Enable transparent at-rest encryption for every committed object (`CAIRN_ENCRYPT_AT_REST`,
    /// ARCH 27): a write with no explicit SSE header and no bucket default is still stored encrypted
    /// under a freshly-minted `AtRest` DEK, but advertises no `x-amz-server-side-encryption`.
    /// Default off.
    #[must_use]
    pub fn with_encrypt_at_rest(mut self, on: bool) -> Self {
        self.encrypt_at_rest = on;
        self
    }

    /// Set the active-session and distinct-part cardinality ceilings enforced by the metadata
    /// writer before multipart bytes reach staging.
    #[must_use]
    pub fn with_multipart_limits(mut self, limits: MultipartLimits) -> Self {
        self.multipart_limits = limits;
        self
    }

    /// Attach a replication-drain wake callback: after a write commits replication outbox entries
    /// the service invokes it so the worker drains promptly (event-driven) rather than waiting for
    /// its poll heartbeat. Best-effort — a missed wake is covered by the heartbeat.
    #[must_use]
    pub fn with_replication_wake(mut self, wake: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.replication_wake = Some(wake);
        self
    }

    /// Attach the committed process generation, exclusive node lifetime and bounded recovery queue.
    #[must_use]
    pub fn with_storage_runtime(mut self, runtime: StorageWriteRuntime) -> Self {
        self.storage_runtime = Some(runtime);
        self
    }

    /// Attach the acknowledged-write overlay that keeps the index fold off the PUT path.
    #[must_use]
    pub fn with_overlay(mut self, overlay: Arc<Overlay>) -> Self {
        self.overlay = Some(overlay);
        self
    }

    /// Share the bucket/user write fence with the management plane.
    #[must_use]
    pub fn with_write_fence(mut self, fence: Arc<WriteFence>) -> Self {
        self.fence = fence;
        self
    }

    /// Wait until every acknowledged object write has reached the index.
    async fn drain_overlay(&self) -> Result<()> {
        if let Some(overlay) = &self.overlay {
            overlay
                .drain()
                .await
                .map_err(|error| Error::Internal(error.to_string()))?;
        }
        Ok(())
    }

    /// Wait until this key's acknowledged-but-unfolded row has folded (if any), without stalling on
    /// unrelated keys. Used by versioned point reads/copies and version-scoped authorization where
    /// the index may be missing a just-written version for this key.
    async fn wait_overlay_key(&self, bucket: &Bucket, key: &ObjectKey) -> Result<()> {
        if let Some(overlay) = &self.overlay {
            overlay
                .wait_key(bucket, key)
                .await
                .map_err(|error| Error::Internal(error.to_string()))?;
        }
        Ok(())
    }

    /// Drain fixed-label sampled PUT response-path timings for the metrics task.
    pub fn drain_put_timings(&self) -> Vec<PutTiming> {
        self.put_timings.drain()
    }

    /// Number of PUT timing samples evicted before the metrics task drained them.
    pub fn put_timings_dropped_total(&self) -> u64 {
        self.put_timings.dropped_total()
    }

    async fn prepare_storage(
        &self,
        bucket: &Bucket,
        target: StorageWriteTarget,
    ) -> Result<PreparedStorageWrite> {
        let runtime = self
            .storage_runtime
            .as_ref()
            .ok_or_else(|| Error::Internal("storage write runtime is unavailable".into()))?;
        runtime.prepare(&*self.blob, bucket, target).await
    }

    /// Plan an ordinary object write without a Writer round-trip. The retained guard abandons the
    /// plan through the recovery worker if the request fails or is cancelled; the single
    /// publication savepoint re-establishes bucket identity and path ownership.
    async fn plan_object_storage(
        &self,
        bucket: &Bucket,
        target: StorageWriteTarget,
    ) -> Result<(ObjectCreationPermit, StorageWriteGuard)> {
        let prepared = self.prepare_storage(bucket, target).await?;
        prepared.into_object()
    }

    async fn admit_part_storage(
        &self,
        bucket: &Bucket,
        target: StorageWriteTarget,
        operation: Mutation,
    ) -> Result<(StorageCreationPermit, StorageWriteGuard)> {
        let prepared = self.prepare_storage(bucket, target).await?;
        let outcome = self
            .meta
            .submit(Mutation::AdmitStorageWrite {
                plan: Box::new(prepared.plan().clone()),
                operation: Box::new(operation),
                now: self.clock.now(),
            })
            .await?;
        match outcome {
            MutationOutcome::StorageAdmission(StorageAdmission::NotApplied) => {
                prepared.reject();
                Err(Error::NoSuchUpload)
            }
            MutationOutcome::StorageAdmission(receipt) => prepared.admit(receipt),
            _ => Err(Error::Internal(
                "unexpected part storage admission outcome".into(),
            )),
        }
    }

    /// Wake the replication worker (no-op when no callback is attached). Called after a write that
    /// enqueued at least one replication outbox entry.
    fn pulse_replication(&self) {
        if let Some(w) = &self.replication_wake {
            w();
        }
    }

    /// Durably abandon a staged ordinary object at an error boundary, preserving `error` when the
    /// exact cleanup debt commits. If abandonment itself fails, surface that failure instead of
    /// returning a rejection whose staged file could be resurrected by a crash (STO-03).
    async fn abandon_object_error(&self, guard: &mut StorageWriteGuard, error: Error) -> Error {
        match guard.abandon_object_durable(&*self.meta, &*self.blob).await {
            Ok(()) => error,
            Err(abandon) => {
                tracing::error!(
                    %abandon,
                    original = %error,
                    "failed to durably abandon rejected staged object"
                );
                Error::Internal(format!(
                    "object rejection could not be made durable: {abandon}"
                ))
            }
        }
    }

    /// Resolve the commit-time Object Lock intent (explicit grant or bucket default) for the
    /// durable metadata record. Storing the resolved intent in the existing `lock_intent` field
    /// lets a rebuild restore the exact lock state even if the bucket default later changes,
    /// without changing the sidecar format (STO-02).
    async fn resolved_lock_intent_for_commit(
        &self,
        bucket: &BucketName,
        explicit: ExplicitObjectLockIntent,
        commit_time: Timestamp,
    ) -> Result<ExplicitObjectLockIntent> {
        let config = self.bucket_object_lock_config(bucket).await?;
        if !config.enabled {
            return Ok(explicit);
        }
        if let Some(retention) = explicit.retention
            && retention.retain_until <= commit_time
        {
            return Err(Error::InvalidArgument(
                "x-amz-object-lock-retain-until-date must be in the future".to_owned(),
            ));
        }
        let retention = match explicit.retention {
            Some(retention) => Some(retention),
            None => match config.default_retention {
                Some(default) => Some(ObjectRetention {
                    mode: default.mode,
                    retain_until: default.retain_until(commit_time).map_err(|error| {
                        Error::Internal(format!(
                            "invalid stored Object Lock default retention: {error}"
                        ))
                    })?,
                }),
                None => None,
            },
        };
        Ok(ExplicitObjectLockIntent {
            retention,
            legal_hold: Some(explicit.legal_hold.unwrap_or(false)),
        })
    }

    /// Build the committed durable metadata record for a publication row (STO-01/STO-03). The
    /// record omits the transient staged marker, so committed bytes stay identical to the legacy
    /// v3 format.
    fn committed_metadata_record(
        row: &ObjectVersionRow,
        tags: &[(String, String)],
        lock_intent: ExplicitObjectLockIntent,
    ) -> Result<ObjectMetadataRecord> {
        ObjectMetadataRecord::from_existing(row, tags.to_vec(), lock_intent).map_err(|error| {
            Error::Internal(format!("object metadata record build failed: {error}"))
        })
    }

    /// Rewrite the staged durable record while its cleanup guard is still armed (pre-publication
    /// overlay-fast finalization and failure paths). The guard remains armed so a finalization
    /// failure can still durably abandon the still-unpublished file.
    async fn finalize_object_metadata(
        &self,
        guard: &mut StorageWriteGuard,
        record: &ObjectMetadataRecord,
    ) -> Result<()> {
        let plan = guard
            .object_plan()
            .cloned()
            .ok_or_else(|| Error::Internal("storage write guard has no publication plan".into()))?;
        let lease = guard.finalize_lease()?;
        self.blob
            .finalize_object_metadata(&plan, record, lease)
            .await
            .map_err(Error::from)
    }

    /// Finalize the committed record after the Writer publication succeeded. The cleanup guard has
    /// already been disarmed, so a failure here returns no ACK but never abandons the live row/file
    /// (STO-03).
    async fn finalize_published_object_metadata(
        &self,
        plan: &StorageWritePlan,
        record: &ObjectMetadataRecord,
        lease: StorageIoLease,
    ) -> Result<()> {
        self.blob
            .finalize_object_metadata(plan, record, lease)
            .await
            .map_err(Error::from)
    }

    async fn discard_unsubmitted_part(&self, guard: &mut StorageWriteGuard) {
        let _ = guard.enqueue_recovery();
    }

    async fn recover_multipart_part_write(&self, guard: &mut StorageWriteGuard) {
        let _ = guard.enqueue_recovery();
    }

    /// Handle a routed request, translating any error to an S3 XML error response. The body is
    /// passed separately from the request head so the head stays `Sync` for borrowing across
    /// awaits; only body-consuming operations (object PUT) receive it.
    pub async fn handle(&self, req: S3Request, body: cairn_types::BodyStream) -> S3Response {
        let request_id = req.request_id.clone();
        let resource = resource_path(&req);
        // Capture the actual-request CORS inputs (origin, method, bucket) before `dispatch` consumes
        // `req`. A real cross-origin GET/PUT/POST carrying an `Origin` header must receive
        // Access-Control-Allow-Origin/Expose-Headers/Vary on the RESPONSE — the preflight (OPTIONS)
        // path alone is not enough, or the browser blocks the response body even though the request
        // succeeded server-side (audit 2026-07). OPTIONS is handled by the preflight path already.
        let cors_ctx = if req.method != Method::OPTIONS {
            match (req.header("origin"), req.bucket.clone()) {
                (Some(origin), Some(bucket)) => {
                    Some((origin.to_owned(), req.method.to_string(), bucket))
                }
                _ => None,
            }
        } else {
            None
        };
        let mut resp = match self.dispatch(req, body).await {
            Ok(resp) => resp,
            Err(e) => error_response(&e, &resource, &request_id),
        };
        if let Some((origin, method, bucket)) = cors_ctx
            && let Ok(Some(doc)) = self
                .meta
                .get_bucket_config(&bucket, ConfigAspect::Cors)
                .await
            && let Ok(rules) = cairn_xml::parse_cors_configuration(doc.0.as_bytes())
            && let Some((allow_origin, expose)) = cors_actual_headers(&rules, &origin, &method)
        {
            resp = resp
                .with_header("access-control-allow-origin", allow_origin)
                .with_header("vary", "Origin");
            if let Some(expose) = expose {
                resp = resp.with_header("access-control-expose-headers", expose);
            }
        }
        resp
    }

    async fn dispatch(&self, req: S3Request, body: cairn_types::BodyStream) -> Result<S3Response> {
        // A CORS preflight (OPTIONS) is evaluated against the bucket's stored CORS configuration
        // before any authentication/authorization — a browser sends preflight without credentials
        // (ARCH 18.2, Medium #3).
        if req.method == Method::OPTIONS {
            return self.cors_preflight(&req).await;
        }
        match (&req.method, req.bucket.is_some(), req.key.is_some()) {
            (&Method::GET, false, _) => {
                self.authorize_service_action(&req, Action::ListAllMyBuckets, Resource::Service)?;
                self.list_buckets(&req).await
            }
            (_, true, false) => self.bucket_op(req, body).await,
            (_, true, true) => self.object_op(req, body).await,
            _ => Err(Error::NotImplemented),
        }
    }

    /// Handle a CORS preflight (`OPTIONS` with `Origin` + `Access-Control-Request-Method`):
    /// evaluate the request against the bucket's stored CORS rules and, on a match, return 200
    /// with the `Access-Control-Allow-*`/`Vary: Origin` headers; on no match return 403 (ARCH
    /// 18.2, Medium #3).
    async fn cors_preflight(&self, req: &S3Request) -> Result<S3Response> {
        let Some(origin) = req.header("origin") else {
            // A bare OPTIONS without an Origin is not a CORS preflight.
            return Err(Error::AccessDenied);
        };
        let Some(method) = req.header("access-control-request-method") else {
            return Err(Error::AccessDenied);
        };
        // The requested headers are a comma-separated list (may be absent).
        let requested_headers: Vec<String> = req
            .header("access-control-request-headers")
            .map(|h| {
                h.split(',')
                    .map(|s| s.trim().to_ascii_lowercase())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();

        // PR-11: hide bucket-name existence from unauthenticated preflights — a missing bucket and
        // an existing bucket without a matching CORS rule both answer the same AccessDenied.
        let bucket = match self.fetch_bucket(req).await {
            Ok(bucket) => bucket,
            Err(Error::NoSuchBucket) => return Err(Error::AccessDenied),
            Err(error) => return Err(error),
        };
        let rules = match self
            .meta
            .get_bucket_config(&bucket.name, ConfigAspect::Cors)
            .await?
        {
            Some(doc) => cairn_xml::parse_cors_configuration(doc.0.as_bytes())?,
            None => Vec::new(),
        };

        match cors_match(&rules, origin, method, &requested_headers) {
            Some(resp) => Ok(resp.with_header("x-amz-request-id", &req.request_id)),
            None => Err(Error::AccessDenied),
        }
    }

    async fn bucket_op(&self, req: S3Request, body: cairn_types::BodyStream) -> Result<S3Response> {
        // Authorize centrally: both the action and the dispatched handler come from the same
        // ordered selector table, so overlapping query selectors cannot authorize one operation and
        // execute another (SEC-01).
        let operation = bucket_operation(&req)?;
        let action = bucket_operation_action(&req, &operation)?;
        if action == Action::CreateBucket {
            self.authorize_service_action(
                &req,
                action,
                Resource::Bucket(req.bucket.clone().expect("bucket present")),
            )?;
        } else {
            let bucket = self.fetch_bucket(&req).await?;
            self.authorize(
                &req,
                &bucket,
                action,
                Resource::Bucket(bucket.name.clone()),
                None,
            )
            .await?;
        }
        match operation {
            BucketOperation::GetLocation => self.get_bucket_location(&req).await,
            BucketOperation::ListMultipartUploads => self.list_multipart_uploads(&req).await,
            BucketOperation::ListObjectVersions => self.list_object_versions(&req).await,
            BucketOperation::GetBucketVersioning => self.get_bucket_versioning(&req).await,
            BucketOperation::PutBucketVersioning => self.put_bucket_versioning(req, body).await,
            BucketOperation::GetBucketTagging => {
                self.get_bucket_doc(&req, ConfigAspect::Tagging, "NoSuchTagSet")
                    .await
            }
            BucketOperation::PutBucketTagging => {
                self.put_bucket_config(req, body, ConfigAspect::Tagging)
                    .await
            }
            BucketOperation::DeleteBucketTagging => {
                self.clear_bucket_config(&req, ConfigAspect::Tagging).await
            }
            BucketOperation::GetBucketCors => {
                self.get_bucket_doc(&req, ConfigAspect::Cors, "NoSuchCORSConfiguration")
                    .await
            }
            BucketOperation::PutBucketCors => {
                self.put_bucket_config(req, body, ConfigAspect::Cors).await
            }
            BucketOperation::DeleteBucketCors => {
                self.clear_bucket_config(&req, ConfigAspect::Cors).await
            }
            // `?encryption` (ARCH 27): the default server-side-encryption configuration. Handled
            // arms live ABOVE the `unhandled_bucket_subresource` guard (which still lists
            // "encryption"), exactly like `cors`, so a bare `DELETE /b?encryption` clears the config
            // rather than falling through to a bucket delete.
            BucketOperation::GetBucketEncryption => self.get_bucket_encryption(&req).await,
            BucketOperation::PutBucketEncryption => self.put_bucket_encryption(req, body).await,
            BucketOperation::DeleteBucketEncryption => self.clear_bucket_encryption(&req).await,
            BucketOperation::GetBucketPolicy => {
                self.get_bucket_doc(&req, ConfigAspect::Policy, "NoSuchBucketPolicy")
                    .await
            }
            BucketOperation::PutBucketPolicy => {
                self.put_bucket_config(req, body, ConfigAspect::Policy)
                    .await
            }
            BucketOperation::DeleteBucketPolicy => {
                self.clear_bucket_config(&req, ConfigAspect::Policy).await
            }
            BucketOperation::GetLifecycle => {
                self.get_bucket_doc(
                    &req,
                    ConfigAspect::Lifecycle,
                    "NoSuchLifecycleConfiguration",
                )
                .await
            }
            BucketOperation::PutLifecycle => {
                self.put_bucket_config(req, body, ConfigAspect::Lifecycle)
                    .await
            }
            BucketOperation::DeleteLifecycle => {
                self.clear_bucket_config(&req, ConfigAspect::Lifecycle)
                    .await
            }
            BucketOperation::GetReplication => {
                self.get_bucket_doc(
                    &req,
                    ConfigAspect::Replication,
                    "ReplicationConfigurationNotFoundError",
                )
                .await
            }
            BucketOperation::PutReplication => {
                self.put_bucket_config(req, body, ConfigAspect::Replication)
                    .await
            }
            BucketOperation::DeleteReplication => {
                self.clear_bucket_config(&req, ConfigAspect::Replication)
                    .await
            }
            BucketOperation::GetBucketAcl => self.get_bucket_acl(&req).await,
            BucketOperation::PutBucketAcl => self.put_bucket_acl(req, body).await,
            BucketOperation::GetPublicAccessBlock => self.get_public_access_block(&req).await,
            BucketOperation::PutPublicAccessBlock => self.put_public_access_block(req, body).await,
            BucketOperation::DeletePublicAccessBlock => {
                self.clear_bucket_config(&req, ConfigAspect::PublicAccessBlock)
                    .await
            }
            BucketOperation::GetOwnershipControls => self.get_ownership_controls(&req).await,
            BucketOperation::PutOwnershipControls => self.put_ownership_controls(req, body).await,
            BucketOperation::GetBucketObjectLock => self.get_bucket_object_lock(&req).await,
            BucketOperation::PutBucketObjectLock => self.put_bucket_object_lock(req, body).await,
            BucketOperation::DeleteObjects => self.delete_objects(&req, body).await,
            // HEAD is exempt from the guard below: it mutates nothing, and S3 answers HeadBucket
            // regardless of any `?subresource` selector on the request. 501-ing it would be a
            // gratuitous deviation — the guard exists to stop a *bare verb* from acting, and a
            // HEAD has no action to suppress.
            BucketOperation::HeadBucket => self.head_bucket(&req).await,
            // An UNRECOGNIZED bucket subresource — including a recognized keyword on a method we do
            // not serve — must not fall through to the bare verb (`DELETE /b?ownershipControls`
            // must not delete the bucket). ARCH 13: answer NotImplemented. Add new `?subresource`
            // arms ABOVE this.
            BucketOperation::Unhandled => Err(Error::NotImplemented),
            BucketOperation::CreateBucket => self.create_bucket(&req).await,
            BucketOperation::DeleteBucket => self.delete_bucket(&req).await,
            BucketOperation::ListObjects => self.list_objects(&req).await,
        }
    }

    async fn object_op(&self, req: S3Request, body: cairn_types::BodyStream) -> Result<S3Response> {
        // Authorize centrally against the object resource.
        let mut action = object_action(&req)?;
        let mut missing_replica_cleanup = false;
        // One session read feeds both the pre-authorization replica classification and the
        // handler below (no second `get_multipart` round-trip per multipart request).
        let mut upload_session: Option<MultipartSession> = None;
        // An existing upload's classification is immutable. Later operations authorize from
        // persisted intent, never headers a part uploader can forge or omit. Read errors fail closed.
        if let Some(id) = req
            .query("uploadId")
            .filter(|_| multipart_session_request(&req))
        {
            if let Some(session) = self
                .meta
                .get_multipart(&UploadId::from_string(id.to_owned()))
                .await?
            {
                if session.replica_intent.is_some()
                    && req.bucket.as_ref() == Some(&session.bucket)
                    && req.key.as_ref() == Some(&session.key)
                {
                    if req.header("x-amz-copy-source").is_some() {
                        return Err(Error::InvalidRequest(
                            "replica parts cannot be copied".to_owned(),
                        ));
                    }
                    action = Action::ReplicateObject;
                } else if replica_marker(&req) {
                    return Err(Error::AccessDenied);
                }
                upload_session = Some(session);
            } else if replica_marker(&req) && matches!(req.method, Method::GET | Method::DELETE) {
                // A confirmed absent session has no persisted intent left after successful abort.
                // Let a replication-only principal establish NoSuchUpload, without granting access
                // to ordinary sessions or re-reading a session that could appear after this miss.
                action = Action::ReplicateObject;
                missing_replica_cleanup = true;
            }
        }
        // Replica classification is the authorization decision, not a second role check in the
        // handler. A dedicated Member credential may hold only ReplicateObject/ReplicateDelete;
        // conversely an ordinary PutObject/DeleteObject grant must not make a forged marker work.
        let is_replica = matches!(action, Action::ReplicateObject | Action::ReplicateDelete);
        // A `versionId` selector names the version that tag/ACL conditions must evaluate against.
        // Only operations that actually target a version may carry one. A write or multipart
        // operation that ignores the selector must never authorize against a *different* (absent or
        // untagged) version, or a tag-conditioned Deny could be bypassed by naming such a version.
        if req.query("versionId").is_some() && !action_uses_version_selector(action) {
            return Err(Error::InvalidArgument(
                "versionId is not supported for this operation".to_owned(),
            ));
        }
        let bucket = self.fetch_bucket(&req).await?;
        let key = req.key.clone().ok_or(Error::NoSuchKey)?;
        // When the request names a `?versionId`, gate version-scoped policy conditions
        // (s3:ExistingObjectTag, object ACL) on THAT version, not the current one (audit #33).
        let req_version = req
            .query("versionId")
            .map(|v| VersionId::from_string(v.to_owned()));
        let resource = Resource::Object {
            bucket: bucket.name.clone(),
            key,
        };
        let object_snapshot = self
            .authorize(
                &req,
                &bucket,
                action,
                resource.clone(),
                req_version.as_ref(),
            )
            .await?;
        // Inline ACL / Object Lock / tag headers on a normal write are metadata mutating actions:
        // authorize each dedicated action before staging so a PutObject-only grant cannot set a
        // public ACL, commit WORM state, or attach tags. Replica traffic is governed by the
        // distinct ReplicateObject action and carries those fields as protocol data.
        if !is_replica && action == Action::PutObject {
            for extra in inline_write_actions(&req, &bucket) {
                self.authorize(&req, &bucket, extra, resource.clone(), req_version.as_ref())
                    .await?;
            }
        }
        if missing_replica_cleanup {
            return Err(Error::NoSuchUpload);
        }
        if action == Action::RestoreObject {
            return self
                .restore_object(&req, body, &bucket, &object_snapshot)
                .await;
        }
        match req.method {
            // A copy-source part is UploadPartCopy: stage a ranged copy of the source object as a
            // part rather than treating the (empty) request body as the part content.
            Method::PUT
                if req.has_query("uploadId")
                    && req.query("partNumber").is_some()
                    && req.header("x-amz-copy-source").is_some() =>
            {
                self.upload_part_copy(&req, &bucket, &object_snapshot, upload_session)
                    .await
            }
            Method::PUT if req.has_query("uploadId") && req.query("partNumber").is_some() => {
                self.upload_part(req, body, &bucket, upload_session).await
            }
            Method::PUT if req.header("x-amz-copy-source").is_some() => {
                self.copy_object(&req, &bucket, &object_snapshot).await
            }
            Method::PUT if req.has_query("tagging") => {
                self.put_object_tagging(req, body, &object_snapshot).await
            }
            Method::GET if req.has_query("tagging") => {
                self.get_object_tagging(&req, &object_snapshot).await
            }
            Method::DELETE if req.has_query("tagging") => {
                self.delete_object_tagging(&req, &object_snapshot).await
            }
            Method::GET if req.has_query("acl") => {
                self.get_object_acl(&req, &object_snapshot).await
            }
            Method::PUT if req.has_query("acl") => {
                self.put_object_acl(&req, body, &object_snapshot).await
            }
            Method::GET if req.has_query("retention") => {
                self.get_object_retention(&req, &object_snapshot).await
            }
            Method::PUT if req.has_query("retention") => {
                self.put_object_retention(req, body, &object_snapshot).await
            }
            Method::GET if req.has_query("legal-hold") => {
                self.get_object_legal_hold(&req, &object_snapshot).await
            }
            Method::PUT if req.has_query("legal-hold") => {
                self.put_object_legal_hold(req, body, &object_snapshot)
                    .await
            }
            Method::GET if req.has_query("attributes") => {
                self.get_object_attributes(&req, &object_snapshot).await
            }
            // The multipart arms MUST sit above the guard: `uploads`/`uploadId` are listed as
            // guarded keywords so the method/selector pairs we do NOT serve (`PUT key?uploads`,
            // `DELETE key?attributes`, …) cannot reach `put_object`/`delete_object` and clobber
            // the object — which means the pairs we DO serve have to be matched first.
            Method::POST if req.has_query("uploads") => {
                self.create_multipart(&req, is_replica).await
            }
            Method::POST if req.has_query("uploadId") => {
                self.complete_multipart(req, body, &bucket, upload_session)
                    .await
            }
            Method::GET if req.has_query("uploadId") => self.list_parts(&req, upload_session).await,
            Method::DELETE if req.has_query("uploadId") => {
                self.abort_multipart(&req, upload_session).await
            }
            // HEAD is exempt from the guard below for the same reason as in `bucket_op`: it writes
            // nothing, and S3 answers HeadObject whatever `?subresource` rides along.
            Method::HEAD => self.head_object(&req, &object_snapshot).await,
            // An UNRECOGNIZED object subresource — including a recognized keyword on a method we do
            // not serve — must never fall through to a data-plane handler (a `PUT object?acl` or
            // `PUT object?attributes` must not overwrite the object body). Answer NotImplemented.
            _ if unhandled_object_subresource(&req) => Err(Error::NotImplemented),
            Method::PUT => self.put_object(req, body, is_replica, &bucket).await,
            Method::GET => self.get_object(&req, &bucket, &object_snapshot).await,
            Method::DELETE => {
                self.delete_object(&req, is_replica, &bucket, &object_snapshot)
                    .await
            }
            _ => Err(Error::NotImplemented),
        }
    }

    // --- service / bucket operations ---

    async fn list_buckets(&self, req: &S3Request) -> Result<S3Response> {
        let principal = self.require_principal(req)?;
        let owner = (principal.role != Role::Administrator).then(|| principal.user_id.clone());
        let buckets = self.meta.list_buckets(owner.as_ref()).await?;
        let body = cairn_xml::list_buckets(&principal.user_id.0, &principal.display_name, &buckets);
        Ok(S3Response::xml(StatusCode::OK, body).with_header("x-amz-request-id", &req.request_id))
    }

    async fn create_bucket(&self, req: &S3Request) -> Result<S3Response> {
        let principal = self.require_principal(req)?;
        let name = req.bucket.clone().expect("bucket present");
        // Object Lock can only be turned on at creation (S3 semantics): `x-amz-bucket-object-lock-enabled`
        // forces versioning Enabled and stores an enabled (no default-retention) lock config.
        let object_lock = match req.header("x-amz-bucket-object-lock-enabled") {
            None => false,
            Some(value) if value.eq_ignore_ascii_case("true") => true,
            Some(_) => {
                return Err(Error::InvalidArgument(
                    "x-amz-bucket-object-lock-enabled must be true when present".to_owned(),
                ));
            }
        };
        let _bucket_fence = self.fence.write_bucket(name.as_str()).await;
        let bucket = Bucket::new(
            name.clone(),
            principal.user_id.clone(),
            self.clock.now(),
            if object_lock {
                VersioningState::Enabled
            } else {
                VersioningState::Unversioned
            },
            cairn_types::authz::OwnershipMode::BucketOwnerEnforced,
            self.region.clone(),
            None,
        );
        let mutation = if object_lock {
            Mutation::CreateObjectLockBucket(Box::new(bucket))
        } else {
            Mutation::CreateBucket(Box::new(bucket))
        };
        match self.meta.submit(mutation).await {
            Ok(MutationOutcome::Ack) => Ok(S3Response::status(StatusCode::OK)
                .with_header("location", format!("/{}", name.as_str()))
                .with_header("x-amz-request-id", &req.request_id)),
            Ok(_) => Err(Error::Internal(
                "unexpected create-bucket mutation outcome".to_owned(),
            )),
            Err(cairn_types::MetaError::Conflict) => Err(Error::BucketAlreadyOwnedByYou),
            Err(e) => Err(e.into()),
        }
    }

    async fn delete_bucket(&self, req: &S3Request) -> Result<S3Response> {
        let name = req.bucket.clone().ok_or(Error::NoSuchBucket)?;
        let _bucket_fence = self.fence.write_bucket(name.as_str()).await;
        let bucket = self.fetch_bucket(req).await?;
        // Pending acknowledged writes are not in the index yet; fold them before the emptiness
        // check so a bucket with a just-written object is never reported empty.
        self.drain_overlay().await?;
        if !self.meta.is_bucket_empty(&bucket.name).await? {
            return Err(Error::BucketNotEmpty);
        }
        self.meta
            .submit(Mutation::DeleteBucket(bucket.name.clone()))
            .await?;
        Ok(S3Response::status(StatusCode::NO_CONTENT)
            .with_header("x-amz-request-id", &req.request_id))
    }

    async fn head_bucket(&self, req: &S3Request) -> Result<S3Response> {
        let _ = self.fetch_bucket(req).await?;
        Ok(S3Response::status(StatusCode::OK).with_header("x-amz-request-id", &req.request_id))
    }

    async fn get_bucket_location(&self, req: &S3Request) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        let body = cairn_xml::bucket_location(&bucket.region);
        Ok(S3Response::xml(StatusCode::OK, body))
    }

    async fn list_objects(&self, req: &S3Request) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        self.drain_overlay().await?;
        let v1 = req.query("list-type").map(|v| v != "2").unwrap_or(true);
        let prefix = req.query("prefix").map(str::to_owned);
        // An empty but PRESENT `delimiter=` means "no delimiter" (S3 semantics): normalize it to
        // None so the range scan doesn't treat "" as a zero-width separator (`str::find("")` ==
        // `Some(0)`), which would collapse every key into one CommonPrefix and return zero
        // Contents. minio-go (hence warp's recursive list) sends `delimiter=` unconditionally.
        let delimiter = req
            .query("delimiter")
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let max_keys = page_size(req, "max-keys")?;
        let encoding = encoding_type(req)?;

        // v1's `marker` and v2's `start-after` are the same S3 parameter under two names, and S3
        // defines both as EXCLUSIVE — "Amazon S3 starts listing AFTER this specified key". Both
        // therefore ride the store's exclusive `start_after` channel. Only v2's continuation token
        // is an inclusive resume cursor, and that is legitimate: it is opaque, it is OUR value
        // round-tripped, and no client synthesizes it.
        let (cursor, start_after) = if v1 {
            (None, req.query("marker").filter(|s| !s.is_empty()))
        } else {
            let token = match req.query("continuation-token").filter(|s| !s.is_empty()) {
                Some(t) => Some(decode_token(t)?),
                None => None,
            };
            // S3 ignores `start-after` once a continuation token is in play.
            let start_after = match token {
                Some(_) => None,
                None => req.query("start-after").filter(|s| !s.is_empty()),
            };
            (token, start_after)
        };

        let query = ListQuery {
            prefix: prefix.clone(),
            delimiter: delimiter.clone(),
            cursor,
            version_id_marker: None,
            start_after: start_after.map(str::to_owned),
            limit: max_keys,
            visible_at: Some(self.clock.now()),
        };
        // `max-keys=0` is legal S3 and means zero keys: KeyCount=0, IsTruncated=false, and no
        // NextContinuationToken. Answer it from an empty page rather than from the store, whose
        // `limit.max(1)` progress guard would round the request up to a single key.
        let mut page = if max_keys == 0 {
            ListPage::default()
        } else {
            self.meta.list_current(&bucket.name, &query).await?
        };
        if v1 {
            // S3's `NextMarker` is the LAST ENTRY THIS PAGE RETURNED — the client resumes strictly
            // after it — not the store's inclusive "first key not yet returned". The two halves
            // move together with the exclusive `marker` above: emit the last entry, resume after
            // it. (Emitting the first unreturned key while treating `marker` as inclusive is also
            // self-consistent, which is how the pair stayed wrong for so long — but a client
            // following the AWS contract and resuming from the last key IT saw then re-reads one
            // key per page boundary.) NextMarker is a plain key, echoed back verbatim as `marker`
            // and consumed raw above — never base64 (audit 2026-07).
            let next = if page.truncated {
                last_entry(&page)
            } else {
                None
            };
            page.next_cursor = next;
        } else {
            // v2's token is opaque: base64 out here, decoded back to a store cursor on the way in.
            page.next_cursor = page.next_cursor.map(|c| encode_token(&c));
        }

        let body = if v1 {
            cairn_xml::list_objects_v1(
                bucket.name.as_str(),
                prefix.as_deref(),
                delimiter.as_deref(),
                max_keys,
                &page,
                req.query("marker"),
                encoding,
            )
        } else {
            cairn_xml::list_objects_v2(
                bucket.name.as_str(),
                prefix.as_deref(),
                delimiter.as_deref(),
                max_keys,
                &page,
                req.query("continuation-token"),
                start_after,
                encoding,
            )
        };
        Ok(S3Response::xml(StatusCode::OK, body).with_header("x-amz-request-id", &req.request_id))
    }

    // --- object operations ---

    async fn put_object(
        &self,
        req: S3Request,
        raw_body: cairn_types::BodyStream,
        is_replica: bool,
        bucket: &Bucket,
    ) -> Result<S3Response> {
        let sampled = self.put_timings.sample();
        let total_timer = sampled.then(|| self.put_timings.start(PutStage::Total));
        let preflight_timer = sampled.then(|| self.put_timings.start(PutStage::Preflight));
        let key = req.key.clone().expect("key present");
        let intent_validation_now = self.clock.now();
        // The opt-in TTL header is parsed before staging so a malformed value cannot leave an
        // orphaned blob. Relative durations are anchored at the write's admission timestamp and
        // resolved before staging so the durable metadata sidecar and the index row carry the
        // exact same deadline (the sidecar is written before the index fold).
        let ttl_request = self.object_ttl_for_write(&bucket.name, &req).await?;
        let resolved_ttl = match ttl_request {
            Some((spec, max_ttl_secs)) => Some(spec.resolve(intent_validation_now, max_ttl_secs)?),
            None => None,
        };

        // Parse all explicit WORM state before touching the filesystem. Bucket defaults remain a
        // Writer-time decision so a concurrent configuration update has one serial outcome.
        let lock_intent = self
            .explicit_object_lock_intent(&req, &bucket.name, intent_validation_now)
            .await?;

        validate_declared_object_size(&req, self.max_object_size)?;
        let content_type = req
            .header("content-type")
            .unwrap_or("application/octet-stream")
            .to_owned();
        let extra = requested_checksums(&req);
        let precond = precondition(&req);
        let mut user_metadata = user_metadata(&req);
        if ttl_request.is_some() {
            // The extension consumes this key rather than storing it twice; GET/HEAD synthesizes it
            // from `expire_at` once the object is visible.
            user_metadata.retain(|(name, _)| name != "object-expires");
        }
        // Decode any client Content-MD5 up front, BEFORE staging: a syntactically invalid header must
        // be rejected before a blob is written, so a malformed digest can never leave an orphaned
        // staged blob (mirrors the inline-tag validation below). Byte-compared after staging.
        let content_md5 = match req.header("content-md5") {
            Some(cm) => Some(
                base64::engine::general_purpose::STANDARD
                    .decode(cm.trim())
                    .map_err(|_| Error::InvalidDigest)?,
            ),
            None => None,
        };
        // audit #25: when the client SIGNED a concrete payload hash (a real hex digest, not
        // UNSIGNED-PAYLOAD or a STREAMING-* sentinel), the body must actually hash to it — the hash
        // is part of the SigV4 signature, so an unverified body is not truly authenticated. Compute
        // SHA-256 over the body during staging only when there is a hash to verify; don't persist it
        // unless the client also asked to store a SHA-256 checksum.
        let signed_sha256 = req.header("x-amz-content-sha256").and_then(|v| {
            let v = v.trim();
            (v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit()))
                .then(|| v.to_ascii_lowercase())
        });
        let store_sha256 = extra.0.contains(&ChecksumAlgorithm::Sha256);
        let stored_checksums = extra.clone();
        let mut stage_checksums = extra;
        if signed_sha256.is_some() && !store_sha256 {
            stage_checksums.0.push(ChecksumAlgorithm::Sha256);
        }

        // Reject an invalid inline tag set up front — before any blob is staged — so a bad
        // `x-amz-tagging` header (over the limit, bad charset, duplicate/aws: key) returns
        // `InvalidTag` without leaving an orphaned staged blob (ARCH 17.1).
        let initial_tags = parse_tagging_header(req.header("x-amz-tagging"));
        cairn_xml::validate_tags(&initial_tags, cairn_xml::MAX_TAGS_OBJECT)?;

        // De-frame SigV4 streaming bodies (the F-5 fix); plain bodies pass through. A signed
        // sentinel selects the signature-verifying decoder seeded from the principal's context.
        let request_id = req.request_id.clone();
        let body = streaming_body(
            &req,
            raw_body,
            streaming_payload_ceiling(&req, self.max_object_size),
        )?;

        // An inbound replica is a PUT carrying `x-amz-meta-cairn-replica: true` (ARCH 20.4): mark
        // the version a `Replica` so it is never re-replicated, and skip the outbox entirely (loop
        // prevention). Only a principal authorized for ReplicateObject may reach this handler with
        // `is_replica=true` (audit #16): the central classifier maps an exact marker-bearing body
        // PUT to that distinct action before authorization. An ordinary PutObject grant therefore
        // cannot suppress replication, while a least-privilege Member replication credential works.
        // This is resolved before the SSE decision because mandatory encryption treats replicas
        // differently from client writes.

        // SSE-S3 (ARCH 27): when the client requests AES256 server-side encryption, mint a fresh
        // random DEK, hand it to the blob store (which compress-then-encrypts each block), and seal
        // it under the master key for the metadata row. The plaintext-MD5 ETag is unaffected
        // because the blob store hashes the plaintext before any transform. Without a header, the
        // bucket's default-encryption setting (the `encryption` config aspect) decides.
        let requested = requested_sse(&req)?;
        // Resolve the encryption plan (explicit header > bucket default > transparent at-rest > none).
        let plan = self
            .resolve_object_encryption(&bucket.name, requested)
            .await?;
        // Mandatory encryption (the `encryption` aspect's `required` flag) is a CLIENT-facing
        // contract: a client PUT to the bucket must carry SSE. Transparent at-rest encryption
        // satisfies the *data* goal (nothing plaintext on disk) but NOT the contract — an `AtRest`
        // object advertises nothing, so a client relying on the required-bucket policy would neither
        // be forced to send SSE nor see it acknowledged. So the reject fires whenever the resolved
        // plan is not an ADVERTISED SSE mode (plaintext OR AtRest), not merely plaintext. The
        // `!advertised` guard preserves the short-circuit so a non-encrypted PUT to an ordinary
        // bucket still reads the config at most once. An inbound replica is never refused: if it
        // resolved to plaintext it is force-encrypted (SSE-S3); if it already resolved to `AtRest`
        // (at-rest on) it stays encrypted as-is.
        let plan = self
            .enforce_mandatory_sse(&bucket.name, plan, is_replica)
            .await?;
        let sse_dek = plan.dek;
        let sse_descriptor = plan.descriptor_json;

        // The declared payload length for preallocation (ARCH 7.5): for a SigV4-streaming upload
        // the client sends the real payload length in `x-amz-decoded-content-length` (the
        // `content-length` is the larger framed size), so prefer it; a plain PUT uses
        // `content-length`. An absent/unparseable value simply skips preallocation.
        // Clamp the declared length to the size ceiling: it is an untrusted client header that only
        // drives `fallocate` preallocation, and the actual written bytes are separately capped at
        // `size_ceiling` during staging. Without the clamp a 1-byte body declaring an enormous
        // `x-amz-decoded-content-length` reserves that many real blocks on disk (quota-invisible) —
        // a single-request disk-exhaustion vector (audit 2026-07 finding).
        let content_length = clamp_prealloc_len(
            req.header("x-amz-decoded-content-length")
                .or_else(|| req.header("content-length"))
                .and_then(|v| v.parse::<u64>().ok()),
            self.max_object_size,
        );
        let versioned = bucket.versioning == VersioningState::Enabled;
        // Preserve the SOURCE version id for an inbound replica (AWS S3 CRR semantics, ARCH 20.4):
        // a version then has the same identity on every node, and re-delivery is an idempotent
        // upsert on (bucket, key, version_id) rather than a duplicate version. Gated on the same
        // ReplicateObject-authorized classification, so a normal client can never pin an arbitrary
        // id.
        let version_id = if !versioned {
            VersionId::null()
        } else {
            replica_version_id(&req, is_replica).unwrap_or_else(VersionId::generate)
        };
        let row_id = uuid::Uuid::now_v7().simple().to_string();
        // Resolve the object ACL. A normal client PUT honors a canned `x-amz-acl`; an inbound replica
        // instead reproduces the SOURCE grants carried as a base64(JSON) header (ARCH 20.4). Either
        // way `BucketOwnerEnforced` disables object ACLs, so any ACL — client or replicated — is
        // dropped under it. `BlockPublicAcls` is also enforced at write time below, so a
        // replicated public-read ACL is rejected by the destination's effective BPA exactly like a
        // client one; `cairn-authz` additionally suppresses public ACLs at read time.
        // PR-12: an invalid canned ACL is rejected (InvalidArgument), never silently dropped.
        let canned_acl = match req.header("x-amz-acl") {
            Some(canned) => Some(
                cairn_authz::expand_canned_acl(canned, &bucket.owner_id)
                    .ok_or_else(|| Error::InvalidArgument("invalid canned ACL".to_owned()))?,
            ),
            None => None,
        };
        let acl = if bucket.ownership_mode == OwnershipMode::BucketOwnerEnforced {
            None
        } else if is_replica {
            replica_acl(&req)
        } else {
            canned_acl
        };
        if let Some(acl) = acl.as_ref() {
            self.reject_public_acl_if_blocked(&bucket.name, acl).await?;
        }
        // The system response headers (ARCH 13.4) are stored verbatim from the request — except
        // `content-encoding`, which is normalized to strip the `aws-chunked` transfer coding.
        let header_owned = |name: &str| req.header(name).map(str::to_owned);
        // The resolved TTL deadline (absolute, or relative to the write's admission timestamp) is
        // written into the durable metadata record before ACK so a sidecar rebuild restores the
        // same expiry the live index row holds.
        let seed_expire_at = resolved_ttl;
        let metadata_seed = ObjectMetadataSeed {
            bucket: bucket.name.clone(),
            key: key.clone(),
            version_id: version_id.clone(),
            etag: None,
            row_id: row_id.clone(),
            is_delete_marker: false,
            multipart_parts: None,
            content_type: content_type.clone(),
            content_encoding: stored_content_encoding(&req),
            cache_control: header_owned("cache-control"),
            content_disposition: header_owned("content-disposition"),
            content_language: header_owned("content-language"),
            expires: header_owned("expires"),
            expire_at: seed_expire_at,
            storage_class: StorageClass::Standard,
            owner_id: bucket.owner_id.clone(),
            user_metadata: user_metadata.clone(),
            acl: acl.clone(),
            stored_checksums,
            checksums: None,
            sse_descriptor: sse_descriptor.clone(),
            created_at: intent_validation_now,
            updated_at: intent_validation_now,
            tags: initial_tags.clone(),
            lock_intent,
        };
        let opts = StageOptions {
            compression: bucket.compression,
            extra_checksums: stage_checksums,
            size_ceiling: self.max_object_size,
            content_type: content_type.clone(),
            encryption: sse_dek,
            content_length,
            metadata_seed: Some(metadata_seed),
        };
        if let Some(timer) = preflight_timer {
            timer.complete();
        }
        let admission_timer = sampled.then(|| self.put_timings.start(PutStage::StorageAdmission));
        let admitted = self
            .plan_object_storage(
                bucket,
                StorageWriteTarget::Object {
                    key: key.clone(),
                    version_id: version_id.clone(),
                    row_id: row_id.clone(),
                },
            )
            .await;
        if admitted.is_ok()
            && let Some(timer) = admission_timer
        {
            timer.complete();
        }
        let (creation, mut write_guard) = admitted?;
        let blob_timer = sampled.then(|| self.put_timings.start(PutStage::BlobStage));
        let staged_result = self
            .blob
            .stage(creation, body, opts)
            .await
            .map_err(map_stage_err);
        if staged_result.is_ok()
            && let Some(timer) = blob_timer
        {
            timer.complete();
        }
        let mut staged = staged_result?;
        let prep_timer = sampled.then(|| self.put_timings.start(PutStage::PublicationPrep));

        // Verify any client-supplied Content-MD5 (decoded above, before staging) against the computed
        // plaintext MD5. A genuine mismatch is a post-stage failure, so delete the staged blob first.
        if let Some(want) = &content_md5 {
            let Some(computed) = staged.md5_hex.as_deref() else {
                return Err(self
                    .abandon_object_error(
                        &mut write_guard,
                        Error::Internal("a single-pass write did not compute its MD5".to_owned()),
                    )
                    .await);
            };
            if hex::decode(computed).ok().as_deref() != Some(want.as_slice()) {
                return Err(self
                    .abandon_object_error(&mut write_guard, Error::BadDigest)
                    .await);
            }
        }

        // Verify the signed SHA-256 payload hash against the body actually staged (audit #25).
        if let Some(want_hex) = &signed_sha256 {
            let got_hex = staged
                .checksums
                .iter()
                .find(|c| c.algorithm == ChecksumAlgorithm::Sha256)
                .and_then(|c| {
                    base64::engine::general_purpose::STANDARD
                        .decode(c.value.as_bytes())
                        .ok()
                })
                .map(hex::encode);
            if got_hex.as_deref() != Some(want_hex.as_str()) {
                return Err(self
                    .abandon_object_error(&mut write_guard, Error::BadDigest)
                    .await);
            }
            // Drop the verification-only checksum so it is not persisted/advertised unless the
            // client explicitly requested a SHA-256 checksum.
            if !store_sha256 {
                staged
                    .checksums
                    .retain(|c| c.algorithm != ChecksumAlgorithm::Sha256);
            }
        }

        // Verify any client-supplied x-amz-checksum-* against the computed checksum (21.1).
        if let Err(e) = verify_client_checksums(&req, &staged.checksums) {
            return Err(self.abandon_object_error(&mut write_guard, e).await);
        }

        // An inbound replica is a PUT carrying `x-amz-meta-cairn-replica: true` (ARCH 20.4): mark
        // the version a `Replica` so it is never re-replicated, and skip the outbox entirely (loop
        // prevention). `is_replica` was resolved by the authorize-vs-dispatch classifier before the
        // SSE decision above; reuse that ReplicateObject-authorized capability for status and
        // version-id handling.
        let replication_status =
            is_replica.then_some(cairn_types::meta::ReplicationStatus::Replica);

        // An inbound replica must NOT itself enqueue replication (loop prevention, ARCH 20.4);
        // a normal create enqueues when an enabled rule matches the key and the object's inline
        // tags (the `x-amz-tagging` header tag set, applied to this version below).
        let replication = if is_replica {
            Ok(Vec::new())
        } else {
            self.replication_outbox(
                bucket,
                &key,
                &version_id,
                ReplicationOp::ObjectCreate,
                &initial_tags,
            )
            .await
        };
        let replication = match replication {
            Ok(entries) => entries,
            Err(error) => {
                return Err(self.abandon_object_error(&mut write_guard, error).await);
            }
        };
        let enqueued_repl = !replication.is_empty();
        if let Some(timer) = prep_timer {
            timer.complete();
        }
        let publication_timer = sampled.then(|| self.put_timings.start(PutStage::Publication));
        let (now, expire_at, pending_finalize) = {
            // Shared fence with delete/recreate and quota configuration: the bucket incarnation
            // and quota/lock state read below stay valid through acknowledgement (STO-04).
            let _bucket_fence = self.fence.read_bucket(bucket.name.as_str()).await;
            let _user_fence = self.fence.read_user(bucket.owner_id.0.as_str()).await;
            match self.meta.get_bucket(&bucket.name).await {
                Ok(Some(current)) if current.incarnation_id == bucket.incarnation_id => {}
                _ => {
                    return Err(self
                        .abandon_object_error(&mut write_guard, Error::NoSuchBucket)
                        .await);
                }
            }
            // Serialize same-key commit ordering and overlay visibility while assigning the final
            // commit timestamp/row identity and rewriting the durable metadata record.
            let stripe = match &self.overlay {
                Some(overlay) => Some(overlay.stripe(&bucket.name, &key).await),
                None => None,
            };
            if let Some(overlay) = &self.overlay
                && let Err(error) = overlay.wait_key(bucket, &key).await
            {
                drop(stripe);
                return Err(self
                    .abandon_object_error(&mut write_guard, Error::Internal(error.to_string()))
                    .await);
            }
            // Retention starts when the version is ready to commit, not when a potentially long body
            // upload began. The Writer resolves the then-current bucket default from this timestamp
            // and also re-validates explicit retention against it, so time spent staging can neither
            // shorten default WORM protection nor let an explicit deadline expire before the object
            // is visible.
            let now = self.clock.now();
            let expire_at = resolved_ttl;
            // The TTL deadline is fixed before staging (so the durable sidecar agrees with the row);
            // refuse to publish an already-expired object if a slow upload outlived it.
            if let Some(deadline) = expire_at
                && deadline <= now
            {
                drop(stripe);
                return Err(self
                    .abandon_object_error(
                        &mut write_guard,
                        Error::InvalidArgument("object TTL must be in the future".to_owned()),
                    )
                    .await);
            }
            let final_row_id = uuid::Uuid::now_v7().simple().to_string();
            if let Err(error) = write_guard.set_object_row_id(&final_row_id) {
                drop(stripe);
                return Err(self.abandon_object_error(&mut write_guard, error).await);
            }
            let row = ObjectVersionRow {
                id: final_row_id,
                bucket: bucket.name.clone(),
                key: key.clone(),
                version_id: version_id.clone(),
                is_latest: true,
                is_delete_marker: false,
                size_logical: staged.size_logical,
                size_physical: staged.size_physical,
                etag: staged.etag.clone(),
                content_type,
                content_encoding: stored_content_encoding(&req),
                cache_control: header_owned("cache-control"),
                content_disposition: header_owned("content-disposition"),
                content_language: header_owned("content-language"),
                expires: header_owned("expires"),
                expire_at,
                storage_path: Some(staged.storage_path.clone()),
                compression: staged.compression.clone(),
                storage_class: StorageClass::Standard,
                cold_locator: None,
                owner_id: bucket.owner_id.clone(),
                user_metadata,
                acl,
                checksums: staged.checksums.clone(),
                sse_descriptor: sse_descriptor.clone(),
                replication_status,
                internal_blake3: Some(staged.internal_blake3.clone()),
                internal_sha256: None,
                replicated_at: None,
                created_at: now,
                updated_at: now,
                multipart_parts: None,
            };
            let resolved_lock_intent = match self
                .resolved_lock_intent_for_commit(&bucket.name, lock_intent, now)
                .await
            {
                Ok(intent) => intent,
                Err(error) => {
                    drop(stripe);
                    return Err(self.abandon_object_error(&mut write_guard, error).await);
                }
            };
            let committed_record =
                match Self::committed_metadata_record(&row, &initial_tags, resolved_lock_intent) {
                    Ok(record) => record,
                    Err(error) => {
                        drop(stripe);
                        return Err(self.abandon_object_error(&mut write_guard, error).await);
                    }
                };
            // An unconditional write to a bucket with no byte quota and no Object Lock can
            // acknowledge after the file barrier: the row goes into the bounded overlay and folds
            // afterwards. Every key mutation and LIST drains the overlay first, so the index never
            // acts on a stale view. All bucket-incarnation, quota and Object-Lock decisions are
            // made before overlay-fast metadata finalization (STO-03/STO-04).
            let overlay_fast = self.overlay.is_some()
                && precond.is_unconditional()
                && ttl_request.is_none()
                && !is_replica
                && replication.is_empty()
                && lock_intent.retention.is_none()
                && lock_intent.legal_hold.is_none()
                && matches!(self.meta.get_bucket_quota(&bucket.name).await, Ok(None))
                && matches!(self.meta.get_user_quota(&bucket.owner_id).await, Ok(None))
                && matches!(
                    self.meta
                        .get_bucket_config(&bucket.name, ConfigAspect::ObjectLock)
                        .await,
                    Ok(None)
                );
            let overlay_tags = if overlay_fast {
                initial_tags.clone()
            } else {
                Vec::new()
            };
            let notification_config = self.load_notification_config(&bucket.name).await;
            let put_webhooks = self.event_webhooks(
                notification_config.as_ref(),
                &bucket.name,
                &key,
                &version_id,
                EventKind::ObjectCreatedPut,
                Some(staged.size_logical),
                Some(staged.etag.as_str()),
                now,
            );
            let row = std::sync::Arc::new(row);
            let mutation = write_guard.planned_publication(
                Mutation::PutObjectVersion {
                    row: Box::new((*row).clone()),
                    precondition: precond,
                    initial_state: InitialObjectState {
                        tags: initial_tags,
                        lock_intent: resolved_lock_intent,
                    },
                    replication,
                },
                staged.index_spool,
                Some(Box::new(self.activity_entry(
                    "PutObject",
                    bucket.name.as_str(),
                    Some(key.as_str()),
                    Some(staged.size_logical),
                    Some(staged.etag.as_str()),
                    req.principal.as_ref(),
                    now,
                ))),
                put_webhooks,
                overlay_fast,
            );
            if overlay_fast {
                let overlay = self.overlay.as_ref().expect("checked above");
                let same_bucket = matches!(
                    self.meta.get_bucket(&bucket.name).await,
                    Ok(Some(current)) if current.incarnation_id == bucket.incarnation_id
                );
                if !same_bucket {
                    drop(stripe);
                    return Err(self
                        .abandon_object_error(&mut write_guard, Error::NoSuchBucket)
                        .await);
                }
                // Reserve the fold-queue slot BEFORE writing the committed metadata marker, so an
                // acknowledgement can never fail after the record became rebuildable.
                let reservation = match overlay.reserve_acknowledgement().await {
                    Ok(reservation) => reservation,
                    Err(error) => {
                        drop(stripe);
                        return Err(self
                            .abandon_object_error(
                                &mut write_guard,
                                Error::Internal(error.to_string()),
                            )
                            .await);
                    }
                };
                if let Err(error) = self
                    .finalize_object_metadata(&mut write_guard, &committed_record)
                    .await
                {
                    drop(reservation);
                    drop(stripe);
                    return Err(self.abandon_object_error(&mut write_guard, error).await);
                }
                overlay.acknowledge_reserved(
                    reservation,
                    bucket,
                    &key,
                    Arc::clone(&row),
                    mutation,
                    overlay_tags,
                );
                // The in-memory acknowledgement owns the committed row/file now; disarm before any
                // post-acknowledgement await.
                write_guard.disarm();
                (now, expire_at, None)
            } else {
                match self.meta.submit(mutation).await {
                    Ok(MutationOutcome::Put { .. }) => {
                        // The Writer committed the row: disarm immediately and finalize the
                        // committed metadata record before ACK. A finalization failure after this
                        // point must never abandon the live row/file.
                        let finalization = match write_guard.take_finalization() {
                            Ok(finalization) => finalization,
                            Err(error) => {
                                drop(stripe);
                                return Err(Error::Internal(error.to_string()));
                            }
                        };
                        (now, expire_at, Some((finalization, committed_record)))
                    }
                    Ok(_) => {
                        let error = Error::Internal("unexpected put outcome".to_owned());
                        drop(stripe);
                        return Err(self.abandon_object_error(&mut write_guard, error).await);
                    }
                    Err(error) => {
                        let error = map_object_commit_error(error, lock_intent, now);
                        drop(stripe);
                        return Err(self.abandon_object_error(&mut write_guard, error).await);
                    }
                }
            }
        };
        if let Some(timer) = publication_timer {
            timer.complete();
        }
        // For the synchronous path the Writer publication already committed the row and disarmed
        // cleanup; finalize committed metadata before ACK. Failure returns no ACK but preserves the
        // live row and (possibly staged) sidecar.
        if let Some(((plan, lease), record)) = pending_finalize
            && let Err(error) = self
                .finalize_published_object_metadata(&plan, &record, lease)
                .await
        {
            return Err(Error::Internal(format!(
                "object metadata finalization failed after publication: {error}"
            )));
        }
        // Event-driven drain: wake the replication worker now rather than next heartbeat.
        if enqueued_repl {
            self.pulse_replication();
        }
        // The ObjectCreated:Put notification outbox entries were co-committed in the
        // publication transaction; no separate notification await remains here.
        if let Some(timer) = sampled.then(|| self.put_timings.start(PutStage::Notification)) {
            timer.complete();
        }
        let mut resp = S3Response::status(StatusCode::OK)
            .with_header("etag", quoted(&staged.etag))
            .with_header("x-amz-request-id", &request_id);
        if versioned {
            resp = resp.with_header("x-amz-version-id", version_id.as_str());
        }
        // Echo the SSE algorithm (and, for SSE-KMS, the key id + BucketKeyEnabled) on the PUT
        // response for an explicitly-requested/default encrypted object (ARCH 27). A
        // transparent `AtRest` object advertises nothing.
        resp = with_sse_headers(resp, sse_descriptor.as_deref());
        // Echo any computed checksum so a modern SDK can verify the upload (ARCH 21.1).
        resp = append_checksum_headers(resp, &staged.checksums);
        if let Some(expires) = expire_at {
            resp = resp.with_header(
                "x-amz-meta-object-expires",
                cairn_xml::format_iso8601(expires),
            );
        }
        if let Some(value) = self
            .lifecycle_expiration_header(&bucket.name, &key, &version_id, staged.size_logical, now)
            .await
        {
            resp = resp.with_header("x-amz-expiration", value);
        }
        if let Some(timer) = total_timer {
            timer.complete();
        }
        Ok(resp)
    }

    async fn get_object(
        &self,
        req: &S3Request,
        bucket: &Bucket,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<S3Response> {
        validate_response_overrides(req)?;
        let row = match self.resolve_read_target(req, snapshot).await? {
            ReadTarget::Object(row) => *row,
            ReadTarget::DeleteMarker(resp) => return Ok(resp),
        };
        self.ensure_object_visible(req, &row)?;
        let now = self.clock.now();
        let archive = readable_archive(&row, now)?;
        if let Some(resp) = conditional_short_circuit(req, &row) {
            return Ok(resp.with_header("x-amz-request-id", &req.request_id));
        }
        let part = selected_object_part(req, &row)?;
        let range = match part {
            Some(part) => Some(ByteRange {
                offset: part.offset,
                length: part.length,
            }),
            None => parse_range(req.header("range"), row.size_logical)?,
        };
        let path = row.storage_path.as_ref().ok_or(Error::NoSuchKey)?;
        let handle = self
            .open_object_payload(bucket, &row, path, archive.as_ref(), range)
            .await?;
        let status = if part.is_some() || handle.content_range.is_some() {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        };

        let logical_len = handle.logical_len;
        let content_range = match part {
            Some(part) => (part.length > 0).then(|| ContentRange {
                start: part.offset,
                end: part.offset + part.length - 1,
                total: row.size_logical,
            }),
            None => handle.content_range,
        };
        // A GET of an uncompressed, unencrypted blob carries the zero-copy hint up so the connection
        // layer can `sendfile` it on the fast path. This covers a full object AND a single resolved
        // byte-range: `open_raw` set the hint's `offset`/`len` to the sub-range and `logical_len`
        // to the range length, so the kernel transfers exactly the requested bytes (a 206 with the
        // `content-range` header added below). It still carries the portable stream, so every non-fast
        // path serves it identically. A compressed/encrypted blob yields `zero_copy == None`, and a
        // multi-range/unsatisfiable request never reaches here as a single `ByteRange`.
        let body = match handle.zero_copy {
            Some(zc) => S3Body::ZeroCopy {
                length: logical_len,
                zero_copy: zc,
                stream: handle.body,
            },
            None => S3Body::Stream {
                length: logical_len,
                stream: handle.body,
            },
        };

        let mut resp = S3Response {
            status,
            headers: Vec::new(),
            body,
        };
        resp = object_headers(resp, &row).with_header("content-length", logical_len.to_string());
        resp = archive_headers(resp, archive.as_ref(), now);
        // Response-header overrides (ARCH 21.2): the `response-*` query params override the
        // corresponding response headers for this GET, applied after `object_headers` so they win.
        resp = apply_response_overrides(resp, req);
        if let Some(cr) = content_range {
            resp = resp.with_header(
                "content-range",
                format!("bytes {}-{}/{}", cr.start, cr.end, cr.total),
            );
        }
        if let Some(part) = part {
            resp = resp.with_header("x-amz-mp-parts-count", part.count.to_string());
        }
        // Echo the stored checksum on a whole-object GET when the client opted in (ARCH 21.1). Never
        // on a Range/206 or a part read — the stored digest covers the whole object, not the slice.
        if content_range.is_none() && part.is_none() && checksum_mode_enabled(req) {
            resp = append_checksum_headers(resp, &row.checksums);
        }
        let bucket_name = req.bucket.clone().expect("bucket present");
        let key = req.key.clone().expect("key present");
        resp = self
            .append_lock_headers(resp, &bucket_name, &key, &row.version_id)
            .await?;
        let expiration = if row.is_latest {
            self.lifecycle_expiration_header(
                &bucket_name,
                &key,
                &row.version_id,
                row.size_logical,
                row.updated_at,
            )
            .await
        } else {
            None
        };
        if let Some(value) = expiration {
            resp = resp.with_header("x-amz-expiration", value);
        }
        Ok(resp.with_header("x-amz-request-id", &req.request_id))
    }

    async fn head_object(
        &self,
        req: &S3Request,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<S3Response> {
        validate_response_overrides(req)?;
        let row = match self.resolve_read_target(req, snapshot).await? {
            ReadTarget::Object(row) => *row,
            ReadTarget::DeleteMarker(resp) => return Ok(resp),
        };
        self.ensure_object_visible(req, &row)?;
        let archive = ArchiveState::from_row(&row)?;
        // A malformed stored SSE descriptor must fail closed on HEAD too, not read as "no SSE"
        // (PR-12); GET/Copy already fail closed when opening the stored cipher.
        if let Some(descriptor) = row.sse_descriptor.as_deref() {
            cairn_types::sse::parse_descriptor(descriptor)
                .map_err(|_| Error::Internal("invalid stored object SSE descriptor".to_owned()))?;
        }
        if let Some(resp) = conditional_short_circuit(req, &row) {
            // Conditional HEAD returns the bare 304/412 status (no body, per S3).
            return Ok(resp.with_header("x-amz-request-id", &req.request_id));
        }
        let part = selected_object_part(req, &row)?;
        let (status, length) = match part {
            Some(part) => (StatusCode::PARTIAL_CONTENT, part.length),
            None => (StatusCode::OK, row.size_logical),
        };
        let mut resp = object_headers(S3Response::status(status), &row)
            .with_header("content-length", length.to_string())
            .with_header("x-amz-request-id", &req.request_id);
        resp = archive_headers(resp, archive.as_ref(), self.clock.now());
        if let Some(part) = part {
            resp = resp.with_header("x-amz-mp-parts-count", part.count.to_string());
            if part.length > 0 {
                resp = resp.with_header(
                    "content-range",
                    format!(
                        "bytes {}-{}/{}",
                        part.offset,
                        part.offset + part.length - 1,
                        row.size_logical
                    ),
                );
            }
        }
        // S3 applies the `response-*` header overrides to HEAD as well as GET.
        let resp = apply_response_overrides(resp, req);
        // Echo the stored checksum when the client opted in (ARCH 21.1). HEAD reports whole-object
        // metadata unless a part was selected, in which case the digest does not describe it.
        let resp = if part.is_none() && checksum_mode_enabled(req) {
            append_checksum_headers(resp, &row.checksums)
        } else {
            resp
        };
        let bucket_name = req.bucket.clone().expect("bucket present");
        let key = req.key.clone().expect("key present");
        let resp = self
            .append_lock_headers(resp, &bucket_name, &key, &row.version_id)
            .await?;
        let expiration = if row.is_latest {
            self.lifecycle_expiration_header(
                &bucket_name,
                &key,
                &row.version_id,
                row.size_logical,
                row.updated_at,
            )
            .await
        } else {
            None
        };
        let resp = if let Some(value) = expiration {
            resp.with_header("x-amz-expiration", value)
        } else {
            resp
        };
        Ok(resp)
    }

    async fn restore_object(
        &self,
        req: &S3Request,
        body: cairn_types::BodyStream,
        bucket: &Bucket,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<S3Response> {
        const MAX_RESTORE_XML_BYTES: usize = 16 * 1024;

        let target = self
            .archive_target
            .as_deref()
            .ok_or(Error::NotImplemented)?;
        let days = cairn_xml::parse_restore_request(
            &drain_verified_body(req, body, MAX_RESTORE_XML_BYTES).await?,
        )?;
        let key = req.key.as_ref().expect("key present");
        let version = req
            .query("versionId")
            .map(|v| VersionId::from_string(v.to_owned()));
        let named = version.is_some();
        let row = match authorized_snapshot_row(snapshot, named)? {
            Some(row) => row.clone(),
            None => self
                .lookup_version(bucket, key, version.as_ref())
                .await?
                .ok_or(if named {
                    Error::NoSuchVersion
                } else {
                    Error::NoSuchKey
                })?,
        };
        if row.is_delete_marker {
            return Ok(if named {
                method_not_allowed_marker(req, &row)
            } else {
                not_found_marker(req, &row)
            });
        }
        self.ensure_object_visible(req, &row)?;
        let mut archive = ArchiveState::from_row(&row)?
            .filter(|state| state.target == target && state.remote_version.is_some())
            .ok_or(Error::InvalidObjectState)?;
        let now = self.clock.now();
        let status = match archive.restore {
            RestoreState::Pending { .. } | RestoreState::Restoring { .. } => {
                return Err(Error::RestoreAlreadyInProgress);
            }
            RestoreState::Ready { until } if now < until => {
                archive.restore = RestoreState::Ready {
                    until: restore_expiry(now, days)?,
                };
                StatusCode::OK
            }
            RestoreState::Temporary { until } if now < until => {
                archive.restore = RestoreState::Temporary {
                    until: restore_expiry(now, days)?,
                };
                StatusCode::OK
            }
            RestoreState::Temporary { .. } | RestoreState::Expired => {
                archive.restore = RestoreState::Restoring { days };
                StatusCode::ACCEPTED
            }
            RestoreState::Ready { .. } | RestoreState::None => {
                archive.restore = RestoreState::Pending { days };
                StatusCode::ACCEPTED
            }
        };
        match self
            .meta
            .submit(archive.update(bucket, &row, None)?)
            .await?
        {
            MutationOutcome::StorageUpdated { applied: true } => {
                Ok(S3Response::status(status).with_header("x-amz-request-id", &req.request_id))
            }
            MutationOutcome::StorageUpdated { applied: false } => {
                // A worker or another request may have changed the restore receipt. Never
                // retarget to a new current version or claim a renewal we did not commit.
                if self
                    .meta
                    .get_bucket(&bucket.name)
                    .await?
                    .is_some_and(|current| current.incarnation_id == bucket.incarnation_id)
                    && let Some(current) = self
                        .meta
                        .get_version(&bucket.name, key, &row.version_id)
                        .await?
                    && current.id == row.id
                    && !self.object_is_expired(&current)
                    && let Some(state) = ArchiveState::from_row(&current)?
                    && state.target == target
                    && state.remote_key == archive.remote_key
                    && state.remote_version == archive.remote_version
                    && matches!(
                        state.restore,
                        RestoreState::Pending { .. } | RestoreState::Restoring { .. }
                    )
                {
                    return Err(Error::RestoreAlreadyInProgress);
                }
                Err(Error::OperationAborted)
            }
            _ => Err(Error::Internal(
                "unexpected archive update outcome".to_owned(),
            )),
        }
    }

    async fn delete_object(
        &self,
        req: &S3Request,
        is_replica: bool,
        bucket: &Bucket,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<S3Response> {
        let key = req.key.clone().expect("key present");
        let named_version = req.query("versionId").is_some();
        let snapshot_row = authorized_snapshot_row(snapshot, named_version)?.cloned();
        // Only this key's pending fold can change what the delete resolves. Holding its stripe
        // across the commit keeps a concurrent PUT of the same key ordered, while an unrelated
        // key's slow fold no longer stalls every delete (the previous global drain did).
        let _overlay_stripe = match &self.overlay {
            Some(overlay) => {
                let stripe = overlay.stripe(&bucket.name, &key).await;
                if let Err(error) = overlay.wait_key(bucket, &key).await {
                    return Err(Error::Internal(error.to_string()));
                }
                Some(stripe)
            }
            None => None,
        };
        // A copy kept for event-notification emission, since `key` is moved into the mutation below.
        let event_key = key.clone();
        let now = self.clock.now();
        let notification_config = self.load_notification_config(&bucket.name).await;
        // An inbound replicated delete-marker propagation carries the loop-prevention marker; the
        // marker it creates must NOT itself be re-enqueued for replication (ARCH 20.4), which
        // matters for two-way replication where the destination bucket also has a rule.
        // Only a principal centrally authorized for ReplicateDelete reaches this handler with
        // `is_replica=true`; an ordinary DeleteObject grant cannot forge loop-prevention state.

        // A versioned DELETE (?versionId) permanently removes that version (no delete marker). A
        // plain DELETE in an Enabled bucket inserts a new identified delete marker; in a Suspended
        // bucket it inserts a NULL-version delete marker that replaces the null version (avoiding
        // the silent permanent removal of the null version — ARCH 16.1/16.3, Medium #4); in an
        // Unversioned bucket it removes the sentinel version.
        if let Some(vid) = req.query("versionId") {
            let version_id = VersionId::from_string(vid.to_owned());
            let bypass = self
                .governance_bypass_capability(req, bucket, &key, &version_id)
                .await?;
            // S3 reports on a version-scoped DELETE whether the version it permanently removed was
            // itself a delete marker (`x-amz-delete-marker`). Read that BEFORE the mutation — the
            // row is gone afterwards. Without the header a client cannot tell an undelete (the
            // canonical "DELETE the delete marker and the object comes back") from the permanent
            // removal of a real data version.
            let deleted_a_marker = match &snapshot_row {
                Some(row) => row.is_delete_marker,
                None => self
                    .meta
                    .get_version(&bucket.name, &key, &version_id)
                    .await?
                    .is_some_and(|row| row.is_delete_marker),
            };
            let (expected_row_id, expected_updated_at) = match &snapshot_row {
                Some(row) => (Some(row.id.clone()), Some(row.updated_at)),
                None => (None, None),
            };
            let event_version = version_id.clone();
            let delete_webhooks = self.event_webhooks(
                notification_config.as_ref(),
                &bucket.name,
                &event_key,
                &event_version,
                EventKind::ObjectRemovedDelete,
                None,
                None,
                now,
            );
            let outcome = self
                .meta
                .submit(Mutation::DeleteWithActivity {
                    operation: Box::new(Mutation::DeleteVersion {
                        bucket: bucket.name.clone(),
                        key,
                        version_id,
                        expected_row_id,
                        expected_updated_at,
                        require_sole_key_version: false,
                        now,
                        bypass,
                    }),
                    activity: Box::new(self.activity_entry(
                        "DeleteObject",
                        bucket.name.as_str(),
                        Some(event_key.as_str()),
                        None,
                        None,
                        req.principal.as_ref(),
                        now,
                    )),
                    webhooks: delete_webhooks,
                })
                .await;
            match outcome {
                Ok(MutationOutcome::Deleted { .. }) | Ok(MutationOutcome::DeleteNotApplied) => {}
                Ok(MutationOutcome::DeleteProtected) => return Err(Error::AccessDenied),
                Ok(_) => {
                    return Err(Error::Internal(
                        "unexpected delete-version mutation outcome".to_owned(),
                    ));
                }
                Err(error) => return Err(error.into()),
            }
            // Mirror the delete-marker-CREATING branch below: name the version acted on, and say
            // whether it was a marker.
            return Ok(S3Response::status(StatusCode::NO_CONTENT)
                .with_header("x-amz-request-id", &req.request_id)
                .with_header("x-amz-version-id", event_version.as_str())
                .with_header("x-amz-delete-marker", deleted_a_marker.to_string()));
        }

        match bucket.versioning {
            VersioningState::Enabled => {
                // Preserve the source marker id for an inbound replica (AWS-CRR); else mint a fresh
                // one.
                let marker_id =
                    replica_version_id(req, is_replica).unwrap_or_else(VersionId::generate);
                if is_replica {
                    // A replicated delete marker: apply it through the idempotent, version-id-
                    // preserving upsert (re-delivery is a no-op; an older marker never demotes a
                    // newer version), enqueueing nothing (loop prevention).
                    self.meta
                        .submit(Mutation::PutObjectVersion {
                            row: Box::new(replica_marker_row(bucket, &key, &marker_id, now)),
                            precondition: Precondition::default(),
                            initial_state: InitialObjectState::default(),
                            replication: Vec::new(),
                        })
                        .await?;
                    self.emit_events(
                        &bucket.name,
                        &event_key,
                        &marker_id,
                        EventKind::ObjectRemovedDeleteMarkerCreated,
                        None,
                        None,
                        now,
                    )
                    .await;
                } else {
                    let replication = self
                        .replication_outbox(
                            bucket,
                            &key,
                            &marker_id,
                            ReplicationOp::DeleteMarker,
                            &[],
                        )
                        .await?;
                    let enqueued_repl = !replication.is_empty();
                    let expected_current = snapshot_row
                        .as_ref()
                        .filter(|row| !row.is_delete_marker)
                        .map(|row| cairn_types::meta::CurrentVersionGuard {
                            version_id: row.version_id.clone(),
                            updated_at: row.updated_at,
                        });
                    let marker_webhooks = self.event_webhooks(
                        notification_config.as_ref(),
                        &bucket.name,
                        &event_key,
                        &marker_id,
                        EventKind::ObjectRemovedDeleteMarkerCreated,
                        None,
                        None,
                        now,
                    );
                    self.meta
                        .submit(Mutation::DeleteWithActivity {
                            operation: Box::new(Mutation::CreateDeleteMarker {
                                bucket: bucket.name.clone(),
                                key,
                                version_id: marker_id.clone(),
                                owner_id: bucket.owner_id.clone(),
                                now,
                                bypass: GovernanceBypass::Denied,
                                expected_current,
                                replication,
                            }),
                            activity: Box::new(self.activity_entry(
                                "DeleteObject",
                                bucket.name.as_str(),
                                Some(event_key.as_str()),
                                None,
                                None,
                                req.principal.as_ref(),
                                now,
                            )),
                            webhooks: marker_webhooks,
                        })
                        .await?;
                    if enqueued_repl {
                        self.pulse_replication();
                    }
                }
                if is_replica {
                    // An inbound replica marker is applied through the version-preserving
                    // `PutObjectVersion` upsert, which has no co-committed activity field: keep
                    // the separate best-effort audit row on that path only.
                    self.audit(
                        "DeleteObject",
                        bucket.name.as_str(),
                        Some(event_key.as_str()),
                        None,
                        None,
                        req.principal.as_ref(),
                    )
                    .await;
                }
                // Signal the newly-created delete marker's identity to the client (Medium #4).
                Ok(S3Response::status(StatusCode::NO_CONTENT)
                    .with_header("x-amz-delete-marker", "true")
                    .with_header("x-amz-version-id", marker_id.as_str())
                    .with_header("x-amz-request-id", &req.request_id))
            }
            VersioningState::Suspended => {
                let bypass = self
                    .governance_bypass_capability(req, bucket, &key, &VersionId::null())
                    .await?;
                // A Suspended bucket inserts a NULL-version marker; replication requires
                // Enabled versioning, so `replication_outbox` returns an empty list here by construction.
                let replication = self
                    .replication_outbox(
                        bucket,
                        &key,
                        &VersionId::null(),
                        ReplicationOp::DeleteMarker,
                        &[],
                    )
                    .await?;
                let expected_current = snapshot_row
                    .as_ref()
                    .filter(|row| !row.is_delete_marker)
                    .map(|row| cairn_types::meta::CurrentVersionGuard {
                        version_id: row.version_id.clone(),
                        updated_at: row.updated_at,
                    });
                let marker_webhooks = self.event_webhooks(
                    notification_config.as_ref(),
                    &bucket.name,
                    &event_key,
                    &VersionId::null(),
                    EventKind::ObjectRemovedDeleteMarkerCreated,
                    None,
                    None,
                    now,
                );
                let outcome = self
                    .meta
                    .submit(Mutation::DeleteWithActivity {
                        operation: Box::new(Mutation::CreateDeleteMarker {
                            bucket: bucket.name.clone(),
                            key,
                            version_id: VersionId::null(),
                            owner_id: bucket.owner_id.clone(),
                            now,
                            bypass,
                            expected_current,
                            replication,
                        }),
                        activity: Box::new(self.activity_entry(
                            "DeleteObject",
                            bucket.name.as_str(),
                            Some(event_key.as_str()),
                            None,
                            None,
                            req.principal.as_ref(),
                            now,
                        )),
                        webhooks: marker_webhooks,
                    })
                    .await;
                match outcome {
                    Ok(MutationOutcome::DeleteMarker { .. }) => {}
                    Ok(MutationOutcome::DeleteNotApplied) => {
                        // The authorized snapshot was superseded by a concurrent overwrite; do
                        // not hide the new version with a stale delete marker.
                        return Ok(S3Response::status(StatusCode::NO_CONTENT)
                            .with_header("x-amz-request-id", &req.request_id));
                    }
                    Ok(MutationOutcome::DeleteProtected) => return Err(Error::AccessDenied),
                    Ok(_) => {
                        return Err(Error::Internal(
                            "unexpected delete-marker mutation outcome".to_owned(),
                        ));
                    }
                    Err(error) => return Err(error.into()),
                }
                Ok(S3Response::status(StatusCode::NO_CONTENT)
                    .with_header("x-amz-delete-marker", "true")
                    .with_header("x-amz-request-id", &req.request_id))
            }
            VersioningState::Unversioned => {
                let bypass = self
                    .governance_bypass_capability(req, bucket, &key, &VersionId::null())
                    .await?;
                let (expected_row_id, expected_updated_at) = match &snapshot_row {
                    Some(row) => (Some(row.id.clone()), Some(row.updated_at)),
                    None => (None, None),
                };
                let delete_webhooks = self.event_webhooks(
                    notification_config.as_ref(),
                    &bucket.name,
                    &event_key,
                    &VersionId::null(),
                    EventKind::ObjectRemovedDelete,
                    None,
                    None,
                    now,
                );
                let outcome = self
                    .meta
                    .submit(Mutation::DeleteWithActivity {
                        operation: Box::new(Mutation::DeleteVersion {
                            bucket: bucket.name.clone(),
                            key,
                            version_id: VersionId::null(),
                            expected_row_id,
                            expected_updated_at,
                            require_sole_key_version: false,
                            now,
                            bypass,
                        }),
                        activity: Box::new(self.activity_entry(
                            "DeleteObject",
                            bucket.name.as_str(),
                            Some(event_key.as_str()),
                            None,
                            None,
                            req.principal.as_ref(),
                            now,
                        )),
                        webhooks: delete_webhooks,
                    })
                    .await;
                match outcome {
                    Ok(MutationOutcome::Deleted { .. }) | Ok(MutationOutcome::DeleteNotApplied) => {
                    }
                    Ok(MutationOutcome::DeleteProtected) => return Err(Error::AccessDenied),
                    Ok(_) => {
                        return Err(Error::Internal(
                            "unexpected unversioned delete mutation outcome".to_owned(),
                        ));
                    }
                    Err(error) => return Err(error.into()),
                }
                Ok(S3Response::status(StatusCode::NO_CONTENT)
                    .with_header("x-amz-request-id", &req.request_id))
            }
        }
    }

    // --- multipart ---

    /// An uploadId is an opaque row id, NOT an unforgeable capability: `authorize` gates the
    /// REQUEST's (bucket, key), so any principal with rights to some path of their own could
    /// otherwise reach another tenant's session by id alone. Every multipart operation must
    /// therefore re-scope the session to the path it was initiated for and answer NoSuchUpload
    /// when it does not match (AWS parity). `complete_multipart` has done this since audit
    /// 2026-07; abort / list-parts / upload-part / upload-part-copy did not (audit 2026-07,
    /// critical) — an unscoped abort destroyed a victim's staged bytes, and an unscoped
    /// `upload_part` SUPERSEDED a victim's part at that part number.
    fn scoped_multipart(
        &self,
        _upload_id: &UploadId,
        bucket: &BucketName,
        key: &ObjectKey,
        preloaded: Option<MultipartSession>,
    ) -> Result<MultipartSession> {
        match preloaded {
            Some(s) if s.bucket == *bucket && s.key == *key => Ok(s),
            _ => Err(Error::NoSuchUpload),
        }
    }

    /// Preserve the original request error while retained recovery drains actual I/O and releases
    /// only this exact completion claim. No error path unlinks an unproven physical alias.
    async fn multipart_failure_after_claim(
        &self,
        _upload_id: &UploadId,
        _claim_token: &MultipartClaimToken,
        error: Error,
        claim_guard: &mut StorageWriteGuard,
    ) -> Error {
        let _ = claim_guard.enqueue_recovery();
        error
    }

    async fn create_multipart(&self, req: &S3Request, is_replica: bool) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        let key = req.key.clone().expect("key present");
        // Validate an opted-in TTL header before a session is created. The raw header stays in the
        // session's pinned user metadata and is resolved at completion.
        let _ttl = self.object_ttl_for_write(&bucket.name, req).await?;
        let replica_intent = if is_replica {
            if bucket.versioning != VersioningState::Enabled {
                return Err(Error::InvalidRequest(
                    "replica multipart requires versioning".to_owned(),
                ));
            }
            let version_id = replica_version_id(req, true)
                .filter(|id| !id.is_null())
                .ok_or_else(|| {
                    Error::InvalidRequest("replica source version id required".to_owned())
                })?;
            let checksums = requested_checksums(req)
                .0
                .into_iter()
                .filter_map(|algorithm| {
                    req.header(checksum_header_name(algorithm))
                        .map(|value| ChecksumValue {
                            algorithm,
                            value: value.to_owned(),
                        })
                })
                .collect::<Vec<_>>();
            if checksums
                .iter()
                .any(|value| checksum_type_str(&value.value) != "FULL_OBJECT")
            {
                return Err(Error::InvalidRequest(
                    "replica multipart requires whole-object checksums".to_owned(),
                ));
            }
            Some(cairn_types::meta::MultipartReplicaIntent {
                version_id,
                content_encoding: req.header("content-encoding").map(str::to_owned),
                cache_control: req.header("cache-control").map(str::to_owned),
                content_disposition: req.header("content-disposition").map(str::to_owned),
                content_language: req.header("content-language").map(str::to_owned),
                expires: req.header("expires").map(str::to_owned),
                expire_at: None,
                checksums,
            })
        } else {
            None
        };
        let upload_id = UploadId::generate();
        let now = self.clock.now();
        let lock_intent = self
            .explicit_object_lock_intent(req, &bucket.name, now)
            .await?;
        let initial_tags = parse_tagging_header(req.header("x-amz-tagging"));
        cairn_xml::validate_tags(&initial_tags, cairn_xml::MAX_TAGS_OBJECT)?;
        // Capture the SSE intent now (ARCH 27): the `CompleteMultipartUpload` request carries no SSE
        // header, so an explicit `x-amz-server-side-encryption` here is recorded on the session and
        // applied at assembly, mirroring a single-part PUT. The bucket default (including a KMS
        // default) is re-read fresh at Complete by `resolve_object_encryption`, so it is not captured
        // here. An explicit `aws:kms` request (Increment 3b) is accepted: its key id is VALIDATED here
        // (fail-closed — an unknown/invalid key id is rejected at initiate, never a silent downgrade
        // to SSE-S3 or plaintext at Complete) and recorded on the session so the assembled object
        // advertises aws:kms + the key id. A session sets at most one of `sse_requested` (AES256) /
        // `sse_kms_requested`.
        let requested = requested_sse(req)?;
        let mut want_sse = false;
        let mut sse_kms_requested = false;
        let mut sse_kms_key_id: Option<String> = None;
        let mut sse_bucket_key_enabled = false;
        match &requested {
            SseRequest::SseS3 => want_sse = true,
            SseRequest::None => {}
            SseRequest::Kms {
                key_id,
                bucket_key_enabled,
            } => {
                // Validate the key-id label at initiate, not at Complete (fail-closed up front).
                if let Some(id) = key_id {
                    self.key_provider.validate_key_id(id)?;
                }
                sse_kms_requested = true;
                sse_kms_key_id = key_id.clone();
                sse_bucket_key_enabled = *bucket_key_enabled;
            }
        }
        // Pin ONCE, at initiate, whether this session's parts must be encrypted at rest, so every
        // part is treated identically and nothing plaintext hits disk (ARCH 27, Increment 3a). This
        // mirrors `resolve_object_encryption`'s mode SELECTION (explicit AES256 > any bucket default >
        // CAIRN_ENCRYPT_AT_REST) WITHOUT minting a DEK or validating a KMS key id — a cheap predicate,
        // so a KMS-default bucket's parts still encrypt under a master-sealed random DEK while the
        // object DEK is resolved fresh at Complete. `bucket_default_sse` returns Some for a KMS default
        // too, so bucket-default-KMS multipart parts are covered for free.
        let encrypt_parts = want_sse
            || sse_kms_requested
            || self.bucket_default_sse(&bucket.name).await?.is_some()
            || self.encrypt_at_rest
            || (is_replica && self.bucket_sse_required(&bucket.name).await?);
        let intended_acl =
            if is_replica && bucket.ownership_mode != OwnershipMode::BucketOwnerEnforced {
                replica_acl(req)
            } else {
                None
            };
        if let Some(acl) = intended_acl.as_ref() {
            self.reject_public_acl_if_blocked(&bucket.name, acl).await?;
        }
        let session = MultipartSession {
            upload_id: upload_id.clone(),
            bucket: bucket.name.clone(),
            key: key.clone(),
            content_type: req
                .header("content-type")
                .unwrap_or("application/octet-stream")
                .to_owned(),
            content_disposition: req.header("content-disposition").map(str::to_owned),
            status: cairn_types::meta::MultipartStatus::Active,
            owner_id: bucket.owner_id.clone(),
            initiated_by: req.principal.as_ref().map_or_else(
                || bucket.owner_id.clone(),
                |principal| principal.user_id.clone(),
            ),
            intended_acl,
            replica_intent,
            user_metadata: user_metadata(req),
            initial_tags,
            lock_intent,
            sse_requested: want_sse,
            encrypt_parts,
            sse_kms_requested,
            sse_kms_key_id,
            sse_bucket_key_enabled,
            created_at: now,
            updated_at: now,
        };
        // Use the upload id the STORE returns, not the locally-generated one: under metadata
        // sharding the store encodes the owning shard into the id so every later part/complete/abort
        // op routes back to the same shard. Returning the un-encoded local id would strand the
        // upload on the wrong shard (audit #4).
        let upload_id = match self
            .meta
            .submit(Mutation::CreateMultipart {
                session: Box::new(session),
                limits: self.multipart_limits,
            })
            .await?
        {
            MutationOutcome::MultipartCreated(id) => id,
            _ => return Err(Error::Internal("unexpected multipart outcome".to_owned())),
        };
        let body = cairn_xml::initiate_multipart_result(
            bucket.name.as_str(),
            key.as_str(),
            upload_id.as_str(),
        );
        // Echo the requested SSE on the initiate response (ARCH 27): AWS surfaces the algorithm (and,
        // for aws:kms, the key id + BucketKeyEnabled) here so the SDK sees it before any part upload;
        // CompleteMultipartUpload re-advertises identically from the stored descriptor. A bucket-default
        // or unencrypted request resolves at Complete and echoes nothing here.
        let resp =
            S3Response::xml(StatusCode::OK, body).with_header("x-amz-request-id", &req.request_id);
        Ok(with_requested_sse_headers(resp, &requested))
    }

    async fn upload_part(
        &self,
        req: S3Request,
        raw_body: cairn_types::BodyStream,
        bucket: &Bucket,
        preloaded: Option<MultipartSession>,
    ) -> Result<S3Response> {
        let key = req.key.clone().expect("key present");
        let upload_id = UploadId::from_string(req.query("uploadId").unwrap_or_default().to_owned());
        let part_number: u16 = req
            .query("partNumber")
            .and_then(|s| s.parse().ok())
            .filter(|n| (1..=10_000).contains(n))
            .ok_or_else(|| Error::InvalidArgument("partNumber out of range".to_owned()))?;
        // Scope BEFORE staging: `Mutation::RecordPart` SUPERSEDES any existing part at this number,
        // so an unscoped id lets a caller overwrite a part of another key's live upload. Staying
        // ahead of `stage_part` also means a rejected request stages nothing to reclaim.
        let session = self.scoped_multipart(&upload_id, &bucket.name, &key, preloaded)?;
        let sampled = self.put_timings.sample();
        let total_timer = sampled.then(|| self.put_timings.start(PutStage::Total));
        let declared_size = declared_multipart_size(&req, self.max_object_size)?;
        // Compute any supplementary checksum the client requested over this part's plaintext, so a
        // client `x-amz-checksum-*` header can be validated and the per-part digest persisted for
        // composition at CompleteMultipartUpload. Exactly one algorithm may be requested per part —
        // more would leave the object-level composition ambiguous (AWS rejects it too).
        let extra = requested_checksums(&req);
        if extra.0.len() > 1 {
            return Err(Error::InvalidRequest(
                "at most one checksum algorithm may be specified per part".to_owned(),
            ));
        }
        // Verify the SigV4-signed payload hash against the part body actually staged — audit #25
        // parity with `put_object`, previously missing on the multipart part path. A header-form SigV4
        // request commits `x-amz-content-sha256` into the signature, but the signature binds the HEADER
        // value, not the bytes; without this an active MITM on a plaintext hop could swap the part body
        // and it would be accepted, then assembled. Derive the concrete signed hash — the
        // UNSIGNED-PAYLOAD / STREAMING-* sentinels are not 64 hex chars, so they fall through to `None`
        // and are unaffected (those bodies are authenticated per chunk by the streaming decoder).
        let signed_sha256 = req.header("x-amz-content-sha256").and_then(|v| {
            let v = v.trim();
            (v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit()))
                .then(|| v.to_ascii_lowercase())
        });
        // The "one algorithm per part" rule above is about what the CLIENT requested. Add SHA-256 to a
        // SEPARATE staging set for verification only, so the client-facing count is unaffected, and
        // drop it after the check unless the client actually requested SHA-256.
        let store_sha256 = extra.0.contains(&ChecksumAlgorithm::Sha256);
        let mut stage_checksums = extra;
        if signed_sha256.is_some() && !store_sha256 {
            stage_checksums.0.push(ChecksumAlgorithm::Sha256);
        }
        // Part-level SSE at rest (ARCH 27, Increment 3a): an encrypt-parts session mints a FRESH random
        // per-part DEK and stages the part as ciphertext, so nothing plaintext hits disk. Seal the DEK
        // under the master ring BEFORE `stage_part` so no fallible step follows staging — a seal error
        // returns with nothing staged to reclaim (the no-orphan invariant). The raw DEK is passed to
        // the stager; the sealed form is persisted on the part record and reopened at Complete.
        let (part_dek, part_dek_sealed): (Option<SecretKey32>, Option<String>) =
            if session.encrypt_parts {
                use rand::RngCore;
                let mut dek = [0u8; 32];
                rand::thread_rng().fill_bytes(&mut dek);
                let dek = SecretKey32::new(dek);
                let sealed = self.seal_part_cipher(&dek)?;
                (Some(dek), Some(sealed))
            } else {
                (None, None)
            };
        let body = streaming_body(&req, raw_body, declared_size)?;
        let attempt_id = uuid::Uuid::new_v4().simple().to_string();
        let admission_timer = sampled.then(|| self.put_timings.start(PutStage::StorageAdmission));
        let (creation, mut part_guard) = self
            .admit_part_storage(
                bucket,
                StorageWriteTarget::Part {
                    upload_id: upload_id.clone(),
                    part_number,
                    reservation_id: attempt_id.clone(),
                },
                Mutation::ReserveMultipartPart {
                    upload_id: upload_id.clone(),
                    part_number,
                    attempt_id: attempt_id.clone(),
                    reserved_bytes: declared_size,
                    max_parts_per_upload: self.multipart_limits.max_parts_per_upload,
                    now: self.clock.now(),
                },
            )
            .await?;
        if let Some(timer) = admission_timer {
            timer.complete();
        }
        let blob_timer = sampled.then(|| self.put_timings.start(PutStage::BlobStage));
        let mut staged = match self
            .blob
            .stage_part(creation, body, stage_checksums, declared_size, part_dek)
            .await
        {
            Ok(staged) => {
                if let Some(timer) = blob_timer {
                    timer.complete();
                }
                staged
            }
            Err(error) => {
                return Err(map_stage_err(error));
            }
        };

        if staged.size != declared_size {
            self.discard_unsubmitted_part(&mut part_guard).await;
            return Err(Error::InvalidRequest(
                "multipart part body length did not match its declared length".to_owned(),
            ));
        }
        // Verify the signed SHA-256 (derived above) against the part body just staged — over the
        // PLAINTEXT bytes the client signed (`stage_part` hashes before any at-rest encrypt). A
        // mismatch is a BadDigest, and the staged part is deleted BEFORE returning (the no-orphan
        // invariant, exactly like the client-checksum guard below). Drop the verification-only SHA-256
        // so it is never persisted on the part record or composed into the object checksum at Complete.
        if let Some(want_hex) = &signed_sha256 {
            let got_hex = staged
                .checksums
                .iter()
                .find(|c| c.algorithm == ChecksumAlgorithm::Sha256)
                .and_then(|c| {
                    base64::engine::general_purpose::STANDARD
                        .decode(c.value.as_bytes())
                        .ok()
                })
                .map(hex::encode);
            if got_hex.as_deref() != Some(want_hex.as_str()) {
                self.discard_unsubmitted_part(&mut part_guard).await;
                return Err(Error::BadDigest);
            }
            if !store_sha256 {
                staged
                    .checksums
                    .retain(|c| c.algorithm != ChecksumAlgorithm::Sha256);
            }
        }
        // Fail closed: a client-supplied `x-amz-checksum-*` that disagrees with the computed digest is
        // a BadDigest, and the just-staged part must be deleted BEFORE returning so a rejected upload
        // leaves no orphan (the no-orphan invariant every post-`stage` early return honors).
        if let Err(e) = verify_client_checksums(&req, &staged.checksums) {
            self.discard_unsubmitted_part(&mut part_guard).await;
            return Err(e);
        }
        let part = cairn_types::meta::PartRecord {
            part_number,
            size: staged.size,
            etag: staged.md5_hex.clone(),
            storage_path: staged.storage_path.clone(),
            // At most one algorithm was requested, so the computed set holds at most one value.
            checksum: staged.checksums.first().cloned(),
            part_dek: part_dek_sealed,
        };
        let publication_timer = sampled.then(|| self.put_timings.start(PutStage::Publication));
        let outcome = match self
            .meta
            .submit(part_guard.publication(
                Mutation::RecordPart {
                    upload_id: upload_id.clone(),
                    attempt_id: attempt_id.clone(),
                    part,
                },
                staged.index_spool,
                None,
                Vec::new(),
            ))
            .await
        {
            Ok(outcome) => {
                if let Some(timer) = publication_timer {
                    timer.complete();
                }
                outcome
            }
            Err(error) => {
                // The writer may have rejected the mutation, or committed it and lost the
                // acknowledgement. Resolve the exact path in FIFO writer order before deletion.
                self.recover_multipart_part_write(&mut part_guard).await;
                return Err(error.into());
            }
        };
        match outcome {
            MutationOutcome::PartRecorded { .. } => part_guard.disarm(),
            MutationOutcome::StoragePublicationNotApplied => {
                self.recover_multipart_part_write(&mut part_guard).await;
                return Err(Error::NoSuchUpload);
            }
            _ => {
                self.recover_multipart_part_write(&mut part_guard).await;
                return Err(Error::Internal(
                    "unexpected multipart part outcome".to_owned(),
                ));
            }
        }
        let mut resp = S3Response::status(StatusCode::OK)
            .with_header("etag", format!("\"{}\"", staged.md5_hex))
            .with_header("x-amz-request-id", &req.request_id);
        // Echo the computed part checksum so a modern SDK can validate the part upload end-to-end.
        if let Some(c) = staged.checksums.first() {
            resp = resp.with_header(checksum_header_name(c.algorithm), c.value.clone());
        }
        if let Some(timer) = total_timer {
            timer.complete();
        }
        Ok(resp)
    }

    /// `UploadPartCopy` (ARCH 21.3, 34.3): stage a part from a range of an existing object
    /// rather than from a request body. The copy source (`/bucket/key[?versionId]`) and the
    /// optional `x-amz-copy-source-range` are parsed; the source range is opened from the blob
    /// store (logical coordinates), restaged as a part, recorded, and a `CopyPartResult` carrying
    /// the part ETag and last-modified time is returned.
    async fn upload_part_copy(
        &self,
        req: &S3Request,
        dest_bucket: &Bucket,
        _dest_snapshot: &AuthorizedObjectSnapshot,
        preloaded: Option<MultipartSession>,
    ) -> Result<S3Response> {
        let key = req.key.clone().expect("key present");
        let upload_id = UploadId::from_string(req.query("uploadId").unwrap_or_default().to_owned());
        let part_number: u16 = req
            .query("partNumber")
            .and_then(|s| s.parse().ok())
            .filter(|n| (1..=10_000).contains(n))
            .ok_or_else(|| Error::InvalidArgument("partNumber out of range".to_owned()))?;
        // Same scoping rule as `upload_part`, and for the same reason: the recorded part supersedes
        // whatever sat at this number, so an unscoped id splices attacker-chosen bytes into another
        // key's upload. Must stay ahead of the `stage_part` below.
        let session = self.scoped_multipart(&upload_id, &dest_bucket.name, &key, preloaded)?;

        // Resolve the copy source object version (reusing the copy-source parser and the
        // copy-source-if-* precondition checks shared with CopyObject).
        let raw_source = req.header("x-amz-copy-source").unwrap_or_default();
        let (src_bucket_s, src_key_s, src_version) = parse_copy_source(raw_source)
            .ok_or_else(|| Error::InvalidArgument("bad copy source".to_owned()))?;
        let src_bucket = BucketName::parse(&src_bucket_s)?;
        let src_key = ObjectKey::parse(&src_key_s)?;
        let src_versioned = src_version.is_some();
        // Authorize the SOURCE read BEFORE resolving the source version or checking preconditions
        // (see copy_object): ordering the authorize first denies an unauthorized requester with a
        // uniform AccessDenied and no existence / ETag / mtime leak — the copy oracle closed in the
        // Phase-4 audit. Version-scoped conditions use the REQUEST's versionId.
        // PR-11: a missing source bucket returns the same AccessDenied as an existing bucket the
        // requester lacks GetObject on, so copy cannot serve as a bucket-name existence oracle.
        let src_bucket_obj = self
            .meta
            .get_bucket(&src_bucket)
            .await?
            .ok_or(Error::AccessDenied)?;
        let src_action = if src_versioned {
            Action::GetObjectVersion
        } else {
            Action::GetObject
        };
        let req_src_version = src_version
            .as_ref()
            .map(|v| VersionId::from_string(v.clone()));
        let src_snapshot = self
            .authorize(
                req,
                &src_bucket_obj,
                src_action,
                Resource::Object {
                    bucket: src_bucket.clone(),
                    key: src_key.clone(),
                },
                req_src_version.as_ref(),
            )
            .await?;
        // Authorized: resolve the exact source snapshot used for authorization (or the normal
        // overlay-aware version lookup when the decision did not consult object state) and
        // evaluate preconditions.
        let src_row = if let Some(row) = authorized_snapshot_row(&src_snapshot, src_versioned)? {
            row.clone()
        } else {
            self.lookup_version(&src_bucket_obj, &src_key, req_src_version.as_ref())
                .await?
                .ok_or(if src_versioned {
                    Error::NoSuchVersion
                } else {
                    Error::NoSuchKey
                })?
        };
        if src_row.is_delete_marker {
            return Err(Error::NoSuchKey);
        }
        let archive = readable_archive(&src_row, self.clock.now())?;
        check_copy_source_conditions(req, &src_row)?;
        if self.object_is_expired(&src_row) {
            return Err(if src_versioned {
                Error::NoSuchVersion
            } else {
                Error::NoSuchKey
            });
        }
        let path = src_row.storage_path.as_ref().ok_or(Error::NoSuchKey)?;
        // Parse the optional copy-source range (logical bytes of the source object). An absent
        // header copies the whole object.
        let range =
            parse_copy_source_range(req.header("x-amz-copy-source-range"), src_row.size_logical)?;

        // Open the source range and feed its logical bytes into the part stager, re-tagging blob
        // read errors as body errors so the source can drive `stage_part`. An SSE-encrypted source
        // is decrypted transparently via its unwrapped DEK (ARCH 27).
        let handle = self
            .open_object_payload(&src_bucket_obj, &src_row, path, archive.as_ref(), range)
            .await?;
        let declared_size = handle.logical_len;
        if declared_size > self.max_object_size {
            return Err(Error::EntityTooLarge);
        }
        let src_stream: cairn_types::BodyStream =
            {
                use futures_util::StreamExt;
                Box::pin(handle.body.map(|r| {
                    r.map_err(|e| cairn_types::error::BodyError::Transport(e.to_string()))
                }))
            };
        // A copy carries no request body to verify against, but the client may still ask us to
        // compute a supplementary checksum over the copied bytes (via a selector header). At most one
        // algorithm may be requested, for the same composition-ambiguity reason as `upload_part`.
        let extra = requested_checksums(req);
        if extra.0.len() > 1 {
            return Err(Error::InvalidRequest(
                "at most one checksum algorithm may be specified per part".to_owned(),
            ));
        }
        // Part-level SSE at rest (ARCH 27, Increment 3a): identical to `upload_part`. An encrypt-parts
        // session stages this copied part as ciphertext under a fresh random per-part DEK, sealed
        // BEFORE `stage_part` so no fallible step follows staging. The copy source is decrypted
        // transparently upstream (`src_stream`), so the stager only ever sees plaintext.
        let (part_dek, part_dek_sealed): (Option<SecretKey32>, Option<String>) =
            if session.encrypt_parts {
                use rand::RngCore;
                let mut dek = [0u8; 32];
                rand::thread_rng().fill_bytes(&mut dek);
                let dek = SecretKey32::new(dek);
                let sealed = self.seal_part_cipher(&dek)?;
                (Some(dek), Some(sealed))
            } else {
                (None, None)
            };
        let attempt_id = uuid::Uuid::new_v4().simple().to_string();
        let (creation, mut part_guard) = self
            .admit_part_storage(
                dest_bucket,
                StorageWriteTarget::Part {
                    upload_id: upload_id.clone(),
                    part_number,
                    reservation_id: attempt_id.clone(),
                },
                Mutation::ReserveMultipartPart {
                    upload_id: upload_id.clone(),
                    part_number,
                    attempt_id: attempt_id.clone(),
                    reserved_bytes: declared_size,
                    max_parts_per_upload: self.multipart_limits.max_parts_per_upload,
                    now: self.clock.now(),
                },
            )
            .await?;
        let staged = match self
            .blob
            .stage_part(creation, src_stream, extra, declared_size, part_dek)
            .await
        {
            Ok(staged) => staged,
            Err(error) => {
                return Err(map_stage_err(error));
            }
        };

        if staged.size != declared_size {
            self.discard_unsubmitted_part(&mut part_guard).await;
            return Err(Error::InvalidRequest(
                "copied multipart part length changed while staging".to_owned(),
            ));
        }

        let part = cairn_types::meta::PartRecord {
            part_number,
            size: staged.size,
            etag: staged.md5_hex.clone(),
            storage_path: staged.storage_path.clone(),
            // At most one algorithm was requested, so the computed set holds at most one value.
            checksum: staged.checksums.first().cloned(),
            part_dek: part_dek_sealed,
        };
        let outcome = match self
            .meta
            .submit(part_guard.publication(
                Mutation::RecordPart {
                    upload_id: upload_id.clone(),
                    attempt_id: attempt_id.clone(),
                    part,
                },
                staged.index_spool,
                None,
                Vec::new(),
            ))
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                // UploadPartCopy reaches the same ambiguous post-stage writer boundary as
                // UploadPart; exact resolution distinguishes rejection from a lost commit ack.
                self.recover_multipart_part_write(&mut part_guard).await;
                return Err(error.into());
            }
        };
        match outcome {
            MutationOutcome::PartRecorded { .. } => part_guard.disarm(),
            MutationOutcome::StoragePublicationNotApplied => {
                self.recover_multipart_part_write(&mut part_guard).await;
                return Err(Error::NoSuchUpload);
            }
            _ => {
                self.recover_multipart_part_write(&mut part_guard).await;
                return Err(Error::Internal(
                    "unexpected multipart copy-part outcome".to_owned(),
                ));
            }
        }

        let etag = ETag::from_md5_hex(staged.md5_hex.clone());
        let body = cairn_xml::copy_part_result(&etag, self.clock.now());
        let mut resp =
            S3Response::xml(StatusCode::OK, body).with_header("x-amz-request-id", &req.request_id);
        if !src_row.version_id.is_null() {
            resp = resp.with_header("x-amz-copy-source-version-id", src_row.version_id.as_str());
        }
        Ok(resp)
    }

    /// Validate the requested part list against a session's stored parts and build the typed
    /// assembly references. Used once before claiming (to keep ordinary client mistakes retryable)
    /// and again after claiming against the authoritative part rows.
    fn multipart_completion_parts(
        &self,
        requested: &[(u16, String)],
        stored: &std::collections::HashMap<u16, cairn_types::meta::PartRecord>,
        session: &MultipartSession,
    ) -> Result<MultipartCompletionParts> {
        let mut refs = Vec::with_capacity(requested.len());
        let mut part_md5s = Vec::with_capacity(requested.len());
        let mut part_checksums = Vec::with_capacity(requested.len());
        for (i, (pn, etag)) in requested.iter().enumerate() {
            // AWS-correct S3 error codes (audit 2026-07): a missing or ETag-mismatched part ->
            // InvalidPart (not NoSuchUpload, which falsely tells the client the whole upload
            // vanished), an undersized non-final part -> EntityTooSmall. All 400.
            let rec = stored.get(pn).ok_or(Error::InvalidPart)?;
            if strip_quotes(etag) != rec.etag {
                return Err(Error::InvalidPart);
            }
            if i + 1 < requested.len() && rec.size < 5 * 1024 * 1024 {
                return Err(Error::EntityTooSmall);
            }
            // Part-level SSE at rest (ARCH 27, Increment 3a): open the sealed per-part DEK, so a
            // wrong/rotated/retired master key or a tampered envelope fails closed (a typed
            // error) and leaves the upload retryable (audit #14) rather than bricking it in
            // `completing`. `assemble` decrypts each ciphertext part via the typed
            // `PartRef.cipher`, which also pins its legacy-v2/current-v3 reader.
            let cipher = match &rec.part_dek {
                Some(sealed) => self.open_part_cipher(sealed)?,
                None => {
                    // Defense-in-depth: an encrypt-parts session must not carry a plaintext part.
                    // The happy path always couples `part_dek` with the on-disk ciphertext
                    // (UploadPart / UploadPartCopy set them together), so a `None` here means a
                    // corrupt/tampered session — fail closed, never assemble it.
                    if session.encrypt_parts {
                        return Err(Error::Internal(
                            "multipart part: encrypted session has a plaintext part".to_owned(),
                        ));
                    }
                    cairn_types::blob::BlobCipher::KnownPlaintext
                }
            };
            refs.push(PartRef {
                part_number: *pn,
                storage_path: rec.storage_path.clone(),
                size: rec.size,
                cipher,
            });
            part_md5s.push(rec.etag.clone());
            part_checksums.push(rec.checksum.clone());
        }
        Ok((refs, part_md5s, part_checksums))
    }

    async fn complete_multipart(
        &self,
        req: S3Request,
        body: cairn_types::BodyStream,
        bucket: &Bucket,
        preloaded: Option<MultipartSession>,
    ) -> Result<S3Response> {
        let key = req.key.clone().expect("key present");
        let upload_id = UploadId::from_string(req.query("uploadId").unwrap_or_default().to_owned());
        let xml = drain_verified_body(&req, body, 8 * 1024 * 1024).await?;
        let requested = cairn_xml::parse_complete_multipart(&xml)?;
        if requested.is_empty() {
            return Err(Error::InvalidArgument("no parts specified".to_owned()));
        }

        // An uploadId is scoped to the (bucket, key) it was initiated for; completing it against any
        // other path must be NoSuchUpload (AWS parity). Verify BEFORE claiming/assembling so a
        // wrong-path completion leaves the (still valid) upload retryable against its real path.
        // Without this the object silently lands at the request path (200 OK instead of
        // NoSuchUpload), and under CAIRN_META_SHARDS>1 the CompleteMultipart mutation routes by the
        // SESSION's shard while every read for the path bucket routes elsewhere — an unreadable,
        // ultimately GC'd object: a silently-lost acknowledged write (audit 2026-07).
        // Capture the session here: `encrypt_parts` (pinned at initiate) tells the pre-claim loop
        // whether each part carries a sealed DEK to open before assembly (ARCH 27, Increment 3a).
        let had_preloaded_session = preloaded.is_some();
        let scoped = self.scoped_multipart(&upload_id, &bucket.name, &key, preloaded)?;

        // Validate the requested parts against what was uploaded BEFORE claiming the session, so a
        // part-validation failure (the common client error: wrong ETag, gap, out-of-order, or an
        // undersized part) leaves the upload `active` and retryable rather than bricking it in
        // `completing` with no way to retry or abort (audit #14). Listing and validating parts is
        // read-only and independent of the session status; only once every part checks out do we
        // claim the session and assemble.
        let stored: std::collections::HashMap<u16, cairn_types::meta::PartRecord> = self
            .meta
            .list_parts(&upload_id, 0, 10_000)
            .await?
            .items
            .into_iter()
            .map(|p| (p.part_number, p))
            .collect();

        // Ordering is a property of the REQUEST DOCUMENT alone, so validate it in a pass of its own,
        // ahead of every per-part check. S3 answers an out-of-order part list with InvalidPartOrder
        // no matter what else is wrong with it; interleaving the checks let an earlier part's size
        // pre-empt the verdict — parts [(2, small), (1, small)] pass the ordering test at entry 0,
        // trip the undersized test there, and report EntityTooSmall for a request whose actual
        // defect is the ordering the client must fix first.
        let mut last_pn = 0u16;
        for (pn, _) in &requested {
            if *pn <= last_pn {
                return Err(Error::InvalidPartOrder);
            }
            last_pn = *pn;
        }

        // Pre-claim validation keeps common client errors (wrong ETag, gap, out-of-order,
        // undersized part, inconsistent checksums) retryable on the active session. The
        // authoritative snapshot is rebuilt again under the completion claim below.
        let (_, _, pre_checksums) = match self
            .multipart_completion_parts(&requested, &stored, &scoped)
        {
            Ok(parts) => parts,
            Err(error) => {
                // The pre-auth session snapshot can be stale after a long body drain: an
                // Abort that committed before validation removed the session and its parts, so
                // report NoSuchUpload instead of blaming the requested parts. The live-upload
                // error path still leaves the session active and retryable.
                if had_preloaded_session && self.meta.get_multipart(&upload_id).await?.is_none() {
                    return Err(Error::NoSuchUpload);
                }
                return Err(error);
            }
        };
        let pre_checksum = plan_multipart_checksum(&req, &pre_checksums);
        if let Err(error) = pre_checksum {
            if had_preloaded_session && self.meta.get_multipart(&upload_id).await?.is_none() {
                return Err(Error::NoSuchUpload);
            }
            return Err(error);
        }
        let is_replica = scoped.replica_intent.is_some();
        if is_replica && bucket.versioning != VersioningState::Enabled {
            return Err(Error::InvalidRequest(
                "replica multipart requires versioning".to_owned(),
            ));
        }

        // Select the assembled object's immutable identity before the joint claim/admission.
        let versioned = bucket.versioning == VersioningState::Enabled;
        let version_id = if versioned {
            scoped
                .replica_intent
                .as_ref()
                .map_or_else(VersionId::generate, |intent| intent.version_id.clone())
        } else {
            VersionId::null()
        };
        let row_id = uuid::Uuid::now_v7().simple().to_string();
        let claim_token = MultipartClaimToken::generate();
        let prepared = self
            .prepare_storage(
                bucket,
                StorageWriteTarget::Completion {
                    upload_id: upload_id.clone(),
                    claim_token: claim_token.as_str().to_owned(),
                    key: key.clone(),
                    version_id: version_id.clone(),
                    row_id: row_id.clone(),
                },
            )
            .await?;
        let outcome = self
            .meta
            .submit(Mutation::AdmitStorageWrite {
                plan: Box::new(prepared.plan().clone()),
                operation: Box::new(Mutation::ClaimMultipart {
                    upload_id: upload_id.clone(),
                    claim_token: claim_token.clone(),
                }),
                now: self.clock.now(),
            })
            .await?;
        let (session, creation, mut claim_guard) = match outcome {
            MutationOutcome::StorageMultipartClaim {
                admission,
                claim: ClaimOutcome::Claimed(session),
            } => {
                let (creation, guard) = prepared.admit(admission)?;
                (*session, creation, guard)
            }
            MutationOutcome::StorageMultipartClaim {
                admission: StorageAdmission::NotApplied,
                claim: ClaimOutcome::AlreadyClaimed | ClaimOutcome::NotFound,
            }
            | MutationOutcome::StorageAdmission(StorageAdmission::NotApplied) => {
                prepared.reject();
                return Err(Error::NoSuchUpload);
            }
            _ => {
                return Err(Error::Internal(
                    "unexpected multipart storage admission outcome".into(),
                ));
            }
        };

        // The claim fences further part replacement (`RecordPart` requires an `active` session),
        // so re-read the authoritative part rows under it. A replacement that committed between
        // the pre-claim snapshot and this claim recorded cleanup debt for its predecessor; using
        // the old snapshot could open a path cleanup already unlinked or assemble superseded
        // bytes/layout. Validation failures here release the claim through recovery.
        let stored: std::collections::HashMap<u16, cairn_types::meta::PartRecord> =
            match self.meta.list_parts(&upload_id, 0, 10_000).await {
                Ok(page) => page.items.into_iter().map(|p| (p.part_number, p)).collect(),
                Err(error) => {
                    return Err(self
                        .multipart_failure_after_claim(
                            &upload_id,
                            &claim_token,
                            error.into(),
                            &mut claim_guard,
                        )
                        .await);
                }
            };
        let (refs, part_md5s, part_checksums) =
            match self.multipart_completion_parts(&requested, &stored, &session) {
                Ok(parts) => parts,
                Err(error) => {
                    return Err(self
                        .multipart_failure_after_claim(
                            &upload_id,
                            &claim_token,
                            error,
                            &mut claim_guard,
                        )
                        .await);
                }
            };
        // Decide the object-level checksum from the authoritative per-part checksums plus any
        // `x-amz-checksum-type`/`x-amz-checksum-*` hints on the Complete request.
        let checksum_plan = match plan_multipart_checksum(&req, &part_checksums) {
            Ok(plan) => plan,
            Err(error) => {
                return Err(self
                    .multipart_failure_after_claim(
                        &upload_id,
                        &claim_token,
                        error,
                        &mut claim_guard,
                    )
                    .await);
            }
        };

        // SSE (ARCH 27): resolve the assembled object's encryption exactly like a single-part PUT,
        // honoring the intent captured at initiate. `sse_kms_requested` is true when the client asked
        // for `aws:kms` at initiate (Increment 3b) — the assembled object advertises aws:kms + the
        // validated key id (re-validated by `resolve_object_encryption`). `sse_requested` is true when
        // the client asked for AES256 (`SseS3`, advertised); otherwise the resolver picks up a bucket
        // default (which may itself be KMS), then falls through to transparent at-rest (`AtRest`, not
        // advertised) when enabled, or plaintext. The DEK is handed to `assemble`, which
        // compress-then-encrypts each block, and the descriptor is sealed onto the row.
        let requested = if session.sse_kms_requested {
            SseRequest::Kms {
                key_id: session.sse_kms_key_id.clone(),
                bucket_key_enabled: session.sse_bucket_key_enabled,
            }
        } else if session.sse_requested {
            SseRequest::SseS3
        } else {
            SseRequest::None
        };
        let plan = match self
            .resolve_object_encryption(&bucket.name, requested)
            .await
        {
            Ok(plan) => plan,
            Err(error) => {
                return Err(self
                    .multipart_failure_after_claim(
                        &upload_id,
                        &claim_token,
                        error,
                        &mut claim_guard,
                    )
                    .await);
            }
        };
        // A multipart complete is an object-create path, so it MUST honour the bucket's mandatory-SSE
        // contract exactly as a plain PUT does — otherwise a header-less multipart upload stores
        // plaintext in a bucket the operator mandated must be encrypted (Phase-2 security audit). A
        // replica multipart session carries the same authenticated intent as a replica PUT.
        let plan = match self
            .enforce_mandatory_sse(&bucket.name, plan, is_replica)
            .await
        {
            Ok(plan) => plan,
            Err(error) => {
                return Err(self
                    .multipart_failure_after_claim(
                        &upload_id,
                        &claim_token,
                        error,
                        &mut claim_guard,
                    )
                    .await);
            }
        };
        let sse_dek = plan.dek;
        let sse_descriptor = plan.descriptor_json;
        // A FULL_OBJECT plan (CRC64NVME, or an explicitly-requested whole-object type) needs the
        // assembler to recompute the checksum over the concatenated plaintext; a COMPOSITE plan is
        // computed by us from the per-part digests and needs no extra work here.
        let mut assemble_checksums = match &checksum_plan {
            ChecksumPlan::FullObject { algo, .. } => ChecksumSet(vec![*algo]),
            _ => ChecksumSet::none(),
        };
        if let Some(intent) = &session.replica_intent {
            for expected in &intent.checksums {
                if !assemble_checksums.0.contains(&expected.algorithm) {
                    assemble_checksums.0.push(expected.algorithm);
                }
            }
        }
        // Completion identity is captured before assembly so the per-object metadata sidecar is
        // written from the same durable plan as the assembled data file; TTL intent is parsed now
        // but relative deadlines are anchored after assembly/validation (STO-09).
        let etag = multipart_etag(&part_md5s);
        let stored_checksums = assemble_checksums.clone();
        // A COMPOSITE value is already known; a FULL_OBJECT value is only known after assembly and
        // is selected from the staged blob instead. A replica's pinned checksums are known too and
        // are exactly what the row records after assembly, so the sidecar must carry those.
        let seed_checksums = if let Some(intent) = &session.replica_intent {
            Some(intent.checksums.clone())
        } else {
            match &checksum_plan {
                ChecksumPlan::Composite(value) => Some(vec![value.clone()]),
                _ => None,
            }
        };
        // Parse the opt-in TTL pinned in the session's user metadata (or the replica intent) before
        // assembly, but anchor relative deadlines to the commit timestamp captured AFTER assembly
        // (STO-09). The durable sidecar seed carries only an absolute deadline, mirroring PUT.
        let mut assembled_user_metadata = session.user_metadata.clone();
        let replica_expiry = session
            .replica_intent
            .as_ref()
            .and_then(|intent| intent.expire_at);
        let ttl_value = assembled_user_metadata
            .iter()
            .find(|(name, _)| name == "object-expires")
            .map(|(_, value)| value.clone());
        let ttl_request = if replica_expiry.is_some() {
            None
        } else if let Some(value) = ttl_value.as_deref() {
            match self.object_ttl_config(&bucket.name).await {
                Ok(Some(config)) => match object_ttl::parse(value) {
                    Ok(spec) => Some((spec, config.max_ttl_secs)),
                    Err(error) => {
                        return Err(self
                            .multipart_failure_after_claim(
                                &upload_id,
                                &claim_token,
                                error,
                                &mut claim_guard,
                            )
                            .await);
                    }
                },
                Ok(None) => None,
                Err(error) => {
                    return Err(self
                        .multipart_failure_after_claim(
                            &upload_id,
                            &claim_token,
                            error,
                            &mut claim_guard,
                        )
                        .await);
                }
            }
        } else {
            None
        };
        if replica_expiry.is_some() || ttl_request.is_some() {
            assembled_user_metadata.retain(|(name, _)| name != "object-expires");
        }
        let seed_now = self.clock.now();
        let seed_expire_at = replica_expiry.or(match ttl_request {
            Some((object_ttl::TtlSpec::Absolute { at }, _)) => Some(at),
            _ => None,
        });
        let metadata_seed = ObjectMetadataSeed {
            bucket: bucket.name.clone(),
            key: key.clone(),
            version_id: version_id.clone(),
            etag: Some(etag.clone()),
            row_id: row_id.clone(),
            is_delete_marker: false,
            multipart_parts: Some(
                refs.iter()
                    .map(|part| MultipartPartRecord {
                        part_number: part.part_number,
                        size: part.size,
                    })
                    .collect(),
            ),
            content_type: session.content_type.clone(),
            content_encoding: session
                .replica_intent
                .as_ref()
                .and_then(|intent| intent.content_encoding.clone()),
            cache_control: session
                .replica_intent
                .as_ref()
                .and_then(|intent| intent.cache_control.clone()),
            content_disposition: session.content_disposition.clone(),
            content_language: session
                .replica_intent
                .as_ref()
                .and_then(|intent| intent.content_language.clone()),
            expires: session
                .replica_intent
                .as_ref()
                .and_then(|intent| intent.expires.clone()),
            expire_at: seed_expire_at,
            storage_class: StorageClass::Standard,
            owner_id: bucket.owner_id.clone(),
            user_metadata: assembled_user_metadata.clone(),
            acl: (bucket.ownership_mode != OwnershipMode::BucketOwnerEnforced)
                .then(|| session.intended_acl.clone())
                .flatten(),
            stored_checksums,
            checksums: seed_checksums,
            sse_descriptor: sse_descriptor.clone(),
            created_at: seed_now,
            updated_at: seed_now,
            tags: session.initial_tags.clone(),
            lock_intent: session.lock_intent,
        };
        let opts = StageOptions {
            compression: bucket.compression,
            extra_checksums: assemble_checksums,
            size_ceiling: self.max_object_size,
            // `assemble` preallocates from the sum of the parts' sizes itself.
            content_length: None,
            content_type: session.content_type.clone(),
            encryption: sse_dek,
            metadata_seed: Some(metadata_seed),
        };
        // The completion claim owns the session while assembly reads its part files. Abort can only
        // remove `active`, so it cannot delete these bytes after the active->completing transition.
        // A genuine assembly failure releases the claim through the writer before returning, making
        // the upload retryable without ever resurrecting a terminal session.
        let staged = match self.blob.assemble(creation, &refs, opts).await {
            Ok(s) => s,
            Err(e) => {
                let error = self
                    .multipart_failure_after_claim(
                        &upload_id,
                        &claim_token,
                        e.into(),
                        &mut claim_guard,
                    )
                    .await;
                return Err(error);
            }
        };

        // Resolve the object-level checksum to store. A FULL_OBJECT plan takes the whole-object digest
        // just recomputed by `assemble`, verifying any client-supplied expected value (BadDigest on
        // mismatch, deleting the assembled blob first so a rejected completion leaves no orphan).
        let mut object_checksums = match checksum_plan {
            ChecksumPlan::None => Vec::new(),
            ChecksumPlan::Composite(value) => vec![value],
            ChecksumPlan::FullObject { algo, expected } => {
                match staged.checksums.iter().find(|c| c.algorithm == algo) {
                    Some(cv) => {
                        if expected.is_some_and(|e| e != cv.value) {
                            return Err(self
                                .multipart_failure_after_claim(
                                    &upload_id,
                                    &claim_token,
                                    Error::BadDigest,
                                    &mut claim_guard,
                                )
                                .await);
                        }
                        vec![cv.clone()]
                    }
                    None => Vec::new(),
                }
            }
        };

        if let Some(intent) = &session.replica_intent {
            if intent
                .checksums
                .iter()
                .any(|expected| !staged.checksums.contains(expected))
            {
                return Err(self
                    .multipart_failure_after_claim(
                        &upload_id,
                        &claim_token,
                        Error::BadDigest,
                        &mut claim_guard,
                    )
                    .await);
            }
            object_checksums.clone_from(&intent.checksums);
        }
        // STO-09: retention and TTL start when the version is ready to commit, after assembly and
        // validation — time spent assembling must not shorten a relative TTL or bucket default.
        let now = self.clock.now();
        let expire_at = match (replica_expiry, ttl_request) {
            (Some(expires), _) => Some(expires),
            (None, Some((spec, max_ttl_secs))) => match spec.resolve(now, max_ttl_secs) {
                Ok(expires) => Some(expires),
                Err(error) => {
                    return Err(self
                        .multipart_failure_after_claim(
                            &upload_id,
                            &claim_token,
                            error,
                            &mut claim_guard,
                        )
                        .await);
                }
            },
            (None, None) => None,
        };
        let row = ObjectVersionRow {
            id: row_id,
            bucket: bucket.name.clone(),
            key: key.clone(),
            version_id: version_id.clone(),
            is_latest: true,
            is_delete_marker: false,
            size_logical: staged.size_logical,
            size_physical: staged.size_physical,
            etag: etag.clone(),
            content_type: session.content_type.clone(),
            content_encoding: session
                .replica_intent
                .as_ref()
                .and_then(|intent| intent.content_encoding.clone()),
            cache_control: session
                .replica_intent
                .as_ref()
                .and_then(|intent| intent.cache_control.clone()),
            content_disposition: session.content_disposition.clone(),
            content_language: session
                .replica_intent
                .as_ref()
                .and_then(|intent| intent.content_language.clone()),
            expires: session
                .replica_intent
                .as_ref()
                .and_then(|intent| intent.expires.clone()),
            expire_at,
            storage_path: Some(staged.storage_path.clone()),
            compression: staged.compression.clone(),
            storage_class: StorageClass::Standard,
            cold_locator: None,
            owner_id: bucket.owner_id.clone(),
            user_metadata: assembled_user_metadata.clone(),
            acl: (bucket.ownership_mode != OwnershipMode::BucketOwnerEnforced)
                .then(|| session.intended_acl.clone())
                .flatten(),
            checksums: object_checksums.clone(),
            sse_descriptor: sse_descriptor.clone(),
            replication_status: is_replica.then_some(cairn_types::meta::ReplicationStatus::Replica),
            internal_blake3: Some(staged.internal_blake3.clone()),
            internal_sha256: None,
            replicated_at: None,
            created_at: now,
            updated_at: now,
            multipart_parts: Some(
                refs.iter()
                    .map(|part| MultipartPartRecord {
                        part_number: part.part_number,
                        size: part.size,
                    })
                    .collect(),
            ),
        };
        let resolved_lock_intent = match self
            .resolved_lock_intent_for_commit(&bucket.name, session.lock_intent, now)
            .await
        {
            Ok(intent) => intent,
            Err(error) => {
                return Err(self
                    .multipart_failure_after_claim(
                        &upload_id,
                        &claim_token,
                        error,
                        &mut claim_guard,
                    )
                    .await);
            }
        };
        let committed_record = match Self::committed_metadata_record(
            &row,
            &session.initial_tags,
            resolved_lock_intent,
        ) {
            Ok(record) => record,
            Err(error) => {
                return Err(self
                    .multipart_failure_after_claim(
                        &upload_id,
                        &claim_token,
                        error,
                        &mut claim_guard,
                    )
                    .await);
            }
        };

        // Replica completion never consults destination replication configuration or enqueues
        // another hop. The pinned tags and Object Lock intent still commit through the Writer.
        let replication = if is_replica {
            Ok(Vec::new())
        } else {
            self.replication_outbox(
                bucket,
                &key,
                &version_id,
                ReplicationOp::ObjectCreate,
                &session.initial_tags,
            )
            .await
        };
        let replication = match replication {
            Ok(entries) => entries,
            Err(error) => {
                return Err(self
                    .multipart_failure_after_claim(
                        &upload_id,
                        &claim_token,
                        error,
                        &mut claim_guard,
                    )
                    .await);
            }
        };
        let enqueued_repl = !replication.is_empty();
        // The completed object publishes synchronously; order it behind any acknowledged write to
        // the same key that has not folded yet.
        let _overlay_stripe = match &self.overlay {
            Some(overlay) => {
                let stripe = overlay.stripe(&bucket.name, &key).await;
                if let Err(error) = overlay.wait_key(bucket, &key).await {
                    return Err(self
                        .multipart_failure_after_claim(
                            &upload_id,
                            &claim_token,
                            Error::Internal(error.to_string()),
                            &mut claim_guard,
                        )
                        .await);
                }
                Some(stripe)
            }
            None => None,
        };
        let complete_activity = self.activity_entry(
            "CompleteMultipartUpload",
            bucket.name.as_str(),
            Some(key.as_str()),
            Some(staged.size_logical),
            Some(etag.as_str()),
            req.principal.as_ref(),
            now,
        );
        let notification_config = self.load_notification_config(&bucket.name).await;
        let complete_webhooks = self.event_webhooks(
            notification_config.as_ref(),
            &bucket.name,
            &key,
            &version_id,
            EventKind::ObjectCreatedCompleteMultipartUpload,
            Some(staged.size_logical),
            Some(etag.as_str()),
            now,
        );
        match self
            .meta
            .submit(claim_guard.publication(
                Mutation::CompleteMultipart {
                    upload_id: upload_id.clone(),
                    claim_token: claim_token.clone(),
                    row: Box::new(row),
                    precondition: Precondition::default(),
                    replication,
                },
                staged.index_spool,
                Some(Box::new(complete_activity)),
                complete_webhooks,
            ))
            .await
        {
            Ok(MutationOutcome::MultipartTerminal(MultipartTerminalOutcome::Completed {
                ..
            })) => {
                // The writer consumed the session: ownership is terminal before any best-effort
                // cleanup/event/audit await below, so cancellation there must not resurrect it.
                // Disarm cleanup, then finalize committed metadata before ACK; failure returns no
                // ACK but preserves the live row and staged sidecar (STO-03).
                let (plan, lease) = match claim_guard.take_finalization() {
                    Ok(finalization) => finalization,
                    Err(error) => return Err(Error::Internal(error.to_string())),
                };
                if let Err(error) = self
                    .finalize_published_object_metadata(&plan, &committed_record, lease)
                    .await
                {
                    return Err(Error::Internal(format!(
                        "object metadata finalization failed after publication: {error}"
                    )));
                }
                // Event-driven drain: wake the replication worker now rather than next heartbeat.
                if enqueued_repl {
                    self.pulse_replication();
                }
                // Completion activity and event notifications were co-committed in the
                // publication savepoint.
                let location = format!("/{}/{}", bucket.name.as_str(), key.as_str());
                // The object-level checksum (if any) rides both the result body and the response
                // headers, with the type derived from the value (COMPOSITE = the `-N` suffix).
                let object_checksum = object_checksums.first();
                let checksum_type = object_checksum.map(|c| checksum_type_str(&c.value));
                let body = cairn_xml::complete_multipart_result(
                    &location,
                    bucket.name.as_str(),
                    key.as_str(),
                    &etag,
                    object_checksum,
                    checksum_type,
                );
                let mut resp = S3Response::xml(StatusCode::OK, body)
                    .with_header("x-amz-request-id", &req.request_id);
                resp = append_checksum_headers(resp, &object_checksums);
                if versioned {
                    resp = resp.with_header("x-amz-version-id", version_id.as_str());
                }
                resp = with_sse_headers(resp, sse_descriptor.as_deref());
                if let Some(expires) = expire_at {
                    resp = resp.with_header(
                        "x-amz-meta-object-expires",
                        cairn_xml::format_iso8601(expires),
                    );
                }
                if let Some(value) = self
                    .lifecycle_expiration_header(
                        &bucket.name,
                        &key,
                        &version_id,
                        staged.size_logical,
                        now,
                    )
                    .await
                {
                    resp = resp.with_header("x-amz-expiration", value);
                }
                Ok(resp)
            }
            Ok(
                MutationOutcome::MultipartTerminal(MultipartTerminalOutcome::NotOwner)
                | MutationOutcome::StoragePublicationNotApplied,
            ) => {
                let _ = claim_guard.enqueue_recovery();
                Err(Error::NoSuchUpload)
            }
            Ok(_) => Err(self
                .multipart_failure_after_claim(
                    &upload_id,
                    &claim_token,
                    Error::Internal("unexpected completion outcome".to_owned()),
                    &mut claim_guard,
                )
                .await),
            Err(e) => {
                let error = map_object_commit_error(e, session.lock_intent, now);
                Err(self
                    .multipart_failure_after_claim(
                        &upload_id,
                        &claim_token,
                        error,
                        &mut claim_guard,
                    )
                    .await)
            }
        }
    }

    async fn abort_multipart(
        &self,
        req: &S3Request,
        preloaded: Option<MultipartSession>,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        let key = req.key.clone().expect("key present");
        let upload_id = UploadId::from_string(req.query("uploadId").unwrap_or_default().to_owned());
        // Scope-check before the destructive submit. The writer then removes only an `active`
        // session: once Complete owns `completing`, Abort loses atomically and must not reclaim the
        // part bytes that completion is reading.
        self.scoped_multipart(&upload_id, &bucket.name, &key, preloaded)?;
        match self
            .meta
            .submit(Mutation::AbortMultipart(upload_id.clone()))
            .await?
        {
            MutationOutcome::MultipartTerminal(MultipartTerminalOutcome::Aborted) => {
                Ok(S3Response::status(StatusCode::NO_CONTENT)
                    .with_header("x-amz-request-id", &req.request_id))
            }
            MutationOutcome::MultipartTerminal(MultipartTerminalOutcome::NotOwner) => {
                Err(Error::NoSuchUpload)
            }
            _ => Err(Error::Internal(
                "unexpected multipart abort outcome".to_owned(),
            )),
        }
    }

    async fn list_parts(
        &self,
        req: &S3Request,
        preloaded: Option<MultipartSession>,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        let key = req.key.clone().expect("key present");
        let upload_id = UploadId::from_string(req.query("uploadId").unwrap_or_default().to_owned());
        // Existence alone is not enough: the response renders the parts of whatever session the id
        // names, so an unscoped id leaks another key's part numbers, sizes and ETags (= per-part
        // content MD5s) under the caller's own path.
        self.scoped_multipart(&upload_id, &bucket.name, &key, preloaded)?;
        let marker: u16 = match req.query("part-number-marker") {
            None | Some("") => 0,
            Some(raw) => raw.parse::<u16>().map_err(|_| {
                Error::InvalidArgument(
                    "part-number-marker must be a non-negative integer".to_owned(),
                )
            })?,
        };
        // `max-parts` is the same page-size parameter as `max-keys`/`max-uploads`, only spelled
        // differently, so it gets the same strict parse: a non-integer is a 400, not a silent
        // 1000-part page.
        let max = page_size(req, "max-parts")?;
        // `max-parts=0` short-circuits against an empty page — see `list_objects`. Without it the
        // store's `LIMIT 0+1` probe marks the page truncated while the page itself is emptied, so
        // the response is "truncated" with no NextPartNumberMarker and the client can never advance.
        let page = if max == 0 {
            ListPage::default()
        } else {
            self.meta.list_parts(&upload_id, marker, max).await?
        };
        let body = cairn_xml::list_parts_result(
            bucket.name.as_str(),
            key.as_str(),
            upload_id.as_str(),
            &page,
            &bucket.owner_id.0,
            marker,
            max,
        );
        Ok(S3Response::xml(StatusCode::OK, body).with_header("x-amz-request-id", &req.request_id))
    }

    async fn list_multipart_uploads(&self, req: &S3Request) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        // PR-12: a non-empty upload-listing delimiter is not implemented; reject it explicitly
        // rather than silently ignoring the grouping request.
        if req.query("delimiter").is_some_and(|d| !d.is_empty()) {
            return Err(Error::NotImplemented);
        }
        let prefix = req.query("prefix").map(str::to_owned);
        // We advertise NextKeyMarker/NextUploadIdMarker on a truncated page, so we MUST honour both
        // on the way back in — ignoring them re-serves page 1 and a paginating client (rclone's
        // multipart cleanup) never terminates. Markers are opaque strings: an unparseable one is
        // not an error to S3, and validating it would silently degrade to "no marker" = page 1
        // again (audit 2026-07).
        let key_marker = req
            .query("key-marker")
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        // S3 ignores an upload-id-marker that is not paired with the key it belongs to; this
        // mirrors ListQuery's "ignored unless `cursor` is set" contract.
        let upload_id_marker = key_marker.as_ref().and_then(|_| {
            req.query("upload-id-marker")
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        });
        // `max-uploads` is the same page-size parameter as `max-keys`, only spelled differently, so
        // it gets the same strict parse: a non-integer is a 400, not a silent 1000-upload page.
        let max = page_size(req, "max-uploads")?;
        let encoding = encoding_type(req)?;
        let query = ListQuery {
            prefix: prefix.clone(),
            cursor: key_marker.clone(),
            version_id_marker: upload_id_marker.clone(),
            limit: max,
            ..Default::default()
        };
        // `max-uploads=0` short-circuits against an empty page — see `list_objects`.
        let page = if max == 0 {
            ListPage::default()
        } else {
            self.meta
                .list_multipart_uploads(&bucket.name, &query)
                .await?
        };
        let body = cairn_xml::list_multipart_uploads_result(
            bucket.name.as_str(),
            prefix.as_deref(),
            None,
            &page,
            key_marker.as_deref(),
            upload_id_marker.as_deref(),
            max,
            encoding,
        );
        Ok(S3Response::xml(StatusCode::OK, body).with_header("x-amz-request-id", &req.request_id))
    }

    // --- copy & bulk delete ---

    async fn copy_object(
        &self,
        req: &S3Request,
        dest_bucket: &Bucket,
        _dest_snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<S3Response> {
        let dest_key = req.key.clone().expect("key present");
        let intent_validation_now = self.clock.now();
        let lock_intent = self
            .explicit_object_lock_intent(req, &dest_bucket.name, intent_validation_now)
            .await?;
        let raw_source = req.header("x-amz-copy-source").unwrap_or_default();
        let (src_bucket_s, src_key_s, src_version) = parse_copy_source(raw_source)
            .ok_or_else(|| Error::InvalidArgument("bad copy source".to_owned()))?;
        let src_bucket = BucketName::parse(&src_bucket_s)?;
        let src_key = ObjectKey::parse(&src_key_s)?;
        // A copy source that names an explicit versionId requires s3:GetObjectVersion; otherwise
        // s3:GetObject. Capture this before `src_version` is consumed below.
        let src_versioned = src_version.is_some();

        // Authorize the SOURCE read BEFORE resolving the source version or evaluating any
        // `x-amz-copy-source-if-*` precondition: a copy reads the source object's bytes, so the
        // requester must hold s3:GetObject(Version) on the SOURCE, evaluated against the source
        // bucket's policy / ownership / ACLs (not the destination's). Ordering the authorize FIRST is
        // also what keeps an unauthorized requester from learning the source object's existence, ETag,
        // or last-modified: resolving the version (NoSuchKey vs found) or checking a precondition
        // (412 vs 403) BEFORE denying leaks that metadata cross-tenant — a copy/UploadPartCopy oracle
        // over another tenant's keyspace (Phase-4 audit). Version-scoped conditions use the REQUEST's
        // versionId (exactly as `object_op` authorizes the destination), so no pre-authorization
        // metadata read is required.
        // PR-11: a missing source bucket returns the same AccessDenied as an existing bucket the
        // requester lacks GetObject on, so copy cannot serve as a bucket-name existence oracle.
        let src_bucket_obj = self
            .meta
            .get_bucket(&src_bucket)
            .await?
            .ok_or(Error::AccessDenied)?;
        let src_action = if src_versioned {
            Action::GetObjectVersion
        } else {
            Action::GetObject
        };
        let req_src_version = src_version
            .as_ref()
            .map(|v| VersionId::from_string(v.clone()));
        let src_snapshot = self
            .authorize(
                req,
                &src_bucket_obj,
                src_action,
                Resource::Object {
                    bucket: src_bucket.clone(),
                    key: src_key.clone(),
                },
                req_src_version.as_ref(),
            )
            .await?;
        // Authorized: now the requester may learn the source object's existence / ETag / mtime.
        // Act on the exact snapshot authorization evaluated when it consulted object state (or the
        // overlay-aware lookup when it did not).
        let src_row = if let Some(row) = authorized_snapshot_row(&src_snapshot, src_versioned)? {
            row.clone()
        } else {
            self.lookup_version(&src_bucket_obj, &src_key, req_src_version.as_ref())
                .await?
                .ok_or(if src_versioned {
                    Error::NoSuchVersion
                } else {
                    Error::NoSuchKey
                })?
        };
        if src_row.is_delete_marker {
            return Err(Error::NoSuchKey);
        }
        let archive = readable_archive(&src_row, self.clock.now())?;
        // Evaluate any x-amz-copy-source-if-* preconditions against the source version (21.6).
        check_copy_source_conditions(req, &src_row)?;
        if self.object_is_expired(&src_row) {
            return Err(if src_versioned {
                Error::NoSuchVersion
            } else {
                Error::NoSuchKey
            });
        }
        let path = src_row.storage_path.as_ref().ok_or(Error::NoSuchKey)?;
        // `x-amz-metadata-directive` (ARCH 21.6): COPY (the default) carries the SOURCE's system
        // headers and user metadata onto the destination verbatim; REPLACE takes them from THIS
        // request and drops the source's. Any other value is a client error — silently treating a
        // typo'd directive as COPY hides a metadata replace the caller believes succeeded.
        let replace = match req.header("x-amz-metadata-directive") {
            None => false,
            Some(d) if d.eq_ignore_ascii_case("COPY") => false,
            Some(d) if d.eq_ignore_ascii_case("REPLACE") => true,
            Some(d) => {
                return Err(Error::InvalidArgument(format!(
                    "invalid x-amz-metadata-directive: {d}"
                )));
            }
        };
        // Parse an explicit destination TTL before staging, and decide whether a COPY directive
        // carries the source version's absolute deadline. Only a destination bucket that has opted
        // in carries it: the extension is bucket-scoped, not object metadata, and both the sidecar
        // and the row must agree that no TTL applies when the destination has no TTL config.
        let ttl_request = self.object_ttl_for_write(&dest_bucket.name, req).await?;
        let dest_ttl_config = if ttl_request.is_none() && !replace && src_row.expire_at.is_some() {
            self.object_ttl_config(&dest_bucket.name).await?
        } else {
            None
        };
        let carry_source_ttl = dest_ttl_config.is_some();
        let resolved_ttl = match ttl_request {
            Some((spec, max_ttl_secs)) => Some(spec.resolve(intent_validation_now, max_ttl_secs)?),
            None if carry_source_ttl => src_row.expire_at,
            None => None,
        };
        // `x-amz-tagging-directive` is independent of the metadata directive (AWS semantics): COPY
        // (default) carries the SOURCE version's tag set; REPLACE takes the inline `x-amz-tagging`.
        let tag_replace = match req.header("x-amz-tagging-directive") {
            None => false,
            Some(d) if d.eq_ignore_ascii_case("COPY") => false,
            Some(d) if d.eq_ignore_ascii_case("REPLACE") => true,
            Some(d) => {
                return Err(Error::InvalidArgument(format!(
                    "invalid x-amz-tagging-directive: {d}"
                )));
            }
        };
        let dest_tags = if tag_replace {
            let t = parse_tagging_header(req.header("x-amz-tagging"));
            // Reject a bad inline tag set before a blob is staged, exactly as `put_object` does,
            // so `InvalidTag` never leaves an orphaned staged blob (ARCH 17.1).
            cairn_xml::validate_tags(&t, cairn_xml::MAX_TAGS_OBJECT)?;
            t
        } else {
            // COPY: the destination inherits the source version's stored tags (including tags
            // carried by a pending overlay row).
            self.object_tags_for_resolved(&src_bucket_obj, &src_key, &src_row)
                .await?
        };
        let content_type = if replace {
            req.header("content-type")
                .unwrap_or("application/octet-stream")
                .to_owned()
        } else {
            src_row.content_type.clone()
        };
        let mut user_meta = if replace {
            user_metadata(req)
        } else {
            src_row.user_metadata.clone()
        };
        if ttl_request.is_some() {
            user_meta.retain(|(name, _)| name != "object-expires");
        }

        // An SSE-encrypted source is decrypted transparently via its unwrapped DEK (ARCH 27).
        let handle = self
            .open_object_payload(&src_bucket_obj, &src_row, path, archive.as_ref(), None)
            .await?;
        // Re-tag the blob read errors as body errors so the source can feed `stage`.
        let src_stream: cairn_types::BodyStream =
            {
                use futures_util::StreamExt;
                Box::pin(handle.body.map(|r| {
                    r.map_err(|e| cairn_types::error::BodyError::Transport(e.to_string()))
                }))
            };
        // Resolve the DESTINATION's encryption independently of the source (a copy re-encrypts under
        // a fresh DEK): an explicit `x-amz-server-side-encryption` header on the copy request, else
        // the dest bucket's default, else transparent at-rest, else plaintext (ARCH 27).
        let requested = requested_sse(req)?;
        let dest_plan = self
            .resolve_object_encryption(&dest_bucket.name, requested)
            .await?;
        // A copy is an object-create path, so the DESTINATION bucket's mandatory-SSE contract applies
        // exactly as for a plain PUT — a header-less copy must not store the destination plaintext in
        // a bucket the operator mandated must be encrypted (Phase-2 security audit). A copy is never an
        // inbound replica (replicas arrive as marked plain PUTs).
        let dest_plan = self
            .enforce_mandatory_sse(&dest_bucket.name, dest_plan, false)
            .await?;
        // Capture the SSE descriptor to echo on the copy response BEFORE it is moved into the
        // mutation below — a copy whose destination is SseS3/Kms (explicit header or bucket default)
        // must advertise it, exactly as PUT does. `AtRest` advertises nothing.
        let dest_sse_descriptor = dest_plan.descriptor_json.clone();
        let versioned = dest_bucket.versioning == VersioningState::Enabled;
        let version_id = if versioned {
            VersionId::generate()
        } else {
            VersionId::null()
        };
        let row_id = uuid::Uuid::now_v7().simple().to_string();
        // The five optional system response headers (ARCH 13.4) follow the metadata directive too:
        // under COPY they are the source version's stored values, under REPLACE this request's.
        // They were hard-coded `None` before audit 2026-07, so every copy silently lost them.
        let sys = |name: &str, src: &Option<String>| -> Option<String> {
            if replace {
                req.header(name).map(str::to_owned)
            } else {
                src.clone()
            }
        };
        // `content-encoding` needs the same normalizer the PUT path uses: under REPLACE the header
        // may carry the `aws-chunked` TRANSFER coding, which describes how this request's body was
        // framed on the wire and is not a property of the stored object. Storing it makes every
        // later GET advertise a coding the response does not use.
        let content_encoding = if replace {
            stored_content_encoding(req)
        } else {
            src_row.content_encoding.clone()
        };
        let seed_expire_at = resolved_ttl;
        let metadata_seed = ObjectMetadataSeed {
            bucket: dest_bucket.name.clone(),
            key: dest_key.clone(),
            version_id: version_id.clone(),
            etag: None,
            row_id: row_id.clone(),
            is_delete_marker: false,
            multipart_parts: None,
            content_type: content_type.clone(),
            content_encoding: content_encoding.clone(),
            cache_control: sys("cache-control", &src_row.cache_control),
            content_disposition: sys("content-disposition", &src_row.content_disposition),
            content_language: sys("content-language", &src_row.content_language),
            expires: sys("expires", &src_row.expires),
            expire_at: seed_expire_at,
            storage_class: StorageClass::Standard,
            owner_id: dest_bucket.owner_id.clone(),
            user_metadata: user_meta.clone(),
            acl: None,
            stored_checksums: ChecksumSet::none(),
            checksums: None,
            sse_descriptor: dest_sse_descriptor.clone(),
            created_at: intent_validation_now,
            updated_at: intent_validation_now,
            tags: dest_tags.clone(),
            lock_intent,
        };
        let opts = StageOptions {
            compression: dest_bucket.compression,
            extra_checksums: ChecksumSet::none(),
            size_ceiling: self.max_object_size,
            content_type: content_type.clone(),
            encryption: dest_plan.dek,
            // The source object's plaintext size is known, so preallocate the destination blob.
            content_length: Some(src_row.size_logical),
            metadata_seed: Some(metadata_seed),
        };
        let (creation, mut write_guard) = self
            .plan_object_storage(
                dest_bucket,
                StorageWriteTarget::Object {
                    key: dest_key.clone(),
                    version_id: version_id.clone(),
                    row_id: row_id.clone(),
                },
            )
            .await?;
        let staged = self.blob.stage(creation, src_stream, opts).await?;
        let dest_key_for_event = dest_key.clone();
        // A copy publishes synchronously while an acknowledged write to the same destination may
        // still be folding. Take the key's stripe and wait for that row before finalizing metadata,
        // so the older folded row can never land after this newer one.
        let overlay_stripe = match &self.overlay {
            Some(overlay) => {
                let stripe = overlay.stripe(&dest_bucket.name, &dest_key_for_event).await;
                if let Err(error) = overlay.wait_key(dest_bucket, &dest_key_for_event).await {
                    drop(stripe);
                    return Err(self
                        .abandon_object_error(&mut write_guard, Error::Internal(error.to_string()))
                        .await);
                }
                Some(stripe)
            }
            None => None,
        };
        let now = self.clock.now();
        let expire_at = resolved_ttl;
        if let Some(deadline) = expire_at
            && deadline <= now
        {
            drop(overlay_stripe);
            return Err(self
                .abandon_object_error(
                    &mut write_guard,
                    if ttl_request.is_none() {
                        Error::NoSuchKey
                    } else {
                        Error::InvalidArgument("object TTL must be in the future".to_owned())
                    },
                )
                .await);
        }
        let final_row_id = uuid::Uuid::now_v7().simple().to_string();
        if let Err(error) = write_guard.set_object_row_id(&final_row_id) {
            drop(overlay_stripe);
            return Err(self.abandon_object_error(&mut write_guard, error).await);
        }
        let row = ObjectVersionRow {
            id: final_row_id,
            bucket: dest_bucket.name.clone(),
            key: dest_key,
            version_id: version_id.clone(),
            is_latest: true,
            is_delete_marker: false,
            size_logical: staged.size_logical,
            size_physical: staged.size_physical,
            etag: staged.etag.clone(),
            content_type,
            content_encoding,
            cache_control: sys("cache-control", &src_row.cache_control),
            content_disposition: sys("content-disposition", &src_row.content_disposition),
            content_language: sys("content-language", &src_row.content_language),
            expires: sys("expires", &src_row.expires),
            expire_at,
            storage_path: Some(staged.storage_path.clone()),
            compression: staged.compression.clone(),
            storage_class: StorageClass::Standard,
            cold_locator: None,
            owner_id: dest_bucket.owner_id.clone(),
            user_metadata: user_meta,
            acl: None,
            checksums: staged.checksums.clone(),
            // The copy destination's own encryption descriptor (a fresh DEK per the resolver above);
            // `None` when the plan resolved to plaintext.
            sse_descriptor: dest_sse_descriptor.clone(),
            replication_status: None,
            internal_blake3: Some(staged.internal_blake3.clone()),
            internal_sha256: None,
            replicated_at: None,
            created_at: now,
            updated_at: now,
            multipart_parts: None,
        };
        let resolved_lock_intent = match self
            .resolved_lock_intent_for_commit(&dest_bucket.name, lock_intent, now)
            .await
        {
            Ok(intent) => intent,
            Err(error) => {
                drop(overlay_stripe);
                return Err(self.abandon_object_error(&mut write_guard, error).await);
            }
        };
        let committed_record =
            match Self::committed_metadata_record(&row, &dest_tags, resolved_lock_intent) {
                Ok(record) => record,
                Err(error) => {
                    drop(overlay_stripe);
                    return Err(self.abandon_object_error(&mut write_guard, error).await);
                }
            };
        // A server-side copy writes a brand-new object version on the destination, so it enqueues
        // replication like a PUT (ARCH 20.2). A copy is never itself an inbound replica (replicas
        // arrive as plain PUTs), so no replica gate is needed. Tag-filtered rules match against the
        // EFFECTIVE destination tag set — the source version's tags under the COPY directive, the
        // inline `x-amz-tagging` under REPLACE; prefix rules match regardless.
        let replication = self
            .replication_outbox(
                dest_bucket,
                &dest_key_for_event,
                &version_id,
                ReplicationOp::ObjectCreate,
                &dest_tags,
            )
            .await;
        let replication = match replication {
            Ok(entries) => entries,
            Err(error) => {
                drop(overlay_stripe);
                return Err(self.abandon_object_error(&mut write_guard, error).await);
            }
        };
        let enqueued_repl = !replication.is_empty();
        let copy_activity = self.activity_entry(
            "CopyObject",
            dest_bucket.name.as_str(),
            Some(dest_key_for_event.as_str()),
            Some(staged.size_logical),
            Some(staged.etag.as_str()),
            req.principal.as_ref(),
            now,
        );
        let notification_config = self.load_notification_config(&dest_bucket.name).await;
        let copy_webhooks = self.event_webhooks(
            notification_config.as_ref(),
            &dest_bucket.name,
            &dest_key_for_event,
            &version_id,
            EventKind::ObjectCreatedCopy,
            Some(staged.size_logical),
            Some(staged.etag.as_str()),
            now,
        );
        let publication = self
            .meta
            .submit(write_guard.planned_publication(
                Mutation::PutObjectVersion {
                    row: Box::new(row),
                    precondition: Precondition::default(),
                    initial_state: InitialObjectState {
                        tags: dest_tags,
                        lock_intent: resolved_lock_intent,
                    },
                    replication,
                },
                staged.index_spool,
                Some(Box::new(copy_activity)),
                copy_webhooks,
                false,
            ))
            .await;
        drop(overlay_stripe);
        match publication {
            Ok(MutationOutcome::Put { .. }) => {
                // The exact destination row now owns the staged path. Disarm cleanup immediately,
                // then finalize committed metadata before ACK; a finalization failure returns no
                // ACK but never abandons the live row/file (STO-03).
                let (plan, lease) = match write_guard.take_finalization() {
                    Ok(finalization) => finalization,
                    Err(error) => return Err(Error::Internal(error.to_string())),
                };
                if let Err(error) = self
                    .finalize_published_object_metadata(&plan, &committed_record, lease)
                    .await
                {
                    return Err(Error::Internal(format!(
                        "object metadata finalization failed after publication: {error}"
                    )));
                }
                // Event-driven drain: wake the replication worker now rather than next heartbeat.
                if enqueued_repl {
                    self.pulse_replication();
                }
                // The destination activity and ObjectCreated:Copy webhook entries were
                // co-committed inside the publication savepoint.
                let body = cairn_xml::copy_object_result(&staged.etag, now);
                let mut resp = S3Response::xml(StatusCode::OK, body)
                    .with_header("x-amz-request-id", &req.request_id);
                resp = with_sse_headers(resp, dest_sse_descriptor.as_deref());
                if versioned {
                    resp = resp.with_header("x-amz-version-id", version_id.as_str());
                }
                if let Some(expires) = expire_at {
                    resp = resp.with_header(
                        "x-amz-meta-object-expires",
                        cairn_xml::format_iso8601(expires),
                    );
                }
                if let Some(value) = self
                    .lifecycle_expiration_header(
                        &dest_bucket.name,
                        &dest_key_for_event,
                        &version_id,
                        staged.size_logical,
                        now,
                    )
                    .await
                {
                    resp = resp.with_header("x-amz-expiration", value);
                }
                Ok(resp)
            }
            // Surface the commit's TRUE error (PreconditionFailed, InsufficientStorage, ...) rather
            // than collapsing every failure to Internal(500) (Medium #7).
            Ok(_) => {
                let error = Error::Internal("unexpected copy outcome".to_owned());
                Err(self.abandon_object_error(&mut write_guard, error).await)
            }
            Err(e) => {
                let error = map_object_commit_error(e, lock_intent, now);
                Err(self.abandon_object_error(&mut write_guard, error).await)
            }
        }
    }

    async fn delete_objects(
        &self,
        req: &S3Request,
        body: cairn_types::BodyStream,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        let xml = drain_verified_body(req, body, 8 * 1024 * 1024).await?;
        let (quiet, keys) = cairn_xml::parse_delete(&xml)?;
        // S3 caps a multi-object delete at 1000 keys per request (ARCH 21.5); reject a larger
        // batch as a malformed request rather than processing it partially.
        if keys.len() > 1000 {
            return Err(Error::MalformedXml);
        }
        // Total keys attempted, captured before `keys` is consumed into the per-group fan-out below.
        // Each key yields exactly one outcome (a success or an `out.error`), so the number
        // successfully deleted is `total_keys - errors.len()` — accurate even in `quiet` mode, where
        // the per-key `deleted` list is intentionally left empty.
        let total_keys = keys.len();
        let now = self.clock.now();

        // DeleteObjects is always the ordinary S3 bulk operation. The replication sink never uses
        // it, and each key below authorizes as DeleteObject/DeleteObjectVersion. Consequently a
        // replica marker on this request must have no dispatch effect: allowing an administrator
        // header to suppress the outbox would bypass explicit ReplicateDelete denies. Inbound
        // delete-marker propagation uses the single-object DELETE path, whose centrally selected
        // ReplicateDelete action is carried into dispatch.

        // Each result entry is (key, version_id, is_delete_marker, delete_marker_version_id) so the
        // response can surface `<DeleteMarker>`/`<DeleteMarkerVersionId>` for a marker insert.
        //
        // DISTINCT keys are independent DeleteObject/DeleteObjectVersion decisions (Medium #7), so run
        // them CONCURRENTLY (bounded): the single group-committing writer then batches the independent
        // per-key mutations into far fewer fsync barriers than one awaited commit per key — the
        // delete-heavy path that lost ~3x to MinIO's parallel unlinks. But a DUPLICATE key (the same
        // key listed more than once in one request — permitted by the API and processed idempotently
        // by other implementations) must NOT run concurrently with itself. Suspended-versioning
        // bare-key deletes all target the same null-version row; serializing duplicate entries keeps
        // their S3 ordering deterministic and prevents same-row races even though replacement is now
        // one atomic Writer mutation. So entries are grouped by bare key: each group's own entries
        // are awaited SEQUENTIALLY, while distinct keys' groups still run concurrently. Results are
        // reordered back to the original request order afterward (grouping/concurrency reorders
        // completion, not the response), so `<Deleted>`/`<Error>` still matches the request's key
        // order.
        use futures_util::StreamExt as _;
        struct KeyOutcome {
            deleted: Option<(String, Option<String>, bool, Option<String>)>,
            error: Option<(String, String, String)>,
            repl_enqueued: bool,
            webhooks: Vec<WebhookEntry>,
        }
        // Share one resolution across marker entries, but keep permanent version deletes
        // independent of replication availability. Each key still authorizes before exposing errors.
        let replication_config = if bucket.versioning == VersioningState::Enabled
            && keys.iter().any(|(_, version)| version.is_none())
        {
            self.replication_config(&bucket).await
        } else {
            Ok(None)
        };
        // Read the notification config once for the whole batch and accumulate all matching
        // webhook entries into one outbox mutation instead of up to 1,000 submits.
        let notification_config = self.load_notification_config(&bucket.name).await;
        let mut group_of: std::collections::HashMap<String, usize> =
            std::collections::HashMap::new();
        let mut groups: Vec<Vec<(usize, String, Option<String>)>> = Vec::new();
        for (idx, (key_s, version)) in keys.into_iter().enumerate() {
            let gi = *group_of.entry(key_s.clone()).or_insert_with(|| {
                groups.push(Vec::new());
                groups.len() - 1
            });
            groups[gi].push((idx, key_s, version));
        }
        let process_key = |key_s: String, version: Option<String>| {
            let bucket = &bucket;
            let replication_config = &replication_config;
            let notification_config = &notification_config;
            async move {
                let mut out = KeyOutcome {
                    deleted: None,
                    error: None,
                    repl_enqueued: false,
                    webhooks: Vec::new(),
                };
                let Ok(key) = ObjectKey::parse(&key_s) else {
                    out.error = Some((
                        key_s,
                        "InvalidArgument".to_owned(),
                        "invalid key".to_owned(),
                    ));
                    return out;
                };
                // Distinct keys run concurrently; each waits only for its own pending fold and
                // holds its stripe across the delete. A duplicate key's group stays sequential.
                let _overlay_stripe = match &self.overlay {
                    Some(overlay) => {
                        let stripe = overlay.stripe(&bucket.name, &key).await;
                        if let Err(error) = overlay.wait_key(bucket, &key).await {
                            out.error = Some((
                                key_s,
                                "InternalError".to_owned(),
                                format!("object index fold failed: {error}"),
                            ));
                            return out;
                        }
                        Some(stripe)
                    }
                    None => None,
                };
                // Authorize each key individually (Medium #7): a per-key denial is a per-key
                // error, not a whole-request failure.
                let action = if version.is_some() {
                    Action::DeleteObjectVersion
                } else {
                    Action::DeleteObject
                };
                // Evaluate version-scoped policy conditions against the named version (audit #33).
                let acl_version = version.as_ref().map(|v| VersionId::from_string(v.clone()));
                if let Err(e) = self
                    .authorize(
                        req,
                        bucket,
                        action,
                        Resource::Object {
                            bucket: bucket.name.clone(),
                            key: key.clone(),
                        },
                        acl_version.as_ref(),
                    )
                    .await
                {
                    let (code, message) = delete_objects_error_fields(
                        &e,
                        &req.request_id,
                        bucket.name.as_str(),
                        &key_s,
                    );
                    out.error = Some((key_s, code, message));
                    return out;
                }
                // Event context kept before `key`/`version` are moved into the mutation.
                let event_key = key.clone();
                let event_version_req = version.clone();
                // Per-key delete semantics by versioning state, mirroring the single-object DELETE:
                //  - a versioned delete (?versionId) permanently removes that version;
                //  - Enabled: insert a delete marker (replicated where the rule calls for it);
                //  - Suspended: replace any existing null version with a null-version marker
                //    (NOT a permanent removal — Medium #4 applied to the bulk path);
                //  - Unversioned: remove the sentinel version outright.
                let result = if let Some(v) = &version {
                    let version_id = VersionId::from_string(v.clone());
                    let bypass = match self
                        .governance_bypass_capability(req, bucket, &key, &version_id)
                        .await
                    {
                        Ok(capability) => capability,
                        Err(error) => {
                            let (code, message) = delete_objects_error_fields(
                                &error,
                                &req.request_id,
                                bucket.name.as_str(),
                                &key_s,
                            );
                            out.error = Some((key_s, code, message));
                            return out;
                        }
                    };
                    self.meta
                        .submit(Mutation::DeleteVersion {
                            bucket: bucket.name.clone(),
                            key,
                            version_id,
                            expected_row_id: None,
                            expected_updated_at: None,
                            require_sole_key_version: false,
                            now,
                            bypass,
                        })
                        .await
                } else {
                    match bucket.versioning {
                        VersioningState::Enabled => {
                            let mid = VersionId::generate();
                            let cfg = match replication_config {
                                Ok(cfg) => cfg.as_ref(),
                                Err(error) => {
                                    let (code, message) = delete_objects_error_fields(
                                        error,
                                        &req.request_id,
                                        bucket.name.as_str(),
                                        &key_s,
                                    );
                                    out.error = Some((key_s, code, message));
                                    return out;
                                }
                            };
                            let replication = self.replication_outbox_for_config(
                                bucket,
                                &key,
                                &mid,
                                ReplicationOp::DeleteMarker,
                                &[],
                                cfg,
                            );
                            out.repl_enqueued |= !replication.is_empty();
                            self.meta
                                .submit(Mutation::CreateDeleteMarker {
                                    bucket: bucket.name.clone(),
                                    key,
                                    version_id: mid,
                                    owner_id: bucket.owner_id.clone(),
                                    now,
                                    bypass: GovernanceBypass::Denied,
                                    expected_current: None,
                                    replication,
                                })
                                .await
                        }
                        VersioningState::Suspended => {
                            let null_version = VersionId::null();
                            let bypass = match self
                                .governance_bypass_capability(req, bucket, &key, &null_version)
                                .await
                            {
                                Ok(capability) => capability,
                                Err(error) => {
                                    let (code, message) = delete_objects_error_fields(
                                        &error,
                                        &req.request_id,
                                        bucket.name.as_str(),
                                        &key_s,
                                    );
                                    out.error = Some((key_s, code, message));
                                    return out;
                                }
                            };
                            self.meta
                                .submit(Mutation::CreateDeleteMarker {
                                    bucket: bucket.name.clone(),
                                    key,
                                    version_id: null_version,
                                    owner_id: bucket.owner_id.clone(),
                                    now,
                                    bypass,
                                    expected_current: None,
                                    replication: Vec::new(),
                                })
                                .await
                        }
                        VersioningState::Unversioned => {
                            let null_version = VersionId::null();
                            let bypass = match self
                                .governance_bypass_capability(req, bucket, &key, &null_version)
                                .await
                            {
                                Ok(capability) => capability,
                                Err(error) => {
                                    let (code, message) = delete_objects_error_fields(
                                        &error,
                                        &req.request_id,
                                        bucket.name.as_str(),
                                        &key_s,
                                    );
                                    out.error = Some((key_s, code, message));
                                    return out;
                                }
                            };
                            self.meta
                                .submit(Mutation::DeleteVersion {
                                    bucket: bucket.name.clone(),
                                    key,
                                    version_id: null_version,
                                    expected_row_id: None,
                                    expected_updated_at: None,
                                    require_sole_key_version: false,
                                    now,
                                    bypass,
                                })
                                .await
                        }
                    }
                };
                match result {
                    Ok(MutationOutcome::Deleted { .. }) => {
                        let ev = match &event_version_req {
                            Some(v) => VersionId::from_string(v.clone()),
                            None => VersionId::null(),
                        };
                        out.webhooks = self.event_webhooks(
                            notification_config.as_ref(),
                            &bucket.name,
                            &event_key,
                            &ev,
                            EventKind::ObjectRemovedDelete,
                            None,
                            None,
                            now,
                        );
                        if !quiet {
                            out.deleted = Some((key_s, version, false, None));
                        }
                    }
                    Ok(MutationOutcome::DeleteNotApplied) => {
                        let ev = match &event_version_req {
                            Some(v) => VersionId::from_string(v.clone()),
                            None => VersionId::null(),
                        };
                        out.webhooks = self.event_webhooks(
                            notification_config.as_ref(),
                            &bucket.name,
                            &event_key,
                            &ev,
                            EventKind::ObjectRemovedDelete,
                            None,
                            None,
                            now,
                        );
                        if !quiet {
                            out.deleted = Some((key_s, version, false, None));
                        }
                    }
                    Ok(MutationOutcome::DeleteMarker { version_id: mv, .. }) => {
                        out.webhooks = self.event_webhooks(
                            notification_config.as_ref(),
                            &bucket.name,
                            &event_key,
                            &mv,
                            EventKind::ObjectRemovedDeleteMarkerCreated,
                            None,
                            None,
                            now,
                        );
                        if !quiet {
                            // S3 surfaces a marker insert with DeleteMarker=true and the marker
                            // id in DeleteMarkerVersionId; the request's VersionId stays empty.
                            let dmv = (!mv.is_null()).then(|| mv.as_str().to_owned());
                            out.deleted = Some((key_s, None, true, dmv));
                        }
                    }
                    Ok(MutationOutcome::DeleteProtected) => {
                        out.error = Some((
                            key_s,
                            "AccessDenied".to_owned(),
                            Error::AccessDenied.to_string(),
                        ));
                    }
                    Ok(_) => {
                        let error =
                            Error::Internal("unexpected delete mutation outcome".to_owned());
                        let (code, message) = delete_objects_error_fields(
                            &error,
                            &req.request_id,
                            bucket.name.as_str(),
                            &key_s,
                        );
                        out.error = Some((key_s, code, message));
                    }
                    // Map each per-key failure to its TRUE S3 code (Medium #7).
                    Err(e) => {
                        let err = match e {
                            cairn_types::MetaError::ObjectProtected => Error::AccessDenied,
                            cairn_types::MetaError::InvalidBucketState => {
                                Error::InvalidBucketState(
                                    "invalid Object Lock/versioning state".to_owned(),
                                )
                            }
                            other => other.into(),
                        };
                        let (code, message) = delete_objects_error_fields(
                            &err,
                            &req.request_id,
                            bucket.name.as_str(),
                            &key_s,
                        );
                        out.error = Some((key_s, code, message));
                    }
                }
                out
            }
        };
        let mut outcomes: Vec<(usize, KeyOutcome)> = futures_util::stream::iter(groups)
            .map(|group| {
                let process_key = &process_key;
                async move {
                    // Same-key entries run SEQUENTIALLY, in original order, within their own group.
                    let mut results = Vec::with_capacity(group.len());
                    for (idx, key_s, version) in group {
                        results.push((idx, process_key(key_s, version).await));
                    }
                    results
                }
            })
            // The unversioned delete path is writer-fsync bound: 32 concurrent keys kept the
            // group-commit batch at roughly 40 and made the 12-second arm ~0.35x RustFS. Let the
            // writer fill more of its 256-mutation batch; per-key authorization, duplicate-key
            // ordering and the exact tombstone/cleanup contract are unchanged.
            .buffered(128)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .flatten()
            .collect();
        // Groups complete in whatever order the concurrent fan-out finishes; restore request order.
        outcomes.sort_unstable_by_key(|(idx, _)| *idx);
        let outcomes: Vec<KeyOutcome> = outcomes.into_iter().map(|(_, out)| out).collect();

        let mut deleted: Vec<(String, Option<String>, bool, Option<String>)> = Vec::new();
        let mut errors: Vec<(String, String, String)> = Vec::new();
        // Whether any key enqueued a delete-marker replication entry; if so we pulse the worker once
        // after the batch, mirroring the single-object DELETE's event-driven wake.
        let mut any_repl_enqueued = false;
        let mut pending_webhooks = Vec::new();
        for out in outcomes {
            any_repl_enqueued |= out.repl_enqueued;
            pending_webhooks.extend(out.webhooks);
            if let Some(d) = out.deleted {
                deleted.push(d);
            }
            if let Some(e) = out.error {
                errors.push(e);
            }
        }
        // Event-driven drain: a single wake covers every delete marker enqueued in this batch.
        if any_repl_enqueued {
            self.pulse_replication();
        }
        // One outbox mutation for the whole batch instead of one per deleted key.
        if !pending_webhooks.is_empty()
            && let Err(error) = self
                .meta
                .submit(Mutation::EnqueueWebhooks(pending_webhooks))
                .await
        {
            tracing::warn!(bucket = %bucket.name.as_str(), %error, "batch event notification enqueue failed (best-effort)");
        }
        // Audit the batch as ONE aggregate entry (ARCH 26.3, best-effort): a per-key entry inside the
        // bounded-concurrent fan-out would multiply writer submits on the hot delete path, so record a
        // single `DeleteObjects` with `size` = the number of keys successfully removed. Skip a batch
        // that deleted nothing (every key errored) — no mutation happened.
        let deleted_count = (total_keys - errors.len()) as u64;
        if deleted_count > 0 {
            self.audit(
                "DeleteObjects",
                bucket.name.as_str(),
                None,
                Some(deleted_count),
                None,
                req.principal.as_ref(),
            )
            .await;
        }
        let body = cairn_xml::delete_result(&deleted, &errors);
        Ok(S3Response::xml(StatusCode::OK, body).with_header("x-amz-request-id", &req.request_id))
    }

    // --- versioning ---

    async fn get_bucket_versioning(&self, req: &S3Request) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        Ok(S3Response::xml(
            StatusCode::OK,
            cairn_xml::versioning_configuration(bucket.versioning),
        )
        .with_header("x-amz-request-id", &req.request_id))
    }

    async fn put_bucket_versioning(
        &self,
        req: S3Request,
        body: cairn_types::BodyStream,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(&req).await?;
        let doc = drain_verified_body(&req, body, 64 * 1024).await?;
        let state = cairn_xml::parse_versioning_configuration(&doc)?;
        match self
            .meta
            .submit(Mutation::SetVersioning {
                bucket: bucket.name,
                state,
            })
            .await
        {
            Ok(MutationOutcome::Ack) => {}
            Ok(_) => {
                return Err(Error::Internal(
                    "unexpected versioning mutation outcome".to_owned(),
                ));
            }
            Err(cairn_types::MetaError::InvalidBucketState) => {
                return Err(Error::InvalidBucketState(
                    "Object Lock requires bucket versioning to remain Enabled".to_owned(),
                ));
            }
            Err(error) => return Err(error.into()),
        }
        Ok(S3Response::status(StatusCode::OK).with_header("x-amz-request-id", &req.request_id))
    }

    async fn list_object_versions(&self, req: &S3Request) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        // Pending acknowledged writes live only in the overlay until the index fold lands; a
        // version listing must reflect an acknowledged PUT before it consults the index.
        self.drain_overlay().await?;
        let prefix = req.query("prefix").map(str::to_owned);
        // Empty delimiter == no grouping (S3 semantics); normalize to None. See `list_objects`.
        let delimiter = req
            .query("delimiter")
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let max = page_size(req, "max-keys")?;
        let encoding = encoding_type(req)?;
        // `key-marker`/`version-id-marker` are PLAIN values in S3 — the marker is a real object key
        // and a real version id, not an opaque token, and a client is entitled to synthesize either
        // one rather than echo ours. Consume them raw and emit them raw (see `next_cursor` below):
        // a base64 round-trip made a literal KeyMarker fail to decode, which silently dropped BOTH
        // the cursor AND the paired version-id marker (`store.rs` zips them) and restarted the
        // listing — an infinite page-1 loop with duplicate versions — or, for a key that happens to
        // be valid base64, seeked to garbage and skipped versions. Same defect, same fix as v1
        // ListObjects' NextMarker (audit 2026-07). An empty-but-present marker means "from the
        // beginning".
        let key_marker = req.query("key-marker").filter(|s| !s.is_empty());
        let version_id_marker = req.query("version-id-marker").filter(|s| !s.is_empty());
        // Which channel the key marker rides depends on whether it is PAIRED with a version-id
        // marker, because S3 gives the two forms different semantics:
        //  * paired — resume WITHIN the marker key, after the named version. The key itself is
        //    inclusive (its remaining versions are still owed), so this is the store's inclusive
        //    `cursor` + `version_id_marker`.
        //  * bare — "results begin AFTER that key". Exclusive, so it rides `start_after`, exactly
        //    like v1's `marker`. Seeking `key >= marker` here re-returned every version of the
        //    marker key on the next page.
        let (cursor, start_after) = match version_id_marker {
            Some(_) => (key_marker, None),
            None => (None, key_marker),
        };
        let query = ListQuery {
            prefix: prefix.clone(),
            delimiter: delimiter.clone(),
            cursor: cursor.map(str::to_owned),
            version_id_marker: version_id_marker.map(str::to_owned),
            start_after: start_after.map(str::to_owned),
            limit: max,
            visible_at: Some(self.clock.now()),
        };
        // `max-keys=0` short-circuits here too — see `list_objects`.
        let page = if max == 0 {
            ListPage::default()
        } else {
            self.meta.list_versions(&bucket.name, &query).await?
        };
        let body = cairn_xml::list_object_versions(
            bucket.name.as_str(),
            prefix.as_deref(),
            delimiter.as_deref(),
            max,
            &page,
            req.query("key-marker"),
            req.query("version-id-marker"),
            encoding,
        );
        Ok(S3Response::xml(StatusCode::OK, body).with_header("x-amz-request-id", &req.request_id))
    }

    // --- bucket configuration documents (tagging, cors, policy) ---

    async fn get_bucket_doc(
        &self,
        req: &S3Request,
        aspect: ConfigAspect,
        not_found_code: &str,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        match self.meta.get_bucket_config(&bucket.name, aspect).await? {
            Some(doc) => Ok(S3Response::xml(StatusCode::OK, doc.0)
                .with_header("x-amz-request-id", &req.request_id)),
            None => Ok(S3Response::xml(
                StatusCode::NOT_FOUND,
                cairn_xml::error_document(
                    not_found_code,
                    "The requested configuration does not exist",
                    &resource_path(req),
                    &req.request_id,
                ),
            )),
        }
    }

    async fn put_bucket_config(
        &self,
        req: S3Request,
        body: cairn_types::BodyStream,
        aspect: ConfigAspect,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(&req).await?;
        let doc = drain_verified_body(&req, body, 1024 * 1024).await?;
        // PR-12: a policy document is UTF-8 JSON; invalid UTF-8 must be rejected, not lossily
        // rewritten into replacement characters and stored.
        let text = if aspect == ConfigAspect::Policy {
            std::str::from_utf8(&doc)
                .map_err(|_| Error::MalformedPolicy)?
                .to_owned()
        } else {
            String::from_utf8_lossy(&doc).into_owned()
        };
        // Validate per aspect before storing.
        match aspect {
            ConfigAspect::Policy => {
                let policy = cairn_authz::parse_policy(&text)?;
                self.reject_public_policy_if_blocked(&bucket.name, &policy)
                    .await?;
            }
            ConfigAspect::Cors => {
                cairn_xml::parse_cors_configuration(&doc)?;
            }
            ConfigAspect::Tagging => {
                let tags = cairn_xml::parse_tagging(&doc)?;
                cairn_xml::validate_tags(&tags, cairn_xml::MAX_TAGS_BUCKET)?;
            }
            ConfigAspect::Lifecycle => {
                let rules = cairn_lifecycle::parse_lifecycle(&doc)?;
                if rules
                    .iter()
                    .flat_map(|r| r.actions.iter())
                    .any(|a| matches!(a, cairn_lifecycle::Action::Transition(_)))
                    && (self.archive_target.is_none()
                        || bucket.versioning != VersioningState::Enabled
                        || self
                            .meta
                            .get_bucket_config(&bucket.name, ConfigAspect::Replication)
                            .await?
                            .is_some()
                        || self
                            .meta
                            .get_bucket_config(&bucket.name, ConfigAspect::ReplicationTargets)
                            .await?
                            .is_some()
                        || self
                            .meta
                            .get_bucket_config(&bucket.name, ConfigAspect::ObjectLock)
                            .await?
                            .is_some())
                {
                    return Err(Error::NotImplemented);
                }
            }
            ConfigAspect::Replication => {
                // Replication ships *versions*: a versioned object has a stable, time-ordered
                // version id that lets the destination preserve identity, order concurrent writes,
                // and make re-delivery idempotent. A write to an unversioned bucket is the `null`
                // version with no such identity, so reliable async replication is not possible —
                // which is exactly why a non-versioned bucket replicated nothing on new writes even
                // though a backfill could be triggered. Require versioning up front (matching S3's
                // PutBucketReplication), so a rule can only ever exist on a versioned bucket and the
                // behaviour is consistent across new writes and resync.
                cairn_replication::parse_replication(&doc).map_err(|_| Error::MalformedXml)?;
                if bucket.versioning != VersioningState::Enabled {
                    return Err(Error::InvalidRequest(
                        "Enable versioning on this bucket before configuring replication — \
                         replication only works on versioned buckets."
                            .to_owned(),
                    ));
                }
            }
            _ => {}
        }
        self.meta
            .submit(Mutation::SetBucketConfig {
                bucket: bucket.name,
                aspect,
                doc: Some(ConfigDoc(text)),
            })
            .await?;
        Ok(S3Response::status(StatusCode::NO_CONTENT)
            .with_header("x-amz-request-id", &req.request_id))
    }

    /// `GetBucketEncryption` (ARCH 27): render the stored `encryption` config aspect (canonical JSON)
    /// as a `ServerSideEncryptionConfiguration` XML document. A bucket with no default encryption —
    /// or a `required`-only document with no default algorithm — returns
    /// `ServerSideEncryptionConfigurationNotFoundError` (404), matching S3.
    async fn get_bucket_encryption(&self, req: &S3Request) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        // A corrupt stored document fails closed (500), never reads as "no configuration" (SEC-10).
        let config = self.stored_bucket_encryption(&bucket.name).await?;
        // A document that names no default algorithm (e.g. `{"required":true}`) is not an
        // encryption *configuration* to return here.
        let advertised = config.as_ref().and_then(|config| {
            let alg = config.algorithm.as_deref()?;
            Some((
                if alg.eq_ignore_ascii_case(SSE_AES256) {
                    SSE_AES256
                } else {
                    SSE_AWS_KMS
                },
                config.kms_key_id.clone(),
                config.bucket_key_enabled,
            ))
        });
        match advertised {
            Some((alg, key_id, bucket_key_enabled)) => {
                let xml = cairn_xml::server_side_encryption_configuration(
                    alg,
                    key_id.as_deref(),
                    bucket_key_enabled,
                );
                Ok(S3Response::xml(StatusCode::OK, xml)
                    .with_header("x-amz-request-id", &req.request_id))
            }
            None => Ok(S3Response::xml(
                StatusCode::NOT_FOUND,
                cairn_xml::error_document(
                    "ServerSideEncryptionConfigurationNotFoundError",
                    "The server side encryption configuration was not found",
                    &resource_path(req),
                    &req.request_id,
                ),
            )),
        }
    }

    /// `PutBucketEncryption` (ARCH 27): validate the `ServerSideEncryptionConfiguration` body, then
    /// store it as the canonical `encryption` config-aspect JSON (the `algorithm`, an optional
    /// `kms_key_id`, an optional `bucket_key_enabled`) — the SAME document shape the management API
    /// writes, so both surfaces and the resolver read one canonical form. An `aws:kms` key id is
    /// validated against the provider allow-list up front (fail-closed) so a bucket default can never
    /// name a rejected id. The S3 API has no `required` flag, so it is left unset (that
    /// mandatory-encryption knob stays a management-plane concern).
    async fn put_bucket_encryption(
        &self,
        req: S3Request,
        body: cairn_types::BodyStream,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(&req).await?;
        let doc = drain_verified_body(&req, body, 1024 * 1024).await?;
        let rule = cairn_xml::parse_server_side_encryption_configuration(&doc)?;
        let mut json = serde_json::Map::new();
        if rule.sse_algorithm.eq_ignore_ascii_case(SSE_AWS_KMS) {
            json.insert("algorithm".to_owned(), serde_json::json!(SSE_AWS_KMS));
            if let Some(id) = &rule.kms_master_key_id {
                // Reject a default that names a key id outside the allow-list (fail-closed).
                self.key_provider.validate_key_id(id)?;
                json.insert("kms_key_id".to_owned(), serde_json::json!(id));
            }
        } else {
            // The parser guarantees the algorithm is AES256 or aws:kms.
            json.insert("algorithm".to_owned(), serde_json::json!(SSE_AES256));
        }
        if rule.bucket_key_enabled {
            json.insert("bucket_key_enabled".to_owned(), serde_json::json!(true));
        }
        // Mandatory-encryption `required` lives in the SAME `Encryption` aspect doc (set via the
        // management plane), and `bucket_sse_required` reads it from there. This S3 surface configures
        // only the DEFAULT algorithm, so it MUST preserve an existing `required:true` — overwriting
        // the whole aspect would silently strip a mandatory-encryption control from the data plane
        // (a downgrade: a subsequent header-less plaintext PUT would then be accepted).
        if self.bucket_sse_required(&bucket.name).await? {
            json.insert("required".to_owned(), serde_json::json!(true));
        }
        let text = serde_json::Value::Object(json).to_string();
        self.meta
            .submit(Mutation::SetBucketConfig {
                bucket: bucket.name,
                aspect: ConfigAspect::Encryption,
                doc: Some(ConfigDoc(text)),
            })
            .await?;
        Ok(S3Response::status(StatusCode::OK).with_header("x-amz-request-id", &req.request_id))
    }

    /// DeleteBucketEncryption removes the DEFAULT-encryption algorithm. Cairn's mandatory-encryption
    /// `required` flag shares the same `Encryption` aspect doc and is a SEPARATE security control, so
    /// when it is set this rewrites the doc to `{"required":true}` (dropping only the default) rather
    /// than clearing the aspect — a data-plane delete must never be able to remove the mandatory
    /// guard (a downgrade).
    async fn clear_bucket_encryption(&self, req: &S3Request) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        let doc = if self.bucket_sse_required(&bucket.name).await? {
            Some(ConfigDoc(r#"{"required":true}"#.to_owned()))
        } else {
            None
        };
        self.meta
            .submit(Mutation::SetBucketConfig {
                bucket: bucket.name,
                aspect: ConfigAspect::Encryption,
                doc,
            })
            .await?;
        Ok(S3Response::status(StatusCode::NO_CONTENT)
            .with_header("x-amz-request-id", &req.request_id))
    }

    async fn clear_bucket_config(
        &self,
        req: &S3Request,
        aspect: ConfigAspect,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        self.meta
            .submit(Mutation::SetBucketConfig {
                bucket: bucket.name,
                aspect,
                doc: None,
            })
            .await?;
        Ok(S3Response::status(StatusCode::NO_CONTENT)
            .with_header("x-amz-request-id", &req.request_id))
    }

    // --- ACL / Block Public Access / Object Ownership subresources ---

    async fn get_bucket_acl(&self, req: &S3Request) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        let acl = match self
            .meta
            .get_bucket_config(&bucket.name, ConfigAspect::Acl)
            .await?
        {
            Some(doc) => serde_json::from_str(&doc.0)
                .map_err(|_| Error::Internal("config (de)serialization failed".to_owned()))?,
            None => default_owner_acl(&bucket.owner_id),
        };
        Ok(
            S3Response::xml(StatusCode::OK, cairn_xml::access_control_policy(&acl))
                .with_header("x-amz-request-id", &req.request_id),
        )
    }

    /// `PutBucketAcl` (ARCH 13.2, 15.4): set the bucket ACL from either a canned `x-amz-acl`
    /// header or a parsed `AccessControlPolicy` request body. ACLs are disabled under
    /// `BucketOwnerEnforced` ownership (S3: `AccessControlListNotSupported`).
    async fn put_bucket_acl(
        &self,
        req: S3Request,
        body: cairn_types::BodyStream,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(&req).await?;
        // ACLs are disabled under BucketOwnerEnforced (S3: AccessControlListNotSupported, 400).
        if bucket.ownership_mode == OwnershipMode::BucketOwnerEnforced {
            return Err(Error::AclNotSupported);
        }
        let acl = self.resolve_acl_input(&req, body, &bucket.owner_id).await?;
        self.reject_public_acl_if_blocked(&bucket.name, &acl)
            .await?;
        let doc = serde_json::to_string(&acl)
            .map_err(|_| Error::Internal("config (de)serialization failed".to_owned()))?;
        self.meta
            .submit(Mutation::SetBucketConfig {
                bucket: bucket.name,
                aspect: ConfigAspect::Acl,
                doc: Some(ConfigDoc(doc)),
            })
            .await?;
        Ok(S3Response::status(StatusCode::OK).with_header("x-amz-request-id", &req.request_id))
    }

    async fn get_object_acl(
        &self,
        req: &S3Request,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<S3Response> {
        let (row, bucket) = self.resolve_object(req, snapshot).await?;
        let acl = row
            .acl
            .unwrap_or_else(|| default_owner_acl(&bucket.owner_id));
        Ok(
            S3Response::xml(StatusCode::OK, cairn_xml::access_control_policy(&acl))
                .with_header("x-amz-request-id", &req.request_id),
        )
    }

    /// `GetObjectAttributes` (ARCH 21.3, 34.3): render the attributes the request selected in
    /// `x-amz-object-attributes`. `ObjectParts` comes from the completed object's retained part
    /// layout (schema v41) and is paginated by `max-parts` / `part-number-marker`.
    async fn get_object_attributes(
        &self,
        req: &S3Request,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<S3Response> {
        let (row, _bucket) = self.resolve_object(req, snapshot).await?;
        let selection = requested_object_attributes(req)?;
        let parts = if selection.object_parts {
            selected_object_parts(req, &row)?
        } else {
            None
        };
        let page = parts.as_ref().map(|parts| ObjectPartsPage {
            parts: &parts.parts,
            total: parts.total,
            marker: parts.marker,
            max_parts: parts.max_parts,
            next_marker: parts.next_marker,
            is_truncated: parts.is_truncated,
        });
        // Derive the checksum type from the stored value (COMPOSITE = the `-N` suffix) so the
        // `<Checksum>` block carries a `<ChecksumType>` matching the object's GET/HEAD headers.
        let checksum_type = row.checksums.first().map(|c| checksum_type_str(&c.value));
        let body = cairn_xml::get_object_attributes(
            &row.etag,
            row.size_logical,
            row.storage_class,
            &row.checksums,
            checksum_type,
            page.as_ref(),
            selection,
        );
        let mut resp =
            S3Response::xml(StatusCode::OK, body).with_header("x-amz-request-id", &req.request_id);
        if !row.version_id.is_null() {
            resp = resp.with_header("x-amz-version-id", row.version_id.as_str());
        }
        resp = resp.with_header("last-modified", http_date(row.updated_at));
        Ok(resp)
    }

    /// `PutObjectAcl` (ARCH 13.3, 15.4): replace the current (or `?versionId`) object version's
    /// ACL with either a canned `x-amz-acl` header or a parsed `AccessControlPolicy` request body.
    /// ACLs are disabled under `BucketOwnerEnforced` ownership (S3: `AccessControlListNotSupported`).
    async fn put_object_acl(
        &self,
        req: &S3Request,
        body: cairn_types::BodyStream,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<S3Response> {
        let (initial, bucket) = self.resolve_object(req, snapshot).await?;
        // Under BucketOwnerEnforced ownership ACLs are disabled; reject with the
        // AccessControlListNotSupported semantics (400), as PutBucketAcl does.
        if bucket.ownership_mode == OwnershipMode::BucketOwnerEnforced {
            return Err(Error::AclNotSupported);
        }
        let acl = self.resolve_acl_input(req, body, &bucket.owner_id).await?;
        self.reject_public_acl_if_blocked(&bucket.name, &acl)
            .await?;
        let key = initial.key;
        let version_id = req
            .query("versionId")
            .map(|v| VersionId::from_string(v.to_owned()));
        let _stripe = self.lock_key_index(&bucket, &key).await?;
        let row = match authorized_snapshot_row(snapshot, version_id.is_some())? {
            Some(row) => row.clone(),
            None => match &version_id {
                Some(v) => self
                    .meta
                    .get_version(&bucket.name, &key, v)
                    .await?
                    .ok_or(Error::NoSuchVersion)?,
                None => self
                    .meta
                    .current_version(&bucket.name, &key)
                    .await?
                    .ok_or(Error::NoSuchKey)?,
            },
        };
        if row.is_delete_marker {
            return Err(Error::NoSuchKey);
        }
        let operation = Mutation::SetObjectAcl {
            bucket: bucket.name,
            key: row.key.clone(),
            version_id: row.version_id.clone(),
            acl: Some(acl),
        };
        guarded_target_outcome(
            req,
            self.meta
                .submit(guard_object_version(&row, operation))
                .await,
        )?;
        Ok(S3Response::status(StatusCode::OK).with_header("x-amz-request-id", &req.request_id))
    }

    /// Resolve the ACL an ACL-setting request asks for: a canned `x-amz-acl` header takes
    /// precedence; otherwise an `AccessControlPolicy` request body is parsed. An empty body with
    /// no canned header is rejected as a malformed request.
    async fn resolve_acl_input(
        &self,
        req: &S3Request,
        body: cairn_types::BodyStream,
        owner: &cairn_types::id::UserId,
    ) -> Result<Acl> {
        if let Some(canned) = req.header("x-amz-acl") {
            return cairn_authz::expand_canned_acl(canned, owner)
                .ok_or_else(|| Error::InvalidArgument("invalid canned ACL".to_owned()));
        }
        let doc = drain_verified_body(req, body, 256 * 1024).await?;
        if doc.iter().all(u8::is_ascii_whitespace) {
            return Err(Error::InvalidArgument(
                "missing x-amz-acl or AccessControlPolicy body".to_owned(),
            ));
        }
        cairn_xml::parse_access_control_policy(&doc)
    }

    async fn get_public_access_block(&self, req: &S3Request) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        match self
            .meta
            .get_bucket_config(&bucket.name, ConfigAspect::PublicAccessBlock)
            .await?
        {
            Some(doc) => {
                let bpa: PublicAccessBlock = serde_json::from_str(&doc.0)
                    .map_err(|_| Error::Internal("config (de)serialization failed".to_owned()))?;
                Ok(
                    S3Response::xml(StatusCode::OK, public_access_block_to_xml(&bpa))
                        .with_header("x-amz-request-id", &req.request_id),
                )
            }
            None => Ok(S3Response::xml(
                StatusCode::NOT_FOUND,
                cairn_xml::error_document(
                    "NoSuchPublicAccessBlockConfiguration",
                    "The public access block configuration was not found",
                    &resource_path(req),
                    &req.request_id,
                ),
            )),
        }
    }

    async fn put_public_access_block(
        &self,
        req: S3Request,
        body: cairn_types::BodyStream,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(&req).await?;
        let doc = drain_verified_body(&req, body, 64 * 1024).await?;
        let bpa = cairn_xml::parse_public_access_block_configuration(&doc)?;
        let json = serde_json::to_string(&bpa)
            .map_err(|_| Error::Internal("config (de)serialization failed".to_owned()))?;
        self.meta
            .submit(Mutation::SetBucketConfig {
                bucket: bucket.name,
                aspect: ConfigAspect::PublicAccessBlock,
                doc: Some(ConfigDoc(json)),
            })
            .await?;
        Ok(S3Response::status(StatusCode::OK).with_header("x-amz-request-id", &req.request_id))
    }

    async fn get_ownership_controls(&self, req: &S3Request) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        Ok(
            S3Response::xml(StatusCode::OK, ownership_to_xml(bucket.ownership_mode))
                .with_header("x-amz-request-id", &req.request_id),
        )
    }

    async fn put_ownership_controls(
        &self,
        req: S3Request,
        body: cairn_types::BodyStream,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(&req).await?;
        let doc = drain_verified_body(&req, body, 64 * 1024).await?;
        let mode = cairn_xml::parse_ownership_controls(&doc)?;
        self.meta
            .submit(Mutation::SetOwnership {
                bucket: bucket.name,
                mode,
            })
            .await?;
        Ok(S3Response::status(StatusCode::OK).with_header("x-amz-request-id", &req.request_id))
    }

    // --- object tagging ---

    async fn get_object_tagging(
        &self,
        req: &S3Request,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        let key = req.key.clone().expect("key present");
        let version_id = req
            .query("versionId")
            .map(|v| VersionId::from_string(v.to_owned()));
        if let Some(row) = authorized_snapshot_row(snapshot, version_id.is_some())? {
            self.ensure_object_visible(req, row)?;
        }
        if let Some(tags) = authorized_snapshot_tags(snapshot, version_id.is_some())? {
            return Ok(S3Response::xml(StatusCode::OK, cairn_xml::tagging(tags))
                .with_header("x-amz-request-id", &req.request_id));
        }
        // Tag GET/PUT/DELETE operate on the named version when `?versionId` is given, not
        // always the current one (audit #15) — matching PutObjectAcl's resolution. Resolve
        // through the overlay so an acknowledged write's tags are visible immediately.
        let row = self
            .lookup_version(&bucket, &key, version_id.as_ref())
            .await?
            .ok_or(if version_id.is_some() {
                Error::NoSuchVersion
            } else {
                Error::NoSuchKey
            })?;
        self.ensure_object_visible(req, &row)?;
        let tags = self.object_tags_for_resolved(&bucket, &key, &row).await?;
        Ok(S3Response::xml(StatusCode::OK, cairn_xml::tagging(&tags))
            .with_header("x-amz-request-id", &req.request_id))
    }

    async fn put_object_tagging(
        &self,
        req: S3Request,
        body: cairn_types::BodyStream,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(&req).await?;
        let key = req.key.clone().expect("key present");
        let version_id = req
            .query("versionId")
            .map(|v| VersionId::from_string(v.to_owned()));
        // Keep the early missing-object answer before consuming the body, then re-resolve the
        // exact version under the key's stripe after any pending fold so the mutation targets
        // the same authoritative row.
        if let Some(row) = authorized_snapshot_row(snapshot, version_id.is_some())? {
            self.ensure_object_visible(&req, row)?;
        } else {
            let row = self
                .lookup_version(&bucket, &key, version_id.as_ref())
                .await?
                .ok_or(if version_id.is_some() {
                    Error::NoSuchVersion
                } else {
                    Error::NoSuchKey
                })?;
            self.ensure_object_visible(&req, &row)?;
        }
        let doc = drain_verified_body(&req, body, 64 * 1024).await?;
        let tags = cairn_xml::parse_tagging(&doc)?;
        cairn_xml::validate_tags(&tags, cairn_xml::MAX_TAGS_OBJECT)?;
        let _stripe = self.lock_key_index(&bucket, &key).await?;
        let row = match authorized_snapshot_row(snapshot, version_id.is_some())? {
            Some(row) => row.clone(),
            None => match &version_id {
                Some(v) => self
                    .meta
                    .get_version(&bucket.name, &key, v)
                    .await?
                    .ok_or(Error::NoSuchVersion)?,
                None => self
                    .meta
                    .current_version(&bucket.name, &key)
                    .await?
                    .ok_or(Error::NoSuchKey)?,
            },
        };
        self.ensure_object_visible(&req, &row)?;
        // Captured before the mutation moves `bucket.name`/`key`; audited only on the success path.
        let audit_bucket = bucket.name.as_str().to_owned();
        let audit_key = key.as_str().to_owned();
        let operation = Mutation::PutObjectTags {
            bucket: bucket.name,
            key,
            version_id: row.version_id.clone(),
            tags,
        };
        guarded_target_outcome(
            &req,
            self.meta
                .submit(guard_object_version(&row, operation))
                .await,
        )?;
        // Audit the mutation (ARCH 26.3, best-effort).
        self.audit(
            "PutObjectTagging",
            audit_bucket.as_str(),
            Some(audit_key.as_str()),
            None,
            None,
            req.principal.as_ref(),
        )
        .await;
        Ok(S3Response::status(StatusCode::OK).with_header("x-amz-request-id", &req.request_id))
    }

    async fn delete_object_tagging(
        &self,
        req: &S3Request,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        let key = req.key.clone().expect("key present");
        let version_id = req
            .query("versionId")
            .map(|v| VersionId::from_string(v.to_owned()));
        let _stripe = self.lock_key_index(&bucket, &key).await?;
        let row = match authorized_snapshot_row(snapshot, version_id.is_some())? {
            Some(row) => row.clone(),
            None => match &version_id {
                Some(v) => self
                    .meta
                    .get_version(&bucket.name, &key, v)
                    .await?
                    .ok_or(Error::NoSuchVersion)?,
                None => self
                    .meta
                    .current_version(&bucket.name, &key)
                    .await?
                    .ok_or(Error::NoSuchKey)?,
            },
        };
        self.ensure_object_visible(req, &row)?;
        // Captured before the mutation moves `bucket.name`/`key`; audited only on the success path.
        let audit_bucket = bucket.name.as_str().to_owned();
        let audit_key = key.as_str().to_owned();
        let operation = Mutation::DeleteObjectTags {
            bucket: bucket.name,
            key,
            version_id: row.version_id.clone(),
        };
        guarded_target_outcome(
            req,
            self.meta
                .submit(guard_object_version(&row, operation))
                .await,
        )?;
        // Audit the mutation (ARCH 26.3, best-effort).
        self.audit(
            "DeleteObjectTagging",
            audit_bucket.as_str(),
            Some(audit_key.as_str()),
            None,
            None,
            req.principal.as_ref(),
        )
        .await;
        Ok(S3Response::status(StatusCode::NO_CONTENT)
            .with_header("x-amz-request-id", &req.request_id))
    }

    // --- object lock: retention / legal hold (WORM, ARCH 13/15) ---

    /// Resolve the version a `?retention`/`?legal-hold` request targets: the named `?versionId`
    /// when present, otherwise the current version (matching tagging/ACL resolution).
    async fn resolve_lock_target(
        &self,
        bucket: &Bucket,
        key: &ObjectKey,
        req: &S3Request,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<ObjectVersionRow> {
        let version_id = req
            .query("versionId")
            .map(|v| VersionId::from_string(v.to_owned()));
        let row = if let Some(row) = authorized_snapshot_row(snapshot, version_id.is_some())? {
            row.clone()
        } else {
            self.lookup_version(bucket, key, version_id.as_ref())
                .await?
                .ok_or(if version_id.is_some() {
                    Error::NoSuchVersion
                } else {
                    Error::NoSuchKey
                })?
        };
        self.ensure_object_visible(req, &row)?;
        Ok(row)
    }

    /// Re-resolve a lock target under the key's stripe after any pending fold landed.
    async fn resolve_folded_lock_target(
        &self,
        bucket: &Bucket,
        key: &ObjectKey,
        req: &S3Request,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<ObjectVersionRow> {
        let row = if let Some(row) =
            authorized_snapshot_row(snapshot, req.query("versionId").is_some())?
        {
            row.clone()
        } else {
            match req.query("versionId") {
                Some(vid) => self
                    .meta
                    .get_version(&bucket.name, key, &VersionId::from_string(vid.to_owned()))
                    .await?
                    .ok_or(Error::NoSuchVersion)?,
                None => self
                    .meta
                    .current_version(&bucket.name, key)
                    .await?
                    .ok_or(Error::NoSuchKey)?,
            }
        };
        self.ensure_object_visible(req, &row)?;
        Ok(row)
    }

    /// Read and validate a bucket's durable Object Lock configuration (default = disabled when
    /// unset). A syntactically valid but unsupported historical period is corruption, not client
    /// input: fail closed with an opaque internal error. `PUT ?object-lock` deliberately parses and
    /// replaces the new document without calling this reader, so the bucket remains repairable.
    async fn bucket_object_lock_config(
        &self,
        bucket: &BucketName,
    ) -> Result<ObjectLockConfiguration> {
        match self
            .meta
            .get_bucket_config(bucket, ConfigAspect::ObjectLock)
            .await?
        {
            Some(doc) => {
                let config: ObjectLockConfiguration = serde_json::from_str(&doc.0)
                    .map_err(|_| Error::Internal("config (de)serialization failed".to_owned()))?;
                // Row presence is the immutable enablement bit. A historical/tampered row that
                // says `enabled=false` is corrupt security state, never equivalent to an absent
                // row: treating it as disabled would suppress lock headers and pre-stage checks.
                // `PUT ?object-lock` intentionally bypasses this reader so its specialized Writer
                // mutation can still repair that legacy row.
                if !config.enabled {
                    return Err(Error::Internal(
                        "invalid stored Object Lock configuration".to_owned(),
                    ));
                }
                if let Some(default) = config.default_retention {
                    default.validate().map_err(|e| {
                        Error::Internal(format!(
                            "invalid stored Object Lock default retention: {e}"
                        ))
                    })?;
                }
                Ok(config)
            }
            None => Ok(ObjectLockConfiguration::default()),
        }
    }

    /// Parse and validate only the request's explicit Object Lock intent before staging bytes.
    ///
    /// Bucket-default retention is deliberately not resolved here: the Writer resolves the
    /// currently durable default in the same savepoint that installs the version. The pre-stage
    /// read still fails closed on a corrupt durable configuration, while the Writer remains the
    /// final authority if the default changes before commit.
    async fn explicit_object_lock_intent(
        &self,
        req: &S3Request,
        bucket: &BucketName,
        now: cairn_types::Timestamp,
    ) -> Result<ExplicitObjectLockIntent> {
        let config = self.bucket_object_lock_config(bucket).await?;
        if let Some(default) = config.default_retention {
            default.retain_until(now).map_err(|e| {
                Error::Internal(format!("invalid stored Object Lock default retention: {e}"))
            })?;
        }

        let retention = match (
            req.header("x-amz-object-lock-mode"),
            req.header("x-amz-object-lock-retain-until-date"),
        ) {
            (Some(mode), Some(date)) => {
                let mode = cairn_xml::parse_lock_mode(mode).map_err(|_| {
                    Error::InvalidArgument("invalid x-amz-object-lock-mode".to_owned())
                })?;
                let retain_until = cairn_xml::parse_iso8601(date).ok_or_else(|| {
                    Error::InvalidArgument("invalid x-amz-object-lock-retain-until-date".to_owned())
                })?;
                if retain_until <= now {
                    return Err(Error::InvalidArgument(
                        "x-amz-object-lock-retain-until-date must be in the future".to_owned(),
                    ));
                }
                Some(ObjectRetention { mode, retain_until })
            }
            (None, None) => None,
            _ => {
                return Err(Error::InvalidRequest(
                    "x-amz-object-lock-mode and x-amz-object-lock-retain-until-date must be \
                     supplied together"
                        .to_owned(),
                ));
            }
        };
        let legal_hold = match req.header("x-amz-object-lock-legal-hold") {
            None => None,
            Some(value) if value.eq_ignore_ascii_case("ON") => Some(true),
            Some(value) if value.eq_ignore_ascii_case("OFF") => Some(false),
            Some(_) => {
                return Err(Error::InvalidArgument(
                    "x-amz-object-lock-legal-hold must be ON or OFF".to_owned(),
                ));
            }
        };
        if !config.enabled && (retention.is_some() || legal_hold.is_some()) {
            return Err(Error::InvalidRequest(
                "Bucket is missing Object Lock Configuration".to_owned(),
            ));
        }
        Ok(ExplicitObjectLockIntent {
            retention,
            legal_hold,
        })
    }

    async fn get_object_retention(
        &self,
        req: &S3Request,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        let key = req.key.clone().expect("key present");
        let row = self
            .resolve_lock_target(&bucket, &key, req, snapshot)
            .await?;
        let state = self
            .meta
            .get_object_lock(&bucket.name, &key, &row.version_id)
            .await?;
        Ok(S3Response::xml(
            StatusCode::OK,
            cairn_xml::retention_to_xml(state.retention.as_ref()),
        )
        .with_header("x-amz-request-id", &req.request_id))
    }

    async fn put_object_retention(
        &self,
        req: S3Request,
        body: cairn_types::BodyStream,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(&req).await?;
        let key = req.key.clone().expect("key present");
        let _ = self
            .resolve_lock_target(&bucket, &key, &req, snapshot)
            .await?;
        let doc = drain_verified_body(&req, body, 64 * 1024).await?;
        let new = cairn_xml::parse_retention(&doc)?;
        let now = self.clock.now();
        // A retain-until in the past would be an immediately-expired no-op "lock" — reject it rather
        // than store a misleading row.
        if new.retain_until <= now {
            return Err(Error::InvalidArgument(
                "x-amz-object-lock retain-until-date must be in the future".to_owned(),
            ));
        }
        let _stripe = self.lock_key_index(&bucket, &key).await?;
        let row = self
            .resolve_folded_lock_target(&bucket, &key, &req, snapshot)
            .await?;
        let bypass = self
            .governance_bypass_capability(&req, &bucket, &key, &row.version_id)
            .await?;
        // Captured before the mutation moves `bucket.name`/`key`; audited only on the success path.
        let audit_bucket = bucket.name.as_str().to_owned();
        let audit_key = key.as_str().to_owned();
        let operation = Mutation::SetObjectRetention {
            bucket: bucket.name,
            key,
            version_id: row.version_id.clone(),
            retention: Some(new),
            now,
            bypass,
        };
        match self
            .meta
            .submit(guard_object_version(&row, operation))
            .await
        {
            Ok(MutationOutcome::Ack) => {}
            Ok(_) => {
                return Err(Error::Internal(
                    "unexpected retention mutation outcome".to_owned(),
                ));
            }
            Err(cairn_types::MetaError::ObjectProtected) => return Err(Error::AccessDenied),
            Err(cairn_types::MetaError::ObjectVersionNotFound) => {
                return Err(missing_target_error(&req));
            }
            Err(cairn_types::MetaError::InvalidBucketState) => {
                return Err(Error::InvalidRequest(
                    "Bucket is missing Object Lock Configuration".to_owned(),
                ));
            }
            Err(error) => return Err(error.into()),
        }
        // Audit the mutation (ARCH 26.3, best-effort).
        self.audit(
            "PutObjectRetention",
            audit_bucket.as_str(),
            Some(audit_key.as_str()),
            None,
            None,
            req.principal.as_ref(),
        )
        .await;
        Ok(S3Response::status(StatusCode::OK).with_header("x-amz-request-id", &req.request_id))
    }

    async fn get_object_legal_hold(
        &self,
        req: &S3Request,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        let key = req.key.clone().expect("key present");
        let row = self
            .resolve_lock_target(&bucket, &key, req, snapshot)
            .await?;
        let state = self
            .meta
            .get_object_lock(&bucket.name, &key, &row.version_id)
            .await?;
        Ok(S3Response::xml(
            StatusCode::OK,
            cairn_xml::legal_hold_to_xml(state.legal_hold),
        )
        .with_header("x-amz-request-id", &req.request_id))
    }

    async fn put_object_legal_hold(
        &self,
        req: S3Request,
        body: cairn_types::BodyStream,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(&req).await?;
        let key = req.key.clone().expect("key present");
        let _ = self
            .resolve_lock_target(&bucket, &key, &req, snapshot)
            .await?;
        let doc = drain_verified_body(&req, body, 64 * 1024).await?;
        let on = cairn_xml::parse_legal_hold(&doc)?;
        let _stripe = self.lock_key_index(&bucket, &key).await?;
        let row = self
            .resolve_folded_lock_target(&bucket, &key, &req, snapshot)
            .await?;
        // Captured before the mutation moves `bucket.name`/`key`; audited only on the success path.
        let audit_bucket = bucket.name.as_str().to_owned();
        let audit_key = key.as_str().to_owned();
        let operation = Mutation::SetObjectLegalHold {
            bucket: bucket.name,
            key,
            version_id: row.version_id.clone(),
            on,
        };
        match self
            .meta
            .submit(guard_object_version(&row, operation))
            .await
        {
            Ok(MutationOutcome::Ack) => {}
            Ok(_) => {
                return Err(Error::Internal(
                    "unexpected legal-hold mutation outcome".to_owned(),
                ));
            }
            Err(cairn_types::MetaError::ObjectVersionNotFound) => {
                return Err(missing_target_error(&req));
            }
            Err(cairn_types::MetaError::InvalidBucketState) => {
                return Err(Error::InvalidRequest(
                    "Bucket is missing Object Lock Configuration".to_owned(),
                ));
            }
            Err(error) => return Err(error.into()),
        }
        // Audit the mutation (ARCH 26.3, best-effort).
        self.audit(
            "PutObjectLegalHold",
            audit_bucket.as_str(),
            Some(audit_key.as_str()),
            None,
            None,
            req.principal.as_ref(),
        )
        .await;
        Ok(S3Response::status(StatusCode::OK).with_header("x-amz-request-id", &req.request_id))
    }

    /// Resolve the caller's pre-authorized governance-bypass capability.
    ///
    /// The Writer decides whether a mutation actually needs this capability while it holds the
    /// current lock row in the same savepoint as the destructive change. A denied capability is
    /// therefore represented as [`GovernanceBypass::Denied`], not as a request-level error:
    /// an unprotected delete or a non-weakening retention extension must still succeed even when a
    /// caller sent the bypass header but lacks the separate bypass permission.
    async fn governance_bypass_capability(
        &self,
        req: &S3Request,
        bucket: &Bucket,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<GovernanceBypass> {
        let header_set = match req.header("x-amz-bypass-governance-retention") {
            None => false,
            Some(value) if value.eq_ignore_ascii_case("true") => true,
            Some(value) if value.eq_ignore_ascii_case("false") => false,
            Some(_) => {
                return Err(Error::InvalidArgument(
                    "x-amz-bypass-governance-retention must be true or false".to_owned(),
                ));
            }
        };
        if !header_set {
            return Ok(GovernanceBypass::Denied);
        }
        match self
            .authorize(
                req,
                bucket,
                Action::BypassGovernanceRetention,
                Resource::Object {
                    bucket: bucket.name.clone(),
                    key: key.clone(),
                },
                Some(version),
            )
            .await
        {
            Ok(_) => Ok(GovernanceBypass::Authorized),
            Err(Error::AccessDenied) => Ok(GovernanceBypass::Denied),
            Err(error) => Err(error),
        }
    }

    async fn get_bucket_object_lock(&self, req: &S3Request) -> Result<S3Response> {
        let bucket = self.fetch_bucket(req).await?;
        let config = self.bucket_object_lock_config(&bucket.name).await?;
        if !config.enabled {
            return Ok(S3Response::xml(
                StatusCode::NOT_FOUND,
                cairn_xml::error_document(
                    "ObjectLockConfigurationNotFoundError",
                    "Object Lock configuration does not exist for this bucket",
                    &resource_path(req),
                    &req.request_id,
                ),
            ));
        }
        Ok(S3Response::xml(
            StatusCode::OK,
            cairn_xml::object_lock_configuration_to_xml(&config),
        )
        .with_header("x-amz-request-id", &req.request_id))
    }

    async fn put_bucket_object_lock(
        &self,
        req: S3Request,
        body: cairn_types::BodyStream,
    ) -> Result<S3Response> {
        let bucket = self.fetch_bucket(&req).await?;
        let doc = drain_verified_body(&req, body, 64 * 1024).await?;
        let config = cairn_xml::parse_object_lock_configuration(&doc)?;
        match self
            .meta
            .submit(Mutation::UpdateObjectLockConfiguration {
                bucket: bucket.name,
                default_retention: config.default_retention,
            })
            .await
        {
            Ok(MutationOutcome::Ack) => {}
            Ok(_) => {
                return Err(Error::Internal(
                    "unexpected Object Lock configuration outcome".to_owned(),
                ));
            }
            Err(cairn_types::MetaError::InvalidBucketState) => {
                return Err(Error::InvalidBucketState(
                    "Object Lock can be enabled only when the bucket is created".to_owned(),
                ));
            }
            Err(cairn_types::MetaError::InvalidObjectLockState) => {
                return Err(Error::InvalidArgument(
                    "invalid Object Lock configuration".to_owned(),
                ));
            }
            Err(error) => return Err(error.into()),
        }
        Ok(S3Response::status(StatusCode::OK).with_header("x-amz-request-id", &req.request_id))
    }

    /// Load the bucket's object-TTL configuration when the extension is enabled.
    ///
    /// A malformed stored document is a server configuration error, not a client error: fail
    /// closed rather than silently treating TTL as disabled.
    async fn object_ttl_config(&self, bucket: &BucketName) -> Result<Option<ObjectTtlConfig>> {
        let Some(doc) = self
            .meta
            .get_bucket_config(bucket, ConfigAspect::ObjectTtl)
            .await?
        else {
            return Ok(None);
        };
        let config: ObjectTtlConfig = serde_json::from_str(&doc.0).map_err(|error| {
            tracing::error!(
                bucket = %bucket.as_str(),
                error = %error,
                "invalid object TTL bucket configuration"
            );
            Error::Internal("invalid object TTL configuration".to_owned())
        })?;
        Ok(config.enabled.then_some(config))
    }

    /// Parse and validate the opt-in object TTL header for a write.
    ///
    /// Returns `None` when the header is absent or the bucket has not opted in. In that case the
    /// header remains ordinary user metadata, matching S3's treatment of unknown `x-amz-meta-*`
    /// keys.
    async fn object_ttl_for_write(
        &self,
        bucket: &BucketName,
        req: &S3Request,
    ) -> Result<Option<(TtlSpec, u64)>> {
        let Some(value) = req.header("x-amz-meta-object-expires") else {
            return Ok(None);
        };
        let Some(config) = self.object_ttl_config(bucket).await? else {
            return Ok(None);
        };
        Ok(Some((object_ttl::parse(value)?, config.max_ttl_secs)))
    }

    /// The standard `x-amz-expiration` value for a current object under the bucket's lifecycle
    /// rules.
    ///
    /// Best-effort: a lifecycle read or parse failure omits the header rather than failing an
    /// object request that has already succeeded. S3 reports this header only for current
    /// versions, so callers must check `is_latest` before using it.
    async fn lifecycle_expiration_header(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
        size: u64,
        last_modified: Timestamp,
    ) -> Option<String> {
        let doc = match self
            .meta
            .get_bucket_config(bucket, ConfigAspect::Lifecycle)
            .await
        {
            Ok(Some(doc)) => doc,
            Ok(None) => return None,
            Err(error) => {
                tracing::warn!(
                    bucket = %bucket.as_str(),
                    error = %error,
                    "lifecycle expiration header: bucket configuration read failed"
                );
                return None;
            }
        };
        let rules = match cairn_lifecycle::parse_lifecycle(doc.0.as_bytes()) {
            Ok(rules) => rules,
            Err(error) => {
                tracing::warn!(
                    bucket = %bucket.as_str(),
                    error = %error,
                    "lifecycle expiration header: stored lifecycle configuration is invalid"
                );
                return None;
            }
        };
        let tags = if rules
            .iter()
            .any(|rule| rule.enabled && !rule.filter.tags.is_empty())
        {
            match self.meta.get_object_tags(bucket, key, version).await {
                Ok(tags) => tags,
                Err(error) => {
                    tracing::warn!(
                        bucket = %bucket.as_str(),
                        error = %error,
                        "lifecycle expiration header: object tags read failed"
                    );
                    return None;
                }
            }
        } else {
            Vec::new()
        };
        let (expires, rule_id) =
            cairn_lifecycle::earliest_expiration(&rules, key.as_str(), size, &tags, last_modified)?;
        Some(format_expiration_header(expires, rule_id))
    }

    /// Append `x-amz-object-lock-*` headers to a GET/HEAD response when the bucket has Object Lock
    /// enabled and the version carries protection. Buckets without Object Lock pay only one cached
    /// config read; the per-version lock read happens only for lock-enabled buckets.
    async fn append_lock_headers(
        &self,
        resp: S3Response,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<S3Response> {
        if !self.bucket_object_lock_config(bucket).await?.enabled {
            return Ok(resp);
        }
        let state = self.meta.get_object_lock(bucket, key, version).await?;
        let mut resp = resp;
        if let Some(ret) = state.retention {
            resp = resp
                .with_header("x-amz-object-lock-mode", cairn_xml::lock_mode_str(ret.mode))
                .with_header(
                    "x-amz-object-lock-retain-until-date",
                    cairn_xml::format_iso8601(ret.retain_until),
                );
        }
        Ok(resp.with_header(
            "x-amz-object-lock-legal-hold",
            if state.legal_hold { "ON" } else { "OFF" },
        ))
    }

    /// Best-effort per-event audit entry for a MUTATING S3 op (ARCH 26.3: both the S3 and
    /// management surfaces are audited — the S3 data plane was the missing half). Submits through
    /// the single writer exactly like `emit_events`: a failed audit write must never fail the
    /// request, and the group-commit writer amortizes these across concurrent mutations. The
    /// submit is awaited so the row is queued before the handler returns, but its result is
    /// discarded. Single-object DELETE does NOT call this: it co-commits its audit row in the
    /// delete savepoint via `Mutation::DeleteWithActivity`, so a successful delete waits for one
    /// durable commit and never acknowledges from a transaction whose activity insert failed.
    /// Reads are NOT audited (the request-metrics aggregate covers read volume); only mutating
    /// handlers call this. `principal` is `None` for an anonymous requester a public bucket policy
    /// allowed to mutate — still audited, with a `None` actor (the write DID happen; ARCH 26.3
    /// records "the actor", which may legitimately be anonymous). Never bind the principal via a
    /// fallible `require_principal(..)?` around this: an anonymous-permitted mutation carries no
    /// principal, and failing the request for a missing actor would break the very write policy
    /// just allowed.
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors the audit identity fields it shares with audit()"
    )]
    fn activity_entry(
        &self,
        action: &str,
        bucket: &str,
        key: Option<&str>,
        size: Option<u64>,
        etag: Option<&str>,
        principal: Option<&Principal>,
        at: cairn_types::time::Timestamp,
    ) -> cairn_types::meta::ActivityEntry {
        cairn_types::meta::ActivityEntry {
            id: uuid::Uuid::new_v4().simple().to_string(),
            action: action.to_owned(),
            bucket: Some(bucket.to_owned()),
            key: key.map(str::to_owned),
            size,
            etag: etag.map(|e| e.trim_matches('"').to_owned()),
            actor: principal.map(|p| p.access_key_id.clone()),
            at,
        }
    }

    async fn audit(
        &self,
        action: &str,
        bucket: &str,
        key: Option<&str>,
        size: Option<u64>,
        etag: Option<&str>,
        principal: Option<&Principal>,
    ) {
        let entry =
            self.activity_entry(action, bucket, key, size, etag, principal, self.clock.now());
        let _ = self
            .meta
            .submit(cairn_types::meta::Mutation::RecordActivity(Box::new(entry)))
            .await;
    }

    /// Read the bucket's notification config once (best-effort). A read/parse failure is logged
    /// and treated as no endpoints so notifications never fail an object operation.
    async fn load_notification_config(&self, bucket: &BucketName) -> Option<NotificationConfig> {
        match self
            .meta
            .get_bucket_config(bucket, ConfigAspect::Notification)
            .await
        {
            Ok(Some(doc)) => {
                Some(serde_json::from_str::<NotificationConfig>(&doc.0).unwrap_or_default())
            }
            Ok(None) => None,
            Err(error) => {
                tracing::warn!(bucket = %bucket.as_str(), %error, "notification configuration read failed (best-effort)");
                None
            }
        }
    }

    /// Build the webhook-outbox entries for one object event from an already-loaded config.
    #[allow(clippy::too_many_arguments)]
    fn event_webhooks(
        &self,
        config: Option<&NotificationConfig>,
        bucket: &BucketName,
        key: &ObjectKey,
        version_id: &VersionId,
        event: EventKind,
        size: Option<u64>,
        etag: Option<&str>,
        now: cairn_types::Timestamp,
    ) -> Vec<WebhookEntry> {
        let Some(config) = config else {
            return Vec::new();
        };
        if config.is_empty() {
            return Vec::new();
        }
        let mut entries = Vec::new();
        for ep in &config.endpoints {
            if !ep.matches(event, key.as_str()) {
                continue;
            }
            let payload = build_event_payload(
                &self.region,
                bucket,
                key,
                version_id,
                event,
                size,
                etag,
                now,
            );
            entries.push(WebhookEntry {
                // A unique id per emitted event: each distinct object event is one at-least-once
                // delivery. (A version-derived id would collide across keys in an unversioned
                // bucket, where every object shares the `null` sentinel version.) The endpoint id
                // prefix keeps the row readable in the outbox.
                id: format!("{}-{}", ep.id, uuid::Uuid::new_v4().simple()),
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: version_id.clone(),
                event,
                endpoint_id: ep.id.clone(),
                payload,
                attempts: 0,
                next_attempt_at: now,
                status: WebhookStatus::Pending,
                last_error: None,
                priority: 0,
                lease_until: None,
            });
        }
        entries
    }

    /// Emit event notifications for an object event (ARCH 20-style), reading the bucket's
    /// webhook configuration once and submitting one outbox batch. Best-effort: a notification
    /// failure never fails the object operation.
    #[allow(clippy::too_many_arguments)]
    async fn emit_events(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version_id: &VersionId,
        event: EventKind,
        size: Option<u64>,
        etag: Option<&str>,
        now: cairn_types::Timestamp,
    ) {
        let config = self.load_notification_config(bucket).await;
        let entries = self.event_webhooks(
            config.as_ref(),
            bucket,
            key,
            version_id,
            event,
            size,
            etag,
            now,
        );
        if entries.is_empty() {
            return;
        }
        if let Err(error) = self.meta.submit(Mutation::EnqueueWebhooks(entries)).await {
            tracing::warn!(bucket = %bucket.as_str(), key = ?key.as_str(), %error, "event notification enqueue failed (best-effort)");
        }
    }

    // --- helpers ---

    fn require_principal<'a>(&self, req: &'a S3Request) -> Result<&'a Principal> {
        req.principal.as_ref().ok_or(Error::AccessDenied)
    }

    /// Authorize an account/service operation that has no existing bucket from which to load a
    /// resource policy, ACL, ownership mode, or bucket BPA. Long-term authenticated users retain
    /// Cairn's historical service-operation baseline, but the normal engine still applies any
    /// matching identity-policy Deny. Sessions deliberately receive no such baseline and need an
    /// explicit Allow in their scoped policy (ARCH 14/15).
    fn authorize_service_action(
        &self,
        req: &S3Request,
        action: Action,
        resource: Resource,
    ) -> Result<()> {
        let principal = self.require_principal(req)?;
        let requester = if principal.is_session {
            RequesterClass::AuthenticatedMember(principal.user_id.clone())
        } else {
            // `OwnerOrAdmin` is the engine's implicit authenticated baseline class. For an
            // account-level operation there is no bucket owner to distinguish ordinary members
            // from administrators, and both were historically allowed after authentication.
            RequesterClass::OwnerOrAdmin(principal.user_id.clone())
        };
        let input = AuthzInput {
            requester,
            is_session: principal.is_session,
            action,
            resource,
            // No existing bucket owns an account/service resource. The field is irrelevant when
            // there is no resource policy or ACL, so retain the requester's stable identity.
            bucket_owner: principal.user_id.clone(),
            account_bpa: PublicAccessBlock::default(),
            bucket_bpa: PublicAccessBlock::default(),
            policy: None,
            user_policy: principal.user_policy.clone(),
            bucket_acl: None,
            object_acl: None,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            context: build_context(req, self.clock.now()),
        };
        match self.authz.evaluate(&input) {
            Decision::Allow => Ok(()),
            Decision::Deny(_) => Err(Error::AccessDenied),
        }
    }

    /// Fetch the target bucket (NoSuchBucket if absent). Authorization is applied centrally in
    /// `bucket_op`/`object_op`, so handlers only fetch.
    async fn fetch_bucket(&self, req: &S3Request) -> Result<Bucket> {
        let name = req.bucket.clone().expect("bucket present");
        self.meta
            .get_bucket(&name)
            .await?
            .ok_or(Error::NoSuchBucket)
    }

    /// Evaluate the full authorization decision (ARCH 15): assemble the requester class, the
    /// account/bucket Block Public Access settings, the bucket policy, and the request context,
    /// then run the pure policy engine.
    async fn authorize(
        &self,
        req: &S3Request,
        bucket: &Bucket,
        action: Action,
        resource: Resource,
        // The object version whose ACL + tags the policy conditions evaluate against, when a
        // specific version is being acted on (a `?versionId` read, or a versioned copy source).
        // `None` selects the current version (audit #33).
        acl_version: Option<&VersionId>,
    ) -> Result<AuthorizedObjectSnapshot> {
        let requester = match req.principal.as_ref() {
            // A temporary session credential is least-privilege: it never inherits the owner/admin
            // short-circuit, so its access is exactly what its scoped policy grants (ARCH 14).
            Some(p) if p.is_session => RequesterClass::AuthenticatedMember(p.user_id.clone()),
            Some(p) if p.role == Role::Administrator || p.user_id == bucket.owner_id => {
                RequesterClass::OwnerOrAdmin(p.user_id.clone())
            }
            Some(p) => RequesterClass::AuthenticatedMember(p.user_id.clone()),
            None => RequesterClass::Anonymous,
        };
        let account_bpa = self.meta.get_account_public_access_block().await?;
        // Corrupt security configs MUST fail closed (ARCH 15.3/15.5): a BPA doc that does not
        // parse must not silently open access, and an unparseable policy must not silently drop
        // its (possibly Deny) statements. Typed reads are parsed once and cached in the metadata
        // cache entry (invalidated with the config aspect) instead of re-parsed per request.
        let bucket_bpa = self
            .meta
            .get_bucket_public_access_block(&bucket.name)
            .await?
            .unwrap_or_default();
        let policy = self.meta.get_bucket_policy(&bucket.name).await?;
        // The object's ACL row + tags feed ONLY policy/ACL conditions, so resolve (and read) them
        // only when something can consult them: a bucket policy, an identity policy, or enabled ACLs
        // (ownership != BucketOwnerEnforced). For a default bucket with no policy this skips two
        // uncached object_versions/tags reads per op entirely — the hot-path win for GET/HEAD/DELETE,
        // whose decision is then fixed by requester class + BPA (already loaded), which the ACL row
        // and tags never influence. When they ARE needed, resolve the version the conditions evaluate
        // against (audit #33): the named version for a `?versionId` read / versioned copy source,
        // otherwise the current version. Shared by the ACL and tag paths below.
        let needs_object_meta = policy.is_some()
            || req
                .principal
                .as_ref()
                .is_some_and(|p| p.user_policy.is_some())
            || bucket.ownership_mode != cairn_types::authz::OwnershipMode::BucketOwnerEnforced;
        // Decide against exactly the row the request will serve: an acknowledged overwrite may
        // still be waiting to fold, so the overlay supplies its row, ACL, and carried tags.
        let mut snapshot_row = None;
        let (acl_row, existing_tags) = if needs_object_meta {
            match &resource {
                Resource::Object { key, .. } => {
                    let row = self.lookup_version(bucket, key, acl_version).await?;
                    let tags = match &row {
                        Some(row) => self.object_tags_for_resolved(bucket, key, row).await?,
                        None => Vec::new(),
                    };
                    snapshot_row = row.clone();
                    (row, tags)
                }
                Resource::Service | Resource::Bucket(_) => (None, Vec::new()),
            }
        } else {
            (None, Vec::new())
        };
        // Load ACLs only when ownership mode keeps them enabled; under BucketOwnerEnforced
        // (the default) ACLs are disabled, so this stays a no-op on the hot path.
        let (bucket_acl, object_acl) =
            if bucket.ownership_mode == cairn_types::authz::OwnershipMode::BucketOwnerEnforced {
                (None, None)
            } else {
                let bucket_acl = self.meta.get_bucket_acl(&bucket.name).await?;
                (bucket_acl, acl_row.as_ref().and_then(|row| row.acl.clone()))
            };
        let object_snapshot = if needs_object_meta && matches!(&resource, Resource::Object { .. }) {
            match snapshot_row {
                Some(row) => AuthorizedObjectSnapshot::Present {
                    row: Box::new(row),
                    tags: existing_tags.clone(),
                },
                None => AuthorizedObjectSnapshot::Absent,
            }
        } else {
            AuthorizedObjectSnapshot::NotConsulted
        };
        // Parse any request-supplied tags so policies conditioned on
        // s3:ExistingObjectTag/aws:RequestTag evaluate correctly (ARCH 15.6, Medium #5) — the
        // existing (or overlay-carried) tags were resolved with the version above (audit #33).
        // The request tags come from the inline `x-amz-tagging` header (a PutObject/copy
        // form-encoded tag set).
        let request_tags = parse_tagging_header(req.header("x-amz-tagging"));
        let mut context = build_context(req, self.clock.now());
        context.existing_tags = existing_tags;
        context.request_tags = request_tags;
        // The requester's attached identity policy (loaded at auth time), evaluated in union with
        // the bucket policy. `None` for anonymous requesters and users without one.
        let user_policy = req.principal.as_ref().and_then(|p| p.user_policy.clone());
        let input = AuthzInput {
            requester,
            // A session credential is governed solely by its own scoped policy (ARCH 14): the authz
            // engine must not widen it via a bucket policy / ACL that names the parent user.
            is_session: req.principal.as_ref().is_some_and(|p| p.is_session),
            action,
            resource,
            bucket_owner: bucket.owner_id.clone(),
            account_bpa,
            bucket_bpa,
            policy,
            user_policy,
            bucket_acl,
            object_acl,
            ownership_mode: bucket.ownership_mode,
            context,
        };
        match self.authz.evaluate(&input) {
            Decision::Allow => Ok(object_snapshot),
            Decision::Deny(_) => Err(Error::AccessDenied),
        }
    }

    /// The effective Block Public Access settings for `bucket`: union (logical OR) of the
    /// account-wide and bucket-level toggles, matching S3 and the authorization engine.
    async fn effective_public_access_block(
        &self,
        bucket: &BucketName,
    ) -> Result<PublicAccessBlock> {
        let account = self.meta.get_account_public_access_block().await?;
        let bucket_bpa = self
            .meta
            .get_bucket_public_access_block(bucket)
            .await?
            .unwrap_or_default();
        Ok(PublicAccessBlock {
            block_public_acls: account.block_public_acls || bucket_bpa.block_public_acls,
            ignore_public_acls: account.ignore_public_acls || bucket_bpa.ignore_public_acls,
            block_public_policy: account.block_public_policy || bucket_bpa.block_public_policy,
            restrict_public_buckets: account.restrict_public_buckets
                || bucket_bpa.restrict_public_buckets,
        })
    }

    /// `BlockPublicAcls`: reject an ACL write that grants access to a public group.
    async fn reject_public_acl_if_blocked(&self, bucket: &BucketName, acl: &Acl) -> Result<()> {
        if !cairn_authz::acl_grants_public(acl) {
            return Ok(());
        }
        if self
            .effective_public_access_block(bucket)
            .await?
            .block_public_acls
        {
            return Err(Error::AccessDenied);
        }
        Ok(())
    }

    /// `BlockPublicPolicy`: reject storing a bucket policy with a public-principal Allow.
    async fn reject_public_policy_if_blocked(
        &self,
        bucket: &BucketName,
        policy: &cairn_types::authz::Policy,
    ) -> Result<()> {
        if !cairn_authz::policy_grants_public(policy) {
            return Ok(());
        }
        if self
            .effective_public_access_block(bucket)
            .await?
            .block_public_policy
        {
            return Err(Error::AccessDenied);
        }
        Ok(())
    }

    /// Resolve replication intent without confusing missing configuration with a read/parse
    /// failure. Every matching ordinary write must record intent in its metadata commit (ARCH 20.3).
    async fn replication_config(
        &self,
        bucket: &Bucket,
    ) -> Result<Option<cairn_replication::ReplicationConfig>> {
        if bucket.versioning != VersioningState::Enabled {
            return Ok(None);
        }
        self.meta
            .get_bucket_config(&bucket.name, ConfigAspect::Replication)
            .await?
            .map(|doc| {
                cairn_replication::parse_replication(doc.0.as_bytes()).map_err(|_| {
                    Error::Internal("stored replication configuration is malformed".to_owned())
                })
            })
            .transpose()
    }

    /// Build entries for every matching destination. Delete markers additionally require the
    /// rule's delete-marker setting; object creates match the effective initial tag set.
    async fn replication_outbox(
        &self,
        bucket: &Bucket,
        key: &ObjectKey,
        version_id: &VersionId,
        op: ReplicationOp,
        tags: &[(String, String)],
    ) -> Result<Vec<OutboxEntry>> {
        let cfg = self.replication_config(bucket).await?;
        Ok(self.replication_outbox_for_config(bucket, key, version_id, op, tags, cfg.as_ref()))
    }

    fn replication_outbox_for_config(
        &self,
        bucket: &Bucket,
        key: &ObjectKey,
        version_id: &VersionId,
        op: ReplicationOp,
        tags: &[(String, String)],
        cfg: Option<&cairn_replication::ReplicationConfig>,
    ) -> Vec<OutboxEntry> {
        let Some(cfg) = cfg else {
            return Vec::new();
        };
        let is_marker = op == ReplicationOp::DeleteMarker;
        // Fan-out (ARCH 20.2): one outbox entry per distinct destination target whose
        // highest-priority rule matches. A single matching target — or keyspace-partitioned rules
        // with disjoint prefixes — yields exactly one entry (the prior single-winner behaviour).
        let now = self.clock.now();
        cfg.matching_rules_for_all(key.as_str(), tags, is_marker)
            .into_iter()
            .map(|rule| {
                cairn_replication::outbox_entry_for(
                    uuid::Uuid::new_v4().simple().to_string(),
                    bucket.name.clone(),
                    key.clone(),
                    version_id.clone(),
                    op,
                    rule.id.clone(),
                    rule.target_arn.clone(),
                    now,
                    rule.priority,
                )
            })
            .collect()
    }

    /// Resolve one object version while observing acknowledged writes still in the overlay.
    ///
    /// An absent `version` selects the current version: a pending overlay row is the newest
    /// acknowledgement, so it wins over the index. A named version is served from the overlay
    /// only when it names that pending row; otherwise the overlay is folded first so an older
    /// pending version or tag state is visible in SQLite. Every object lookup goes through here.
    async fn lookup_version(
        &self,
        bucket: &Bucket,
        key: &ObjectKey,
        version: Option<&VersionId>,
    ) -> Result<Option<ObjectVersionRow>> {
        match version {
            Some(version_id) => {
                if let Some((row, _)) = self
                    .overlay
                    .as_ref()
                    .and_then(|overlay| overlay.latest_with_tags(bucket, key))
                    && row.version_id == *version_id
                {
                    return Ok(Some((*row).clone()));
                }
                self.wait_overlay_key(bucket, key).await?;
                Ok(self.meta.get_version(&bucket.name, key, version_id).await?)
            }
            None => {
                if let Some((row, _)) = self
                    .overlay
                    .as_ref()
                    .and_then(|overlay| overlay.latest_with_tags(bucket, key))
                {
                    return Ok(Some((*row).clone()));
                }
                Ok(self.meta.current_version(&bucket.name, key).await?)
            }
        }
    }

    /// The tag set for a resolved version: the overlay's carried initial tags while that exact
    /// row is still pending, otherwise the folded SQLite tag table.
    async fn object_tags_for_resolved(
        &self,
        bucket: &Bucket,
        key: &ObjectKey,
        row: &ObjectVersionRow,
    ) -> Result<Vec<(String, String)>> {
        if let Some((pending, tags)) = self
            .overlay
            .as_ref()
            .and_then(|overlay| overlay.latest_with_tags(bucket, key))
            && pending.id == row.id
            && pending.version_id == row.version_id
        {
            return Ok((*tags).clone());
        }
        Ok(self
            .meta
            .get_object_tags(&bucket.name, key, &row.version_id)
            .await?)
    }

    /// Serialize a tag/ACL mutation with the key's overlay fold: hold the key's stripe and wait
    /// for that key to fold before resolving and mutating its SQLite row.
    async fn lock_key_index<'a>(
        &'a self,
        bucket: &Bucket,
        key: &ObjectKey,
    ) -> Result<Option<tokio::sync::MutexGuard<'a, ()>>> {
        match &self.overlay {
            Some(overlay) => {
                let stripe = overlay.stripe(&bucket.name, key).await;
                overlay
                    .wait_key(bucket, key)
                    .await
                    .map_err(|error| Error::Internal(error.to_string()))?;
                Ok(Some(stripe))
            }
            None => Ok(None),
        }
    }

    /// Resolve the current (or hidden-by-delete-marker) object version for a read.
    async fn resolve_object(
        &self,
        req: &S3Request,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<(ObjectVersionRow, Bucket)> {
        let bucket = self.fetch_bucket(req).await?;
        let key = req.key.clone().expect("key present");
        let named = req.query("versionId").is_some();
        let version_id = req
            .query("versionId")
            .map(|v| VersionId::from_string(v.to_owned()));
        let row = if let Some(row) = authorized_snapshot_row(snapshot, named)? {
            row.clone()
        } else {
            self.lookup_version(&bucket, &key, version_id.as_ref())
                .await?
                .ok_or(if named {
                    Error::NoSuchVersion
                } else {
                    Error::NoSuchKey
                })?
        };
        if row.is_delete_marker {
            return Err(Error::NoSuchKey);
        }
        self.ensure_object_visible(req, &row)?;
        Ok((row, bucket))
    }

    /// Whether an object version is past its opt-in TTL deadline. Expired rows remain in the index
    /// until the TTL sweep reclaims them but are hidden from every object-facing path.
    fn object_is_expired(&self, row: &ObjectVersionRow) -> bool {
        row.expire_at
            .is_some_and(|expires| expires <= self.clock.now())
    }

    /// One visibility predicate shared by GET/HEAD, copy sources, and metadata handlers.
    fn ensure_object_visible(&self, req: &S3Request, row: &ObjectVersionRow) -> Result<()> {
        if !self.object_is_expired(row) {
            return Ok(());
        }
        Err(if req.query("versionId").is_some() {
            Error::NoSuchVersion
        } else {
            Error::NoSuchKey
        })
    }

    async fn open_object_payload(
        &self,
        bucket: &Bucket,
        row: &ObjectVersionRow,
        path: &StoragePath,
        archive: Option<&ArchiveState>,
        range: Option<ByteRange>,
    ) -> Result<BlobReadHandle> {
        // An eligible hot version can also transition between authorization and
        // opening its inode. Do not pay for a second lookup on ordinary stores,
        // unversioned keys or bodies that cannot be physically archived.
        let reclamation = if let Some(fence) = self.archive_read_fence.as_ref()
            && !row.version_id.is_null()
            && row.sse_descriptor.is_none()
            && row.compression == CompressionDescriptor::Uncompressed
            && row.multipart_parts.is_none()
            && row.internal_blake3.is_some()
            && row.size_logical <= cairn_types::archive::MAX_ARCHIVE_BYTES
        {
            // Revocation precedes replacement. Recheck the exact authorized version after
            // acquiring the fence, which keeps the payload stable until open_raw pins its
            // descriptor (or buffers a small payload). Streaming and sendfile can then outlive it.
            let guard = fence.read_bucket(bucket.name.as_str()).await;
            if self
                .meta
                .get_bucket(&bucket.name)
                .await?
                .is_none_or(|live| live.incarnation_id != bucket.incarnation_id)
            {
                return Err(Error::OperationAborted);
            }
            let current = self
                .lookup_version(bucket, &row.key, Some(&row.version_id))
                .await?
                .filter(|current| {
                    current.id == row.id && current.storage_path.as_ref() == Some(path)
                })
                .ok_or(Error::OperationAborted)?;
            let state = readable_archive(&current, self.clock.now())?;
            if let Some(archive) = archive
                && state.as_ref().is_none_or(|live| {
                    live.target != archive.target
                        || live.remote_key != archive.remote_key
                        || live.remote_version != archive.remote_version
                })
            {
                return Err(Error::OperationAborted);
            }
            Some(guard)
        } else {
            None
        };

        // SSE-S3 (ARCH 27): resolve the DEK and the persisted CRNB format expectation together.
        let cipher = match row.sse_descriptor.as_deref() {
            Some(d) => self.open_sse_cipher(d)?,
            None => cairn_types::blob::BlobCipher::KnownPlaintext,
        };
        if let Some(guard) = reclamation {
            // If the request is cancelled, the blocking probe must retain the fence until its
            // open has finished. On success, release it now rather than for the life of the body.
            let slot = Arc::new(std::sync::Mutex::new(Some(guard)));
            let lease = ReadBufferLease::new(slot.clone());
            let opened = self
                .blob
                .open_raw_guarded(
                    path,
                    range,
                    cipher,
                    &row.compression,
                    row.size_logical,
                    lease,
                )
                .await?;
            drop(
                slot.lock()
                    .expect("archive read fence lock poisoned")
                    .take(),
            );
            return Ok(opened);
        }
        Ok(self
            .blob
            .open_raw(path, range, cipher, &row.compression, row.size_logical)
            .await?)
    }

    /// Resolve a GET/HEAD read target with full delete-marker fidelity (ARCH 16, Medium #4).
    ///
    /// - A plain read (no `?versionId`) of a key whose latest version is a delete marker returns a
    ///   404 carrying `x-amz-delete-marker: true` and the marker's `x-amz-version-id`.
    /// - A read that names a delete marker's OWN `?versionId` returns 405 `MethodNotAllowed`
    ///   (a delete marker has no retrievable content), not 404.
    /// - Otherwise the live object version is returned.
    async fn resolve_read_target(
        &self,
        req: &S3Request,
        snapshot: &AuthorizedObjectSnapshot,
    ) -> Result<ReadTarget> {
        let named = req.query("versionId").is_some();
        let bucket = self.fetch_bucket(req).await?;
        let key = req.key.clone().expect("key present");
        let version_id = req
            .query("versionId")
            .map(|v| VersionId::from_string(v.to_owned()));
        if let Some(row) = authorized_snapshot_row(snapshot, named)? {
            if row.is_delete_marker {
                return Ok(ReadTarget::DeleteMarker(if named {
                    // Naming a delete marker's own version is a 405, not a 404.
                    method_not_allowed_marker(req, row)
                } else {
                    not_found_marker(req, row)
                }));
            }
            self.ensure_object_visible(req, row)?;
            return Ok(ReadTarget::Object(Box::new(row.clone())));
        }
        let row = self
            .lookup_version(&bucket, &key, version_id.as_ref())
            .await?
            .ok_or(if named {
                Error::NoSuchVersion
            } else {
                Error::NoSuchKey
            })?;
        if row.is_delete_marker {
            if named {
                // Naming a delete marker's own version is a 405, not a 404.
                return Ok(ReadTarget::DeleteMarker(method_not_allowed_marker(
                    req, &row,
                )));
            }
            return Ok(ReadTarget::DeleteMarker(not_found_marker(req, &row)));
        }
        self.ensure_object_visible(req, &row)?;
        Ok(ReadTarget::Object(Box::new(row)))
    }
}

/// The authorization-resolved object row snapshot (SEC-03). `NotConsulted` means the authorization
/// decision was independent of any object row (no policy/user policy/object ACL), so the handler
/// may resolve current state normally; `Absent`/`Present` pin the exact row that was authorized.
#[derive(Clone)]
enum AuthorizedObjectSnapshot {
    NotConsulted,
    Absent,
    Present {
        row: Box<ObjectVersionRow>,
        tags: Vec<(String, String)>,
    },
}

/// Resolve a handler target from the authorization snapshot. `None` asks the caller to perform its
/// normal current/version resolution (authorization did not depend on object state); an absent row
/// that authorization did consult fails with the version-appropriate missing error.
fn authorized_snapshot_row(
    snapshot: &AuthorizedObjectSnapshot,
    named_version: bool,
) -> Result<Option<&ObjectVersionRow>> {
    match snapshot {
        AuthorizedObjectSnapshot::NotConsulted => Ok(None),
        AuthorizedObjectSnapshot::Absent => Err(if named_version {
            Error::NoSuchVersion
        } else {
            Error::NoSuchKey
        }),
        AuthorizedObjectSnapshot::Present { row, .. } => Ok(Some(row.as_ref())),
    }
}

fn authorized_snapshot_tags(
    snapshot: &AuthorizedObjectSnapshot,
    named_version: bool,
) -> Result<Option<&[(String, String)]>> {
    match snapshot {
        AuthorizedObjectSnapshot::NotConsulted => Ok(None),
        AuthorizedObjectSnapshot::Absent => Err(if named_version {
            Error::NoSuchVersion
        } else {
            Error::NoSuchKey
        }),
        AuthorizedObjectSnapshot::Present { tags, .. } => Ok(Some(tags.as_slice())),
    }
}

fn missing_target_error(req: &S3Request) -> Error {
    if req.query("versionId").is_some() {
        Error::NoSuchVersion
    } else {
        Error::NoSuchKey
    }
}

fn guard_object_version(row: &ObjectVersionRow, operation: Mutation) -> Mutation {
    Mutation::GuardObjectVersion {
        bucket: row.bucket.clone(),
        key: row.key.clone(),
        version_id: row.version_id.clone(),
        expected_row_id: row.id.clone(),
        expected_updated_at: row.updated_at,
        operation: Box::new(operation),
    }
}

fn guarded_target_outcome(
    req: &S3Request,
    outcome: std::result::Result<MutationOutcome, cairn_types::MetaError>,
) -> Result<()> {
    match outcome {
        Ok(MutationOutcome::Ack) => Ok(()),
        Err(cairn_types::MetaError::ObjectVersionNotFound) => Err(missing_target_error(req)),
        Ok(other) => Err(Error::Internal(format!(
            "unexpected guarded object mutation outcome: {other:?}"
        ))),
        Err(error) => Err(error.into()),
    }
}

/// The outcome of resolving a GET/HEAD target: a live object version, or a delete-marker response
/// (a 404 for a hidden current version, or a 405 for a directly-named marker version).
enum ReadTarget {
    Object(Box<ObjectVersionRow>),
    DeleteMarker(S3Response),
}

/// The 404 returned when the latest version of a key is a delete marker: the marker's identity is
/// signaled via `x-amz-delete-marker` and `x-amz-version-id` (ARCH 16.1, Medium #4).
fn not_found_marker(req: &S3Request, marker: &ObjectVersionRow) -> S3Response {
    let body = cairn_xml::error_document(
        "NoSuchKey",
        "The specified key does not exist.",
        &resource_path(req),
        &req.request_id,
    );
    let mut resp = S3Response::xml(StatusCode::NOT_FOUND, body)
        .with_header("x-amz-delete-marker", "true")
        .with_header("x-amz-request-id", &req.request_id);
    if !marker.version_id.is_null() {
        resp = resp.with_header("x-amz-version-id", marker.version_id.as_str());
    }
    resp
}

/// The 405 returned when a GET/HEAD names a delete marker's own version id (ARCH 16.1, Medium #4).
fn method_not_allowed_marker(req: &S3Request, marker: &ObjectVersionRow) -> S3Response {
    let body = cairn_xml::error_document(
        "MethodNotAllowed",
        "The specified method is not allowed against this resource.",
        &resource_path(req),
        &req.request_id,
    );
    let mut resp = S3Response::xml(StatusCode::METHOD_NOT_ALLOWED, body)
        .with_header("x-amz-delete-marker", "true")
        .with_header("x-amz-request-id", &req.request_id);
    if !marker.version_id.is_null() {
        resp = resp.with_header("x-amz-version-id", marker.version_id.as_str());
    }
    resp
}

fn resource_path(req: &S3Request) -> String {
    match (&req.bucket, &req.key) {
        (Some(b), Some(k)) => format!("/{}/{}", b.as_str(), k.as_str()),
        (Some(b), None) => format!("/{}", b.as_str()),
        _ => "/".to_owned(),
    }
}

/// Assemble the authorization condition/request context from the request.
fn build_context(req: &S3Request, now: cairn_types::Timestamp) -> RequestContext {
    RequestContext {
        source: req.source,
        secure_transport: req.secure,
        referer: req.header("referer").map(str::to_owned),
        user_agent: req.header("user-agent").map(str::to_owned),
        now,
        prefix: req.query("prefix").map(str::to_owned),
        delimiter: req
            .query("delimiter")
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        max_keys: req.query("max-keys").and_then(|s| s.parse().ok()),
        canned_acl: req.header("x-amz-acl").map(str::to_owned),
        content_sha256: req.header("x-amz-content-sha256").map(str::to_owned),
        version_id: req
            .query("versionId")
            .map(|v| VersionId::from_string(v.to_owned())),
        existing_tags: Vec::new(),
        request_tags: Vec::new(),
    }
}

/// Known S3 object subresource selectors that must never be silently ignored; their presence must
/// route to NotImplemented rather than fall through to a data-plane handler (which would let
/// `PUT key?acl` overwrite the object body). A keyword belongs here even when Cairn DOES serve it
/// for some methods — every handled arm sits above the guard in `object_op`, so listing the keyword
/// only catches the method/selector pairs with no handler: `PUT key?attributes` (would overwrite
/// the body), `DELETE key?uploads` (would delete the object), an `acl` DELETE — which S3 has no
/// operation for — and so on.
const UNHANDLED_OBJECT_SUBRESOURCES: &[&str] = &[
    "acl",
    "attributes",
    "legal-hold",
    "restore",
    "retention",
    "select",
    "torrent",
    "uploadId",
    "uploads",
];

/// Known S3 bucket subresource selectors that must never be silently ignored. A keyword belongs
/// here even when Cairn DOES serve it for some methods — the handled arms sit above the guard in
/// `bucket_op`, so listing the keyword only catches the method/selector pairs with no handler
/// (e.g. `DELETE ?ownershipControls`, which would otherwise execute the bare verb and destroy the
/// bucket). `delete` is listed too: its one served pair (`POST ?delete`) now sits above the guard,
/// so listing it stops `DELETE /b?delete` — a plausible client typo — from destroying the bucket.
const UNHANDLED_BUCKET_SUBRESOURCES: &[&str] = &[
    "accelerate",
    "acl",
    "analytics",
    "cors",
    "delete",
    "encryption",
    "intelligent-tiering",
    "inventory",
    "lifecycle",
    "location",
    "logging",
    "metrics",
    "notification",
    "object-lock",
    "ownershipControls",
    "policy",
    "policyStatus",
    "publicAccessBlock",
    "replication",
    "requestPayment",
    "restore",
    "tagging",
    "uploads",
    "versioning",
    "versions",
    "website",
];

fn unhandled_object_subresource(req: &S3Request) -> bool {
    UNHANDLED_OBJECT_SUBRESOURCES
        .iter()
        .any(|k| req.has_query(k))
}

fn unhandled_bucket_subresource(req: &S3Request) -> bool {
    UNHANDLED_BUCKET_SUBRESOURCES
        .iter()
        .any(|k| req.has_query(k))
}

/// The default private ACL: the owner has full control.
fn default_owner_acl(owner: &cairn_types::id::UserId) -> Acl {
    Acl {
        owner: owner.clone(),
        grants: vec![Grant {
            grantee: Grantee::User(owner.clone()),
            permission: Permission::FullControl,
        }],
    }
}

fn public_access_block_to_xml(b: &PublicAccessBlock) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><PublicAccessBlockConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><BlockPublicAcls>{}</BlockPublicAcls><IgnorePublicAcls>{}</IgnorePublicAcls><BlockPublicPolicy>{}</BlockPublicPolicy><RestrictPublicBuckets>{}</RestrictPublicBuckets></PublicAccessBlockConfiguration>",
        b.block_public_acls, b.ignore_public_acls, b.block_public_policy, b.restrict_public_buckets
    )
}

fn ownership_to_xml(mode: OwnershipMode) -> String {
    let m = match mode {
        OwnershipMode::BucketOwnerEnforced => "BucketOwnerEnforced",
        OwnershipMode::BucketOwnerPreferred => "BucketOwnerPreferred",
        OwnershipMode::ObjectWriter => "ObjectWriter",
    };
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><OwnershipControls xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Rule><ObjectOwnership>{m}</ObjectOwnership></Rule></OwnershipControls>"
    )
}

/// The ordered bucket-level operation selected by method and query selectors. Both authorization
/// and dispatch use this single classification so overlapping selectors can never authorize one
/// operation while executing another.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BucketOperation {
    CreateBucket,
    DeleteBucket,
    GetLocation,
    ListObjects,
    HeadBucket,
    ListMultipartUploads,
    ListObjectVersions,
    GetBucketVersioning,
    PutBucketVersioning,
    GetBucketTagging,
    PutBucketTagging,
    DeleteBucketTagging,
    GetBucketCors,
    PutBucketCors,
    DeleteBucketCors,
    GetBucketEncryption,
    PutBucketEncryption,
    DeleteBucketEncryption,
    GetBucketPolicy,
    PutBucketPolicy,
    DeleteBucketPolicy,
    GetLifecycle,
    PutLifecycle,
    DeleteLifecycle,
    GetReplication,
    PutReplication,
    DeleteReplication,
    GetBucketAcl,
    PutBucketAcl,
    GetPublicAccessBlock,
    PutPublicAccessBlock,
    DeletePublicAccessBlock,
    GetOwnershipControls,
    PutOwnershipControls,
    GetBucketObjectLock,
    PutBucketObjectLock,
    DeleteObjects,
    Unhandled,
}

/// Select the exact bucket operation for a request. The arm order is security-relevant: the first
/// matching selector wins, and that same order feeds [`bucket_operation_action`].
fn bucket_operation(req: &S3Request) -> Result<BucketOperation> {
    use BucketOperation::*;
    let q = |s: &str| req.has_query(s);
    Ok(match req.method {
        Method::GET if q("location") => GetLocation,
        Method::GET if q("uploads") => ListMultipartUploads,
        Method::GET if q("versions") => ListObjectVersions,
        Method::GET if q("versioning") => GetBucketVersioning,
        Method::GET if q("tagging") => GetBucketTagging,
        Method::GET if q("cors") => GetBucketCors,
        Method::GET if q("encryption") => GetBucketEncryption,
        Method::GET if q("policy") => GetBucketPolicy,
        Method::GET if q("lifecycle") => GetLifecycle,
        Method::GET if q("replication") => GetReplication,
        Method::GET if q("acl") => GetBucketAcl,
        Method::GET if q("publicAccessBlock") => GetPublicAccessBlock,
        Method::GET if q("ownershipControls") => GetOwnershipControls,
        Method::GET if q("object-lock") => GetBucketObjectLock,
        Method::PUT if q("versioning") => PutBucketVersioning,
        Method::PUT if q("tagging") => PutBucketTagging,
        Method::PUT if q("cors") => PutBucketCors,
        Method::PUT if q("encryption") => PutBucketEncryption,
        Method::PUT if q("policy") => PutBucketPolicy,
        Method::PUT if q("lifecycle") => PutLifecycle,
        Method::PUT if q("replication") => PutReplication,
        Method::PUT if q("acl") => PutBucketAcl,
        Method::PUT if q("publicAccessBlock") => PutPublicAccessBlock,
        Method::PUT if q("ownershipControls") => PutOwnershipControls,
        Method::PUT if q("object-lock") => PutBucketObjectLock,
        Method::DELETE if q("tagging") => DeleteBucketTagging,
        Method::DELETE if q("cors") => DeleteBucketCors,
        Method::DELETE if q("encryption") => DeleteBucketEncryption,
        Method::DELETE if q("policy") => DeleteBucketPolicy,
        Method::DELETE if q("lifecycle") => DeleteLifecycle,
        Method::DELETE if q("replication") => DeleteReplication,
        Method::DELETE if q("publicAccessBlock") => DeletePublicAccessBlock,
        Method::POST if q("delete") => DeleteObjects,
        Method::HEAD => HeadBucket,
        // An UNRECOGNIZED bucket subresource — including a recognized keyword on a method we do
        // not serve — must not fall through to the bare verb (`DELETE /b?ownershipControls` must
        // not delete the bucket). ARCH 13: answer NotImplemented.
        _ if unhandled_bucket_subresource(req) => Unhandled,
        Method::PUT => CreateBucket,
        Method::DELETE => DeleteBucket,
        Method::GET => ListObjects,
        _ => return Err(Error::NotImplemented),
    })
}

/// Map the selected bucket operation to its S3 action. An unhandled recognized subresource still
/// authorizes as the bare verb it would otherwise dispatch to, preserving the historical 403/501
/// ordering; it never dispatches a bare verb.
fn bucket_operation_action(req: &S3Request, operation: &BucketOperation) -> Result<Action> {
    use Action::*;
    Ok(match operation {
        BucketOperation::CreateBucket => CreateBucket,
        BucketOperation::DeleteBucket => DeleteBucket,
        BucketOperation::GetLocation => GetBucketLocation,
        BucketOperation::ListObjects => ListBucket,
        BucketOperation::HeadBucket => ListBucket,
        BucketOperation::ListMultipartUploads => ListBucketMultipartUploads,
        BucketOperation::ListObjectVersions => ListBucketVersions,
        BucketOperation::GetBucketVersioning => GetBucketVersioning,
        BucketOperation::PutBucketVersioning => PutBucketVersioning,
        BucketOperation::GetBucketTagging => GetBucketTagging,
        BucketOperation::PutBucketTagging | BucketOperation::DeleteBucketTagging => {
            PutBucketTagging
        }
        BucketOperation::GetBucketCors => GetBucketCors,
        BucketOperation::PutBucketCors | BucketOperation::DeleteBucketCors => PutBucketCors,
        BucketOperation::GetBucketEncryption => GetBucketEncryption,
        BucketOperation::PutBucketEncryption | BucketOperation::DeleteBucketEncryption => {
            PutBucketEncryption
        }
        BucketOperation::GetBucketPolicy => GetBucketPolicy,
        BucketOperation::PutBucketPolicy | BucketOperation::DeleteBucketPolicy => PutBucketPolicy,
        BucketOperation::GetLifecycle => GetLifecycleConfiguration,
        BucketOperation::PutLifecycle | BucketOperation::DeleteLifecycle => {
            PutLifecycleConfiguration
        }
        BucketOperation::GetReplication => GetReplicationConfiguration,
        BucketOperation::PutReplication | BucketOperation::DeleteReplication => {
            PutReplicationConfiguration
        }
        BucketOperation::GetBucketAcl => GetBucketAcl,
        BucketOperation::PutBucketAcl => PutBucketAcl,
        BucketOperation::GetPublicAccessBlock => GetBucketPublicAccessBlock,
        BucketOperation::PutPublicAccessBlock | BucketOperation::DeletePublicAccessBlock => {
            PutBucketPublicAccessBlock
        }
        BucketOperation::GetOwnershipControls => GetBucketOwnershipControls,
        BucketOperation::PutOwnershipControls => PutBucketOwnershipControls,
        BucketOperation::GetBucketObjectLock => GetBucketObjectLockConfiguration,
        BucketOperation::PutBucketObjectLock => PutBucketObjectLockConfiguration,
        BucketOperation::DeleteObjects => DeleteObject,
        BucketOperation::Unhandled => match req.method {
            Method::PUT => CreateBucket,
            Method::DELETE => DeleteBucket,
            Method::GET | Method::HEAD => ListBucket,
            Method::POST => DeleteObject,
            _ => return Err(Error::NotImplemented),
        },
    })
}

/// Render the S3-event-notification record JSON for one object event. The shape mirrors S3's
/// `Records[].s3` envelope so existing webhook consumers parse it unchanged; `eventSource` is
/// `aws:s3` for that drop-in compatibility while `awsRegion` carries Cairn's configured region.
/// `ObjectRemoved:*` events omit size/eTag (as S3 does).
#[allow(clippy::too_many_arguments)]
fn build_event_payload(
    region: &str,
    bucket: &BucketName,
    key: &ObjectKey,
    version_id: &VersionId,
    event: EventKind,
    size: Option<u64>,
    etag: Option<&str>,
    now: cairn_types::Timestamp,
) -> String {
    let mut object = serde_json::Map::new();
    object.insert("key".to_owned(), serde_json::json!(key.as_str()));
    if let Some(sz) = size {
        object.insert("size".to_owned(), serde_json::json!(sz));
    }
    if let Some(tag) = etag {
        object.insert("eTag".to_owned(), serde_json::json!(tag));
    }
    object.insert(
        "versionId".to_owned(),
        serde_json::json!(version_id.as_str()),
    );
    // The sequencer is an opaque hex ordering token consumers use to collate at-least-once
    // deliveries. The event time (epoch ms) is monotonic and meaningful even for unversioned /
    // version-less events, where the version id is the `null` sentinel and orders nothing.
    object.insert(
        "sequencer".to_owned(),
        serde_json::json!(format!("{:016X}", now.0)),
    );
    let record = serde_json::json!({
        "eventVersion": "2.1",
        "eventSource": "aws:s3",
        "awsRegion": region,
        "eventTime": cairn_xml::format_iso8601(now),
        "eventName": event.s3_name(),
        "s3": {
            "s3SchemaVersion": "1.0",
            "bucket": {
                "name": bucket.as_str(),
                "arn": format!("arn:aws:s3:::{}", bucket.as_str()),
            },
            "object": serde_json::Value::Object(object),
        },
    });
    serde_json::json!({ "Records": [record] }).to_string()
}

/// Dedicated actions required by inline metadata headers on a normal object-create request
/// (PutObject, CopyObject, CreateMultipartUpload). These headers are consumed by handlers that
/// authorize only `PutObject` at the request level; each present header must be authorized as its
/// own action before staging. UploadPart/CompleteMultipart carry no such inline metadata here.
fn inline_write_actions(req: &S3Request, bucket: &Bucket) -> Vec<Action> {
    let mut actions = Vec::new();
    if req.has_query("uploadId") || req.query("partNumber").is_some() {
        return actions;
    }
    let is_copy = req.header("x-amz-copy-source").is_some();
    let is_create_multipart = req.method == Method::POST && req.has_query("uploads");
    let is_put_object = req.method == Method::PUT && !is_copy;
    if !(is_put_object || is_copy || is_create_multipart) {
        return actions;
    }
    if is_put_object
        && bucket.ownership_mode != OwnershipMode::BucketOwnerEnforced
        && req.header("x-amz-acl").is_some()
    {
        actions.push(Action::PutObjectAcl);
    }
    if req.header("x-amz-object-lock-mode").is_some()
        || req.header("x-amz-object-lock-retain-until-date").is_some()
    {
        actions.push(Action::PutObjectRetention);
    }
    if req.header("x-amz-object-lock-legal-hold").is_some() {
        actions.push(Action::PutObjectLegalHold);
    }
    let consumes_inline_tags = if is_copy {
        req.header("x-amz-tagging-directive")
            .is_some_and(|directive| directive.eq_ignore_ascii_case("REPLACE"))
    } else {
        true
    };
    if consumes_inline_tags && req.header("x-amz-tagging").is_some() {
        actions.push(Action::PutObjectTagging);
    }
    actions
}

/// Map an object-level request to the S3 action it requires.
///
/// A read or delete that names a `?versionId` maps to the version-scoped action
/// (`GetObjectVersion`/`DeleteObjectVersion`) so a policy written against those distinct actions
/// grants or denies as written (ARCH 34.4, Medium #9). The multipart lifecycle
/// (create/complete/upload-part) has no distinct `Action` variant in `cairn_types::authz::Action`
/// — only `AbortMultipartUpload` and `ListMultipartUploadParts` exist — so those stay mapped to
/// the closest existing action (`PutObject`). NOTE: add `CreateMultipartUpload`/`UploadPart` etc.
/// to the action catalogue if finer-grained multipart policy is required.
/// Whether `action` resolves the `versionId` query selector. A `false` action must reject the
/// selector: authorizing it against a named version while the handler acts on the current
/// object/key is a policy-condition bypass (tag-conditioned Deny evaluated against another row).
fn action_uses_version_selector(action: Action) -> bool {
    matches!(
        action,
        Action::GetObjectVersion
            | Action::DeleteObjectVersion
            | Action::GetObjectAcl
            | Action::PutObjectAcl
            | Action::GetObjectTagging
            | Action::PutObjectTagging
            | Action::DeleteObjectTagging
            | Action::GetObjectRetention
            | Action::PutObjectRetention
            | Action::GetObjectLegalHold
            | Action::PutObjectLegalHold
            | Action::GetObjectAttributes
            | Action::RestoreObject
    )
}

fn object_action(req: &S3Request) -> Result<Action> {
    use Action::*;
    let q = |s: &str| req.has_query(s);
    let versioned = req.query("versionId").is_some();
    if q("restore") && req.method != Method::HEAD {
        // The restore selector cannot ride another write or reclassify a multipart session.
        if req.method != Method::POST {
            return Err(Error::NotImplemented);
        }
        if UNHANDLED_OBJECT_SUBRESOURCES
            .iter()
            .filter(|&&name| name != "restore")
            .copied()
            .chain(["tagging", "partNumber"])
            .any(q)
            || req.header("x-amz-copy-source").is_some()
        {
            return Err(Error::InvalidRequest(
                "restore cannot be combined with another object operation".to_owned(),
            ));
        }
        if req.query("versionId") == Some("")
            || req
                .query
                .iter()
                .filter(|(name, _)| name == "versionId")
                .count()
                > 1
            || req
                .query
                .iter()
                .filter(|(name, _)| name == "restore")
                .count()
                > 1
        {
            return Err(Error::InvalidArgument(
                "ambiguous restore selector".to_owned(),
            ));
        }
        return Ok(RestoreObject);
    }
    Ok(match req.method {
        // SECURITY (authorize-vs-dispatch parity): `object_op` dispatches a copy-source PUT
        // (`copy_object` / `upload_part_copy`) and a multipart part PUT (`upload_part`) AHEAD of the
        // `?tagging`/`?acl`/`?retention`/`?legal-hold` subresource arms. The authorize classifier must
        // therefore also classify them FIRST — as `PutObject`, the write they actually perform —
        // regardless of any subresource query that also rides the request. Otherwise a request like
        // `PUT /dest/key?tagging` carrying `x-amz-copy-source` (or `?uploadId&partNumber&tagging`)
        // would authorize the metadata-only `PutObjectTagging` while a full object OVERWRITE / part
        // SPLICE runs — a privilege escalation from a tag/acl grant to arbitrary object write.
        Method::PUT if req.has_query("uploadId") && req.query("partNumber").is_some() => PutObject,
        Method::PUT if req.header("x-amz-copy-source").is_some() => PutObject,
        Method::PUT if q("tagging") => PutObjectTagging,
        Method::GET if q("tagging") => GetObjectTagging,
        Method::DELETE if q("tagging") => DeleteObjectTagging,
        Method::GET if q("acl") => GetObjectAcl,
        Method::PUT if q("acl") => PutObjectAcl,
        Method::GET if q("retention") => GetObjectRetention,
        Method::PUT if q("retention") => PutObjectRetention,
        Method::GET if q("legal-hold") => GetObjectLegalHold,
        Method::PUT if q("legal-hold") => PutObjectLegalHold,
        Method::GET if q("attributes") => GetObjectAttributes,
        Method::GET if q("uploadId") => ListMultipartUploadParts,
        Method::DELETE if q("uploadId") => AbortMultipartUpload,
        // An inbound replica PUT (`x-amz-meta-cairn-replica: true`, ARCH 20.4) authorizes against
        // `s3:ReplicateObject`, so a dedicated replication user scoped to that action is allowed
        // (and a normal writer's `s3:PutObject` grant does not silently accept replica traffic).
        // Only a genuine body PUT is reclassified — a copy (which carries `x-amz-copy-source`) stays
        // a normal write so the replica marker cannot launder a copy past `s3:PutObject`.
        Method::PUT
            if req.header("x-amz-copy-source").is_none()
                && req
                    .header("x-amz-meta-cairn-replica")
                    .is_some_and(|v| v.eq_ignore_ascii_case("true")) =>
        {
            ReplicateObject
        }
        Method::POST if q("uploads") && replica_marker(req) => ReplicateObject,
        // The ordinary multipart lifecycle (initiate/complete/upload-part) has no distinct action variant;
        // it maps to PutObject, the closest catalogued action.
        Method::PUT | Method::POST => PutObject,
        Method::GET | Method::HEAD if versioned => GetObjectVersion,
        Method::GET | Method::HEAD => GetObject,
        // An inbound replicated delete-marker propagation (`x-amz-meta-cairn-replica: true`,
        // ARCH 20.4) authorizes against `s3:ReplicateDelete`, matching the dedicated replication
        // user's policy rather than requiring full `s3:DeleteObject`.
        Method::DELETE
            if !versioned
                && req
                    .header("x-amz-meta-cairn-replica")
                    .is_some_and(|v| v.eq_ignore_ascii_case("true")) =>
        {
            ReplicateDelete
        }
        Method::DELETE if versioned => DeleteObjectVersion,
        Method::DELETE => DeleteObject,
        _ => return Err(Error::NotImplemented),
    })
}

fn quoted(etag: &ETag) -> String {
    format!("\"{}\"", etag.as_str())
}

/// The S3 algorithm token for SSE-S3 (the only server-side-encryption mode Cairn implements).
const SSE_AES256: &str = "AES256";
/// The S3 algorithm token for SSE-KMS (advertised for a `Kms`-mode descriptor; minted in Increment
/// 2 — Increment 1 never produces one, but `advertised_sse` maps it exhaustively).
const SSE_AWS_KMS: &str = "aws:kms";
/// The algorithm recorded in the per-object SSE descriptor.
const SSE_DESCRIPTOR_ALG: &str = "AES256-GCM";

// `SseMode` / `SseDescriptor` (the persisted `sse_descriptor` JSON) and `open_dek` live in
// `cairn_types::sse` — the ONE definition, shared with the `cairn-server` re-wrap worker and with
// `cairn-replication`, which shipped raw ciphertext for as long as it did not know this format.

/// The resolved encryption for a committed-object write: the raw DEK handed to the blob store
/// (`None` = plaintext blocks) and the JSON `sse_descriptor` persisted on the object row (`None` =
/// no descriptor). The two are always both-`Some` or both-`None`. Produced by
/// [`S3Service::resolve_object_encryption`].
struct EncryptionPlan {
    dek: Option<SecretKey32>,
    descriptor_json: Option<String>,
}

impl EncryptionPlan {
    /// The plaintext plan: no DEK, no descriptor.
    fn none() -> Self {
        Self {
            dek: None,
            descriptor_json: None,
        }
    }
}

/// A bucket's configured default server-side encryption (the `encryption` config aspect), decoded
/// from the canonical JSON document (ARCH 27).
enum BucketDefaultSse {
    /// `{"algorithm":"AES256"}` — advertise `AES256`.
    SseS3,
    /// `{"algorithm":"aws:kms", "kms_key_id"?, "bucket_key_enabled"?}` — advertise `aws:kms`.
    Kms {
        key_id: Option<String>,
        bucket_key_enabled: bool,
    },
}

/// The `x-amz-server-side-encryption` header value to advertise for a stored `sse_descriptor`, or
/// `None` to advertise nothing. Keyed on the descriptor's `mode` (ARCH 27): `SseS3` advertises
/// `AES256`; `AtRest` advertises nothing (transparent operator encryption the client never asked
/// for); `Kms` advertises `aws:kms`. A malformed descriptor advertises nothing rather than failing
/// the response.
fn advertised_sse(descriptor_json: &str) -> Option<&'static str> {
    serde_json::from_str::<SseDescriptor>(descriptor_json)
        .ok()
        .and_then(|d| match d.mode {
            SseMode::SseS3 => Some(SSE_AES256),
            SseMode::AtRest => None,
            SseMode::Kms => Some(SSE_AWS_KMS),
        })
}

/// The full advertised SSE surface for a stored descriptor: the algorithm plus, for `Kms`, the key
/// id and `BucketKeyEnabled` flag. `None` when nothing is advertised (`AtRest` or a malformed
/// descriptor). Drives every echo site so PUT/GET/HEAD/complete all agree.
fn advertised_sse_full(descriptor_json: &str) -> Option<(&'static str, Option<String>, bool)> {
    let d: SseDescriptor = serde_json::from_str(descriptor_json).ok()?;
    match d.mode {
        SseMode::SseS3 => Some((SSE_AES256, None, false)),
        SseMode::AtRest => None,
        SseMode::Kms => Some((SSE_AWS_KMS, d.kms_key_id, d.bucket_key_enabled)),
    }
}

/// Apply the advertised SSE response headers for a stored descriptor (ARCH 27): the
/// `x-amz-server-side-encryption` algorithm, and for SSE-KMS the
/// `x-amz-server-side-encryption-aws-kms-key-id` and `x-amz-server-side-encryption-bucket-key-enabled`
/// headers. A transparent `AtRest` (or absent) descriptor adds nothing. Used by PUT, GET/HEAD, copy,
/// and CompleteMultipartUpload so every response advertises identically.
fn with_sse_headers(mut resp: S3Response, descriptor_json: Option<&str>) -> S3Response {
    if let Some((alg, key_id, bucket_key_enabled)) = descriptor_json.and_then(advertised_sse_full) {
        resp = resp.with_header("x-amz-server-side-encryption", alg);
        if let Some(key_id) = key_id {
            resp = resp.with_header("x-amz-server-side-encryption-aws-kms-key-id", key_id);
        }
        if bucket_key_enabled {
            resp = resp.with_header("x-amz-server-side-encryption-bucket-key-enabled", "true");
        }
    }
    resp
}

/// Echo the SSE headers a client explicitly requested at `CreateMultipartUpload` (ARCH 27). Unlike
/// [`with_sse_headers`], which reads a stored descriptor, this reads the request intent because the
/// object does not exist yet: `AES256`, or `aws:kms` plus its key id / `BucketKeyEnabled`. A
/// bucket-default or unencrypted request is resolved only at `CompleteMultipartUpload`, so it
/// advertises nothing on the initiate response — matching AWS.
fn with_requested_sse_headers(mut resp: S3Response, requested: &SseRequest) -> S3Response {
    match requested {
        SseRequest::None => resp,
        SseRequest::SseS3 => resp.with_header("x-amz-server-side-encryption", SSE_AES256),
        SseRequest::Kms {
            key_id,
            bucket_key_enabled,
        } => {
            resp = resp.with_header("x-amz-server-side-encryption", SSE_AWS_KMS);
            if let Some(id) = key_id {
                resp = resp.with_header("x-amz-server-side-encryption-aws-kms-key-id", id);
            }
            if *bucket_key_enabled {
                resp = resp.with_header("x-amz-server-side-encryption-bucket-key-enabled", "true");
            }
            resp
        }
    }
}

/// What a request asked for via the `x-amz-server-side-encryption*` headers (ARCH 27).
enum SseRequest {
    /// No `x-amz-server-side-encryption` header.
    None,
    /// `x-amz-server-side-encryption: AES256` (SSE-S3).
    SseS3,
    /// `x-amz-server-side-encryption: aws:kms` (SSE-KMS), with an optional key id and the
    /// `BucketKeyEnabled` flag.
    Kms {
        key_id: Option<String>,
        bucket_key_enabled: bool,
    },
}

/// Parse the SSE request headers into an [`SseRequest`], validating the header combination (ARCH 27):
/// a `aws-kms-key-id` header is only valid with `aws:kms` (else `InvalidArgument`); an unknown
/// algorithm is rejected. The KMS key id itself is validated against the provider by the caller.
fn requested_sse(req: &S3Request) -> Result<SseRequest> {
    let key_id = req
        .header("x-amz-server-side-encryption-aws-kms-key-id")
        .map(str::to_owned);
    // Bound the key id: it is persisted verbatim in every object version's descriptor and echoed in
    // response headers, so cap the length (2048 covers any real KMS key id / alias / ARN) and reject
    // control characters — defence-in-depth against a pathological id bloating rows or injecting into
    // a header.
    if let Some(id) = &key_id
        && (id.len() > 2048 || id.chars().any(char::is_control))
    {
        return Err(Error::InvalidArgument(
            "x-amz-server-side-encryption-aws-kms-key-id is malformed".to_owned(),
        ));
    }
    // PR-12: reject a malformed boolean instead of coercing any non-"true" value to false.
    let bucket_key_enabled = match req.header("x-amz-server-side-encryption-bucket-key-enabled") {
        None => false,
        Some(v) if v.eq_ignore_ascii_case("true") => true,
        Some(v) if v.eq_ignore_ascii_case("false") => false,
        Some(_) => {
            return Err(Error::InvalidArgument(
                "x-amz-server-side-encryption-bucket-key-enabled must be true or false".to_owned(),
            ));
        }
    };
    match req.header("x-amz-server-side-encryption") {
        None => {
            // A KMS key id without an algorithm is a malformed request (S3: InvalidArgument).
            if key_id.is_some() {
                return Err(Error::InvalidArgument(
                    "x-amz-server-side-encryption-aws-kms-key-id requires \
                     x-amz-server-side-encryption: aws:kms"
                        .to_owned(),
                ));
            }
            Ok(SseRequest::None)
        }
        Some(v) if v.eq_ignore_ascii_case(SSE_AES256) => {
            // A KMS key id paired with AES256 is contradictory.
            if key_id.is_some() {
                return Err(Error::InvalidArgument(
                    "a KMS key id is not valid with x-amz-server-side-encryption: AES256"
                        .to_owned(),
                ));
            }
            Ok(SseRequest::SseS3)
        }
        Some(v) if v.eq_ignore_ascii_case(SSE_AWS_KMS) => Ok(SseRequest::Kms {
            key_id,
            bucket_key_enabled,
        }),
        Some(v) => Err(Error::InvalidArgument(format!(
            "unsupported server-side encryption: {v}"
        ))),
    }
}

/// A bucket's stored `Encryption` config aspect. Strictly decoded: unknown keys, wrong field
/// types, impossible combinations, or unknown algorithms are corruption and fail closed (SEC-10).
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredBucketEncryption {
    #[serde(default)]
    algorithm: Option<String>,
    #[serde(default)]
    kms_key_id: Option<String>,
    #[serde(default)]
    bucket_key_enabled: bool,
    #[serde(default)]
    required: bool,
}

impl StoredBucketEncryption {
    fn parse(document: &str) -> Result<Self> {
        let config: Self = serde_json::from_str(document)
            .map_err(|_| Error::Internal("invalid bucket encryption configuration".to_owned()))?;
        match config.algorithm.as_deref() {
            Some(algorithm) if algorithm.eq_ignore_ascii_case(SSE_AES256) => {
                if config.kms_key_id.is_some() || config.bucket_key_enabled {
                    return Err(Error::Internal(
                        "invalid bucket encryption configuration".to_owned(),
                    ));
                }
            }
            Some(algorithm) if algorithm.eq_ignore_ascii_case(SSE_AWS_KMS) => {
                if config.kms_key_id.as_deref().is_some_and(str::is_empty) {
                    return Err(Error::Internal(
                        "invalid bucket encryption configuration".to_owned(),
                    ));
                }
            }
            Some(_) => {
                return Err(Error::Internal(
                    "invalid bucket encryption configuration".to_owned(),
                ));
            }
            None => {
                if config.kms_key_id.is_some() || config.bucket_key_enabled {
                    return Err(Error::Internal(
                        "invalid bucket encryption configuration".to_owned(),
                    ));
                }
            }
        }
        Ok(config)
    }
}

impl S3Service {
    /// Read and validate the stored bucket encryption config aspect. Absent is `None`; a corrupt
    /// document is an opaque internal error rather than silently switching encryption off.
    async fn stored_bucket_encryption(
        &self,
        bucket: &BucketName,
    ) -> Result<Option<StoredBucketEncryption>> {
        let Some(doc) = self
            .meta
            .get_bucket_config(bucket, ConfigAspect::Encryption)
            .await?
        else {
            return Ok(None);
        };
        StoredBucketEncryption::parse(&doc.0).map(Some)
    }

    /// The bucket's default server-side encryption (the `encryption` config aspect), or `None` when
    /// none is configured. `AES256` maps to [`BucketDefaultSse::SseS3`]; `aws:kms` (with an optional
    /// `kms_key_id`) to [`BucketDefaultSse::Kms`]. A malformed stored document fails closed (SEC-10).
    async fn bucket_default_sse(&self, bucket: &BucketName) -> Result<Option<BucketDefaultSse>> {
        let Some(config) = self.stored_bucket_encryption(bucket).await? else {
            return Ok(None);
        };
        Ok(match config.algorithm.as_deref() {
            Some(alg) if alg.eq_ignore_ascii_case(SSE_AES256) => Some(BucketDefaultSse::SseS3),
            Some(alg) if alg.eq_ignore_ascii_case(SSE_AWS_KMS) => Some(BucketDefaultSse::Kms {
                key_id: config.kms_key_id,
                bucket_key_enabled: config.bucket_key_enabled,
            }),
            _ => None,
        })
    }

    /// Whether the bucket *mandates* server-side encryption — the `encryption` config aspect with a
    /// `"required": true` flag. When set, a PUT whose resolved encryption is "none" is refused for a
    /// client write and force-encrypted for an inbound replica (so the bucket never holds a plaintext
    /// object yet replication cannot be broken by enabling the policy). A corrupt document fails
    /// closed (`Internal`) instead of silently disabling the mandate (SEC-10).
    async fn bucket_sse_required(&self, bucket: &BucketName) -> Result<bool> {
        Ok(self
            .stored_bucket_encryption(bucket)
            .await?
            .is_some_and(|config| config.required))
    }

    /// Enforce a bucket's MANDATORY-SSE contract on an already-resolved encryption plan. A bucket
    /// marked `required` must not store an object that does not ADVERTISE server-side encryption
    /// (SSE-S3/KMS) — transparent `AtRest` encrypts the bytes but advertises nothing, so it does not
    /// satisfy the client/compliance contract. A normal request is REFUSED; an inbound replica is
    /// force-encrypted (SSE-S3) instead, so replicating a compliant source never stalls.
    ///
    /// EVERY object-create path (`put_object`, `complete_multipart`, `copy_object`) MUST call this
    /// after `resolve_object_encryption` — a path that skips it silently defeats the operator's
    /// mandatory-encryption control and stores plaintext at rest (Phase-2 security audit).
    async fn enforce_mandatory_sse(
        &self,
        bucket: &BucketName,
        mut plan: EncryptionPlan,
        is_replica: bool,
    ) -> Result<EncryptionPlan> {
        let advertised = plan
            .descriptor_json
            .as_deref()
            .and_then(advertised_sse)
            .is_some();
        if !advertised && self.bucket_sse_required(bucket).await? {
            if is_replica {
                if plan.dek.is_none() {
                    let (dek, descriptor) = self.new_sse_dek()?;
                    plan = EncryptionPlan {
                        dek: Some(dek),
                        descriptor_json: Some(descriptor),
                    };
                }
            } else {
                return Err(Error::InvalidRequest(
                    "this bucket requires server-side encryption: send \
                     `x-amz-server-side-encryption: AES256` or configure a default"
                        .to_owned(),
                ));
            }
        }
        Ok(plan)
    }

    /// Generate a fresh random 32-byte DEK, seal it under the master key, and return both the raw
    /// DEK (for staging) and the JSON descriptor string (for the metadata row). Mints an SSE-S3
    /// descriptor (the mode a client explicitly asks for, or a bucket default); the transparent
    /// at-rest path calls [`new_sse_dek_mode`](Self::new_sse_dek_mode) with [`SseMode::AtRest`].
    fn new_sse_dek(&self) -> Result<(SecretKey32, String)> {
        self.new_sse_dek_mode(&*self.crypto, SseMode::SseS3, None, false)
    }

    /// As [`new_sse_dek`](Self::new_sse_dek) but stamps the descriptor's `mode` (and, for `Kms`, the
    /// key id + `BucketKeyEnabled`), sealing the DEK with `crypto`. The mode is the advertising
    /// discriminator — `SseS3` advertises `AES256`, `AtRest` advertises nothing (transparent operator
    /// encryption), `Kms` advertises `aws:kms` + the key id. `crypto` is the DEK-sealing material
    /// resolved from the key provider; for the v1 local provider it is always the master ring, so the
    /// sealed envelope is identical across modes (label-only, ARCH 27) and `open_sse_cipher` unwraps
    /// it under the same ring while preserving the expected blob format.
    fn new_sse_dek_mode(
        &self,
        crypto: &dyn Crypto,
        mode: SseMode,
        kms_key_id: Option<String>,
        bucket_key_enabled: bool,
    ) -> Result<(SecretKey32, String)> {
        use rand::RngCore;
        let mut dek = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut dek);
        let dek = SecretKey32::new(dek);
        let sealed = crypto.seal(dek.expose_secret())?;
        let descriptor = SseDescriptor {
            alg: SSE_DESCRIPTOR_ALG.to_owned(),
            // The CRK1 envelope (audit #29) is self-describing — it carries its own key id and
            // nonce — so the whole envelope goes in `wrapped_dek_b64` and the separate nonce field
            // is left empty. Legacy descriptors keep a populated `nonce_b64`; the shared descriptor
            // opener routes on its presence.
            wrapped_dek_b64: base64::engine::general_purpose::STANDARD.encode(&sealed.ciphertext),
            nonce_b64: String::new(),
            mode,
            kms_key_id,
            bucket_key_enabled,
            // This field is outside the blob on purpose: a read must know that a current object
            // requires authenticated CRNB v3 before it examines the mutable on-disk version byte.
            blob_format_version: Some(cairn_types::sse::AUTHENTICATED_BLOB_FORMAT_VERSION),
            extra: std::collections::BTreeMap::new(),
        };
        let json = serde_json::to_string(&descriptor)
            .map_err(|e| Error::Internal(format!("serialize sse descriptor: {e}")))?;
        Ok((dek, json))
    }

    /// Resolve the encryption plan for a committed-object write into a bucket, given what the client
    /// requested via the SSE headers. Priority, highest first (ARCH 27):
    ///   1. explicit client SSE-KMS (`aws:kms`) — validate the key id against the provider, mint a
    ///      `Kms` descriptor (advertised `aws:kms` + key id);
    ///   2. explicit client SSE-S3 (`AES256`) — mint an `SseS3` descriptor (advertised `AES256`);
    ///   3. bucket default-encryption (the `encryption` config aspect) — `SseS3` or `Kms`, advertised;
    ///   4. [`encrypt_at_rest`](Self::encrypt_at_rest) — mint an `AtRest` descriptor, **not**
    ///      advertised (transparent operator storage encryption the client never asked for);
    ///   5. otherwise no encryption (plaintext blocks, no descriptor).
    ///
    /// Mandatory encryption (`bucket_sse_required`) is handled by the caller *after* this resolver:
    /// when the plan is plaintext and the bucket requires SSE, a client PUT is refused and an inbound
    /// replica force-encrypted — see `put_object`.
    async fn resolve_object_encryption(
        &self,
        bucket: &BucketName,
        requested: SseRequest,
    ) -> Result<EncryptionPlan> {
        // Resolve the effective mode + KMS key material: an explicit header wins over the bucket
        // default, which wins over transparent at-rest.
        let plan = match requested {
            SseRequest::Kms {
                key_id,
                bucket_key_enabled,
            } => Some((SseMode::Kms, key_id, bucket_key_enabled)),
            SseRequest::SseS3 => Some((SseMode::SseS3, None, false)),
            SseRequest::None => match self.bucket_default_sse(bucket).await? {
                Some(BucketDefaultSse::Kms {
                    key_id,
                    bucket_key_enabled,
                }) => Some((SseMode::Kms, key_id, bucket_key_enabled)),
                Some(BucketDefaultSse::SseS3) => Some((SseMode::SseS3, None, false)),
                None if self.encrypt_at_rest => Some((SseMode::AtRest, None, false)),
                None => None,
            },
        };
        match plan {
            Some((mode, key_id, bucket_key_enabled)) => {
                // For SSE-KMS, validate the key id against the provider (allow-list, fail-closed) and
                // seal the DEK with the provider's crypto for that id. Other modes seal under the
                // master ring.
                let crypto: Arc<dyn Crypto> = if mode == SseMode::Kms {
                    if let Some(id) = &key_id {
                        self.key_provider.validate_key_id(id)?;
                    }
                    self.key_provider
                        .crypto_for(key_id.as_deref().unwrap_or_default())?
                } else {
                    self.crypto.clone()
                };
                let (dek, descriptor) =
                    self.new_sse_dek_mode(&*crypto, mode, key_id, bucket_key_enabled)?;
                Ok(EncryptionPlan {
                    dek: Some(dek),
                    descriptor_json: Some(descriptor),
                })
            }
            None => Ok(EncryptionPlan::none()),
        }
    }

    /// Resolve the raw DEK and metadata-backed CRNB format from a stored `sse_descriptor`.
    fn open_sse_cipher(&self, descriptor_json: &str) -> Result<cairn_types::blob::BlobCipher> {
        // v1 is label-only: every DEK (SseS3, AtRest, Kms) is sealed under the SAME master ring, so
        // opening on `self.crypto` is correct and symmetric with the seal path. A FUTURE external
        // KeyProvider with per-key material would resolve the crypto via
        // `self.key_provider.crypto_for(d.kms_key_id)` — until then this fails CLOSED.
        cairn_types::sse::parse_and_open_blob_cipher(&*self.crypto, descriptor_json)
            .map_err(|e| Error::Internal(format!("open sse descriptor: {e}")))
    }

    /// Seal a per-part multipart DEK and prefix the stored envelope with its current CRNB version.
    fn seal_part_cipher(&self, dek: &SecretKey32) -> Result<String> {
        Ok(cairn_types::sse::seal_part_blob_cipher(&*self.crypto, dek)?)
    }

    /// Open a part's DEK and metadata-backed format. Unprefixed envelopes are legacy v2; new writes
    /// carry `crnb3:` and unknown prefixes fail before Complete claims the upload.
    fn open_part_cipher(&self, persisted: &str) -> Result<cairn_types::blob::BlobCipher> {
        cairn_types::sse::open_part_blob_cipher(&*self.crypto, persisted)
            .map_err(|e| Error::Internal(format!("open multipart part descriptor: {e}")))
    }
}

/// Format the standard `x-amz-expiration` response header from an expiry instant and rule id.
///
/// The rule id is URL-encoded as S3 specifies; an empty id is omitted rather than emitting an
/// empty `rule-id` parameter.
fn format_expiration_header(expires: Timestamp, rule_id: &str) -> String {
    let expiry_date = http_date(expires);
    if rule_id.is_empty() {
        format!("expiry-date=\"{expiry_date}\"")
    } else {
        format!(
            "expiry-date=\"{expiry_date}\", rule-id=\"{}\"",
            percent_encode_rule_id(rule_id)
        )
    }
}

/// Percent-encode a lifecycle rule id for the `rule-id` parameter using RFC 3986 unreserved bytes.
fn percent_encode_rule_id(text: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(text.len());
    for &byte in text.as_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push('%');
            out.push(char::from(HEX[(byte >> 4) as usize]));
            out.push(char::from(HEX[(byte & 0x0f) as usize]));
        }
    }
    out
}

fn object_headers(resp: S3Response, row: &ObjectVersionRow) -> S3Response {
    let mut resp = resp
        .with_header("etag", quoted(&row.etag))
        .with_header("content-type", row.content_type.clone())
        .with_header("last-modified", http_date(row.updated_at))
        .with_header("accept-ranges", "bytes")
        // Never let a browser MIME-sniff object bytes into an executable type (audit #13): an
        // attacker-uploaded object served inline same-origin (S3 GET, or a `/share/` share) could
        // otherwise be sniffed into HTML/JS and run as stored XSS. The declared content-type is
        // honored verbatim; nothing is sniffed.
        .with_header("x-content-type-options", "nosniff");
    if !row.version_id.is_null() {
        resp = resp.with_header("x-amz-version-id", row.version_id.as_str());
    }
    // Emit the stored system response headers when present (ARCH 13.4).
    if let Some(v) = &row.content_encoding {
        resp = resp.with_header("content-encoding", v.clone());
    }
    if let Some(v) = &row.cache_control {
        resp = resp.with_header("cache-control", v.clone());
    }
    if let Some(v) = &row.content_disposition {
        resp = resp.with_header("content-disposition", v.clone());
    }
    if let Some(v) = &row.content_language {
        resp = resp.with_header("content-language", v.clone());
    }
    if let Some(v) = &row.expires {
        resp = resp.with_header("expires", v.clone());
    }
    if let Some(expires) = row.expire_at {
        // The extension consumes the request metadata key into a typed deadline; echo the absolute
        // value so a client can round-trip it. Enforcement lands in the TTL phase.
        resp = resp.with_header(
            "x-amz-meta-object-expires",
            cairn_xml::format_iso8601(expires),
        );
    }
    // Echo the SSE algorithm (and, for SSE-KMS, the key id + BucketKeyEnabled) on GET/HEAD for a
    // server-side-encrypted object (ARCH 27). A transparent `AtRest` object advertises nothing.
    resp = with_sse_headers(resp, row.sse_descriptor.as_deref());
    if let CompressionDescriptor::Compressed { .. } = row.compression {
        // The physical form is hidden from clients; nothing leaks here.
    }
    for (k, v) in &row.user_metadata {
        resp = resp.with_header(&format!("x-amz-meta-{k}"), v.clone());
    }
    resp
}

fn readable_archive(row: &ObjectVersionRow, now: Timestamp) -> Result<Option<ArchiveState>> {
    let archive = ArchiveState::from_row(row)?;
    if archive.as_ref().is_some_and(|state| !state.readable(now)) {
        return Err(Error::InvalidObjectState);
    }
    Ok(archive)
}

fn archive_headers(resp: S3Response, archive: Option<&ArchiveState>, now: Timestamp) -> S3Response {
    let Some(archive) = archive.filter(|state| state.remote_version.is_some()) else {
        return resp;
    };
    let resp = resp.with_header(
        "x-amz-storage-class",
        cairn_xml::storage_class_str(StorageClass::ColdTier),
    );
    match archive.restore {
        RestoreState::Pending { .. } | RestoreState::Restoring { .. } => {
            resp.with_header("x-amz-restore", "ongoing-request=\"true\"")
        }
        RestoreState::Ready { until } | RestoreState::Temporary { until } if now < until => resp
            .with_header(
                "x-amz-restore",
                format!(
                    "ongoing-request=\"false\", expiry-date=\"{}\"",
                    http_date(until)
                ),
            ),
        RestoreState::Ready { .. }
        | RestoreState::Temporary { .. }
        | RestoreState::Expired
        | RestoreState::None => resp,
    }
}

const RESPONSE_OVERRIDES: &[(&str, &str)] = &[
    ("response-content-type", "content-type"),
    ("response-content-disposition", "content-disposition"),
    ("response-content-encoding", "content-encoding"),
    ("response-content-language", "content-language"),
    ("response-cache-control", "cache-control"),
    ("response-expires", "expires"),
];

// Validate even on conditional reads so decoded input cannot become a raw HTTP header on the
// sendfile path. S3 response overrides remain verbatim values rather than filename guesses.
fn validate_response_overrides(req: &S3Request) -> Result<()> {
    for (param, _) in RESPONSE_OVERRIDES {
        if let Some(value) = req.query(param) {
            http::HeaderValue::from_str(value)
                .map_err(|_| Error::InvalidArgument(format!("invalid {param} header value")))?;
        }
    }
    Ok(())
}

/// Apply the GET `response-*` query-parameter header overrides (ARCH 21.2): each present param
/// REPLACES the corresponding response header (set rather than append, so no duplicate is emitted).
/// Applied after `object_headers`, so a client override always wins over the stored value.
fn apply_response_overrides(resp: S3Response, req: &S3Request) -> S3Response {
    let mut resp = resp;
    for (param, header) in RESPONSE_OVERRIDES {
        if let Some(v) = req.query(param) {
            // Replace any existing value for this header, then set the override.
            resp.headers
                .retain(|(k, _)| !k.eq_ignore_ascii_case(header));
            resp = resp.with_header(header, v.to_owned());
        }
    }
    resp
}

/// For GET and HEAD: return a 304/412 short-circuit when conditional headers dictate it (21.2).
/// Evaluates If-Match / If-Unmodified-Since (412 conditions) and If-None-Match / If-Modified-Since
/// (304 conditions). Per RFC 7232 / S3, If-Match takes precedence over If-Unmodified-Since and
/// If-None-Match over If-Modified-Since; the time comparisons use the object's last-modified
/// (`updated_at`). A malformed date header is ignored.
fn conditional_short_circuit(req: &S3Request, row: &ObjectVersionRow) -> Option<S3Response> {
    let etag = row.etag.as_str();
    let last_modified = row.updated_at;

    // 412 group: If-Match, else If-Unmodified-Since.
    if let Some(im) = req.header("if-match") {
        if im.trim() != "*" && !im.split(',').any(|t| t.trim().trim_matches('"') == etag) {
            return Some(S3Response::status(StatusCode::PRECONDITION_FAILED));
        }
    } else if let Some(date) = req.header("if-unmodified-since").and_then(parse_http_date) {
        // Fail if the object was modified after the supplied date.
        if last_modified.as_secs() > date.as_secs() {
            return Some(S3Response::status(StatusCode::PRECONDITION_FAILED));
        }
    }

    // 304 group: If-None-Match, else If-Modified-Since.
    if let Some(inm) = req.header("if-none-match") {
        if inm.trim() == "*" || inm.split(',').any(|t| t.trim().trim_matches('"') == etag) {
            return Some(S3Response::status(StatusCode::NOT_MODIFIED));
        }
    } else if let Some(date) = req.header("if-modified-since").and_then(parse_http_date) {
        // Not modified since the supplied date => 304.
        if last_modified.as_secs() <= date.as_secs() {
            return Some(S3Response::status(StatusCode::NOT_MODIFIED));
        }
    }
    None
}

/// Evaluate the `x-amz-copy-source-if-*` preconditions against the source object version (21.6).
/// Every failed precondition fails the copy with [`Error::PreconditionFailed`] (412); a copy never
/// returns 304. Time comparisons use the source's last-modified (`updated_at`); a malformed date
/// header is ignored.
fn check_copy_source_conditions(req: &S3Request, src: &ObjectVersionRow) -> Result<()> {
    let etag = src.etag.as_str();
    let last_modified = src.updated_at;

    if let Some(im) = req.header("x-amz-copy-source-if-match")
        && im.trim() != "*"
        && !im.split(',').any(|t| t.trim().trim_matches('"') == etag)
    {
        return Err(Error::PreconditionFailed);
    }
    if let Some(inm) = req.header("x-amz-copy-source-if-none-match")
        && (inm.trim() == "*" || inm.split(',').any(|t| t.trim().trim_matches('"') == etag))
    {
        return Err(Error::PreconditionFailed);
    }
    if let Some(date) = req
        .header("x-amz-copy-source-if-unmodified-since")
        .and_then(parse_http_date)
        && last_modified.as_secs() > date.as_secs()
    {
        return Err(Error::PreconditionFailed);
    }
    if let Some(date) = req
        .header("x-amz-copy-source-if-modified-since")
        .and_then(parse_http_date)
        && last_modified.as_secs() <= date.as_secs()
    {
        return Err(Error::PreconditionFailed);
    }
    Ok(())
}

fn precondition(req: &S3Request) -> Precondition {
    let if_match = req
        .header("if-match")
        .map(|v| ETag::from_string(v.trim().trim_matches('"').to_owned()));
    let if_none_match = req.header("if-none-match").map(|v| {
        let v = v.trim();
        if v == "*" {
            IfNoneMatch::Any
        } else {
            IfNoneMatch::ETag(ETag::from_string(v.trim_matches('"').to_owned()))
        }
    });
    Precondition {
        if_match,
        if_none_match,
    }
}

/// One part selected by `?partNumber` from a completed multipart object.
#[derive(Debug, Clone, Copy)]
struct ObjectPart {
    offset: u64,
    length: u64,
    count: usize,
}

/// Resolve `GET`/`HEAD ?partNumber=N`. A completed multipart object carries its ordered part
/// number/size layout, so the selected part is found by its S3 number and read as a prefix-sum
/// byte range. A single-part object has no layout: part 1 is the whole object and every other part
/// is `InvalidPart`, matching S3.
fn selected_object_part(req: &S3Request, row: &ObjectVersionRow) -> Result<Option<ObjectPart>> {
    object_part_from(req.query("partNumber"), req.header("range").is_some(), row)
}

/// A composite ETag (`<32 hex>-<digits>`) marks an object completed by a multipart upload. If its
/// retained layout is missing — a pre-v41 row, a rebuilt row without parts, or a lost metadata
/// record — part 1 must not silently serve the whole object: that is the wrong byte range for a
/// real multipart object. Fail closed instead.
fn is_multipart_etag(etag: &ETag) -> bool {
    let Some((digest, count)) = etag.as_str().rsplit_once('-') else {
        return false;
    };
    digest.len() == 32
        && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        && !count.is_empty()
        && count.bytes().all(|byte| byte.is_ascii_digit())
}

fn object_part_from(
    raw: Option<&str>,
    has_range: bool,
    row: &ObjectVersionRow,
) -> Result<Option<ObjectPart>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    if has_range {
        return Err(Error::InvalidArgument(
            "range and partNumber cannot be combined".to_owned(),
        ));
    }
    let number: u16 = raw.parse().map_err(|_| {
        Error::InvalidArgument("partNumber must be an integer between 1 and 10000".to_owned())
    })?;
    if number == 0 || number > 10_000 {
        return Err(Error::InvalidArgument(
            "partNumber must be between 1 and 10000".to_owned(),
        ));
    }
    let Some(parts) = row.multipart_parts.as_deref() else {
        if is_multipart_etag(&row.etag) {
            return Err(Error::InvalidPart);
        }
        return if number == 1 {
            Ok(None)
        } else {
            Err(Error::InvalidPart)
        };
    };
    // The requested value is the S3 part number, not the array position: a completion may list
    // 1, 3, 5. A number absent from the completed object is InvalidPart; the offset is the sum of
    // the sizes of the parts that precede it in completion order.
    let index = parts
        .iter()
        .position(|part| part.part_number == number)
        .ok_or(Error::InvalidPart)?;
    let length = parts[index].size;
    let offset = parts[..index]
        .iter()
        .try_fold(0u64, |total, part| total.checked_add(part.size))
        .ok_or_else(|| Error::Internal("multipart part layout overflows".to_owned()))?;
    // A corrupt or hand-edited layout must never read outside the object's logical extent.
    if offset > row.size_logical || length > row.size_logical - offset {
        return Err(Error::Internal(
            "multipart part layout exceeds the object".to_owned(),
        ));
    }
    Ok(Some(ObjectPart {
        offset,
        length,
        count: parts.len(),
    }))
}

/// One page of a completed multipart object's part layout for `GetObjectAttributes`.
struct SelectedObjectParts {
    parts: Vec<(u16, u64)>,
    total: usize,
    marker: u16,
    max_parts: usize,
    next_marker: Option<u16>,
    is_truncated: bool,
}

/// Parse the required `x-amz-object-attributes` header into the attributes the client asked for.
fn requested_object_attributes(req: &S3Request) -> Result<ObjectAttributesSelection> {
    let raw = req
        .header("x-amz-object-attributes")
        .ok_or_else(|| Error::InvalidArgument("x-amz-object-attributes is required".to_owned()))?;
    let mut selection = ObjectAttributesSelection::default();
    let mut any = false;
    for name in raw.split(',') {
        let name = name.trim();
        if name.is_empty() {
            continue;
        }
        any = true;
        if name.eq_ignore_ascii_case("ETag") {
            selection.etag = true;
        } else if name.eq_ignore_ascii_case("Checksum") {
            selection.checksum = true;
        } else if name.eq_ignore_ascii_case("ObjectParts") {
            selection.object_parts = true;
        } else if name.eq_ignore_ascii_case("StorageClass") {
            selection.storage_class = true;
        } else if name.eq_ignore_ascii_case("ObjectSize") {
            selection.object_size = true;
        } else {
            return Err(Error::InvalidArgument(format!(
                "invalid object attribute: {name}"
            )));
        }
    }
    if !any {
        return Err(Error::InvalidArgument(
            "x-amz-object-attributes is required".to_owned(),
        ));
    }
    Ok(selection)
}

/// Select and paginate the retained part layout for `GetObjectAttributes` `ObjectParts`.
fn selected_object_parts(
    req: &S3Request,
    row: &ObjectVersionRow,
) -> Result<Option<SelectedObjectParts>> {
    let Some(parts) = row.multipart_parts.as_deref() else {
        return Ok(None);
    };
    let max_parts =
        request_bounded_parts_value(req, "x-amz-max-parts", "max-parts", 1_000, 1_000, true)?;
    let marker = request_bounded_parts_value(
        req,
        "x-amz-part-number-marker",
        "part-number-marker",
        0,
        10_000,
        false,
    )?;
    if marker > 10_000 {
        return Err(Error::InvalidArgument(
            "part-number-marker must be between 0 and 10000".to_owned(),
        ));
    }
    let marker = marker as u16;
    let remaining = parts
        .iter()
        .filter(|part| part.part_number > marker)
        .count();
    let take = remaining.min(max_parts);
    let page: Vec<(u16, u64)> = parts
        .iter()
        .filter(|part| part.part_number > marker)
        .take(take)
        .map(|part| (part.part_number, part.size))
        .collect();
    let is_truncated = take < remaining;
    Ok(Some(SelectedObjectParts {
        next_marker: is_truncated
            .then(|| page.last())
            .flatten()
            .map(|part| part.0),
        parts: page,
        total: parts.len(),
        marker,
        max_parts,
        is_truncated,
    }))
}

/// Read a bounded integer from `x-amz-*` or its query fallback. `one_is_invalid` distinguishes
/// `max-parts` (1..=max) from `part-number-marker` (0..=max).
fn request_bounded_parts_value(
    req: &S3Request,
    header: &str,
    query: &str,
    default: usize,
    max: usize,
    one_is_invalid: bool,
) -> Result<usize> {
    let Some(raw) = req.header(header).or_else(|| req.query(query)) else {
        return Ok(default);
    };
    let value: usize = raw
        .parse()
        .map_err(|_| Error::InvalidArgument(format!("{header} must be a non-negative integer")))?;
    let lower = usize::from(one_is_invalid);
    if value < lower || value > max {
        return Err(Error::InvalidArgument(format!(
            "{header} must be between {lower} and {max}"
        )));
    }
    Ok(value)
}

fn parse_range(header: Option<&str>, total: u64) -> Result<Option<ByteRange>> {
    let Some(h) = header else { return Ok(None) };
    let spec = h.trim().strip_prefix("bytes=").ok_or(Error::InvalidRange)?;
    let (start_s, end_s) = spec.split_once('-').ok_or(Error::InvalidRange)?;
    let (offset, length) = match (start_s.trim(), end_s.trim()) {
        ("", "") => return Err(Error::InvalidRange),
        ("", suffix) => {
            let n: u64 = suffix.parse().map_err(|_| Error::InvalidRange)?;
            // A suffix range must select at least one byte, so `bytes=-0` is unsatisfiable — and so
            // is ANY suffix against a zero-byte object. Both are 416 InvalidRange, mirroring the
            // `s >= total` rejection the open-ended arm below already does; without it they yielded
            // an empty 206 Partial Content, which claims a satisfiable range was served.
            if n == 0 || total == 0 {
                return Err(Error::InvalidRange);
            }
            let n = n.min(total);
            (total - n, n)
        }
        (start, "") => {
            let s: u64 = start.parse().map_err(|_| Error::InvalidRange)?;
            if s >= total {
                return Err(Error::InvalidRange);
            }
            (s, total - s)
        }
        (start, end) => {
            let s: u64 = start.parse().map_err(|_| Error::InvalidRange)?;
            let e: u64 = end.parse().map_err(|_| Error::InvalidRange)?;
            if s > e || s >= total {
                return Err(Error::InvalidRange);
            }
            (s, (e.min(total - 1) - s) + 1)
        }
    };
    Ok(Some(ByteRange { offset, length }))
}

/// Parse an `x-amz-copy-source-range` header into a [`ByteRange`] over the source object's
/// logical bytes. The header form is `bytes=first-last` with both bounds present and inclusive
/// (S3 does not accept the open-ended or suffix forms here). An absent header copies the whole
/// object (returns `None`).
fn parse_copy_source_range(header: Option<&str>, total: u64) -> Result<Option<ByteRange>> {
    let Some(h) = header else { return Ok(None) };
    let spec = h.trim().strip_prefix("bytes=").ok_or(Error::InvalidRange)?;
    let (start_s, end_s) = spec.split_once('-').ok_or(Error::InvalidRange)?;
    let start: u64 = start_s.trim().parse().map_err(|_| Error::InvalidRange)?;
    let end: u64 = end_s.trim().parse().map_err(|_| Error::InvalidRange)?;
    // PR-12: reject a range whose end lies past the object instead of silently clamping it.
    if start > end || start >= total || end >= total {
        return Err(Error::InvalidRange);
    }
    let length = (end - start) + 1;
    Ok(Some(ByteRange {
        offset: start,
        length,
    }))
}

/// The SigV4 signed-streaming sentinels: the body is an `aws-chunked` stream whose per-chunk
/// signature chain must be verified. The `-TRAILER` form carries the same chunk chain followed by
/// trailer lines after the signed zero-size chunk.
const SIGNED_STREAMING_SENTINELS: [&str; 2] = [
    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
];

/// The unsigned streaming sentinels: de-framed without a per-chunk signature chain (the body is
/// protected by the transport; the checksum is recomputed server-side).
const UNSIGNED_STREAMING_SENTINELS: [&str; 2] = [
    "STREAMING-UNSIGNED-PAYLOAD",
    "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
];

/// Translate an Object-Lock-aware object commit failure without conflating corrupt durable state
/// with a request whose explicit deadline elapsed while its bytes were being staged.
///
/// The latter is still client-correctable (`InvalidArgument`); every other malformed lock state
/// remains an opaque server error through the canonical `MetaError -> Error` mapping.
fn map_object_commit_error(
    error: cairn_types::MetaError,
    intent: ExplicitObjectLockIntent,
    commit_time: cairn_types::Timestamp,
) -> Error {
    match error {
        cairn_types::MetaError::ObjectProtected => Error::AccessDenied,
        cairn_types::MetaError::InvalidObjectLockState
            if intent
                .retention
                .is_some_and(|retention| retention.retain_until <= commit_time) =>
        {
            Error::InvalidArgument(
                "x-amz-object-lock-retain-until-date must be in the future".to_owned(),
            )
        }
        other => other.into(),
    }
}

/// Render the code/message pair for a `DeleteObjects` per-key error.
///
/// A multi-delete response is assembled directly rather than passing through `error_response`, so
/// it must independently preserve the audit-#28 rule: internal details are logged server-side and
/// every genuine 5xx gets the same opaque client message as a top-level S3 error.
fn delete_objects_error_fields(
    error: &Error,
    request_id: &str,
    bucket: &str,
    key: &str,
) -> (String, String) {
    let (status, code) = crate::error_map::map(error);
    let message = if status.is_server_error() && status != StatusCode::NOT_IMPLEMENTED {
        tracing::error!(
            error = %error,
            request_id,
            bucket,
            key,
            "internal error serving DeleteObjects key"
        );
        "We encountered an internal error. Please try again.".to_owned()
    } else {
        error.to_string()
    };
    (code.to_owned(), message)
}

/// Map a staging error to an S3 error, surfacing a signed-streaming chunk-signature mismatch as
/// an authentication failure rather than a generic internal error (the staged blob is already
/// reclaimed by the stager when its body stream errors).
fn map_stage_err(e: cairn_types::error::BlobError) -> Error {
    use cairn_types::error::{BlobError, BodyError};
    if let BlobError::Body(BodyError::Transport(msg)) = &e
        && crate::chunked::is_signature_failure(msg)
    {
        return Error::SignatureDoesNotMatch;
    }
    e.into()
}

/// Select the body decoder for a (possibly streaming) upload (the F-5 fix). For the signed
/// sentinel, build a signature-verifying decoder seeded from the principal's signed-streaming
/// context — a signed sentinel with no SigV4 streaming context is invalid and is rejected. The
/// `STREAMING-UNSIGNED-PAYLOAD[-TRAILER]` sentinels de-frame without verifying. Any other
/// `STREAMING-*` value (for example the unsupported SigV4A `STREAMING-AWS4-ECDSA-P256-SHA256-*`
/// forms) fails closed here, before anything is staged, rather than being de-framed unverified.
/// Non-streaming bodies pass through unchanged.
///
/// The `x-amz-trailer-signature` line of the signed `-TRAILER` form is not verified: the trailer
/// only carries a client checksum that is not trusted (the stored checksum is recomputed
/// server-side over the de-framed bytes), and every payload byte is already covered by the
/// verified per-chunk chain.
fn streaming_body(
    req: &S3Request,
    raw_body: cairn_types::BodyStream,
    max_payload: u64,
) -> Result<cairn_types::BodyStream> {
    let sentinel = req.header("x-amz-content-sha256");
    let streaming = is_streaming_payload(req);
    if !streaming {
        return Ok(raw_body);
    }
    let sentinel = sentinel.unwrap_or_default();
    if SIGNED_STREAMING_SENTINELS.contains(&sentinel) {
        // Signed streaming: the per-chunk chain is seeded by the request signature carried on the
        // principal. Without that context the signed sentinel cannot be verified, so refuse it.
        let ctx = req
            .principal
            .as_ref()
            .and_then(|p| p.chunk_signing.as_ref())
            .ok_or(Error::SignatureDoesNotMatch)?;
        let verifier = ChunkVerifier {
            key: ctx.signing_key.clone(),
            amzdate: ctx.amz_date.clone(),
            scope: ctx.scope.clone(),
            prev_signature: ctx.seed_signature.clone(),
        };
        Ok(decode_stream(
            raw_body,
            ChunkDecoder::signed(max_payload, verifier),
        ))
    } else if UNSIGNED_STREAMING_SENTINELS.contains(&sentinel) {
        Ok(decode_stream(raw_body, ChunkDecoder::unsigned(max_payload)))
    } else {
        Err(Error::InvalidArgument(
            "unsupported x-amz-content-sha256 streaming value".to_owned(),
        ))
    }
}

fn requested_checksums(req: &S3Request) -> ChecksumSet {
    let mut algos = Vec::new();
    if let Some(a) = req.header("x-amz-sdk-checksum-algorithm")
        && let Some(alg) = checksum_algo(a)
    {
        algos.push(alg);
    }
    for (k, _) in &req.headers {
        if let Some(name) = k.strip_prefix("x-amz-checksum-")
            && let Some(alg) = checksum_algo(name)
            && !algos.contains(&alg)
        {
            algos.push(alg);
        }
    }
    ChecksumSet(algos)
}

/// Compare each client-supplied `x-amz-checksum-{algo}` header (base64) against the corresponding
/// computed checksum from the staged result (21.1). Returns [`Error::BadDigest`] on mismatch and
/// [`Error::InvalidDigest`] when a checksum header has no computed counterpart (its algorithm was
/// not staged — it should have been requested via `extra_checksums`). The `x-amz-checksum-algorithm`
/// selector header (no per-algorithm value) is ignored here.
fn verify_client_checksums(req: &S3Request, computed: &[ChecksumValue]) -> Result<()> {
    for (name, supplied) in &req.headers {
        let Some(algo_name) = name.strip_prefix("x-amz-checksum-") else {
            continue;
        };
        // `x-amz-checksum-algorithm` is a selector, not a digest value.
        if algo_name.eq_ignore_ascii_case("algorithm") {
            continue;
        }
        let Some(algo) = checksum_algo(algo_name) else {
            continue;
        };
        let got = computed
            .iter()
            .find(|c| c.algorithm == algo)
            .ok_or(Error::InvalidDigest)?;
        // S3 carries these base64-encoded; compare the trimmed base64 strings directly.
        if got.value != supplied.trim() {
            return Err(Error::BadDigest);
        }
    }
    Ok(())
}

/// Evaluate a CORS preflight against the bucket's rules (ARCH 18.2). Returns the 200 preflight
/// response (with `Access-Control-Allow-*` and `Vary: Origin`) for the first rule that allows the
/// `origin` + `method` + every requested header, or `None` if no rule matches.
/// For an ACTUAL (non-preflight) cross-origin request, the CORS response headers to append when a
/// rule matches on (origin, method): the echoed `Access-Control-Allow-Origin` and any
/// `Access-Control-Expose-Headers` (the caller also adds `Vary: Origin`). Unlike the preflight path
/// this does NOT consult `Access-Control-Request-Headers` (a preflight-only concept). Shares the
/// origin/method matching with `cors_match` (audit 2026-07).
fn cors_actual_headers(
    rules: &[cairn_xml::CorsRule],
    origin: &str,
    method: &str,
) -> Option<(String, Option<String>)> {
    for rule in rules {
        let Some(allow_origin) = rule
            .allowed_origins
            .iter()
            .find_map(|pat| cors_origin_match(pat, origin))
        else {
            continue;
        };
        if !rule.allowed_methods.iter().any(|m| m == method) {
            continue;
        }
        let expose = (!rule.expose_headers.is_empty()).then(|| rule.expose_headers.join(", "));
        return Some((allow_origin, expose));
    }
    None
}

fn cors_match(
    rules: &[cairn_xml::CorsRule],
    origin: &str,
    method: &str,
    requested_headers: &[String],
) -> Option<S3Response> {
    for rule in rules {
        let Some(allow_origin) = rule
            .allowed_origins
            .iter()
            .find_map(|pat| cors_origin_match(pat, origin))
        else {
            continue;
        };
        // Methods compare case-sensitively (S3 uses uppercase HTTP method tokens).
        if !rule.allowed_methods.iter().any(|m| m == method) {
            continue;
        }
        // Every requested header must be covered by an AllowedHeader pattern.
        if !requested_headers.iter().all(|h| {
            rule.allowed_headers
                .iter()
                .any(|pat| cors_header_match(pat, h))
        }) {
            continue;
        }

        let mut resp = S3Response::status(StatusCode::OK)
            .with_header("access-control-allow-origin", allow_origin)
            .with_header(
                "access-control-allow-methods",
                rule.allowed_methods.join(", "),
            )
            .with_header("vary", "Origin");
        if !requested_headers.is_empty() {
            resp = resp.with_header("access-control-allow-headers", requested_headers.join(", "));
        }
        if let Some(max_age) = rule.max_age_seconds {
            resp = resp.with_header("access-control-max-age", max_age.to_string());
        }
        if !rule.expose_headers.is_empty() {
            resp = resp.with_header(
                "access-control-expose-headers",
                rule.expose_headers.join(", "),
            );
        }
        return Some(resp);
    }
    None
}

/// Match an `AllowedOrigin` pattern against the request `Origin`. A bare `*` allows any origin and
/// echoes `*`; an exact match echoes the origin; a single embedded `*` is a wildcard segment. On a
/// match the value to echo in `Access-Control-Allow-Origin` is returned.
fn cors_origin_match(pattern: &str, origin: &str) -> Option<String> {
    if pattern == "*" {
        return Some("*".to_owned());
    }
    if pattern == origin {
        return Some(origin.to_owned());
    }
    if let Some((prefix, suffix)) = pattern.split_once('*')
        && origin.len() >= prefix.len() + suffix.len()
        && origin.starts_with(prefix)
        && origin.ends_with(suffix)
    {
        return Some(origin.to_owned());
    }
    None
}

/// Match an `AllowedHeader` pattern (case-insensitive) against a requested header name. `*` allows
/// any header; a trailing `*` is a prefix wildcard.
fn cors_header_match(pattern: &str, header: &str) -> bool {
    let pattern = pattern.to_ascii_lowercase();
    if pattern == "*" {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix('*') {
        return header.starts_with(prefix);
    }
    pattern == header
}

fn checksum_algo(name: &str) -> Option<ChecksumAlgorithm> {
    match name.to_ascii_lowercase().as_str() {
        "crc32" => Some(ChecksumAlgorithm::Crc32),
        "crc32c" => Some(ChecksumAlgorithm::Crc32c),
        "crc64nvme" => Some(ChecksumAlgorithm::Crc64Nvme),
        "sha1" => Some(ChecksumAlgorithm::Sha1),
        "sha256" => Some(ChecksumAlgorithm::Sha256),
        _ => None,
    }
}

/// The `x-amz-checksum-{algo}` response-header name for a stored checksum algorithm — the inverse of
/// [`checksum_algo`]. Modern SDKs read these (when they sent a checksum, or asked for one with
/// `x-amz-checksum-mode: ENABLED`) to validate the transfer end-to-end (ARCH 21.1).
fn checksum_header_name(algo: ChecksumAlgorithm) -> &'static str {
    match algo {
        ChecksumAlgorithm::Crc32 => "x-amz-checksum-crc32",
        ChecksumAlgorithm::Crc32c => "x-amz-checksum-crc32c",
        ChecksumAlgorithm::Crc64Nvme => "x-amz-checksum-crc64nvme",
        ChecksumAlgorithm::Sha1 => "x-amz-checksum-sha1",
        ChecksumAlgorithm::Sha256 => "x-amz-checksum-sha256",
    }
}

/// Echo any stored checksums as `x-amz-checksum-{algo}` headers plus the derived `x-amz-checksum-type`
/// (COMPOSITE for a multipart checksum-of-checksums, else FULL_OBJECT), so a modern SDK with default
/// response-integrity protection can verify the round-trip (ARCH 21.1). A no-op when the object carries
/// no supplementary checksum. Never call this for a partial (Range/206) response — the stored value is
/// the whole-object digest and would not match the returned bytes.
fn append_checksum_headers(mut resp: S3Response, checksums: &[ChecksumValue]) -> S3Response {
    if checksums.is_empty() {
        return resp;
    }
    // A stored object carries at most one supplementary checksum, so the type derived from the first
    // value describes them all.
    let ty = checksums
        .first()
        .map_or("FULL_OBJECT", |c| checksum_type_str(&c.value));
    for c in checksums {
        resp = resp.with_header(checksum_header_name(c.algorithm), c.value.clone());
    }
    resp.with_header("x-amz-checksum-type", ty)
}

/// The `x-amz-checksum-type` for a stored checksum value: COMPOSITE for a multipart
/// checksum-of-checksums (recognized by [`is_composite_value`]), else the whole-object FULL_OBJECT.
fn checksum_type_str(value: &str) -> &'static str {
    if is_composite_value(value) {
        "COMPOSITE"
    } else {
        "FULL_OBJECT"
    }
}

/// Whether a stored checksum value is a COMPOSITE (checksum-of-checksums) digest — a base64 body
/// followed by a literal `-<digits>` part-count suffix, e.g. `AAAAAA==-2`.
///
/// INVARIANT: stored checksum values are base64 STANDARD (see `cairn_blob::hash`), whose alphabet
/// contains no `-`, so the only hyphen a stored value can carry is this composite suffix. A future
/// switch to URL-safe base64 (which uses `-`) would break this predicate and MUST update it.
fn is_composite_value(value: &str) -> bool {
    match value.rsplit_once('-') {
        Some((body, count)) => {
            !body.is_empty() && !count.is_empty() && count.bytes().all(|b| b.is_ascii_digit())
        }
        None => false,
    }
}

/// Whether an algorithm's multipart object checksum is composed as a COMPOSITE checksum-of-checksums
/// (CRC32/CRC32C/SHA1/SHA256). CRC64NVME is NOT — AWS defines only a whole-object FULL_OBJECT value
/// for it, so it takes the recompute-during-assembly path instead.
fn is_composite_algorithm(algo: ChecksumAlgorithm) -> bool {
    matches!(
        algo,
        ChecksumAlgorithm::Crc32
            | ChecksumAlgorithm::Crc32c
            | ChecksumAlgorithm::Sha1
            | ChecksumAlgorithm::Sha256
    )
}

/// Compose the COMPOSITE object-level checksum for a multipart upload: hash the concatenation of the
/// raw (base64-decoded) per-part digests with `algo`, base64-encode, and append the `-N` part-count
/// suffix — exactly as AWS S3 forms a multipart CRC32/CRC32C/SHA1/SHA256 checksum. `part_digests`
/// holds the RAW (already decoded) per-part digest bytes, in ascending part order.
fn compose_composite(algo: ChecksumAlgorithm, part_digests: &[Vec<u8>]) -> Result<String> {
    use base64::Engine as _;
    let b64 = base64::engine::general_purpose::STANDARD;
    let concat: Vec<u8> = part_digests.iter().flatten().copied().collect();
    let digest = match algo {
        ChecksumAlgorithm::Crc32 => crc32fast::hash(&concat).to_be_bytes().to_vec(),
        ChecksumAlgorithm::Crc32c => crc32c::crc32c(&concat).to_be_bytes().to_vec(),
        ChecksumAlgorithm::Sha1 => {
            use sha1::{Digest, Sha1};
            let mut h = Sha1::new();
            h.update(&concat);
            h.finalize().to_vec()
        }
        ChecksumAlgorithm::Sha256 => {
            use sha2::{Digest, Sha256};
            let mut h = Sha256::new();
            h.update(&concat);
            h.finalize().to_vec()
        }
        // Never reached: the caller gates on `is_composite_algorithm`, which excludes CRC64NVME.
        ChecksumAlgorithm::Crc64Nvme => {
            return Err(Error::Internal(
                "CRC64NVME has no composite checksum".to_owned(),
            ));
        }
    };
    Ok(format!("{}-{}", b64.encode(digest), part_digests.len()))
}

/// The plan for an object-level multipart checksum, derived from the per-part checksums and the
/// Complete request's `x-amz-checksum-type`/`x-amz-checksum-*` hints ([`plan_multipart_checksum`]).
enum ChecksumPlan {
    /// No object-level checksum — some (or all) parts carried none. Backward-compatible: never brick
    /// an upload just because it did not participate in flexible checksums.
    None,
    /// A COMPOSITE checksum-of-checksums, already composed from the stored per-part digests.
    Composite(ChecksumValue),
    /// A whole-object FULL_OBJECT digest to recompute during assembly, with any client-supplied
    /// expected value to validate the completion against.
    FullObject {
        algo: ChecksumAlgorithm,
        expected: Option<String>,
    },
}

/// Decide the object-level checksum for a completing multipart upload from the per-part checksums
/// (in ascending part order) and the Complete request headers. Graceful by design:
///   * any part missing a checksum -> `None` (don't brick a non-checksum upload);
///   * genuinely-inconsistent *present* algorithms -> `Error::InvalidRequest`;
///   * CRC64NVME, or an explicit `x-amz-checksum-type: FULL_OBJECT`, -> a whole-object recompute;
///   * otherwise a COMPOSITE checksum-of-checksums over the concatenated per-part digests.
fn plan_multipart_checksum(
    req: &S3Request,
    part_checksums: &[Option<ChecksumValue>],
) -> Result<ChecksumPlan> {
    // A single missing per-part checksum (e.g. a mixed UploadPart + UploadPartCopy session) drops the
    // whole object to no supplementary checksum, matching the pre-feature behavior.
    if part_checksums.iter().any(Option::is_none) {
        return Ok(ChecksumPlan::None);
    }
    // Every part has a checksum: they must all use the same algorithm, or the request is inconsistent.
    let mut algo: Option<ChecksumAlgorithm> = None;
    for c in part_checksums.iter().flatten() {
        match algo {
            None => algo = Some(c.algorithm),
            Some(a) if a != c.algorithm => {
                return Err(Error::InvalidRequest(
                    "multipart parts use inconsistent checksum algorithms".to_owned(),
                ));
            }
            _ => {}
        }
    }
    let Some(algo) = algo else {
        // No parts at all cannot happen (the request is validated non-empty), but stay total.
        return Ok(ChecksumPlan::None);
    };

    let type_hdr = req.header("x-amz-checksum-type");
    let full_object_requested = type_hdr.is_some_and(|t| t.eq_ignore_ascii_case("FULL_OBJECT"));
    let composite_requested = type_hdr.is_some_and(|t| t.eq_ignore_ascii_case("COMPOSITE"));
    // A client-supplied whole-object value on Complete to validate against (only meaningful for the
    // FULL_OBJECT path; a COMPOSITE value carries the `-N` suffix and is checked below).
    let client_value = req.header(checksum_header_name(algo)).map(|v| v.trim());

    // CRC64NVME has no composite form; a FULL_OBJECT type header forces the whole-object recompute for
    // the composable algorithms too.
    if !is_composite_algorithm(algo) || full_object_requested {
        if composite_requested && !is_composite_algorithm(algo) {
            return Err(Error::InvalidRequest(
                "the requested checksum algorithm has no COMPOSITE form".to_owned(),
            ));
        }
        return Ok(ChecksumPlan::FullObject {
            algo,
            expected: client_value.map(str::to_owned),
        });
    }

    // COMPOSITE: base64-decode each stored per-part digest (non-panicking; malformed is impossible
    // since we wrote it, but treat it as Internal rather than unwrapping), then compose.
    let mut digests = Vec::with_capacity(part_checksums.len());
    for c in part_checksums.iter().flatten() {
        digests.push(decode_stored_checksum(&c.value)?);
    }
    let value = compose_composite(algo, &digests)?;
    // If the client sent the composite value on Complete, a mismatch means our composition disagrees
    // with what the SDK will validate on GET — surface it now as a BadDigest rather than storing a
    // value the SDK will later reject.
    if let Some(expected) = client_value
        && expected != value
    {
        return Err(Error::BadDigest);
    }
    Ok(ChecksumPlan::Composite(ChecksumValue {
        algorithm: algo,
        value,
    }))
}

/// Base64-decode a stored checksum value's digest bytes (STANDARD alphabet), non-panicking. A
/// malformed value is impossible for a value we wrote, so it folds to `Internal` rather than a panic,
/// keeping the error translator total.
fn decode_stored_checksum(value: &str) -> Result<Vec<u8>> {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD
        .decode(value.trim())
        .map_err(|_| Error::Internal("malformed stored part checksum".to_owned()))
}

/// Whether a GET/HEAD asked for its checksum to be echoed (`x-amz-checksum-mode: ENABLED`). S3 only
/// returns the stored checksum when the client opts in this way.
fn checksum_mode_enabled(req: &S3Request) -> bool {
    req.header("x-amz-checksum-mode")
        .is_some_and(|v| v.eq_ignore_ascii_case("ENABLED"))
}

fn user_metadata(req: &S3Request) -> Vec<(String, String)> {
    req.headers
        .iter()
        .filter_map(|(k, v)| {
            k.strip_prefix("x-amz-meta-")
                // The `cairn-replica*` keys are internal replication control headers (loop-prevention
                // marker + preserved source version id), never the object's own user metadata.
                .filter(|n| {
                    !(n.len() >= 13 && n.as_bytes()[..13].eq_ignore_ascii_case(b"cairn-replica"))
                })
                .map(|n| (n.to_owned(), v.clone()))
        })
        .collect()
}

/// The `Content-Encoding` to PERSIST for a PUT (ARCH 13.4). `aws-chunked` is a *transfer* coding
/// describing the framing of the request body — it is consumed by `streaming_body` / the F-5
/// decoder and says nothing about the stored bytes. SDKs that stream a SigV4 `aws-chunked` body
/// (boto3's default flexible-checksum path) append the token to any real content coding, sending
/// e.g. `gzip,aws-chunked`; AWS S3 strips it before storing. Storing it verbatim would make every
/// GET advertise a framing the response does not use (`object_headers`) and would propagate the lie
/// to replicas (cairn-replication's sink). Returns `None` when `aws-chunked` was the ONLY value, so
/// the header is ABSENT on read rather than present-and-empty.
fn stored_content_encoding(req: &S3Request) -> Option<String> {
    let raw = req.header("content-encoding")?;
    // Fast path: the overwhelmingly common value carries no transfer coding — store it
    // byte-for-byte so a client's exact spelling round-trips.
    if !raw
        .split(',')
        .any(|t| t.trim().eq_ignore_ascii_case("aws-chunked"))
    {
        return (!raw.trim().is_empty()).then(|| raw.to_owned());
    }
    let kept: Vec<&str> = raw
        .split(',')
        .map(str::trim)
        .filter(|t| !t.is_empty() && !t.eq_ignore_ascii_case("aws-chunked"))
        .collect();
    (!kept.is_empty()).then(|| kept.join(", "))
}

/// Mirror multipart dispatch precedence before consulting persisted authorization intent.
fn multipart_session_request(req: &S3Request) -> bool {
    match req.method {
        Method::PUT => req.query("partNumber").is_some(),
        Method::POST => !req.has_query("uploads"),
        Method::GET => !["tagging", "acl", "retention", "legal-hold", "attributes"]
            .iter()
            .any(|name| req.has_query(name)),
        Method::DELETE => !req.has_query("tagging"),
        _ => false,
    }
}

fn replica_marker(req: &S3Request) -> bool {
    req.header("x-amz-meta-cairn-replica")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
}

/// The preserved source version id for an inbound replica PUT/marker: the
/// `x-amz-meta-cairn-replica-version-id` header, but ONLY when this write is an authenticated
/// replica (`is_replica`, centrally authorized as ReplicateObject/ReplicateDelete). Returns `None`
/// for a normal write or an absent/empty header, so the caller mints a fresh id. A normal client can
/// never pin a version id this way.
fn replica_version_id(req: &S3Request, is_replica: bool) -> Option<VersionId> {
    if !is_replica {
        return None;
    }
    req.header("x-amz-meta-cairn-replica-version-id")
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(|v| VersionId::from_string(v.to_owned()))
}

/// The ACL a destination applies to an inbound replica, read from the `x-amz-meta-cairn-replica-acl`
/// header (base64 of the JSON `Acl`) the source sink emits (ARCH 20.4). The caller invokes this only
/// on the ReplicateObject-authorized replica path. It is deliberately **fail-open**: an absent
/// header, or ANY base64/JSON decode failure, yields `None` (no ACL) plus a warning — never an
/// error. A 4xx here would be classified terminal by the source sink and would permanently stall
/// that key's outbox, so a malformed ACL must degrade to "default ownership" rather than block
/// replication.
fn replica_acl(req: &S3Request) -> Option<Acl> {
    let raw = req
        .header("x-amz-meta-cairn-replica-acl")
        .map(str::trim)
        .filter(|v| !v.is_empty())?;
    let bytes = match base64::engine::general_purpose::STANDARD.decode(raw) {
        Ok(b) => b,
        Err(e) => {
            tracing::warn!(error = %e, "inbound replica ACL header is not valid base64; ignoring (fail-open)");
            return None;
        }
    };
    match serde_json::from_slice::<Acl>(&bytes) {
        Ok(acl) => Some(acl),
        Err(e) => {
            tracing::warn!(error = %e, "inbound replica ACL header is not valid JSON; ignoring (fail-open)");
            None
        }
    }
}

/// Build a delete-marker version row for an inbound *replica* delete (ARCH 20.4). Stamped
/// `ReplicationStatus::Replica` and carrying the preserved source `version_id`, it is applied via
/// the idempotent `PutObjectVersion` upsert: re-delivery is a no-op, and an older marker never
/// demotes a newer version (the upsert orders replica writes by version id).
fn replica_marker_row(
    bucket: &Bucket,
    key: &ObjectKey,
    version_id: &VersionId,
    now: cairn_types::time::Timestamp,
) -> ObjectVersionRow {
    ObjectVersionRow {
        id: uuid::Uuid::new_v4().simple().to_string(),
        bucket: bucket.name.clone(),
        key: key.clone(),
        version_id: version_id.clone(),
        is_latest: true,
        is_delete_marker: true,
        size_logical: 0,
        size_physical: 0,
        etag: ETag::from_string(String::new()),
        content_type: String::new(),
        content_encoding: None,
        cache_control: None,
        content_disposition: None,
        content_language: None,
        expires: None,
        expire_at: None,
        storage_path: None,
        compression: cairn_types::object::CompressionDescriptor::Uncompressed,
        storage_class: StorageClass::Standard,
        cold_locator: None,
        owner_id: bucket.owner_id.clone(),
        user_metadata: Vec::new(),
        acl: None,
        checksums: Vec::new(),
        sse_descriptor: None,
        replication_status: Some(cairn_types::meta::ReplicationStatus::Replica),
        internal_blake3: None,
        internal_sha256: None,
        replicated_at: None,
        created_at: now,
        updated_at: now,
        multipart_parts: None,
    }
}

/// Parse the inline `x-amz-tagging` header, a URL-encoded `Key=Value&Key2=Value2` tag set as used
/// by `PutObject` and copy (ARCH 17.1, Medium #5). An empty/absent header yields no tags; a
/// segment with no `=` is treated as a key with an empty value.
fn parse_tagging_header(header: Option<&str>) -> Vec<(String, String)> {
    let Some(raw) = header else {
        return Vec::new();
    };
    raw.split('&')
        .filter(|seg| !seg.is_empty())
        .map(|seg| match seg.split_once('=') {
            Some((k, v)) => (form_pct_decode(k), form_pct_decode(v)),
            None => (form_pct_decode(seg), String::new()),
        })
        .collect()
}

/// Decode an `application/x-www-form-urlencoded` component: `+` becomes a space and `%XX`
/// becomes its byte. Used for the inline `x-amz-tagging` tag set.
fn form_pct_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < b.len() => {
                let hi = (b[i + 1] as char).to_digit(16);
                let lo = (b[i + 2] as char).to_digit(16);
                if let (Some(h), Some(l)) = (hi, lo) {
                    out.push((h * 16 + l) as u8);
                    i += 3;
                } else {
                    out.push(b[i]);
                    i += 1;
                }
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Parse an S3 page-size query parameter (ARCH 16.1) — `max-keys` for the object and version
/// listings, `max-uploads` for ListMultipartUploads. `param` names the one being parsed so the
/// error quotes the parameter the client actually sent. AWS semantics, all four cases:
///   * absent (or present-but-empty)  -> the 1000 default;
///   * `> 1000`                       -> silently capped at 1000; AWS caps, it does not error;
///   * non-integer or negative        -> `InvalidArgument` 400. Swallowing the parse error into
///     the 1000 default (the old `.parse().ok().unwrap_or(1000)`) hands a client that asked for
///     something it believed was small a full 1000-entry page instead — a silent, unbounded
///     response, not a harmless default;
///   * `0`                            -> VALID, and means literally zero entries. It must NOT reach
///     the store: `list_impl` clamps `limit` to `>= 1` (a 0 page size can never make progress),
///     so a 0 came back as a one-entry page with `IsTruncated=false`. Callers short-circuit the 0
///     case against an empty `ListPage` instead of clamping here.
fn page_size(req: &S3Request, param: &str) -> Result<u32> {
    match req.query(param) {
        // A present-but-empty value is treated as absent, mirroring the `delimiter=` leniency in
        // `list_objects`: no client sends it, and rejecting it buys nothing but a compat risk.
        None | Some("") => Ok(1000),
        Some(raw) => raw.parse::<u32>().map(|n| n.min(1000)).map_err(|_| {
            Error::InvalidArgument(format!(
                "Provided {param} not an integer or within integer range"
            ))
        }),
    }
}

fn encode_token(cursor: &str) -> String {
    base64::engine::general_purpose::STANDARD.encode(cursor)
}

/// Decode an opaque continuation token back into a store cursor.
///
/// An UNDECODABLE token is an ERROR, never "no token". Collapsing invalid to absent silently
/// restarts the listing at page 1 — the same invalid-collapses-to-absent class as the routing fix
/// in 401cd53 — and the failure mode is unbounded re-processing: a paginating deleter whose token
/// got truncated loops over the bucket forever instead of failing. S3 answers 400 InvalidArgument.
fn decode_token(token: &str) -> Result<String> {
    base64::engine::general_purpose::STANDARD
        .decode(token)
        .ok()
        .and_then(|b| String::from_utf8(b).ok())
        .ok_or_else(|| {
            Error::InvalidArgument("The continuation token provided is incorrect".into())
        })
}

/// The last entry a listing page returned, in result order.
///
/// Keys and CommonPrefixes interleave in ONE ascending sequence — a group sorts at the position of
/// its first member, and every entry after the group is greater than the group's own prefix — so
/// the greater of the two tails is the later-emitted one. This is S3's v1 `NextMarker`: the entry
/// the next request resumes strictly after (a CommonPrefix marker skips the whole group).
fn last_entry(page: &ListPage<ObjectSummary>) -> Option<String> {
    let key = page.items.last().map(|s| s.key.as_str());
    let prefix = page.common_prefixes.last().map(String::as_str);
    key.max(prefix).map(str::to_owned)
}

/// Parse `encoding-type`. S3 defines exactly one value, `url`; anything else is `InvalidArgument`.
/// A present-but-empty value is treated as absent (the same leniency as `delimiter=`/`max-keys=`).
fn encoding_type(req: &S3Request) -> Result<Option<cairn_xml::EncodingType>> {
    match req.query("encoding-type") {
        None | Some("") => Ok(None),
        Some(v) => cairn_xml::EncodingType::parse(v)
            .map(Some)
            .ok_or_else(|| Error::InvalidArgument("Invalid Encoding Method specified".into())),
    }
}

/// Clamp the client-declared payload length (used only as a `fallocate` preallocation hint) to the
/// configured object-size ceiling. The value comes from the untrusted `x-amz-decoded-content-length`
/// / `content-length` header and never bounds the real write (staging enforces `size_ceiling` on the
/// bytes actually received), so an over-declared length must not be able to reserve more disk than a
/// legitimately-sized object ever could (audit 2026-07: single-request disk-exhaustion).
fn clamp_prealloc_len(declared: Option<u64>, ceiling: u64) -> Option<u64> {
    declared.map(|n| n.min(ceiling))
}

fn declared_multipart_size(req: &S3Request, ceiling: u64) -> Result<u64> {
    fn parse_length(raw: &str) -> Result<u64> {
        raw.trim().parse::<u64>().map_err(|_| {
            Error::InvalidRequest(
                "multipart part length must be a non-negative decimal integer".to_owned(),
            )
        })
    }

    let size = if is_streaming_payload(req) {
        // The HTTP Content-Length covers aws-chunked framing, not object bytes. The signed-streaming
        // contract supplies the exact decoded length separately, and the decoder enforces it.
        let decoded = req.header("x-amz-decoded-content-length").ok_or_else(|| {
            Error::InvalidRequest(
                "streaming UploadPart requires x-amz-decoded-content-length".to_owned(),
            )
        })?;
        parse_length(decoded)?
    } else {
        // For an ordinary body Content-Length is authoritative. Never let an unrelated decoded
        // header lower the pre-stage reservation: accepting decoded=0 beside a large Content-Length
        // would let concurrent requests fill staging while holding zero quota.
        let content = req.header("content-length").ok_or_else(|| {
            Error::InvalidRequest("UploadPart requires an exact Content-Length".to_owned())
        })?;
        let content = parse_length(content)?;
        if let Some(decoded) = req.header("x-amz-decoded-content-length")
            && parse_length(decoded)? != content
        {
            return Err(Error::InvalidRequest(
                    "x-amz-decoded-content-length conflicts with Content-Length on a non-streaming UploadPart"
                        .to_owned(),
                ));
        }
        content
    };
    if size > ceiling {
        return Err(Error::EntityTooLarge);
    }
    Ok(size)
}

fn is_streaming_payload(req: &S3Request) -> bool {
    req.header("x-amz-content-sha256")
        .is_some_and(|value| value.starts_with("STREAMING"))
}

/// Validate the declared object size for a PUT (PR-10).
///
/// For a plain body `Content-Length` is the object length and must fit the ceiling. For an
/// `aws-chunked` streaming body `Content-Length` is the larger framed length, so only the declared
/// decoded length is checked against the object ceiling; the raw framing itself gets a bounded
/// allowance (`raw_input_limit`) and the decoder enforces the decoded payload ceiling.
fn validate_declared_object_size(req: &S3Request, ceiling: u64) -> Result<()> {
    if is_streaming_payload(req) {
        if let Some(decoded) = req
            .header("x-amz-decoded-content-length")
            .and_then(|value| value.parse::<u64>().ok())
            && decoded > ceiling
        {
            return Err(Error::EntityTooLarge);
        }
        let raw_ceiling = crate::chunked::raw_input_limit(ceiling);
        if let Some(raw) = req
            .header("content-length")
            .and_then(|value| value.parse::<u64>().ok())
            && raw > raw_ceiling
        {
            return Err(Error::EntityTooLarge);
        }
        return Ok(());
    }
    if let Some(length) = req
        .header("content-length")
        .and_then(|value| value.parse::<u64>().ok())
        && length > ceiling
    {
        return Err(Error::EntityTooLarge);
    }
    Ok(())
}

/// The decoded payload bound handed to the SigV4 streaming decoder: the smaller of the configured
/// object ceiling and a present numeric `x-amz-decoded-content-length`.
fn streaming_payload_ceiling(req: &S3Request, ceiling: u64) -> u64 {
    req.header("x-amz-decoded-content-length")
        .and_then(|value| value.parse::<u64>().ok())
        .map_or(ceiling, |declared| declared.min(ceiling))
}

/// The concrete SigV4 payload digest a request commits to, when one exists (NV-07).
///
/// Only an authenticated, non-presigned request whose effective `x-amz-content-sha256` header is
/// a concrete 64-ASCII-hex digest gets payload verification. The `UNSIGNED-PAYLOAD` and
/// `STREAMING-*` sentinels are not digests (streaming bodies are authenticated by their chunk
/// chain elsewhere), presigned URLs sign `UNSIGNED-PAYLOAD`, and anonymous requests have no
/// signature binding. Duplicate headers follow SigV4's first-value selection (`S3Request::header`
/// mirrors the request view): the selected value is trimmed and lowercased, and malformed values
/// or later duplicate values are ignored exactly as SigV4 canonicalization ignored them.
fn concrete_content_sha256(req: &S3Request) -> Option<String> {
    let principal = req.principal.as_ref()?;
    if principal.method == AuthMethod::SigV4Presigned {
        return None;
    }
    let value = req.header("x-amz-content-sha256")?.trim();
    (value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit()))
        .then(|| value.to_ascii_lowercase())
}

/// Buffer a bounded request body (XML/config document or bulk-delete manifest) up to `limit`
/// bytes, verifying a concrete signed SHA-256 payload digest when the request carries one
/// (NV-07).
///
/// The bytes are hashed incrementally during collection, with no second pass and no extra buffer.
/// Existing precedence is preserved: a chunk that would exceed `limit` returns `EntityTooLarge`
/// immediately (even if the body would also hash wrong), and a body-stream error returns
/// `InvalidArgument`; only a complete body whose digest disagrees returns `BadDigest`. Callers
/// invoke this after authentication and authorization and before XML parsing or any mutation.
/// PutObject and UploadPart keep their own staging/streaming verification paths.
async fn drain_verified_body(
    req: &S3Request,
    body: cairn_types::BodyStream,
    limit: usize,
) -> Result<Vec<u8>> {
    use futures_util::StreamExt;
    use sha2::{Digest, Sha256};
    let expected = concrete_content_sha256(req);
    let mut hasher = expected.as_ref().map(|_| Sha256::new());
    let mut body = body;
    let mut buf = Vec::new();
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(|e| Error::InvalidArgument(e.to_string()))?;
        if buf.len() + chunk.len() > limit {
            return Err(Error::EntityTooLarge);
        }
        if let Some(hasher) = hasher.as_mut() {
            hasher.update(&chunk[..]);
        }
        buf.extend_from_slice(&chunk);
    }
    if let (Some(expected), Some(hasher)) = (expected, hasher)
        && hex::encode(hasher.finalize()) != expected
    {
        return Err(Error::BadDigest);
    }
    Ok(buf)
}

/// The multipart ETag: MD5 of the concatenated per-part binary MD5 digests, suffixed with the
/// part count (ARCH 10.2).
fn multipart_etag(part_md5_hexes: &[String]) -> ETag {
    use md5::{Digest, Md5};
    let mut h = Md5::new();
    for hex_md5 in part_md5_hexes {
        if let Ok(bytes) = hex::decode(hex_md5) {
            h.update(&bytes);
        }
    }
    ETag::multipart(hex::encode(h.finalize()), part_md5_hexes.len())
}

fn strip_quotes(s: &str) -> &str {
    s.trim().trim_matches('"')
}

/// Parse `x-amz-copy-source`: `/bucket/key` or `bucket/key`, optionally `?versionId=...`.
/// Strict: malformed percent escapes, non-UTF-8 decoded text, unknown query parameters, and an
/// empty versionId are rejected rather than silently lossy-decoded (PR-12).
fn parse_copy_source(raw: &str) -> Option<(String, String, Option<String>)> {
    let s = raw.strip_prefix('/').unwrap_or(raw);
    let (path, version) = match s.split_once('?') {
        Some((p, query)) => {
            let value = query.strip_prefix("versionId=")?;
            if value.is_empty() || value.contains('&') {
                return None;
            }
            (p, Some(copy_pct_decode(value)?))
        }
        None => (s, None),
    };
    let (bucket, key) = path.split_once('/')?;
    if bucket.is_empty() || key.is_empty() {
        return None;
    }
    Some((copy_pct_decode(bucket)?, copy_pct_decode(key)?, version))
}

fn copy_pct_decode(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            let hi = *b.get(i + 1)? as char;
            let lo = *b.get(i + 2)? as char;
            let high = hi.to_digit(16)?;
            let low = lo.to_digit(16)?;
            out.push((high * 16 + low) as u8);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8(out).ok()
}

#[cfg(test)]
mod prealloc_clamp_tests {
    use super::clamp_prealloc_len;

    #[test]
    fn clamps_over_declared_length_to_ceiling() {
        // Regression (audit 2026-07): a tiny body declaring an enormous length must not preallocate
        // beyond the size ceiling. Pre-fix the header value flowed straight to `fallocate`.
        assert_eq!(
            clamp_prealloc_len(Some(500_000_000_000), 5 * 1024 * 1024),
            Some(5 * 1024 * 1024)
        );
        // A legitimate length within the ceiling is preserved exactly.
        assert_eq!(
            clamp_prealloc_len(Some(1_024), 5 * 1024 * 1024),
            Some(1_024)
        );
        // Exactly at the ceiling is preserved; absent header stays absent (no preallocation).
        assert_eq!(clamp_prealloc_len(Some(4096), 4096), Some(4096));
        assert_eq!(clamp_prealloc_len(None, 4096), None);
    }
}

#[cfg(test)]
mod expiration_header_tests {
    use super::{format_expiration_header, percent_encode_rule_id};
    use cairn_types::time::Timestamp;

    #[test]
    fn formats_expiration_header_with_encoded_rule_id() {
        assert_eq!(
            format_expiration_header(Timestamp::from_secs(1_369_353_600), "logs 1/2"),
            "expiry-date=\"Fri, 24 May 2013 00:00:00 GMT\", rule-id=\"logs%201%2F2\""
        );
    }

    #[test]
    fn omits_an_empty_rule_id() {
        assert_eq!(
            format_expiration_header(Timestamp::from_secs(1_369_353_600), ""),
            "expiry-date=\"Fri, 24 May 2013 00:00:00 GMT\""
        );
    }

    #[test]
    fn percent_encoding_leaves_unreserved_bytes_alone() {
        assert_eq!(percent_encode_rule_id("abcXYZ019-_.~"), "abcXYZ019-_.~");
        assert_eq!(percent_encode_rule_id("a b+c%"), "a%20b%2Bc%25");
    }
}

#[cfg(test)]
mod object_part_tests {
    use super::{object_part_from, replica_marker_row};
    use cairn_types::authz::OwnershipMode;
    use cairn_types::bucket::{Bucket, VersioningState};
    use cairn_types::error::Error;
    use cairn_types::id::{BucketName, ObjectKey, UserId, VersionId};
    use cairn_types::object::{ETag, MultipartPartRecord, ObjectVersionRow};
    use cairn_types::time::Timestamp;

    fn row(
        etag: &str,
        size_logical: u64,
        parts: Option<Vec<MultipartPartRecord>>,
    ) -> ObjectVersionRow {
        let bucket = Bucket {
            name: BucketName::parse("bucket").unwrap(),
            owner_id: UserId("owner".to_owned()),
            created_at: Timestamp(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Enabled,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".to_owned(),
            compression: None,
        };
        let mut row = replica_marker_row(
            &bucket,
            &ObjectKey::parse("key").unwrap(),
            &VersionId::null(),
            Timestamp(1),
        );
        row.is_delete_marker = false;
        row.etag = ETag::from_string(etag.to_owned());
        row.size_logical = size_logical;
        row.multipart_parts = parts;
        row
    }

    #[test]
    fn composite_etag_without_layout_fails_closed() {
        let row = row("5eb63bbbe01eeed093cb22bb8f5acdc3-2", 10, None);
        for part in ["1", "2"] {
            let error = object_part_from(Some(part), false, &row).unwrap_err();
            assert!(matches!(error, Error::InvalidPart), "{error:?}");
        }
    }

    #[test]
    fn single_part_object_serves_part_one_whole() {
        let row = row("5eb63bbbe01eeed093cb22bb8f5acdc3", 10, None);
        assert!(object_part_from(Some("1"), false, &row).unwrap().is_none());
        assert!(matches!(
            object_part_from(Some("2"), false, &row).unwrap_err(),
            Error::InvalidPart
        ));
    }

    #[test]
    fn layout_is_selected_by_part_number_not_position() {
        let row = row(
            "5eb63bbbe01eeed093cb22bb8f5acdc3-2",
            12,
            Some(vec![
                MultipartPartRecord {
                    part_number: 1,
                    size: 5,
                },
                MultipartPartRecord {
                    part_number: 3,
                    size: 7,
                },
            ]),
        );
        let part = object_part_from(Some("3"), false, &row).unwrap().unwrap();
        assert_eq!(part.offset, 5);
        assert_eq!(part.length, 7);
        assert_eq!(part.count, 2);
        assert!(matches!(
            object_part_from(Some("2"), false, &row).unwrap_err(),
            Error::InvalidPart
        ));
    }
}

#[cfg(test)]
mod bucket_operation_tests {
    use super::{bucket_operation, bucket_operation_action};
    use crate::request::S3Request;
    use cairn_types::auth::ClientSource;
    use cairn_types::authz::Action;
    use cairn_types::id::BucketName;
    use http::Method;
    use std::net::{IpAddr, Ipv4Addr};

    fn request(method: Method, query: &[&str]) -> S3Request {
        S3Request {
            method,
            bucket: Some(BucketName::parse("bucket").unwrap()),
            key: None,
            query: query
                .iter()
                .map(|name| ((*name).to_owned(), String::new()))
                .collect(),
            headers: Vec::new(),
            principal: None,
            source: ClientSource::Direct(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            secure: true,
            request_id: "test".to_owned(),
        }
    }

    fn action(method: Method, query: &[&str]) -> Action {
        let req = request(method, query);
        let operation = bucket_operation(&req).unwrap();
        bucket_operation_action(&req, &operation).unwrap()
    }

    /// SEC-01: every overlapping selector combination classifies as the exact operation the
    /// ordered dispatcher will execute. The encryption selector is dispatched ahead of sibling
    /// bucket config selectors, so authorization must classify the same way.
    #[test]
    fn overlapping_bucket_selectors_authorize_the_dispatched_action() {
        assert_eq!(
            action(Method::PUT, &["acl", "encryption"]),
            Action::PutBucketEncryption
        );
        assert_eq!(
            action(Method::PUT, &["encryption", "acl"]),
            Action::PutBucketEncryption
        );
        assert_eq!(
            action(Method::GET, &["acl", "encryption"]),
            Action::GetBucketEncryption
        );
        assert_eq!(
            action(Method::DELETE, &["policy", "encryption"]),
            Action::PutBucketEncryption
        );
        assert_eq!(
            action(Method::PUT, &["acl", "tagging"]),
            Action::PutBucketTagging
        );
        assert_eq!(
            action(Method::GET, &["policy", "lifecycle", "replication"]),
            Action::GetBucketPolicy
        );
        assert_eq!(
            action(Method::DELETE, &["ownershipControls"]),
            Action::DeleteBucket
        );
        assert_eq!(action(Method::GET, &["delete"]), Action::ListBucket);
    }

    /// All ordered selector pairs across the supported methods agree with the dispatch priority
    /// table, and an unhandled recognized subresource never dispatches a bare verb.
    #[test]
    fn selector_matrix_has_one_ordered_classification() {
        let selectors = [
            "location",
            "uploads",
            "versions",
            "versioning",
            "tagging",
            "cors",
            "encryption",
            "policy",
            "lifecycle",
            "replication",
            "acl",
            "publicAccessBlock",
            "ownershipControls",
            "object-lock",
            "delete",
        ];
        let priority: &[(Method, &[&str])] = &[
            (
                Method::GET,
                &[
                    "location",
                    "uploads",
                    "versions",
                    "versioning",
                    "tagging",
                    "cors",
                    "encryption",
                    "policy",
                    "lifecycle",
                    "replication",
                    "acl",
                    "publicAccessBlock",
                    "ownershipControls",
                    "object-lock",
                ],
            ),
            (
                Method::PUT,
                &[
                    "versioning",
                    "tagging",
                    "cors",
                    "encryption",
                    "policy",
                    "lifecycle",
                    "replication",
                    "acl",
                    "publicAccessBlock",
                    "ownershipControls",
                    "object-lock",
                ],
            ),
            (
                Method::DELETE,
                &[
                    "tagging",
                    "cors",
                    "encryption",
                    "policy",
                    "lifecycle",
                    "replication",
                    "publicAccessBlock",
                ],
            ),
        ];
        for (method, ordered) in priority {
            let bare = action(method.clone(), &[]);
            for first in selectors {
                for second in selectors {
                    let combined = request(method.clone(), &[first, second]);
                    let op = bucket_operation(&combined).unwrap();
                    let mapped = bucket_operation_action(&combined, &op).unwrap();
                    let winner = ordered
                        .iter()
                        .find(|selector| **selector == first || **selector == second);
                    let expected = match winner {
                        Some(selector) => action(method.clone(), &[selector]),
                        None => bare,
                    };
                    assert_eq!(mapped, expected, "{method} {first}&{second}");
                }
            }
        }
    }
}
