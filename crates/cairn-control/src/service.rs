//! The control service: routing and the endpoint handlers of the management API.
//!
//! [`ControlService::handle`] takes the part of the path after `/api/v1` and dispatches to the
//! contract endpoints. Every endpoint except `/health` requires an administrator principal;
//! members and anonymous callers receive `403 { "error": "forbidden" }`.

use crate::wire;
use bytes::Bytes;
use cairn_import::SourceReader;
use cairn_replication::{
    RemoteTarget, RemoteTargetInput, parse_targets, resolve_target, serialize_targets,
};
use cairn_types::auth::{Principal, Role};
use cairn_types::bucket::{
    Bucket, CompressionAlgorithm, CompressionPolicy, ConfigAspect, ConfigDoc,
    OBJECT_TTL_DEFAULT_MAX_SECS, OBJECT_TTL_MAX_SECS, OBJECT_TTL_MIN_SECS, ObjectTtlConfig,
    VersioningState,
};
use cairn_types::id::{BucketName, ObjectKey, UserId};
use cairn_types::meta::{
    ImportJobCursor, ImportJobListQuery, ListQuery, MetricsRange, Mutation, MutationOutcome,
    ShareDisposition, ShareRow, StoreCounts, TagSummary, TaggedObject, User, UserRecord,
};
use cairn_types::object::{GovernanceBypass, StorageClass};
use cairn_types::time::Timestamp;
use cairn_types::traits::{BlobStore, Clock, Crypto, MetadataStore};
use cairn_types::{MetaError, PendingWriteDrain, WriteFence};
use http::{Method, StatusCode};
use serde::Serialize;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

/// The bound on a single management-API listing page, and the batch size used when paging a
/// bucket for force-delete or per-bucket aggregation. Keeps every loop bounded in memory.
const PAGE_LIMIT: u32 = 1000;

/// The hard upper bound on iterations of any internal paging loop (force-delete, per-bucket
/// aggregation), so a hostile or corrupt cursor can never spin forever.
const MAX_PAGES: u32 = 100_000;

/// Cap on the per-item error list a single force-delete-prefix response carries, so a prefix that
/// fails to delete cannot accumulate an unbounded error list in memory (audit #26).
const MAX_DELETE_PREFIX_ERRORS: usize = 1_000;

/// Bounded retries for compare-and-swap read-modify-write control-plane updates (rewrap or a
/// concurrent administrator edit can advance the document between the read and the CAS).
const MAX_CONFIG_CAS_RETRIES: usize = 8;

/// Distinct **keys** a single `RequeueReplicationVersions` batch may page over. A forced resync is
/// otherwise an unbounded UPDATE running inside one group-commit transaction on the single Writer —
/// i.e. it would stall every write on the node and grow the WAL for exactly the large-bucket
/// incident this repairs.
///
/// The unit is the key, not the row, and that is a **correctness** requirement: every terminal row
/// of a key must be requeued in the same transaction as its siblings, or an older version can be
/// re-shipped after a newer one (see `Mutation::RequeueReplicationVersions`). Sized so that one
/// transaction — `limit` keys times their version histories — stays well under a human-perceptible
/// stall.
const REQUEUE_BATCH_KEYS: u32 = 500;

/// Hard bound on requeue batches per resync request, so a pathological store (or a bug that stops
/// the cursor advancing) can never spin the writer forever. At `REQUEUE_BATCH_KEYS` this covers a
/// bucket of five hundred million keys.
const REQUEUE_MAX_BATCHES: u32 = 1_000_000;

#[path = "oidc.rs"]
pub mod oidc;

/// A management-API response: an HTTP status, a JSON body, and a per-request id. The caller sets
/// `content-type: application/json` and emits `request_id` as the `x-amz-request-id` header on
/// every response, success or error (ARCH 25.1).
#[derive(Debug, Clone)]
pub struct ControlResponse {
    /// The HTTP status code.
    pub status: StatusCode,
    /// The JSON-encoded body.
    pub body: Vec<u8>,
    /// The per-request id. Mirrored into the `x-amz-request-id` response header and, for error
    /// envelopes, into the body's `request_id` field. Constructors leave this empty; [`handle`]
    /// stamps the real id into the response (and re-renders error envelopes) before returning.
    ///
    /// [`handle`]: ControlService::handle
    pub request_id: String,
}

impl ControlResponse {
    /// A response with a serialized JSON body at `status`. Serialization is infallible for the
    /// crate's own DTOs; a failure degrades to a `500` error envelope rather than panicking.
    fn json<T: Serialize>(status: StatusCode, value: &T) -> Self {
        match serde_json::to_vec(value) {
            Ok(body) => Self {
                status,
                body,
                request_id: String::new(),
            },
            Err(e) => Self::error_internal(&e.to_string()),
        }
    }

    /// An error envelope `{ "error": <message>, "request_id": "" }` at `status`. The request id is
    /// filled in centrally by [`ControlResponse::stamp_request_id`] once it is known, so every
    /// error path carries the same id as the response header. Public so the server adapter can
    /// report a stack-level failure before the router runs, in the same envelope.
    pub fn error(status: StatusCode, message: &str) -> Self {
        let body = serde_json::to_vec(&wire::ErrorResp {
            error: message.to_owned(),
            request_id: String::new(),
        })
        .unwrap_or_else(|_| br#"{"error":"internal error","request_id":""}"#.to_vec());
        Self {
            status,
            body,
            request_id: String::new(),
        }
    }

    /// Build the standard envelope when the server adapter rejects a request before routing it.
    pub fn adapter_error(status: StatusCode, message: &str, request_id: &str) -> Self {
        Self::error(status, message).stamp_request_id(request_id)
    }

    fn forbidden() -> Self {
        Self::error(StatusCode::FORBIDDEN, "forbidden")
    }

    fn not_found() -> Self {
        Self::error(StatusCode::NOT_FOUND, "not found")
    }

    fn bad_request(message: &str) -> Self {
        Self::error(StatusCode::BAD_REQUEST, message)
    }

    fn error_internal(message: &str) -> Self {
        Self::error(StatusCode::INTERNAL_SERVER_ERROR, message)
    }

    /// An empty `204 No Content` response.
    fn no_content() -> Self {
        Self {
            status: StatusCode::NO_CONTENT,
            body: Vec::new(),
            request_id: String::new(),
        }
    }

    /// Stamp the resolved request id onto this response: it always lands in `request_id` (the
    /// header source), and for an error envelope it is also rewritten into the body's
    /// `request_id` field so the body and header agree. Success bodies are left byte-for-byte
    /// intact. This is the single choke point through which every response acquires its id.
    fn stamp_request_id(mut self, id: &str) -> Self {
        self.request_id = id.to_owned();
        // Only error envelopes carry a `request_id` in the body. Detect one structurally rather
        // than by status so a non-2xx success (e.g. 204) is never mis-rewritten: an error body is
        // a JSON object with an `error` string and an (empty) `request_id` placeholder.
        if !self.body.is_empty()
            && let Ok(mut v) = serde_json::from_slice::<serde_json::Value>(&self.body)
            && let Some(obj) = v.as_object_mut()
            && obj.contains_key("error")
            && obj.contains_key("request_id")
        {
            obj.insert(
                "request_id".to_owned(),
                serde_json::Value::String(id.to_owned()),
            );
            if let Ok(bytes) = serde_json::to_vec(&v) {
                self.body = bytes;
            }
        }
        self
    }
}

/// Static facts about the running node, surfaced by `GET /system` for the console's node card.
/// Assembled once at startup from the server config; the service never re-reads config.
#[derive(Debug, Clone)]
pub struct SystemInfo {
    /// The server version — the build-injected `CAIRN_VERSION` (calendar release or `-dev` marker).
    pub version: String,
    /// The S3 API listener address as configured.
    pub api_addr: String,
    /// The web-console listener address as configured (may be `off`).
    pub console_addr: String,
    /// Configured public API origin, when explicitly set.
    pub api_public_url: Option<String>,
    /// Configured public console origin, when explicitly set.
    pub console_public_url: Option<String>,
    /// Whether TLS is enabled on the S3 listener.
    pub tls: bool,
    /// The data directory (also the statvfs target for disk figures).
    pub data_dir: std::path::PathBuf,
    /// Process start instant, for uptime.
    pub started_at: std::time::Instant,
    /// Live release-update status, refreshed by the server's background update-check loop. Shared so
    /// `GET /system` reads the freshest value without re-snapshotting `SystemInfo`. Empty (all-none,
    /// `update_available=false`) when the check is disabled, hasn't run yet, or the feed is
    /// unreachable (air-gapped) — the console then simply shows no update hint.
    pub update_status: std::sync::Arc<std::sync::RwLock<UpdateStatus>>,
}

/// The result of the periodic release check (ARCH 28, `CAIRN_UPDATE_CHECK_*`). Populated by the
/// server's update-check loop and surfaced on `GET /system` so the console can show an
/// "update available" hint. All-empty means "unknown" — the check is off, has not run, or the
/// release feed was unreachable.
#[derive(Debug, Clone, Default)]
pub struct UpdateStatus {
    /// The latest release tag from the feed (e.g. `v2026.07.25`), when known.
    pub latest_version: Option<String>,
    /// True when the latest published release differs from the running release build.
    pub update_available: bool,
    /// The release's web page, for a "release notes" link.
    pub release_url: Option<String>,
}

/// The JSON management API service. It owns shared handles to the trait spine and is otherwise
/// stateless; clone the `Arc`s freely.
#[derive(Clone)]
pub struct ControlService {
    meta: Arc<dyn MetadataStore>,
    crypto: Arc<dyn Crypto>,
    clock: Arc<dyn Clock>,
    oidc: Option<oidc::OidcControl>,
    system: Arc<SystemInfo>,
    /// Optional runtime-agnostic callback that wakes the replication worker pool. Operator actions
    /// that enqueue or requeue outbox work (resync/backfill, retry-failed) call it so the drain
    /// happens promptly rather than waiting out the heartbeat. `None` (e.g. headless) just falls
    /// back to the heartbeat. Kept as a plain `Fn` so this crate stays runtime-agnostic.
    replication_wake: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Wakes the background import worker after a job is created/resumed so it drains promptly
    /// instead of waiting its poll heartbeat (mirrors `replication_wake`). `None` falls back to the
    /// heartbeat.
    import_wake: Option<Arc<dyn Fn() + Send + Sync>>,
    /// The configured root administrator's access key (`CAIRN_ROOT_ACCESS_KEY`), if known. The root
    /// admin is re-seeded on every startup and is the deployment's break-glass identity, so it is
    /// protected from deletion. `None` (e.g. in tests) disables only that one guard.
    root_access_key: Option<String>,
    /// The SSRF guard policy (`CAIRN_ALLOW_INTERNAL_ENDPOINTS`), used to reject an operator-supplied
    /// outbound endpoint (replication target, webhook, import source) that resolves to an internal
    /// address at *configuration* time — clear, immediate feedback on top of the connect-time
    /// guarantee in the sinks. Default is enforcing.
    ssrf_guard: cairn_net::GuardConfig,
    /// Network deadlines for the one-shot import source probe.
    import_timeouts: cairn_import::ImportTimeouts,
    /// Shared with the S3 plane so control force-delete/create/quota changes cannot interleave
    /// with an overlay-fast acknowledgement (STO-04).
    fence: Arc<WriteFence>,
    /// Acknowledged-write overlay drain seam used before force-delete reads/deletes object rows.
    overlay_drain: Option<Arc<dyn PendingWriteDrain>>,
    /// Retained handles for control-plane background tasks (forced replication resync). The
    /// server joins these on shutdown instead of leaving them detached.
    background_tasks: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}

/// Shutdown result for control-plane background tasks joined by [`ControlService::stop_background_tasks`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ControlTaskShutdownReport {
    /// Tasks that finished within the grace window.
    pub completed: usize,
    /// Tasks aborted because they exceeded the grace window.
    pub cancelled: usize,
    /// Tasks that panicked or failed.
    pub failed: usize,
}

impl ControlTaskShutdownReport {
    /// Whether every tracked control background task finished cleanly.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.cancelled == 0 && self.failed == 0
    }
}

impl std::fmt::Debug for ControlService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlService").finish_non_exhaustive()
    }
}

impl ControlService {
    /// Construct a service over the given backends.
    #[must_use]
    pub fn new(
        meta: Arc<dyn MetadataStore>,
        _blob: Arc<dyn BlobStore>,
        crypto: Arc<dyn Crypto>,
        clock: Arc<dyn Clock>,
        system: SystemInfo,
    ) -> Self {
        Self {
            meta,
            crypto,
            clock,
            oidc: None,
            system: Arc::new(system),
            replication_wake: None,
            import_wake: None,
            root_access_key: None,
            ssrf_guard: cairn_net::GuardConfig::default(),
            import_timeouts: cairn_import::ImportTimeouts::default(),
            fence: Arc::new(WriteFence::new()),
            overlay_drain: None,
            background_tasks: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Wire authoritative environment settings and the guarded provider discovery probe.
    #[must_use]
    pub fn with_oidc(mut self, oidc: oidc::OidcControl) -> Self {
        self.oidc = Some(oidc);
        self
    }

    /// Share the bucket/user write fence with the S3 data plane.
    #[must_use]
    pub fn with_write_fence(mut self, fence: Arc<WriteFence>) -> Self {
        self.fence = fence;
        self
    }

    /// Attach the acknowledged-write overlay drain used before force-delete operations.
    #[must_use]
    pub fn with_pending_write_drain(mut self, drain: Arc<dyn PendingWriteDrain>) -> Self {
        self.overlay_drain = Some(drain);
        self
    }

    async fn drain_pending_writes(&self) -> Result<(), String> {
        if let Some(drain) = &self.overlay_drain {
            drain.drain_pending().await.map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// Spawn a control-plane background task while retaining its join handle for shutdown.
    fn spawn_background_task<F>(&self, task: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let mut tasks = self.background_tasks.lock().unwrap();
        // Drop handles for already-finished tasks so repeated resync requests do not grow the
        // retained set without bound.
        tasks.retain(|handle| !handle.is_finished());
        tasks.push(tokio::spawn(task));
    }

    /// Join all retained control-plane background tasks, aborting any that outrun `grace`.
    /// Called by the server shutdown path so a forced replication resync cannot run past the
    /// final writer checkpoint and be silently truncated when the runtime drops.
    pub async fn stop_background_tasks(
        &self,
        grace: std::time::Duration,
    ) -> ControlTaskShutdownReport {
        let mut handles = std::mem::take(&mut *self.background_tasks.lock().unwrap());
        let deadline = tokio::time::Instant::now() + grace;
        let mut report = ControlTaskShutdownReport::default();
        let mut index = 0;
        while index < handles.len() {
            match tokio::time::timeout_at(deadline, &mut handles[index]).await {
                Ok(Ok(())) => {
                    report.completed += 1;
                    index += 1;
                }
                Ok(Err(_)) => {
                    report.failed += 1;
                    index += 1;
                }
                Err(_) => {
                    for handle in &handles[index..] {
                        handle.abort();
                    }
                    for handle in &mut handles[index..] {
                        match handle.await {
                            Ok(()) => report.completed += 1,
                            Err(error) if error.is_cancelled() => report.cancelled += 1,
                            Err(_) => report.failed += 1,
                        }
                    }
                    break;
                }
            }
        }
        if !report.is_complete() {
            tracing::warn!(
                completed = report.completed,
                cancelled = report.cancelled,
                failed = report.failed,
                "control background tasks did not all finish cleanly during shutdown"
            );
        }
        report
    }

    /// Attach a callback that wakes the background import worker (mirrors `with_replication_wake`).
    #[must_use]
    pub fn with_import_wake(mut self, wake: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.import_wake = Some(wake);
        self
    }

    /// Pulse the import worker if a wake callback is wired; a no-op otherwise.
    fn pulse_import(&self) {
        if let Some(w) = &self.import_wake {
            w();
        }
    }

    /// Set the SSRF guard policy from `CAIRN_ALLOW_INTERNAL_ENDPOINTS`. Unset deployments enforce.
    #[must_use]
    pub fn with_allow_internal_endpoints(mut self, allow_internal: bool) -> Self {
        self.ssrf_guard = cairn_net::GuardConfig::new(allow_internal);
        self
    }

    /// Set the import source deadlines used by `POST /imports/source/buckets`.
    #[must_use]
    pub fn with_import_timeouts(mut self, timeouts: cairn_import::ImportTimeouts) -> Self {
        self.import_timeouts = timeouts;
        self
    }

    /// Record the configured root administrator's access key so it is protected from deletion. Set by
    /// the server from `CAIRN_ROOT_ACCESS_KEY`; unset deployments simply skip that one delete guard.
    #[must_use]
    pub fn with_root_access_key(mut self, access_key: impl Into<String>) -> Self {
        self.root_access_key = Some(access_key.into());
        self
    }

    /// Attach a callback that wakes the replication worker pool (mirrors `S3Service`). Set by the
    /// server so operator-triggered resync/backfill and retry-failed actions drain immediately
    /// instead of waiting out the worker heartbeat.
    #[must_use]
    pub fn with_replication_wake(mut self, wake: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.replication_wake = Some(wake);
        self
    }

    /// Pulse the replication worker pool if a wake callback is wired; a no-op otherwise.
    fn pulse_replication(&self) {
        if let Some(w) = &self.replication_wake {
            w();
        }
    }

    /// Route a management-API request. `subpath` is the path *after* `/api/v1` (e.g.
    /// `"/overview"`, `"/buckets"`, `"/buckets/photos"`, `"/buckets/photos/objects"`).
    ///
    /// Every endpoint except `/health` requires `principal.role == Administrator`; otherwise a
    /// `403` is returned. Unknown paths yield `404`.
    pub async fn handle(
        &self,
        method: &Method,
        subpath: &str,
        query: &[(String, String)],
        principal: Option<&Principal>,
        body: Bytes,
    ) -> ControlResponse {
        self.handle_with_console_origin(method, subpath, query, principal, body, None)
            .await
    }

    /// Route a request with its resolved public console origin for callback URLs.
    pub async fn handle_with_console_origin(
        &self,
        method: &Method,
        subpath: &str,
        query: &[(String, String)],
        principal: Option<&Principal>,
        body: Bytes,
        console_origin: Option<&str>,
    ) -> ControlResponse {
        // One id per control request, carried into the JSON error envelope and emitted as the
        // `x-amz-request-id` response header on every response (ARCH 25.1).
        let request_id = Uuid::new_v4().simple().to_string();
        let resp = self
            .route(method, subpath, query, principal, body, console_origin)
            .await;
        resp.stamp_request_id(&request_id)
    }

    /// The inner router: produces a [`ControlResponse`] whose request id is stamped on by
    /// [`handle`]. Splitting this out keeps the request-id stamping a single choke point that
    /// every routed path — including the `404` fall-through and the unauthenticated `/health`
    /// branch — passes through.
    ///
    /// [`handle`]: ControlService::handle
    async fn route(
        &self,
        method: &Method,
        subpath: &str,
        query: &[(String, String)],
        principal: Option<&Principal>,
        body: Bytes,
        console_origin: Option<&str>,
    ) -> ControlResponse {
        let segments = split_path(subpath);

        // /health is the only unauthenticated endpoint.
        if matches!(segments.as_slice(), ["health"]) {
            return self.health(method).await;
        }

        // Everything else is admin-gated.
        if !is_admin(principal) {
            return ControlResponse::forbidden();
        }

        match (method, segments.as_slice()) {
            (&Method::GET, ["overview"]) => self.overview().await,
            (&Method::GET, ["overview", "buckets"]) => self.overview_buckets().await,
            (&Method::GET, ["system"]) => self.system(),
            (&Method::GET, ["settings", "oidc"]) => self.oidc_settings(console_origin).await,
            (&Method::PUT, ["settings", "oidc"]) => {
                self.update_oidc_settings(&body, principal, console_origin)
                    .await
            }
            (&Method::POST, ["settings", "oidc", "test"]) => self.test_oidc_settings(&body).await,
            (&Method::GET, ["metrics", "requests"]) => self.request_metrics(query).await,

            (&Method::GET, ["tags"]) => self.list_tags(query).await,
            (&Method::GET, ["tags", "objects"]) => self.list_tag_objects(query).await,

            (&Method::GET, ["buckets"]) => self.list_buckets().await,
            (&Method::POST, ["buckets"]) => self.create_bucket(&body, principal).await,
            (&Method::GET, ["buckets", name]) => self.bucket_detail(name).await,
            (&Method::DELETE, ["buckets", name]) => self.delete_bucket(name, principal).await,
            (&Method::GET, ["buckets", name, "objects"]) => self.list_objects(name, query).await,
            (&Method::DELETE, ["buckets", name, "objects"]) => {
                self.delete_prefix(name, query, principal).await
            }

            // Persistent object-share management (ARCH 15.8). Minting is handled in the server
            // adapter (it streams object bytes on redemption); listing and revoking are pure
            // metadata operations and live here.
            (&Method::GET, ["buckets", name, "objects", "shares"]) => {
                self.list_object_shares(name, query).await
            }
            (&Method::GET, ["buckets", name, "objects", "shares", id]) => {
                self.get_object_share(name, id).await
            }
            (&Method::DELETE, ["buckets", name, "objects", "shares", id]) => {
                self.revoke_object_share(name, id, principal).await
            }

            (&Method::GET, ["buckets", name, "config"]) => self.bucket_config(name).await,
            (&Method::PUT, ["buckets", name, "versioning"]) => {
                self.set_versioning(name, &body, principal).await
            }
            (&Method::PUT, ["buckets", name, "quota"]) => {
                self.set_quota(name, &body, principal).await
            }
            (&Method::PUT, ["buckets", name, "compression"]) => {
                self.set_compression(name, &body, principal).await
            }
            (&Method::PUT, ["buckets", name, "encryption"]) => {
                self.set_encryption(name, &body, principal).await
            }
            (&Method::PUT, ["buckets", name, "object-ttl"]) => {
                self.set_object_ttl(name, &body, principal).await
            }
            (&Method::GET, ["buckets", name, "notifications"]) => {
                self.get_notifications(name).await
            }
            (&Method::PUT, ["buckets", name, "notifications"]) => {
                self.set_notifications(name, &body, principal).await
            }
            (&Method::DELETE, ["buckets", name, "notifications"]) => {
                self.clear_notifications(name, principal).await
            }
            (&Method::PUT, ["buckets", name, "policy"]) => {
                self.set_policy(name, &body, principal).await
            }
            (&Method::DELETE, ["buckets", name, "policy"]) => {
                self.delete_policy(name, principal).await
            }

            (&Method::POST, ["buckets", name, "replication", "targets"]) => {
                self.add_replication_target(name, &body, principal).await
            }
            (&Method::GET, ["buckets", name, "replication", "targets"]) => {
                self.list_replication_targets(name).await
            }
            (&Method::DELETE, ["buckets", name, "replication", "targets", arn]) => {
                self.delete_replication_target(name, arn, principal).await
            }
            (&Method::POST, ["buckets", name, "replication", "retry"]) => {
                self.retry_replication(name, principal).await
            }
            (&Method::POST, ["buckets", name, "replication", "resync"]) => {
                self.resync_replication(name, query, principal).await
            }
            (&Method::GET, ["buckets", name, "replication", "status"]) => {
                self.replication_status(name).await
            }

            (&Method::POST, ["credentials", "temporary"]) => {
                self.mint_session_credential(&body, principal).await
            }
            (&Method::GET, ["credentials", "temporary"]) => self.list_session_credentials().await,
            (&Method::DELETE, ["credentials", "temporary", id]) => {
                self.revoke_session_credential(id, principal).await
            }
            // --- S3 import jobs (ARCH 27) ---
            (&Method::POST, ["imports"]) => self.create_import(&body, principal).await,
            (&Method::POST, ["imports", "source", "buckets"]) => {
                self.probe_source_buckets(&body).await
            }
            (&Method::GET, ["imports"]) => self.list_imports(query).await,
            (&Method::GET, ["imports", id]) => self.import_detail(id).await,
            (&Method::POST, ["imports", id, "resume"]) => self.resume_import(id, principal).await,
            (&Method::DELETE, ["imports", id]) => self.cancel_import(id, principal).await,

            (&Method::GET, ["users"]) => self.list_users().await,
            (&Method::POST, ["users"]) => self.create_user(&body, principal).await,
            (&Method::GET, ["users", id]) => self.user_detail(id).await,
            (&Method::PATCH, ["users", id]) => self.patch_user(id, &body, principal).await,
            (&Method::DELETE, ["users", id]) => self.delete_user(id, principal).await,
            (&Method::POST, ["users", id, "rotate-credentials"]) => {
                self.rotate_credentials(id, principal).await
            }
            (&Method::PUT, ["users", id, "quota"]) => {
                self.set_user_quota(id, &body, principal).await
            }
            (&Method::GET, ["users", id, "policy"]) => self.get_user_policy(id).await,
            (&Method::PUT, ["users", id, "policy"]) => {
                self.set_user_policy(id, &body, principal).await
            }
            (&Method::DELETE, ["users", id, "policy"]) => {
                self.delete_user_policy(id, principal).await
            }

            (&Method::GET, ["replication", "failed"]) => self.failed_replication(query).await,
            (&Method::GET, ["replication", "summary"]) => self.replication_summary().await,

            (&Method::GET, ["activity"]) => self.activity(query).await,

            _ => ControlResponse::not_found(),
        }
    }

    // -----------------------------------------------------------------------------------
    // Health & overview
    // -----------------------------------------------------------------------------------

    /// `GET /health`: liveness is unconditional (`status: "ok"`); readiness reflects a real probe
    /// of the metadata store — a bounded `list_buckets` call — rather than a hardcoded constant
    /// (ARCH 26.4). The endpoint is always `200`; an unready store surfaces as `ready: false` so
    /// a load balancer can drain the node without the probe itself erroring.
    async fn health(&self, method: &Method) -> ControlResponse {
        if method != Method::GET {
            return ControlResponse::not_found();
        }
        let ready = self.meta.list_buckets(None).await.is_ok();
        ControlResponse::json(
            StatusCode::OK,
            &wire::HealthResp {
                status: "ok",
                ready,
            },
        )
    }

    async fn overview(&self) -> ControlResponse {
        let counts = match self.meta.aggregate_counts().await {
            Ok(c) => c,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };
        ControlResponse::json(
            StatusCode::OK,
            &wire::OverviewResp {
                buckets: counts.buckets,
                objects: counts.objects,
                versions: counts.versions,
                logical_bytes: counts.logical_bytes,
                physical_bytes: counts.physical_bytes,
                compression_ratio: compression_ratio(&counts),
            },
        )
    }

    async fn overview_buckets(&self) -> ControlResponse {
        let counts = match self.meta.bucket_counts().await {
            Ok(c) => c,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };
        ControlResponse::json(
            StatusCode::OK,
            &wire::OverviewBucketsResp {
                buckets: counts
                    .into_iter()
                    .map(|c| wire::BucketUsageEntry {
                        name: c.bucket,
                        objects: c.objects,
                        logical_bytes: c.logical_bytes,
                        physical_bytes: c.physical_bytes,
                    })
                    .collect(),
            },
        )
    }

    fn system(&self) -> ControlResponse {
        let (disk_total_bytes, disk_free_bytes) = match disk_stats(&self.system.data_dir) {
            Some((total, free)) => (Some(total), Some(free)),
            None => (None, None),
        };
        // Read the freshest update status (a poisoned lock degrades to "unknown", never blocks).
        let (latest_version, update_available, release_url) = match self.system.update_status.read()
        {
            Ok(u) => (
                u.latest_version.clone(),
                u.update_available,
                u.release_url.clone(),
            ),
            Err(_) => (None, false, None),
        };
        ControlResponse::json(
            StatusCode::OK,
            &wire::SystemResp {
                version: self.system.version.clone(),
                uptime_secs: self.system.started_at.elapsed().as_secs(),
                api_addr: self.system.api_addr.clone(),
                console_addr: self.system.console_addr.clone(),
                api_public_url: self.system.api_public_url.clone(),
                console_public_url: self.system.console_public_url.clone(),
                tls: self.system.tls,
                data_dir: self.system.data_dir.display().to_string(),
                disk_total_bytes,
                disk_free_bytes,
                latest_version,
                update_available,
                release_url,
            },
        )
    }

    /// `GET /metrics/requests?range=1d|1w|2w|1m`: the request-metrics series for the console's
    /// activity dashboard — a downsampled timeline plus breakdowns by operation, most-active
    /// bucket, and HTTP status class, with range-wide totals (bytes, errors, latency average and
    /// p95, peak window, active buckets). An unknown or absent `range` falls back to `1d`. Timeline
    /// timestamps are converted from the store's epoch *seconds* into epoch *milliseconds* (`ts_ms`)
    /// for the web console.
    async fn request_metrics(&self, query: &[(String, String)]) -> ControlResponse {
        let range = MetricsRange::parse(find_query(query, "range").unwrap_or("1d"));
        let now_secs = self.clock.now().as_secs();
        let series = match self.meta.query_request_metrics(range, now_secs).await {
            Ok(s) => s,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };
        ControlResponse::json(
            StatusCode::OK,
            &wire::RequestMetricsResp {
                window_secs: series.window_secs,
                total: series.total,
                total_errors: series.total_errors,
                total_bytes_in: series.total_bytes_in,
                total_bytes_out: series.total_bytes_out,
                latency_avg_ms: series.latency_avg_ms,
                latency_p95_ms: series.latency_p95_ms,
                peak_window_count: series.peak_window_count,
                active_buckets: series.active_buckets,
                timeline: series
                    .timeline
                    .into_iter()
                    .map(|p| wire::MetricPoint {
                        ts_ms: p.ts * 1000,
                        count: p.count,
                        errors: p.errors,
                        bytes_in: p.bytes_in,
                        bytes_out: p.bytes_out,
                        latency_avg_ms: p.latency_avg_ms,
                    })
                    .collect(),
                by_operation: series
                    .by_operation
                    .into_iter()
                    .map(|o| wire::MetricOp {
                        operation: o.operation,
                        count: o.count,
                        bytes: o.bytes,
                        latency_avg_ms: o.latency_avg_ms,
                    })
                    .collect(),
                top_buckets: series
                    .top_buckets
                    .into_iter()
                    .map(|b| wire::MetricBucket {
                        bucket: b.bucket,
                        count: b.count,
                        bytes: b.bytes,
                    })
                    .collect(),
                top_buckets_by_bytes: series
                    .top_buckets_by_bytes
                    .into_iter()
                    .map(|b| wire::MetricBucket {
                        bucket: b.bucket,
                        count: b.count,
                        bytes: b.bytes,
                    })
                    .collect(),
                by_status: series
                    .by_status
                    .into_iter()
                    .map(|s| wire::MetricStatus {
                        status_class: s.status_class,
                        count: s.count,
                    })
                    .collect(),
            },
        )
    }

    // -----------------------------------------------------------------------------------
    // Object tag browsing (ARCH 17.2)
    // -----------------------------------------------------------------------------------

    /// `GET /tags[?bucket=<name>]`: the distinct object tags in use (`key=value`, each with a
    /// current-object count), optionally scoped to one bucket. An invalid `bucket` is a `400`.
    async fn list_tags(&self, query: &[(String, String)]) -> ControlResponse {
        let bucket = match find_query(query, "bucket") {
            Some(b) => match BucketName::parse(b) {
                Ok(n) => Some(n),
                Err(_) => return ControlResponse::bad_request("invalid bucket"),
            },
            None => None,
        };
        let summary = match self.meta.list_tag_summary(bucket.as_ref()).await {
            Ok(s) => s,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };
        ControlResponse::json(
            StatusCode::OK,
            &wire::TagSummaryResp {
                tags: summary
                    .into_iter()
                    .map(|t: TagSummary| wire::TagSummaryItem {
                        tag_key: t.tag_key,
                        tag_value: t.tag_value,
                        object_count: t.object_count,
                    })
                    .collect(),
            },
        )
    }

    /// `GET /tags/objects?key=<k>&value=<v>[&bucket=<name>]`: the current objects carrying the
    /// exact `key=value` tag, bounded by [`PAGE_LIMIT`]. Missing `key`/`value` is a `400`; an
    /// invalid `bucket` is a `400`.
    async fn list_tag_objects(&self, query: &[(String, String)]) -> ControlResponse {
        let (Some(key), Some(value)) = (find_query(query, "key"), find_query(query, "value"))
        else {
            return ControlResponse::bad_request("key and value are required");
        };
        let bucket = match find_query(query, "bucket") {
            Some(b) => match BucketName::parse(b) {
                Ok(n) => Some(n),
                Err(_) => return ControlResponse::bad_request("invalid bucket"),
            },
            None => None,
        };
        let objects = match self
            .meta
            .list_objects_by_tag(bucket.as_ref(), key, value, PAGE_LIMIT)
            .await
        {
            Ok(o) => o,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };
        ControlResponse::json(
            StatusCode::OK,
            &wire::TagObjectsResp {
                objects: objects
                    .into_iter()
                    .map(|o: TaggedObject| wire::TagObjectItem {
                        bucket: o.bucket,
                        key: o.key,
                        version_id: o.version_id,
                        size: o.size,
                        last_modified_ms: o.last_modified.as_millis(),
                    })
                    .collect(),
            },
        )
    }

    // -----------------------------------------------------------------------------------
    // Buckets
    // -----------------------------------------------------------------------------------

    async fn list_buckets(&self) -> ControlResponse {
        let buckets = match self.meta.list_buckets(None).await {
            Ok(b) => b,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };
        let entries = buckets
            .into_iter()
            .map(|b| wire::BucketListEntry {
                name: b.name.as_str().to_owned(),
                owner_id: b.owner_id.to_string(),
                created_at_ms: b.created_at.as_millis(),
                versioning: wire::versioning_str(b.versioning),
            })
            .collect();
        ControlResponse::json(StatusCode::OK, &wire::BucketListResp { buckets: entries })
    }

    async fn create_bucket(&self, body: &Bytes, principal: Option<&Principal>) -> ControlResponse {
        let req: wire::CreateBucketReq = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };
        let name = match BucketName::parse(&req.name) {
            Ok(n) => n,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };
        let _bucket_fence = self.fence.write_bucket(name.as_str()).await;

        // Distinguish "already exists" (409) from a creation attempt up front: the store
        // returns a generic Conflict that we surface as 409 per the contract.
        if matches!(self.meta.get_bucket(&name).await, Ok(Some(_))) {
            return ControlResponse::error(StatusCode::CONFLICT, "bucket already exists");
        }

        let owner_id = UserId("admin".to_owned());
        // Object Lock can only be turned on at creation and forces versioning Enabled (a WORM
        // guarantee is meaningless without it), mirroring the S3 create path.
        let bucket = Bucket::new(
            name.clone(),
            owner_id,
            self.clock.now(),
            if req.object_lock {
                VersioningState::Enabled
            } else {
                VersioningState::Unversioned
            },
            cairn_types::authz::OwnershipMode::BucketOwnerEnforced,
            "us-east-1".to_owned(),
            None,
        );

        let mutation = if req.object_lock {
            Mutation::CreateObjectLockBucket(Box::new(bucket))
        } else {
            Mutation::CreateBucket(Box::new(bucket))
        };
        match self.meta.submit(mutation).await {
            Ok(MutationOutcome::Ack) => {}
            Ok(_) => return ControlResponse::error_internal("unexpected create-bucket outcome"),
            Err(cairn_types::error::MetaError::Conflict) => {
                return ControlResponse::error(StatusCode::CONFLICT, "bucket already exists");
            }
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        }

        self.record_activity("CreateBucket", Some(name.as_str()), None, principal)
            .await;

        ControlResponse::json(
            StatusCode::CREATED,
            &wire::CreateBucketResp {
                name: name.as_str().to_owned(),
            },
        )
    }

    async fn bucket_detail(&self, name: &str) -> ControlResponse {
        let bucket_name = match BucketName::parse(name) {
            Ok(n) => n,
            Err(_) => return ControlResponse::not_found(),
        };
        let bucket = match self.meta.get_bucket(&bucket_name).await {
            Ok(Some(b)) => b,
            Ok(None) => return ControlResponse::not_found(),
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };

        let (object_count, logical_bytes) = match self.bucket_current_totals(&bucket_name).await {
            Ok(t) => t,
            Err(e) => return ControlResponse::error_internal(&e),
        };

        ControlResponse::json(
            StatusCode::OK,
            &wire::BucketDetailResp {
                name: bucket.name.as_str().to_owned(),
                versioning: wire::versioning_str(bucket.versioning),
                ownership_mode: wire::ownership_str(bucket.ownership_mode),
                region: bucket.region,
                object_count,
                logical_bytes,
                compression: bucket.compression.as_ref().map(|p| {
                    match p.algorithm {
                        CompressionAlgorithm::Zstd => "zstd",
                        CompressionAlgorithm::Lz4 => "lz4",
                        CompressionAlgorithm::None => "none",
                    }
                    .to_owned()
                }),
            },
        )
    }

    /// Page the current objects of a bucket with a bounded loop, summing count and logical
    /// bytes. Bounded by [`MAX_PAGES`] iterations.
    async fn bucket_current_totals(&self, bucket: &BucketName) -> Result<(u64, u64), String> {
        let mut object_count = 0u64;
        let mut logical_bytes = 0u64;
        let mut cursor: Option<String> = None;

        for _ in 0..MAX_PAGES {
            let query = ListQuery {
                cursor: cursor.clone(),
                limit: PAGE_LIMIT,
                ..Default::default()
            };
            let page = self
                .meta
                .list_current(bucket, &query)
                .await
                .map_err(|e| e.to_string())?;
            for item in &page.items {
                object_count += 1;
                logical_bytes += item.size;
            }
            if page.truncated {
                match page.next_cursor {
                    Some(c) => cursor = Some(c),
                    None => break,
                }
            } else {
                break;
            }
        }
        Ok((object_count, logical_bytes))
    }

    async fn delete_bucket(&self, name: &str, principal: Option<&Principal>) -> ControlResponse {
        let bucket_name = match BucketName::parse(name) {
            Ok(n) => n,
            Err(_) => return ControlResponse::not_found(),
        };
        let _bucket_fence = self.fence.write_bucket(bucket_name.as_str()).await;
        match self.meta.get_bucket(&bucket_name).await {
            Ok(Some(_)) => {}
            Ok(None) => return ControlResponse::not_found(),
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        }
        if let Err(error) = self.drain_pending_writes().await {
            return ControlResponse::error_internal(&error);
        }

        // Force-empty: page every version (and delete marker) forward exactly once. Protected rows
        // remain in the index, so restarting from page one would repeat the same protected prefix
        // forever and could starve later unlocked rows.
        let now = self.clock.now();
        let mut cursor = None;
        let mut version_id_marker = None;
        let mut protected = false;
        let mut exhausted = true;
        let mut deleted_any = false;
        for _ in 0..MAX_PAGES {
            let query = ListQuery {
                cursor: cursor.clone(),
                version_id_marker: version_id_marker.clone(),
                limit: PAGE_LIMIT,
                ..Default::default()
            };
            let page = match self.meta.list_versions(&bucket_name, &query).await {
                Ok(p) => p,
                Err(e) => return ControlResponse::error_internal(&e.to_string()),
            };
            if page.items.is_empty() {
                exhausted = false;
                break;
            }
            for item in &page.items {
                let key = item.key.clone();
                let version_id = item.version_id.clone();
                match self
                    .meta
                    .submit(Mutation::DeleteVersion {
                        bucket: bucket_name.clone(),
                        key,
                        version_id,
                        expected_row_id: None,
                        expected_updated_at: None,
                        require_sole_key_version: false,
                        now,
                        bypass: GovernanceBypass::Denied,
                    })
                    .await
                {
                    Ok(MutationOutcome::Deleted { .. }) => {
                        deleted_any = true;
                        // The Writer retains exact cleanup debt until durable physical reclamation.
                    }
                    Ok(MutationOutcome::DeleteNotApplied) => {}
                    Ok(MutationOutcome::DeleteProtected) => protected = true,
                    Ok(_) => {
                        return ControlResponse::error_internal(
                            "unexpected force-delete mutation outcome",
                        );
                    }
                    Err(e) => return ControlResponse::error_internal(&e.to_string()),
                }
            }
            if !page.truncated {
                exhausted = false;
                break;
            }
            match (page.next_cursor, page.next_version_id_marker) {
                (Some(next), Some(version)) => {
                    cursor = Some(next);
                    version_id_marker = Some(version);
                }
                _ => {
                    return ControlResponse::error_internal(
                        "truncated version page did not provide both continuation markers",
                    );
                }
            }
        }

        if protected || exhausted {
            // The bucket itself remains, but this request may already have permanently removed
            // unlocked versions before reaching protected rows. Preserve that partial destructive
            // result in the activity ledger rather than emitting no audit event for a real write.
            if deleted_any {
                self.record_activity(
                    "DeleteBucketContents",
                    Some(bucket_name.as_str()),
                    None,
                    principal,
                )
                .await;
            }
            return ControlResponse::error(
                StatusCode::CONFLICT,
                "bucket contains Object Lock protected object versions",
            );
        }

        if let Err(e) = self
            .meta
            .submit(Mutation::DeleteBucket(bucket_name.clone()))
            .await
        {
            if matches!(e, cairn_types::MetaError::NotEmpty) {
                return ControlResponse::error(StatusCode::CONFLICT, "bucket is not empty");
            }
            return ControlResponse::error_internal(&e.to_string());
        }

        self.record_activity("DeleteBucket", Some(bucket_name.as_str()), None, principal)
            .await;

        ControlResponse::no_content()
    }

    /// `DELETE /buckets/{name}/objects?prefix=P`: permanently delete every version (and delete
    /// marker) under `prefix` — the proven force-empty path of [`delete_bucket`], scoped to a
    /// prefix. It pages forward so protected rows left in place cannot starve later unlocked rows.
    /// If protected/errors remain or [`MAX_PAGES`] is exhausted, `more = true` signals a partial
    /// result; callers must not immediately retry a pass that deleted nothing.
    async fn delete_prefix(
        &self,
        name: &str,
        query: &[(String, String)],
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let prefix = match find_query(query, "prefix") {
            Some(p) if !p.is_empty() => p,
            _ => return ControlResponse::bad_request("prefix is required"),
        };

        let bucket_name = match BucketName::parse(name) {
            Ok(n) => n,
            Err(_) => return ControlResponse::not_found(),
        };
        let _bucket_fence = self.fence.write_bucket(bucket_name.as_str()).await;
        match self.meta.get_bucket(&bucket_name).await {
            Ok(Some(_)) => {}
            Ok(None) => return ControlResponse::not_found(),
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        }
        if let Err(error) = self.drain_pending_writes().await {
            return ControlResponse::error_internal(&error);
        }

        let mut deleted: u64 = 0;
        let mut errors: Vec<wire::DeletePrefixError> = Vec::new();
        let now = self.clock.now();
        let mut cursor = None;
        let mut version_id_marker = None;
        let mut more = true;

        for _ in 0..MAX_PAGES {
            let query = ListQuery {
                prefix: Some(prefix.to_owned()),
                cursor: cursor.clone(),
                version_id_marker: version_id_marker.clone(),
                limit: PAGE_LIMIT,
                ..Default::default()
            };
            let page = match self.meta.list_versions(&bucket_name, &query).await {
                Ok(p) => p,
                Err(e) => return ControlResponse::error_internal(&e.to_string()),
            };
            if page.items.is_empty() {
                more = false;
                break;
            }
            for item in &page.items {
                match self
                    .meta
                    .submit(Mutation::DeleteVersion {
                        bucket: bucket_name.clone(),
                        key: item.key.clone(),
                        version_id: item.version_id.clone(),
                        expected_row_id: None,
                        expected_updated_at: None,
                        require_sole_key_version: false,
                        now,
                        bypass: GovernanceBypass::Denied,
                    })
                    .await
                {
                    Ok(MutationOutcome::Deleted { .. }) => {
                        // The Writer retains exact cleanup debt until durable physical reclamation.
                        deleted += 1;
                    }
                    Ok(MutationOutcome::DeleteNotApplied) => {}
                    Ok(MutationOutcome::DeleteProtected) => {
                        if errors.len() < MAX_DELETE_PREFIX_ERRORS {
                            errors.push(wire::DeletePrefixError {
                                key: item.key.as_str().to_owned(),
                                version_id: item.version_id.as_str().to_owned(),
                                message: "object version is protected by Object Lock".to_owned(),
                            });
                        }
                    }
                    Ok(_) => {
                        return ControlResponse::error_internal(
                            "unexpected recursive-delete mutation outcome",
                        );
                    }
                    Err(e) => {
                        // Record the per-item failure but keep going so one bad row does not
                        // strand the rest of the prefix. The list is capped (audit #26) so a
                        // wholesale failure cannot grow it without bound.
                        if errors.len() < MAX_DELETE_PREFIX_ERRORS {
                            errors.push(wire::DeletePrefixError {
                                key: item.key.as_str().to_owned(),
                                version_id: item.version_id.as_str().to_owned(),
                                message: e.to_string(),
                            });
                        }
                    }
                }
            }
            if !page.truncated {
                more = !errors.is_empty();
                break;
            }
            match (page.next_cursor, page.next_version_id_marker) {
                (Some(next), Some(version)) => {
                    cursor = Some(next);
                    version_id_marker = Some(version);
                }
                _ => {
                    return ControlResponse::error_internal(
                        "truncated version page did not provide both continuation markers",
                    );
                }
            }
        }

        self.record_activity(
            "DeletePrefix",
            Some(bucket_name.as_str()),
            Some(prefix),
            principal,
        )
        .await;

        ControlResponse::json(
            StatusCode::OK,
            &wire::DeletePrefixResp {
                deleted,
                errors,
                more,
            },
        )
    }

    async fn list_objects(&self, name: &str, query: &[(String, String)]) -> ControlResponse {
        let bucket_name = match BucketName::parse(name) {
            Ok(n) => n,
            Err(_) => return ControlResponse::not_found(),
        };
        match self.meta.get_bucket(&bucket_name).await {
            Ok(Some(_)) => {}
            Ok(None) => return ControlResponse::not_found(),
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        }

        let prefix = find_query(query, "prefix").map(str::to_owned);
        let limit = find_query(query, "limit")
            .and_then(|v| v.parse::<u32>().ok())
            .map_or(PAGE_LIMIT, |v| v.clamp(1, PAGE_LIMIT));
        let cursor = find_query(query, "cursor").map(str::to_owned);
        // A delimiter folds keys into common prefixes ("folders"), exactly like S3 listing.
        let delimiter = find_query(query, "delimiter")
            .filter(|d| !d.is_empty())
            .map(str::to_owned);

        let list_query = ListQuery {
            prefix,
            delimiter,
            cursor,
            limit,
            ..Default::default()
        };
        let page = match self.meta.list_current(&bucket_name, &list_query).await {
            Ok(p) => p,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };

        let objects = page
            .items
            .into_iter()
            .map(|o| wire::ObjectEntry {
                key: o.key.as_str().to_owned(),
                size: o.size,
                etag: o.etag.as_str().to_owned(),
                last_modified_ms: o.last_modified.as_millis(),
            })
            .collect();

        ControlResponse::json(
            StatusCode::OK,
            &wire::ObjectListResp {
                objects,
                common_prefixes: page.common_prefixes,
                next: page.next_cursor,
            },
        )
    }

    // -----------------------------------------------------------------------------------
    // Bucket configuration (ARCH 22.2)
    // -----------------------------------------------------------------------------------

    /// `GET /buckets/{name}/config`: the bucket's versioning + ownership state alongside each
    /// configuration aspect document (parsed back to JSON, or `null` when unset).
    async fn bucket_config(&self, name: &str) -> ControlResponse {
        let bucket_name = match BucketName::parse(name) {
            Ok(n) => n,
            Err(_) => return ControlResponse::not_found(),
        };
        let bucket = match self.meta.get_bucket(&bucket_name).await {
            Ok(Some(b)) => b,
            Ok(None) => return ControlResponse::not_found(),
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };

        // Each aspect is an opaque stored document; surface it as parsed JSON so the web console can
        // render it, falling back to a JSON string if it is not itself JSON.
        let (policy, cors, tagging, lifecycle, acl, public_access_block, encryption, object_ttl) =
            match self.read_aspects(&bucket_name).await {
                Ok(aspects) => aspects,
                Err(e) => return ControlResponse::error_internal(&e),
            };

        // The byte quota is enforced inside the writer's commit transaction; the dedicated
        // reader surfaces the configured `buckets.quota_bytes` value (null when unlimited).
        let quota_bytes = match self.meta.get_bucket_quota(&bucket_name).await {
            Ok(q) => q,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };

        ControlResponse::json(
            StatusCode::OK,
            &wire::BucketConfigResp {
                versioning: wire::versioning_str(bucket.versioning),
                ownership_mode: wire::ownership_str(bucket.ownership_mode),
                quota_bytes,
                policy,
                cors,
                tagging,
                lifecycle,
                acl,
                public_access_block,
                encryption,
                object_ttl,
            },
        )
    }

    /// Read the eight exposed config aspects of a bucket, each rendered as JSON (or `None` when
    /// unset). Returns the documents in the response's declared order, or an error string on a
    /// store failure.
    #[allow(clippy::type_complexity)]
    async fn read_aspects(
        &self,
        bucket: &BucketName,
    ) -> Result<
        (
            Option<serde_json::Value>,
            Option<serde_json::Value>,
            Option<serde_json::Value>,
            Option<serde_json::Value>,
            Option<serde_json::Value>,
            Option<serde_json::Value>,
            Option<serde_json::Value>,
            Option<serde_json::Value>,
        ),
        String,
    > {
        let read = |aspect: ConfigAspect| async move {
            match self.meta.get_bucket_config(bucket, aspect).await {
                Ok(Some(doc)) => Ok(Some(config_doc_to_json(&doc))),
                Ok(None) => Ok(None),
                Err(e) => Err(e.to_string()),
            }
        };
        Ok((
            read(ConfigAspect::Policy).await?,
            read(ConfigAspect::Cors).await?,
            read(ConfigAspect::Tagging).await?,
            read(ConfigAspect::Lifecycle).await?,
            read(ConfigAspect::Acl).await?,
            read(ConfigAspect::PublicAccessBlock).await?,
            read(ConfigAspect::Encryption).await?,
            read(ConfigAspect::ObjectTtl).await?,
        ))
    }

    /// `PUT /buckets/{name}/versioning`: set the bucket's versioning state.
    async fn set_versioning(
        &self,
        name: &str,
        body: &Bytes,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let bucket_name = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };
        let req: wire::SetVersioningReq = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };
        let state = match wire::parse_versioning(&req.status) {
            Some(s) => s,
            None => {
                return ControlResponse::bad_request(
                    "status must be Enabled, Suspended, or Unversioned",
                );
            }
        };

        if let Err(e) = self
            .meta
            .submit(Mutation::SetVersioning {
                bucket: bucket_name.clone(),
                state,
            })
            .await
        {
            if matches!(e, cairn_types::MetaError::InvalidBucketState) {
                return ControlResponse::error(
                    StatusCode::CONFLICT,
                    "Object Lock requires bucket versioning to remain Enabled",
                );
            }
            return ControlResponse::error_internal(&e.to_string());
        }

        self.record_activity("SetVersioning", Some(bucket_name.as_str()), None, principal)
            .await;
        ControlResponse::no_content()
    }

    /// `PUT /buckets/{name}/quota`: set or clear the bucket's byte quota.
    async fn set_quota(
        &self,
        name: &str,
        body: &Bytes,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let bucket_name = match BucketName::parse(name) {
            Ok(n) => n,
            Err(_) => return ControlResponse::not_found(),
        };
        let _bucket_fence = self.fence.write_bucket(bucket_name.as_str()).await;
        let bucket_name = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };
        let req: wire::SetQuotaReq = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };

        if let Err(e) = self
            .meta
            .submit(Mutation::SetBucketQuota {
                bucket: bucket_name.clone(),
                quota_bytes: req.quota_bytes,
            })
            .await
        {
            return ControlResponse::error_internal(&e.to_string());
        }

        self.record_activity(
            "SetBucketQuota",
            Some(bucket_name.as_str()),
            None,
            principal,
        )
        .await;
        ControlResponse::no_content()
    }

    /// `PUT /buckets/{name}/compression`: set or disable the bucket's compression policy, applied to
    /// subsequent object writes. Body: `{"algorithm": "zstd"|"lz4"|"none", "block_size": 65536}`.
    async fn set_compression(
        &self,
        name: &str,
        body: &Bytes,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let bucket_name = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };
        #[derive(serde::Deserialize)]
        struct Req {
            algorithm: String,
            #[serde(default)]
            block_size: Option<u32>,
        }
        let req: Req = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };
        let block_size = req.block_size.unwrap_or(65_536);
        let policy = match req.algorithm.to_ascii_lowercase().as_str() {
            "none" | "off" | "" => None,
            "zstd" => Some(CompressionPolicy {
                algorithm: CompressionAlgorithm::Zstd,
                block_size,
            }),
            "lz4" => Some(CompressionPolicy {
                algorithm: CompressionAlgorithm::Lz4,
                block_size,
            }),
            other => {
                return ControlResponse::bad_request(&format!(
                    "unknown algorithm {other:?} (expected zstd|lz4|none)"
                ));
            }
        };
        if policy.is_some() && !(1024..=16 * 1024 * 1024).contains(&block_size) {
            return ControlResponse::bad_request("block_size must be between 1 KiB and 16 MiB");
        }

        if let Err(e) = self
            .meta
            .submit(Mutation::SetBucketCompression {
                bucket: bucket_name.clone(),
                policy,
            })
            .await
        {
            return ControlResponse::error_internal(&e.to_string());
        }

        self.record_activity(
            "SetBucketCompression",
            Some(bucket_name.as_str()),
            None,
            principal,
        )
        .await;
        ControlResponse::no_content()
    }

    /// `PUT /buckets/{name}/encryption`: set or clear the bucket's default server-side encryption.
    /// `"AES256"` makes every new upload SSE-S3-encrypted (unless the request carries its own
    /// `x-amz-server-side-encryption` header); `"none"` returns to unencrypted-by-default.
    /// Existing objects are never rewritten.
    async fn set_encryption(
        &self,
        name: &str,
        body: &Bytes,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let bucket_name = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };
        let req: wire::SetEncryptionReq = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };
        let doc = match req.algorithm.to_ascii_uppercase().as_str() {
            "NONE" | "OFF" | "" => {
                // No default algorithm. With `required`, the bucket still mandates encryption — a
                // header-less client PUT is refused (must carry an explicit SSE header); without it,
                // the encryption setting is off entirely.
                if req.required {
                    Some(ConfigDoc(r#"{"required":true}"#.to_owned()))
                } else {
                    None
                }
            }
            "AES256" if req.required => Some(ConfigDoc(
                r#"{"algorithm":"AES256","required":true}"#.to_owned(),
            )),
            "AES256" => Some(ConfigDoc(r#"{"algorithm":"AES256"}"#.to_owned())),
            other => {
                return ControlResponse::bad_request(&format!(
                    "unknown algorithm {other:?} (expected AES256|none)"
                ));
            }
        };

        if let Err(e) = self
            .meta
            .submit(Mutation::SetBucketConfig {
                bucket: bucket_name.clone(),
                aspect: ConfigAspect::Encryption,
                doc,
            })
            .await
        {
            return ControlResponse::error_internal(&e.to_string());
        }

        self.record_activity(
            "SetBucketEncryption",
            Some(bucket_name.as_str()),
            None,
            principal,
        )
        .await;
        ControlResponse::no_content()
    }

    /// `PUT /buckets/{name}/object-ttl`: enable or disable the per-object TTL extension.
    ///
    /// `enabled: false` clears the bucket setting. `enabled: true` stores the optional ceiling,
    /// defaulting to 365 days and rejecting values outside 1 hour..10 years. The setting only
    /// enables interpretation of `X-Amz-Meta-Object-Expires`; it never assigns a TTL by itself.
    async fn set_object_ttl(
        &self,
        name: &str,
        body: &Bytes,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let bucket_name = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };
        let req: wire::SetObjectTtlReq = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };
        let doc = if req.enabled {
            let max_ttl_secs = req.max_ttl_secs.unwrap_or(OBJECT_TTL_DEFAULT_MAX_SECS);
            if !(OBJECT_TTL_MIN_SECS..=OBJECT_TTL_MAX_SECS).contains(&max_ttl_secs) {
                return ControlResponse::bad_request(&format!(
                    "max_ttl_secs must be between {OBJECT_TTL_MIN_SECS} and {OBJECT_TTL_MAX_SECS}"
                ));
            }
            let config = ObjectTtlConfig {
                enabled: true,
                max_ttl_secs,
            };
            Some(ConfigDoc(
                serde_json::to_string(&config).expect("ObjectTtlConfig serializes"),
            ))
        } else {
            None
        };
        if let Err(e) = self
            .meta
            .submit(Mutation::SetBucketConfig {
                bucket: bucket_name.clone(),
                aspect: ConfigAspect::ObjectTtl,
                doc,
            })
            .await
        {
            return ControlResponse::error_internal(&e.to_string());
        }
        self.record_activity(
            "SetBucketObjectTtl",
            Some(bucket_name.as_str()),
            None,
            principal,
        )
        .await;
        ControlResponse::no_content()
    }

    /// `GET /buckets/{name}/notifications`: the bucket's webhook event-notification configuration
    /// (the endpoint list). Secrets are returned only as a presence flag, never the value.
    async fn get_notifications(&self, name: &str) -> ControlResponse {
        let bucket_name = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };
        let config = match self
            .meta
            .get_bucket_config(&bucket_name, ConfigAspect::Notification)
            .await
        {
            Ok(Some(doc)) => {
                match serde_json::from_str::<cairn_types::NotificationConfig>(&doc.0) {
                    Ok(config) => config,
                    Err(_) => {
                        return ControlResponse::error_internal(
                            "stored notification configuration is invalid",
                        );
                    }
                }
            }
            Ok(None) => cairn_types::NotificationConfig::default(),
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };
        let endpoints: Vec<wire::WebhookEndpointView> = config
            .endpoints
            .into_iter()
            .map(wire::WebhookEndpointView::from)
            .collect();
        ControlResponse::json(StatusCode::OK, &wire::NotificationsResp { endpoints })
    }

    /// `PUT /buckets/{name}/notifications`: replace the bucket's webhook endpoint list. The body is
    /// a [`wire::NotificationsInput`] JSON document; each endpoint is validated (non-empty id,
    /// http(s) URL, at least one event selector) before storing. A submitted HMAC key is sealed
    /// under the active master key before metadata commit and is never echoed back.
    async fn set_notifications(
        &self,
        name: &str,
        body: &Bytes,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let bucket_name = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };
        let input: wire::NotificationsInput = match serde_json::from_slice(body) {
            Ok(input) => input,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };

        // Validate public fields before any secret is sealed or persisted.
        let mut seen = std::collections::HashSet::new();
        for ep in &input.endpoints {
            if ep.id.trim().is_empty() {
                return ControlResponse::bad_request("endpoint id must not be empty");
            }
            if !seen.insert(ep.id.as_str()) {
                return ControlResponse::bad_request(&format!("duplicate endpoint id {:?}", ep.id));
            }
            if !(ep.url.starts_with("http://") || ep.url.starts_with("https://")) {
                return ControlResponse::bad_request(&format!(
                    "endpoint {:?} url must be http(s)",
                    ep.id
                ));
            }
            if ep.events.is_empty() {
                return ControlResponse::bad_request(&format!(
                    "endpoint {:?} must subscribe to at least one event",
                    ep.id
                ));
            }
            // SSRF guard (ARCH 27): reject a webhook URL that is an internal IP literal; the
            // webhook sink's resolver enforces this again at delivery time, including hostnames.
            if let Err(e) = cairn_net::validate_endpoint(&ep.url, &self.ssrf_guard) {
                return ControlResponse::bad_request(&format!("endpoint {:?}: {e}", ep.id));
            }
        }

        // Secrets are write-only. An omitted value inherits the stored envelope for the same id,
        // so editing a URL does not erase its key; an empty string explicitly clears it. Stored
        // config read/parse failures abort the replacement rather than risking a silent key loss.
        // The write is a CAS against the exact document read, so a concurrent key rewrap or edit
        // forces a fresh read/rebuild instead of clobbering it.
        for _ in 0..MAX_CONFIG_CAS_RETRIES {
            let (existing, expected) = match self
                .meta
                .get_bucket_config(&bucket_name, ConfigAspect::Notification)
                .await
            {
                Ok(Some(doc)) => {
                    match serde_json::from_str::<cairn_types::NotificationConfig>(&doc.0) {
                        Ok(config) => (config, Some(doc)),
                        Err(_) => {
                            return ControlResponse::error_internal(
                                "stored notification configuration is invalid",
                            );
                        }
                    }
                }
                Ok(None) => (cairn_types::NotificationConfig::default(), None),
                Err(e) => return ControlResponse::error_internal(&e.to_string()),
            };

            let mut endpoints = Vec::with_capacity(input.endpoints.len());
            for ep in &input.endpoints {
                let secret = match &ep.secret {
                    None => match existing
                        .endpoints
                        .iter()
                        .find(|stored| stored.id == ep.id)
                        .and_then(|stored| stored.secret.as_ref())
                    {
                        Some(cairn_types::WebhookSecret::LegacyPlaintext(plaintext)) => {
                            match self.crypto.seal(plaintext.expose_secret().as_bytes()) {
                                Ok(sealed) => Some(cairn_types::WebhookSecret::from_sealed(sealed)),
                                Err(_) => {
                                    return ControlResponse::error_internal(
                                        "webhook signing secret could not be sealed",
                                    );
                                }
                            }
                        }
                        Some(sealed) => Some(sealed.clone()),
                        None => None,
                    },
                    Some(secret) if secret.is_empty() => None,
                    Some(secret) => match self.crypto.seal(secret.expose_secret().as_bytes()) {
                        Ok(sealed) => Some(cairn_types::WebhookSecret::from_sealed(sealed)),
                        Err(_) => {
                            return ControlResponse::error_internal(
                                "webhook signing secret could not be sealed",
                            );
                        }
                    },
                };
                endpoints.push(cairn_types::WebhookEndpoint {
                    id: ep.id.clone(),
                    url: ep.url.clone(),
                    events: ep.events.clone(),
                    prefix: ep.prefix.clone(),
                    suffix: ep.suffix.clone(),
                    secret,
                });
            }
            let config = cairn_types::NotificationConfig { endpoints };
            let doc = match serde_json::to_string(&config) {
                Ok(s) => ConfigDoc(s),
                Err(e) => return ControlResponse::error_internal(&e.to_string()),
            };
            match self
                .meta
                .submit(Mutation::SetBucketConfigCas {
                    bucket: bucket_name.clone(),
                    aspect: ConfigAspect::Notification,
                    expected,
                    doc: Some(doc),
                })
                .await
            {
                Ok(_) => {
                    self.record_activity(
                        "SetBucketNotifications",
                        Some(bucket_name.as_str()),
                        None,
                        principal,
                    )
                    .await;
                    return ControlResponse::no_content();
                }
                Err(cairn_types::MetaError::PreconditionFailed) => continue,
                Err(e) => return ControlResponse::error_internal(&e.to_string()),
            }
        }
        ControlResponse::error(
            StatusCode::CONFLICT,
            "bucket configuration changed concurrently; retry",
        )
    }

    /// `DELETE /buckets/{name}/notifications`: remove all webhook endpoints for the bucket.
    async fn clear_notifications(
        &self,
        name: &str,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let bucket_name = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };
        if let Err(e) = self
            .meta
            .submit(Mutation::SetBucketConfig {
                bucket: bucket_name.clone(),
                aspect: ConfigAspect::Notification,
                doc: None,
            })
            .await
        {
            return ControlResponse::error_internal(&e.to_string());
        }
        self.record_activity(
            "ClearBucketNotifications",
            Some(bucket_name.as_str()),
            None,
            principal,
        )
        .await;
        ControlResponse::no_content()
    }

    /// `PUT /buckets/{name}/policy`: validate the raw policy JSON via `cairn_authz::parse_policy`
    /// and store it as the bucket's `Policy` config aspect.
    async fn set_policy(
        &self,
        name: &str,
        body: &Bytes,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let bucket_name = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };

        // The body is the raw policy JSON document. Validate it before storing so a malformed
        // policy is rejected at the edge rather than failing open later (ARCH 15.5).
        let policy_json = match std::str::from_utf8(body) {
            Ok(s) => s,
            Err(_) => return ControlResponse::bad_request("policy must be valid UTF-8 JSON"),
        };
        let policy = match cairn_authz::parse_policy(policy_json) {
            Ok(policy) => policy,
            Err(e) => return ControlResponse::bad_request(&format!("invalid policy: {e}")),
        };
        if cairn_authz::policy_grants_public(&policy) {
            let bpa = match self.effective_public_access_block(&bucket_name).await {
                Ok(bpa) => bpa,
                Err(e) => return ControlResponse::error_internal(&e),
            };
            if bpa.block_public_policy {
                return ControlResponse::error(
                    StatusCode::FORBIDDEN,
                    "Block Public Access prevents storing a public bucket policy",
                );
            }
        }

        if let Err(e) = self
            .meta
            .submit(Mutation::SetBucketConfig {
                bucket: bucket_name.clone(),
                aspect: ConfigAspect::Policy,
                doc: Some(ConfigDoc(policy_json.to_owned())),
            })
            .await
        {
            return ControlResponse::error_internal(&e.to_string());
        }

        self.record_activity(
            "PutBucketPolicy",
            Some(bucket_name.as_str()),
            None,
            principal,
        )
        .await;
        ControlResponse::no_content()
    }

    /// `DELETE /buckets/{name}/policy`: clear the bucket's policy.
    async fn delete_policy(&self, name: &str, principal: Option<&Principal>) -> ControlResponse {
        let bucket_name = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };

        if let Err(e) = self
            .meta
            .submit(Mutation::SetBucketConfig {
                bucket: bucket_name.clone(),
                aspect: ConfigAspect::Policy,
                doc: None,
            })
            .await
        {
            return ControlResponse::error_internal(&e.to_string());
        }

        self.record_activity(
            "DeleteBucketPolicy",
            Some(bucket_name.as_str()),
            None,
            principal,
        )
        .await;
        ControlResponse::no_content()
    }

    /// Effective Block Public Access settings for `bucket` (account OR bucket-level toggles).
    async fn effective_public_access_block(
        &self,
        bucket: &BucketName,
    ) -> Result<cairn_types::authz::PublicAccessBlock, String> {
        let account = self
            .meta
            .get_account_public_access_block()
            .await
            .map_err(|e| e.to_string())?;
        let bucket_bpa = self
            .meta
            .get_bucket_public_access_block(bucket)
            .await
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
        Ok(cairn_types::authz::PublicAccessBlock {
            block_public_acls: account.block_public_acls || bucket_bpa.block_public_acls,
            ignore_public_acls: account.ignore_public_acls || bucket_bpa.ignore_public_acls,
            block_public_policy: account.block_public_policy || bucket_bpa.block_public_policy,
            restrict_public_buckets: account.restrict_public_buckets
                || bucket_bpa.restrict_public_buckets,
        })
    }

    /// Parse a bucket name and confirm the bucket exists, mapping the two failure modes to the
    /// shared `404` responses used across the config endpoints.
    async fn require_bucket(&self, name: &str) -> Result<BucketName, ControlResponse> {
        let bucket_name = BucketName::parse(name).map_err(|_| ControlResponse::not_found())?;
        match self.meta.get_bucket(&bucket_name).await {
            Ok(Some(_)) => Ok(bucket_name),
            Ok(None) => Err(ControlResponse::not_found()),
            Err(e) => Err(ControlResponse::error_internal(&e.to_string())),
        }
    }

    // -----------------------------------------------------------------------------------
    // Users
    // -----------------------------------------------------------------------------------

    async fn list_users(&self) -> ControlResponse {
        let users = match self.meta.list_users().await {
            Ok(u) => u,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };
        let entries = users
            .into_iter()
            .map(|u: User| wire::UserListEntry {
                id: u.id.to_string(),
                display_name: u.display_name,
                access_key_id: u.access_key_id,
                role: wire::role_str(u.role),
                is_active: u.is_active,
            })
            .collect();
        ControlResponse::json(StatusCode::OK, &wire::UserListResp { users: entries })
    }

    /// `POST /api/v1/credentials/temporary`: mint an STS-style temporary session credential scoped
    /// to the calling admin by a required inline policy (ARCH 14). Returns the access key, secret,
    /// opaque session token, and expiry exactly once. The credential is least-privilege: it carries
    /// the parent's identity for ownership/audit but never the owner/admin short-circuit, so it can
    /// do exactly what its policy grants until it expires.
    async fn mint_session_credential(
        &self,
        body: &Bytes,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let req: wire::MintSessionReq = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };
        // Bound the lifetime: 15 minutes .. 12 hours, mirroring AWS STS session limits.
        if !(900..=43_200).contains(&req.duration_secs) {
            return ControlResponse::bad_request(
                "duration_secs must be between 900 (15m) and 43200 (12h)",
            );
        }
        // The scoped policy is required and validated up front (a session has no implicit access).
        let policy_json = match serde_json::to_string(&req.policy) {
            Ok(s) => s,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };
        if let Err(e) = cairn_authz::parse_user_policy(&policy_json) {
            return ControlResponse::bad_request(&format!("invalid policy: {e}"));
        }
        let Some(parent) = principal.map(|p| p.user_id.clone()) else {
            return ControlResponse::forbidden();
        };
        // The supplied policy is an additional permissions boundary, not a replacement for the
        // administrator's identity restrictions. Snapshot every parent Deny into the session row
        // so the session-only authorization path cannot restore access the parent was denied.
        let parent_policy = match self.meta.get_user_policy(&parent).await {
            Ok(policy) => policy,
            Err(e) => {
                tracing::warn!(
                    user_id = %parent,
                    error = ?e,
                    "refusing management session mint because the parent policy could not be loaded"
                );
                return ControlResponse::error_internal("authorization policy unavailable");
            }
        };
        let policy_json = match cairn_authz::intersect_admin_session_policy(
            parent_policy.as_deref(),
            Some(&policy_json),
        ) {
            Ok(policy) => policy,
            Err(e) => {
                tracing::warn!(
                    user_id = %parent,
                    error = ?e,
                    "refusing management session mint because the parent policy is malformed"
                );
                return ControlResponse::error_internal("authorization policy unavailable");
            }
        };

        let now = self.clock.now();
        let access_key_id = format!(
            "CAIRNTMP{}",
            uuid::Uuid::new_v4().simple().to_string().to_uppercase()
        );
        let secret = generate_secret();
        // The opaque session token the SDK must present as `X-Amz-Security-Token`; only its hash is
        // stored. High-entropy machine token, so a fast hash + constant-time compare suffices.
        let session_token = generate_secret();
        let (secret_ciphertext, secret_nonce) = match self.crypto.seal(secret.as_bytes()) {
            // CRK1 envelope (audit #29): the nonce is inside the ciphertext; store NULL nonce.
            Ok(sealed) => (sealed.ciphertext, None),
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };
        let expires_at = cairn_types::Timestamp(now.0 + (req.duration_secs as i64) * 1000);

        let record = cairn_types::SessionCredentialRecord {
            access_key_id: access_key_id.clone(),
            parent_user_id: parent,
            secret_ciphertext,
            secret_nonce,
            session_token_hash: cairn_auth::hash_session_token(&session_token),
            inline_policy: Some(policy_json),
            expires_at,
            created_at: now,
        };
        if let Err(e) = self
            .meta
            .submit(Mutation::CreateSessionCredential(Box::new(record)))
            .await
        {
            return ControlResponse::error_internal(&e.to_string());
        }
        self.record_activity("MintSessionCredential", None, None, principal)
            .await;
        ControlResponse::json(
            StatusCode::OK,
            &wire::MintSessionResp {
                access_key_id,
                secret_access_key: secret.into(),
                session_token: session_token.into(),
                expiration_epoch_secs: expires_at.as_secs(),
            },
        )
    }

    /// `GET /credentials/temporary`: the active (non-expired) session credentials as a public
    /// summary (no secret/token material) for the console's "active sessions" view.
    async fn list_session_credentials(&self) -> ControlResponse {
        match self.meta.list_session_credentials(self.clock.now()).await {
            Ok(rows) => ControlResponse::json(
                StatusCode::OK,
                &wire::ListSessionsResp {
                    sessions: rows
                        .into_iter()
                        .map(|s| wire::SessionView {
                            access_key_id: s.access_key_id,
                            parent_user_id: s.parent_user_id.0,
                            scoped: s.has_inline_policy,
                            created_at_ms: s.created_at.0,
                            expires_at_ms: s.expires_at.0,
                        })
                        .collect(),
                },
            ),
            Err(e) => ControlResponse::error_internal(&e.to_string()),
        }
    }

    /// `DELETE /credentials/temporary/{id}`: revoke a session credential early by its access-key id.
    /// Idempotent — revoking an unknown or already-expired id still returns 204.
    async fn revoke_session_credential(
        &self,
        access_key_id: &str,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        if let Err(e) = self
            .meta
            .submit(Mutation::DeleteSessionCredential {
                access_key_id: access_key_id.to_owned(),
            })
            .await
        {
            return ControlResponse::error_internal(&e.to_string());
        }
        self.record_activity("RevokeSessionCredential", None, None, principal)
            .await;
        ControlResponse::no_content()
    }

    async fn create_user(&self, body: &Bytes, principal: Option<&Principal>) -> ControlResponse {
        let req: wire::CreateUserReq = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };
        let role = match wire::parse_role(&req.role) {
            Some(r) => r,
            None => return ControlResponse::bad_request("role must be administrator or member"),
        };
        if req.display_name.trim().is_empty() {
            return ControlResponse::bad_request("display_name must not be empty");
        }

        // If a canned replication policy was requested, validate the destination bucket name and
        // build the policy JSON up front — before any state is created — so a bad bucket name is a
        // clean `400` rather than a half-provisioned user (ARCH 20.5).
        let replication_policy = match req.replication_policy_bucket.as_deref() {
            Some(b) => match replication_policy_for_bucket(b) {
                Ok(json) => Some(json),
                Err(resp) => return resp,
            },
            None => None,
        };

        // Mint the Bearer credential. The access-key id is public; only the hash of the secret
        // is persisted, so the plaintext secret is returned exactly once below.
        let user_id = UserId::generate();
        let access_key_id = format!("cairn_{}", uuid::Uuid::new_v4().simple());
        let secret = generate_secret();
        let bearer_secret_hash = cairn_auth::hash_bearer_secret(&secret);
        let now = self.clock.now();

        // Also provision a SigV4 access-key pair so the user can use the S3 surface. The
        // SigV4 secret is envelope-encrypted at rest via the crypto facility (the SigV4
        // authenticator decrypts it transiently); it is never returned over the wire.
        let sigv4_access_key_id = format!(
            "CAIRN{}",
            uuid::Uuid::new_v4().simple().to_string().to_uppercase()
        );
        let sigv4_secret = generate_secret();
        let (sigv4_secret_ciphertext, sigv4_secret_nonce) =
            match self.crypto.seal(sigv4_secret.as_bytes()) {
                // CRK1 envelope (audit #29): the nonce is inside the ciphertext; store NULL nonce.
                Ok(sealed) => (Some(sealed.ciphertext), None),
                Err(e) => return ControlResponse::error_internal(&e.to_string()),
            };

        let record = UserRecord {
            user: User {
                id: user_id.clone(),
                display_name: req.display_name,
                access_key_id: access_key_id.clone(),
                sigv4_access_key_id: Some(sigv4_access_key_id.clone()),
                role,
                is_active: true,
                quota_bytes: None,
                created_at: now,
                updated_at: now,
            },
            bearer_secret_hash,
            sigv4_secret_ciphertext,
            sigv4_secret_nonce,
        };

        match self
            .meta
            .submit(Mutation::CreateUser(Box::new(record)))
            .await
        {
            Ok(MutationOutcome::UserCreated(_)) | Ok(MutationOutcome::Ack) => {}
            Ok(_) => return ControlResponse::error_internal("unexpected create-user outcome"),
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        }

        // Attach the canned replication identity policy when requested, so the dedicated
        // destination credential is minted ready to receive replicated writes (ARCH 20.5). The
        // policy JSON was validated above before any state was touched.
        if let Some(policy) = replication_policy
            && let Err(e) = self
                .meta
                .submit(Mutation::SetUserPolicy {
                    user_id: user_id.clone(),
                    policy: Some(policy),
                })
                .await
        {
            return ControlResponse::error_internal(&e.to_string());
        }

        self.record_activity("CreateUser", None, None, principal)
            .await;

        ControlResponse::json(
            StatusCode::CREATED,
            &wire::CreateUserResp {
                id: user_id.to_string(),
                bearer_access_key_id: access_key_id,
                bearer_secret: secret.into(),
                s3_access_key_id: sigv4_access_key_id,
                s3_secret_key: sigv4_secret.into(),
            },
        )
    }

    /// `PATCH /users/{id}`: update a user's mutable fields (activation and/or role). Absent
    /// fields are left unchanged. Returns the updated public user view.
    async fn patch_user(
        &self,
        id: &str,
        body: &Bytes,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let req: wire::PatchUserReq = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };
        let new_role = match req.role.as_deref().map(wire::parse_role) {
            Some(Some(r)) => Some(r),
            Some(None) => {
                return ControlResponse::bad_request("role must be administrator or member");
            }
            None => None,
        };
        if req.is_active.is_none() && new_role.is_none() {
            return ControlResponse::bad_request("nothing to update");
        }

        let user_id = UserId(id.to_owned());
        // Read-modify-write with a column-scoped CAS on the observed `updated_at`: guards are
        // evaluated against each fresh read, unchanged fields are never rewritten, and a
        // concurrent deactivation/role/credential change forces a retry instead of resurrection.
        for _ in 0..MAX_CONFIG_CAS_RETRIES {
            let record = match self.load_user_record(&user_id).await {
                Ok(Some(r)) => r,
                Ok(None) => return ControlResponse::not_found(),
                Err(resp) => return resp,
            };

            let removes_admin_access =
                req.is_active == Some(false) || new_role == Some(Role::Member);
            if removes_admin_access {
                if principal.is_some_and(|p| p.user_id == user_id) {
                    return ControlResponse::bad_request(
                        "You can't deactivate or demote the user you're signed in as. Sign in as another administrator to change this one.",
                    );
                }
                if self
                    .root_access_key
                    .as_deref()
                    .is_some_and(|root| root == record.user.access_key_id.as_str())
                {
                    return ControlResponse::bad_request(
                        "The root administrator can't be deactivated or demoted — it's the built-in break-glass account for this deployment.",
                    );
                }
                if record.user.role == Role::Administrator && record.user.is_active {
                    let users = match self.meta.list_users().await {
                        Ok(u) => u,
                        Err(e) => return ControlResponse::error_internal(&e.to_string()),
                    };
                    let other_active_admins = users
                        .iter()
                        .filter(|u| u.role == Role::Administrator && u.is_active && u.id != user_id)
                        .count();
                    if other_active_admins == 0 {
                        return ControlResponse::bad_request(
                            "This is the last active administrator. Create or promote another administrator before deactivating or demoting it.",
                        );
                    }
                }
            }

            match self
                .meta
                .submit(Mutation::PatchUser {
                    user_id: user_id.clone(),
                    role: new_role,
                    is_active: req.is_active,
                    updated_at: Timestamp(
                        self.clock
                            .now()
                            .0
                            .max(record.user.updated_at.0.saturating_add(1)),
                    ),
                    expected_updated_at: record.user.updated_at,
                })
                .await
            {
                Ok(_) => {
                    self.record_activity("UpdateUser", None, None, principal)
                        .await;
                    return ControlResponse::json(
                        StatusCode::OK,
                        &wire::PatchUserResp {
                            id: record.user.id.to_string(),
                            display_name: record.user.display_name,
                            access_key_id: record.user.access_key_id,
                            role: wire::role_str(new_role.unwrap_or(record.user.role)),
                            is_active: req.is_active.unwrap_or(record.user.is_active),
                        },
                    );
                }
                Err(cairn_types::MetaError::PreconditionFailed) => continue,
                Err(e) => return ControlResponse::error_internal(&e.to_string()),
            }
        }
        ControlResponse::error(StatusCode::CONFLICT, "user changed concurrently; retry")
    }

    /// `DELETE /users/{id}`: permanently delete a user — its record (and identity policy), its
    /// session credentials, and its usage accounting — so all of its access is denied immediately
    /// (the authenticator's cached principal is evicted on the same commit). Guarded against the four
    /// ways a delete could strand the system: the caller themselves, the root administrator, the last
    /// remaining administrator, and a user that still owns buckets (which cannot be left ownerless).
    async fn delete_user(&self, id: &str, principal: Option<&Principal>) -> ControlResponse {
        let user_id = UserId(id.to_owned());
        let record = match self.load_user_record(&user_id).await {
            Ok(Some(r)) => r,
            Ok(None) => return ControlResponse::not_found(),
            Err(resp) => return resp,
        };

        // Guard 1: you can't delete the identity you're signed in as (don't lock yourself out).
        if principal.is_some_and(|p| p.user_id == user_id) {
            return ControlResponse::bad_request(
                "You can't delete the user you're signed in as. Sign in as another administrator to remove this one.",
            );
        }

        // Guard 2: the root administrator is the deployment's break-glass identity (re-seeded on
        // every startup), so it's protected.
        if self
            .root_access_key
            .as_deref()
            .is_some_and(|root| root == record.user.access_key_id.as_str())
        {
            return ControlResponse::bad_request(
                "The root administrator can't be deleted — it's the built-in break-glass account for this deployment.",
            );
        }

        // Guard 3: never remove the last administrator — the node must always have one. This is a
        // best-effort pre-check (read outside the writer transaction), so two simultaneous deletes
        // of the last two admins could in principle both pass; that is acceptable because the root
        // admin (Guard 2, re-seeded on every startup) is itself an undeletable active administrator,
        // so a node can never actually be left with zero admins.
        if record.user.role == Role::Administrator && record.user.is_active {
            let users = match self.meta.list_users().await {
                Ok(u) => u,
                Err(e) => return ControlResponse::error_internal(&e.to_string()),
            };
            let other_active_admins = users
                .iter()
                .filter(|u| u.role == Role::Administrator && u.is_active && u.id != user_id)
                .count();
            if other_active_admins == 0 {
                return ControlResponse::bad_request(
                    "This is the last active administrator. Create or promote another administrator before deleting it.",
                );
            }
        }

        // Guard 4: a user that still owns buckets can't be deleted — a bucket can't be left
        // ownerless. The operator must delete or transfer those buckets first.
        let buckets = match self.meta.list_buckets(None).await {
            Ok(b) => b,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };
        let owned: Vec<String> = buckets
            .iter()
            .filter(|b| b.owner_id == user_id)
            .map(|b| b.name.to_string())
            .collect();
        if !owned.is_empty() {
            let (n, plural, it) = (
                owned.len(),
                if owned.len() == 1 { "" } else { "s" },
                if owned.len() == 1 { "it" } else { "them" },
            );
            return ControlResponse::bad_request(&format!(
                "This user still owns {n} bucket{plural} ({}). Delete or transfer {it} before deleting the user.",
                owned.join(", "),
            ));
        }

        if let Err(e) = self.meta.submit(Mutation::DeleteUser(user_id)).await {
            return ControlResponse::error_internal(&e.to_string());
        }
        self.record_activity("DeleteUser", None, None, principal)
            .await;
        ControlResponse::no_content()
    }

    /// `POST /users/{id}/rotate-credentials`: mint a fresh Bearer secret for the existing user,
    /// persist only its hash, and return the plaintext exactly once.
    async fn rotate_credentials(&self, id: &str, principal: Option<&Principal>) -> ControlResponse {
        let user_id = UserId(id.to_owned());
        let record = match self.load_user_record(&user_id).await {
            Ok(Some(r)) => r,
            Ok(None) => return ControlResponse::not_found(),
            Err(resp) => return resp,
        };

        let secret = generate_secret();
        let secret_hash = cairn_auth::hash_bearer_secret(&secret);
        let access_key_id = record.user.access_key_id.clone();

        match self
            .meta
            .submit(Mutation::RotateUserCredentials {
                user_id,
                secret_hash,
                updated_at: Timestamp(
                    self.clock
                        .now()
                        .0
                        .max(record.user.updated_at.0.saturating_add(1)),
                ),
                expected_updated_at: record.user.updated_at,
                expected_secret_hash: record.bearer_secret_hash,
            })
            .await
        {
            Ok(_) => {}
            Err(cairn_types::MetaError::PreconditionFailed) => {
                // Another rotation or identity edit won; do not return a secret that lost its
                // hash race. The row's credentials/active state remain authoritative.
                return ControlResponse::error(
                    StatusCode::CONFLICT,
                    "user changed concurrently; retry",
                );
            }
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        }

        self.record_activity("RotateCredentials", None, None, principal)
            .await;

        ControlResponse::json(
            StatusCode::OK,
            &wire::RotateCredentialsResp {
                bearer_access_key_id: access_key_id,
                bearer_secret: secret.into(),
            },
        )
    }

    /// Reconstruct a full [`UserRecord`] for `id` from the read surface the trait spine exposes:
    /// the public [`User`] fields come from the user listing, the Bearer secret hash from the
    /// Bearer-key lookup, and any SigV4 secret material from the SigV4-key lookup. The trait has
    /// no by-id record reader, so this is the faithful reconstruction the update path needs.
    ///
    /// Returns `Ok(None)` when no such user exists, and an error [`ControlResponse`] on a store
    /// failure.
    async fn load_user_record(&self, id: &UserId) -> Result<Option<UserRecord>, ControlResponse> {
        let users = self
            .meta
            .list_users()
            .await
            .map_err(|e| ControlResponse::error_internal(&e.to_string()))?;
        let Some(user) = users.into_iter().find(|u: &User| &u.id == id) else {
            return Ok(None);
        };

        let bearer = self
            .meta
            .user_by_bearer_key(&user.access_key_id)
            .await
            .map_err(|e| ControlResponse::error_internal(&e.to_string()))?;
        let Some(bearer) = bearer else {
            // The user is listed but its credential row is missing; treat as not found rather
            // than fabricating a hash.
            return Ok(None);
        };

        let (sigv4_secret_ciphertext, sigv4_secret_nonce) =
            match user.sigv4_access_key_id.as_deref() {
                Some(key) => {
                    let creds = self
                        .meta
                        .user_by_sigv4_key(key)
                        .await
                        .map_err(|e| ControlResponse::error_internal(&e.to_string()))?;
                    match creds {
                        Some(c) => (Some(c.secret_ciphertext), Some(c.secret_nonce)),
                        None => (None, None),
                    }
                }
                None => (None, None),
            };

        Ok(Some(UserRecord {
            user,
            bearer_secret_hash: bearer.secret_hash,
            sigv4_secret_ciphertext,
            sigv4_secret_nonce,
        }))
    }

    /// `GET /users/{id}`: the public user view plus its attached identity (per-user) policy.
    async fn user_detail(&self, id: &str) -> ControlResponse {
        let user_id = UserId(id.to_owned());
        let record = match self.load_user_record(&user_id).await {
            Ok(Some(r)) => r,
            Ok(None) => return ControlResponse::not_found(),
            Err(resp) => return resp,
        };
        let policy = match self.load_user_policy_value(&user_id).await {
            Ok(v) => v,
            Err(resp) => return resp,
        };
        ControlResponse::json(
            StatusCode::OK,
            &wire::UserDetailResp {
                id: record.user.id.to_string(),
                display_name: record.user.display_name,
                access_key_id: record.user.access_key_id,
                sigv4_access_key_id: record.user.sigv4_access_key_id,
                role: wire::role_str(record.user.role),
                is_active: record.user.is_active,
                quota_bytes: record.user.quota_bytes,
                policy,
            },
        )
    }

    /// `GET /users/{id}/policy`: the attached identity policy document (or null).
    async fn get_user_policy(&self, id: &str) -> ControlResponse {
        let user_id = UserId(id.to_owned());
        // Confirm the user exists so a missing user is a 404, not a null policy.
        match self.load_user_record(&user_id).await {
            Ok(Some(_)) => {}
            Ok(None) => return ControlResponse::not_found(),
            Err(resp) => return resp,
        }
        let policy = match self.load_user_policy_value(&user_id).await {
            Ok(v) => v,
            Err(resp) => return resp,
        };
        ControlResponse::json(StatusCode::OK, &wire::UserPolicyResp { policy })
    }

    /// `PUT /users/{id}/policy`: validate the raw identity-policy JSON via `parse_user_policy`
    /// (Principal-less; the principal is this user) and attach it. Rejected at the edge if malformed.
    async fn set_user_policy(
        &self,
        id: &str,
        body: &Bytes,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let user_id = UserId(id.to_owned());
        match self.load_user_record(&user_id).await {
            Ok(Some(_)) => {}
            Ok(None) => return ControlResponse::not_found(),
            Err(resp) => return resp,
        }
        let policy_json = match std::str::from_utf8(body) {
            Ok(s) => s,
            Err(_) => return ControlResponse::bad_request("policy must be valid UTF-8 JSON"),
        };
        if let Err(e) = cairn_authz::parse_user_policy(policy_json) {
            return ControlResponse::bad_request(&format!("invalid policy: {e}"));
        }
        if let Err(e) = self
            .meta
            .submit(Mutation::SetUserPolicy {
                user_id,
                policy: Some(policy_json.to_owned()),
            })
            .await
        {
            return ControlResponse::error_internal(&e.to_string());
        }
        self.record_activity("SetUserPolicy", None, None, principal)
            .await;
        ControlResponse::no_content()
    }

    /// `DELETE /users/{id}/policy`: detach the user's identity policy.
    async fn delete_user_policy(&self, id: &str, principal: Option<&Principal>) -> ControlResponse {
        let user_id = UserId(id.to_owned());
        match self.load_user_record(&user_id).await {
            Ok(Some(_)) => {}
            Ok(None) => return ControlResponse::not_found(),
            Err(resp) => return resp,
        }
        if let Err(e) = self
            .meta
            .submit(Mutation::SetUserPolicy {
                user_id,
                policy: None,
            })
            .await
        {
            return ControlResponse::error_internal(&e.to_string());
        }
        self.record_activity("DeleteUserPolicy", None, None, principal)
            .await;
        ControlResponse::no_content()
    }

    /// Load a user's attached identity policy as a parsed JSON value (or null), failing closed on a
    /// store error. A stored doc is JSON (validated on write), so a parse miss surfaces as null.
    async fn load_user_policy_value(
        &self,
        id: &UserId,
    ) -> Result<Option<serde_json::Value>, ControlResponse> {
        match self.meta.get_user_policy(id).await {
            Ok(Some(raw)) => Ok(serde_json::from_str(&raw).ok()),
            Ok(None) => Ok(None),
            Err(e) => Err(ControlResponse::error_internal(&e.to_string())),
        }
    }

    /// `PUT /users/{id}/quota`: set or clear a user's byte quota. The quota is enforced inside the
    /// writer's commit transaction for the objects the user owns (ARCH 27.5); this endpoint only
    /// persists the configured value (there is no by-id user-quota reader to echo it back, so the
    /// set is the contract — see the wire DTO note). Returns `204` on success.
    async fn set_user_quota(
        &self,
        id: &str,
        body: &Bytes,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let user_id = UserId(id.to_owned());
        let _user_fence = self.fence.write_user(user_id.0.as_str()).await;
        // Confirm the user exists so a missing user is a clean 404 rather than a silent no-op.
        match self.load_user_record(&user_id).await {
            Ok(Some(_)) => {}
            Ok(None) => return ControlResponse::not_found(),
            Err(resp) => return resp,
        }
        let req: wire::SetUserQuotaReq = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };

        if let Err(e) = self
            .meta
            .submit(Mutation::SetUserQuota {
                user_id,
                quota_bytes: req.quota_bytes,
            })
            .await
        {
            return ControlResponse::error_internal(&e.to_string());
        }

        self.record_activity("SetUserQuota", None, None, principal)
            .await;
        ControlResponse::no_content()
    }

    // -----------------------------------------------------------------------------------
    // Replication operations (ARCH 22.2)
    // -----------------------------------------------------------------------------------

    /// `GET /replication/failed`: list outbox entries the engine has marked terminal/failed,
    /// most recently due first, bounded by `?limit=` (default and ceiling [`PAGE_LIMIT`]).
    async fn failed_replication(&self, query: &[(String, String)]) -> ControlResponse {
        let limit = find_query(query, "limit")
            .and_then(|v| v.parse::<u32>().ok())
            .map_or(PAGE_LIMIT, |v| v.clamp(1, PAGE_LIMIT));

        let entries = match self.meta.list_failed_replication(limit).await {
            Ok(e) => e,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };
        let entries = entries
            .into_iter()
            .map(|e| wire::FailedReplicationEntry {
                id: e.id,
                target_arn: e.target_arn,
                bucket: e.bucket.as_str().to_owned(),
                key: e.key.as_str().to_owned(),
                version_id: e.version_id.as_str().to_owned(),
                error: e.last_error,
                attempts: e.attempts,
                next_attempt_at_ms: e.next_attempt_at.as_millis(),
            })
            .collect();

        ControlResponse::json(StatusCode::OK, &wire::FailedReplicationResp { entries })
    }

    // -----------------------------------------------------------------------------------
    // Per-bucket remote replication targets (ARCH 20.5)
    // -----------------------------------------------------------------------------------

    /// Read and parse a bucket's stored `ReplicationTargets` config-aspect document into the typed
    /// target list, retaining the exact raw document as the CAS witness. An unset aspect parses
    /// to an empty list. Maps a store/parse failure to a `500` error response.
    async fn load_replication_targets(
        &self,
        bucket: &BucketName,
    ) -> Result<(Vec<RemoteTarget>, Option<ConfigDoc>), ControlResponse> {
        let doc = self
            .meta
            .get_bucket_config(bucket, ConfigAspect::ReplicationTargets)
            .await
            .map_err(|e| ControlResponse::error_internal(&e.to_string()))?;
        let bytes = doc.as_ref().map(|d| d.0.as_str()).unwrap_or_default();
        let targets = parse_targets(bytes.as_bytes())
            .map_err(|e| ControlResponse::error_internal(&e.to_string()))?;
        Ok((targets, doc))
    }

    /// Store the target set with a compare-and-swap against the document that was read. Returns
    /// `Ok(false)` on a concurrent change (caller retries from a fresh read).
    async fn store_replication_targets_cas(
        &self,
        bucket: &BucketName,
        targets: &[RemoteTarget],
        expected: Option<ConfigDoc>,
    ) -> Result<bool, ControlResponse> {
        let doc = serialize_targets(targets);
        match self
            .meta
            .submit(Mutation::SetBucketConfigCas {
                bucket: bucket.clone(),
                aspect: ConfigAspect::ReplicationTargets,
                expected,
                doc: Some(ConfigDoc(doc)),
            })
            .await
        {
            Ok(_) => Ok(true),
            Err(cairn_types::MetaError::PreconditionFailed) => Ok(false),
            Err(e) => Err(ControlResponse::error_internal(&e.to_string())),
        }
    }

    /// `POST /imports`: create an S3 import job. The source secret is sealed under the master key and
    /// never echoed; the response returns only the job id. Rejects an internal source endpoint (SSRF
    /// guard) and the CA ⊕ skip-verify conflict. The background worker claims and runs it.
    async fn create_import(&self, body: &Bytes, principal: Option<&Principal>) -> ControlResponse {
        let req: wire::CreateImportReq = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };
        if req.source_endpoint.trim().is_empty()
            || req.source_region.trim().is_empty()
            || req.access_key.trim().is_empty()
            || req.secret.is_empty()
        {
            return ControlResponse::bad_request(
                "source_endpoint, source_region, access_key, and secret are all required",
            );
        }
        let ca_cert_pem = req.ca_cert.filter(|s| !s.trim().is_empty());
        if ca_cert_pem.is_some() && req.insecure_skip_verify {
            return ControlResponse::bad_request(
                "Trust a CA certificate or skip TLS verification — not both.",
            );
        }
        if let Err(e) = cairn_net::validate_endpoint(&req.source_endpoint, &self.ssrf_guard) {
            return ControlResponse::bad_request(&e.to_string());
        }
        // Seal the source secret under the master key (CRK1 envelope, NULL nonce); never persisted
        // or returned in plaintext.
        let sealed = match self.crypto.seal(req.secret.as_bytes()) {
            Ok(s) => s,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };

        let now = self.clock.now();
        let buckets: Vec<cairn_types::meta::ImportBucketProgress> = req
            .buckets
            .iter()
            .map(|m| cairn_types::meta::ImportBucketProgress {
                source_bucket: m.source.clone(),
                dest_bucket: if m.dest.trim().is_empty() {
                    m.source.clone()
                } else {
                    m.dest.clone()
                },
                objects_done: 0,
                objects_failed: 0,
                objects_total: 0,
                bytes_done: 0,
                bytes_total: 0,
                cursor: None,
                state: cairn_types::meta::ImportState::Pending,
                last_error: None,
            })
            .collect();
        let id = Uuid::new_v4().simple().to_string();
        let record = cairn_types::meta::ImportJobRecord {
            id: id.clone(),
            source_endpoint: req.source_endpoint,
            source_region: req.source_region,
            access_key_id: req.access_key,
            secret_ciphertext: sealed.ciphertext,
            secret_nonce: None,
            ca_cert_pem,
            insecure_skip_verify: req.insecure_skip_verify,
            // 0 means "use the server default"; the worker clamps to the configured max.
            workers: req.workers.unwrap_or(0),
            state: cairn_types::meta::ImportState::Pending,
            buckets,
            objects_done: 0,
            objects_total: 0,
            bytes_done: 0,
            bytes_total: 0,
            last_error: None,
            lease_until: None,
            created_at: now,
            updated_at: now,
        };
        if let Err(e) = self
            .meta
            .submit(Mutation::CreateImportJob(Box::new(record)))
            .await
        {
            return ControlResponse::error_internal(&e.to_string());
        }
        self.record_activity("CreateImportJob", None, None, principal)
            .await;
        self.pulse_import();
        ControlResponse::json(StatusCode::CREATED, &wire::CreateImportResp { id })
    }

    /// `POST /imports/source/buckets`: probe a source's credentials and return the bucket names they
    /// can enumerate — the console's "Fetch buckets" step. The secret signs one `ListBuckets` and is
    /// never sealed, persisted, logged, or echoed; nothing about this call is recorded.
    async fn probe_source_buckets(&self, body: &Bytes) -> ControlResponse {
        let req: wire::ProbeSourceReq = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };
        if req.source_endpoint.trim().is_empty()
            || req.source_region.trim().is_empty()
            || req.access_key.trim().is_empty()
            || req.secret.is_empty()
        {
            return ControlResponse::bad_request(
                "source_endpoint, source_region, access_key, and secret are all required",
            );
        }
        let ca_cert_pem = req.ca_cert.filter(|s| !s.trim().is_empty());
        if ca_cert_pem.is_some() && req.insecure_skip_verify {
            return ControlResponse::bad_request(
                "Trust a CA certificate or skip TLS verification — not both.",
            );
        }
        // Fast validate-time SSRF check (IP-literal only); the connector re-checks every resolved
        // address, so a DNS-rebinding host is still refused at connect time.
        if let Err(e) = cairn_net::validate_endpoint(&req.source_endpoint, &self.ssrf_guard) {
            return ControlResponse::bad_request(&e.to_string());
        }
        let source = match cairn_import::HttpS3Source::new(cairn_import::SourceConfig {
            endpoint: req.source_endpoint,
            region: req.source_region,
            access_key_id: req.access_key,
            secret_access_key: req.secret,
            ca_cert_pem,
            insecure_skip_verify: req.insecure_skip_verify,
            allow_internal_endpoints: self.ssrf_guard.allow_internal,
            timeouts: self.import_timeouts,
        }) {
            Ok(s) => s,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };
        match source.list_buckets().await {
            Ok(buckets) => {
                ControlResponse::json(StatusCode::OK, &wire::ProbeSourceResp { buckets })
            }
            // A probe failure is the operator's connection/credentials problem, not ours: surface it
            // as a 400 with the source's own message (which never contains the secret).
            Err(e) => ControlResponse::bad_request(&e.to_string()),
        }
    }

    /// `GET /imports`: list one bounded, stable page of import jobs (secret-free), newest first.
    async fn list_imports(&self, query: &[(String, String)]) -> ControlResponse {
        let limit = match find_query(query, "limit") {
            None => PAGE_LIMIT,
            Some(raw) => match raw.parse::<u32>() {
                Ok(limit @ 1..=PAGE_LIMIT) => limit,
                _ => {
                    return ControlResponse::bad_request(
                        "limit must be an integer between 1 and 1000",
                    );
                }
            },
        };
        let cursor = match find_query(query, "cursor") {
            None => None,
            Some(raw) => match decode_import_cursor(raw) {
                Some(cursor) => Some(cursor),
                None => return ControlResponse::bad_request("invalid import cursor"),
            },
        };
        match self
            .meta
            .list_import_jobs(&ImportJobListQuery { cursor, limit })
            .await
        {
            Ok(page) => ControlResponse::json(
                StatusCode::OK,
                &wire::ImportListResp {
                    jobs: page.items.iter().map(wire::ImportJobEntry::from).collect(),
                    next_cursor: page.next_cursor.as_ref().map(encode_import_cursor),
                },
            ),
            Err(e) => ControlResponse::error_internal(&e.to_string()),
        }
    }

    /// `GET /imports/{id}`: one import job with per-bucket progress (secret-free).
    async fn import_detail(&self, id: &str) -> ControlResponse {
        match self.meta.get_import_job(id).await {
            Ok(Some(job)) => {
                ControlResponse::json(StatusCode::OK, &wire::ImportJobDetail::from(&job))
            }
            Ok(None) => ControlResponse::not_found(),
            Err(e) => ControlResponse::error_internal(&e.to_string()),
        }
    }

    /// `DELETE /imports/{id}`: request cancellation. The worker observes it at the next page
    /// boundary. The transition is a CAS from the observed live state, so a concurrent claim
    /// cannot be overwritten by a stale cancel and vice versa.
    async fn cancel_import(&self, id: &str, principal: Option<&Principal>) -> ControlResponse {
        use cairn_types::MetaError;
        use cairn_types::meta::ImportState;
        for _ in 0..8 {
            let job = match self.meta.get_import_job(id).await {
                Ok(Some(job)) => job,
                Ok(None) => return ControlResponse::not_found(),
                Err(e) => return ControlResponse::error_internal(&e.to_string()),
            };
            match job.state {
                ImportState::Cancelled => {
                    return ControlResponse::no_content();
                }
                ImportState::Completed | ImportState::Failed => {
                    return ControlResponse::error(
                        StatusCode::CONFLICT,
                        "import job already finished",
                    );
                }
                from @ (ImportState::Pending | ImportState::Running) => {
                    match self
                        .meta
                        .submit(Mutation::SetImportJobState {
                            id: id.to_owned(),
                            state: ImportState::Cancelled,
                            last_error: None,
                            lease_until: None,
                            updated_at: self.clock.now(),
                            allowed_from: vec![from],
                            expected_run_token: None,
                            new_run_token: None,
                        })
                        .await
                    {
                        Ok(_) => {
                            self.record_activity("CancelImportJob", None, None, principal)
                                .await;
                            return ControlResponse::no_content();
                        }
                        Err(MetaError::PreconditionFailed) => continue,
                        Err(e) => return ControlResponse::error_internal(&e.to_string()),
                    }
                }
            }
        }
        ControlResponse::error(
            StatusCode::CONFLICT,
            "import job changed concurrently; retry",
        )
    }

    /// `POST /imports/{id}/resume`: move a failed/cancelled job back to pending and wake the
    /// worker. A Running job is refused (never spawn a second active run); a concurrent state
    /// change makes the CAS retry against the freshly observed state.
    async fn resume_import(&self, id: &str, principal: Option<&Principal>) -> ControlResponse {
        use cairn_types::MetaError;
        use cairn_types::meta::ImportState;
        for _ in 0..8 {
            let job = match self.meta.get_import_job(id).await {
                Ok(Some(job)) => job,
                Ok(None) => return ControlResponse::not_found(),
                Err(e) => return ControlResponse::error_internal(&e.to_string()),
            };
            match job.state {
                ImportState::Pending => {
                    self.pulse_import();
                    return ControlResponse::json(
                        StatusCode::ACCEPTED,
                        &wire::CreateImportResp { id: id.to_owned() },
                    );
                }
                ImportState::Running => {
                    return ControlResponse::error(
                        StatusCode::CONFLICT,
                        "import job is already running",
                    );
                }
                ImportState::Completed => {
                    return ControlResponse::error(
                        StatusCode::CONFLICT,
                        "import job already completed",
                    );
                }
                from @ (ImportState::Failed | ImportState::Cancelled) => {
                    match self
                        .meta
                        .submit(Mutation::SetImportJobState {
                            id: id.to_owned(),
                            state: ImportState::Pending,
                            last_error: None,
                            lease_until: None,
                            updated_at: self.clock.now(),
                            allowed_from: vec![from],
                            expected_run_token: None,
                            new_run_token: None,
                        })
                        .await
                    {
                        Ok(_) => {
                            self.record_activity("ResumeImportJob", None, None, principal)
                                .await;
                            self.pulse_import();
                            return ControlResponse::json(
                                StatusCode::ACCEPTED,
                                &wire::CreateImportResp { id: id.to_owned() },
                            );
                        }
                        Err(MetaError::PreconditionFailed) => continue,
                        Err(e) => return ControlResponse::error_internal(&e.to_string()),
                    }
                }
            }
        }
        ControlResponse::error(
            StatusCode::CONFLICT,
            "import job changed concurrently; retry",
        )
    }

    /// `POST /buckets/{name}/replication/targets`: seal the destination secret under the master
    /// key, mint a stable ARN, append the target to the bucket's stored set, and persist it. The
    /// response returns only the minted ARN — the secret is never echoed back (ARCH 20.5).
    async fn add_replication_target(
        &self,
        name: &str,
        body: &Bytes,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let bucket_name = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };
        let req: wire::CreateReplicationTargetReq = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => return ControlResponse::bad_request(&e.to_string()),
        };
        if req.endpoint.trim().is_empty()
            || req.region.trim().is_empty()
            || req.dest_bucket.trim().is_empty()
            || req.access_key.trim().is_empty()
            || req.secret.is_empty()
        {
            return ControlResponse::bad_request(
                "endpoint, region, dest_bucket, access_key, and secret are all required",
            );
        }
        let ca_cert_pem = req.ca_cert.filter(|s| !s.trim().is_empty());
        if ca_cert_pem.is_some() && req.insecure_skip_verify {
            return ControlResponse::bad_request(
                "Trust a CA certificate or skip TLS verification — not both.",
            );
        }
        // Reject an internal IP-literal endpoint up front (SSRF guard, ARCH 27); the replication
        // sink's resolver enforces this again at connect time, including for hostnames.
        if let Err(e) = cairn_net::validate_endpoint(&req.endpoint, &self.ssrf_guard) {
            return ControlResponse::bad_request(&e.to_string());
        }

        let input = RemoteTargetInput {
            endpoint: req.endpoint,
            region: req.region,
            dest_bucket: req.dest_bucket,
            access_key_id: req.access_key,
            secret: req.secret,
            ca_cert_pem,
            insecure_skip_verify: req.insecure_skip_verify,
            reject_ttl_objects: req.reject_ttl_objects,
        };
        // Seal the destination secret under the master key via the Crypto trait spine and mint the
        // stable ARN, exactly as `cairn_replication::seal_target` does (it needs the concrete
        // `SystemCrypto`; the control plane only holds `Arc<dyn Crypto>`, so it seals here).
        let target = match self.seal_remote_target(input) {
            Ok(t) => t,
            Err(resp) => return resp,
        };
        let arn = target.arn.clone();

        for _ in 0..MAX_CONFIG_CAS_RETRIES {
            let (mut targets, expected) = match self.load_replication_targets(&bucket_name).await {
                Ok(t) => t,
                Err(resp) => return resp,
            };
            targets.push(target.clone());
            match self
                .store_replication_targets_cas(&bucket_name, &targets, expected)
                .await
            {
                Ok(true) => {
                    self.record_activity(
                        "AddReplicationTarget",
                        Some(bucket_name.as_str()),
                        None,
                        principal,
                    )
                    .await;
                    return ControlResponse::json(
                        StatusCode::CREATED,
                        &wire::CreateReplicationTargetResp { arn },
                    );
                }
                Ok(false) => continue,
                Err(resp) => return resp,
            }
        }
        ControlResponse::error(
            StatusCode::CONFLICT,
            "bucket configuration changed concurrently; retry",
        )
    }

    /// `GET /buckets/{name}/replication/targets`: list the bucket's targets WITHOUT any secret
    /// material — only the ARN, endpoint, region, destination bucket, and access-key id.
    async fn list_replication_targets(&self, name: &str) -> ControlResponse {
        let bucket_name = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };
        let (targets, _) = match self.load_replication_targets(&bucket_name).await {
            Ok(t) => t,
            Err(resp) => return resp,
        };
        let targets = targets
            .into_iter()
            .map(|t| wire::ReplicationTargetEntry {
                arn: t.arn,
                endpoint: t.endpoint,
                region: t.region,
                dest_bucket: t.dest_bucket,
                access_key_id: t.access_key_id,
                insecure_skip_verify: t.insecure_skip_verify,
                reject_ttl_objects: t.reject_ttl_objects,
                has_ca_cert: t.ca_cert_pem.is_some(),
            })
            .collect();
        ControlResponse::json(StatusCode::OK, &wire::ReplicationTargetListResp { targets })
    }

    /// `DELETE /buckets/{name}/replication/targets/{arn}`: remove the target with the given ARN
    /// from the bucket's stored set and persist the remainder. A `404` when no such ARN exists.
    async fn delete_replication_target(
        &self,
        name: &str,
        arn: &str,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let bucket_name = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };
        // The ARN arrives as a single path segment; it may have been percent-encoded by the
        // client (it contains colons), so decode before matching.
        let arn = percent_decode(arn);
        for _ in 0..MAX_CONFIG_CAS_RETRIES {
            let (mut targets, expected) = match self.load_replication_targets(&bucket_name).await {
                Ok(t) => t,
                Err(resp) => return resp,
            };
            if resolve_target(&targets, &arn).is_none() {
                return ControlResponse::not_found();
            }
            targets.retain(|t| t.arn != arn);
            match self
                .store_replication_targets_cas(&bucket_name, &targets, expected)
                .await
            {
                Ok(true) => {
                    self.record_activity(
                        "DeleteReplicationTarget",
                        Some(bucket_name.as_str()),
                        None,
                        principal,
                    )
                    .await;
                    return ControlResponse::no_content();
                }
                Ok(false) => continue,
                Err(resp) => return resp,
            }
        }
        ControlResponse::error(
            StatusCode::CONFLICT,
            "bucket configuration changed concurrently; retry",
        )
    }

    /// `POST /buckets/{name}/replication/retry`: requeue this bucket's terminally-failed outbox
    /// entries for another attempt (ARCH 20.5). Observes the failed count first (bounded) so the
    /// ack can report how many entries were requeued, then submits the retry mutation.
    async fn retry_replication(
        &self,
        name: &str,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let bucket_name = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };

        // Count this bucket's failed entries before the requeue, so the ack reports a real figure.
        let failed_observed = match self.meta.list_failed_replication(PAGE_LIMIT).await {
            Ok(entries) => entries
                .iter()
                .filter(|e| e.bucket.as_str() == bucket_name.as_str())
                .count() as u64,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };

        if let Err(e) = self
            .meta
            .submit(Mutation::RetryFailedReplication {
                bucket: Some(bucket_name.clone()),
                now: self.clock.now(),
            })
            .await
        {
            return ControlResponse::error_internal(&e.to_string());
        }
        // The entries are now `pending` and due: wake the worker so the retry drains immediately
        // rather than on the next heartbeat.
        self.pulse_replication();

        self.record_activity(
            "RetryFailedReplication",
            Some(bucket_name.as_str()),
            None,
            principal,
        )
        .await;
        ControlResponse::json(
            StatusCode::OK,
            &wire::ReplicationRetryResp {
                requeued: true,
                failed_observed,
            },
        )
    }

    /// `POST /buckets/{name}/replication/resync[?force=true][&only_encrypted=false]`: trigger
    /// existing-object backfill (ARCH 20.5). The enumeration runs as a spawned background task (a
    /// large bucket must not block the request).
    ///
    /// The enqueue is idempotent on the deterministic `backfill:{rule}:{key}:{version}` id, which
    /// makes a repeat resync safe — and, in the repair case, **useless**: while a terminal
    /// (`completed`/`failed`) outbox row for that id still exists, `INSERT OR IGNORE` silently
    /// no-ops. The row survives for `CAIRN_REPLICATION_RETENTION_SECS` (default 24 h). *(The former
    /// doc comment here claimed "already-replicated versions are not re-shipped"; that is factually
    /// wrong and the operator remediation depends on the real behaviour — `process_entry`
    /// deliberately does **not** skip a version stamped `Completed`, because under 1→N fan-out that
    /// would starve every other target. A first-pass resync therefore DOES re-ship a corrupt
    /// `completed` version, provided its outbox row was already pruned.)*
    ///
    /// `?force=true` closes that window: [`Mutation::RequeueReplicationVersions`] flips the bucket's
    /// terminal outbox rows (and their version-row ledger stamps) back to `pending` before the
    /// backfill runs, so a **second** repair pass actually re-ships. Scoped to encrypted versions by
    /// default (`&only_encrypted=false` widens it), because that is the blast radius of the
    /// pre-release-X SSE replication defect.
    ///
    /// TRAP: without `force`, a bucket whose rules do not set `ExistingObjectReplication` is
    /// rejected outright. **With** `force` the requeue half is still worth doing, so the request is
    /// accepted and the flag is echoed in the response instead — the caller must surface it, or the
    /// operator sees a success that repaired nothing.
    async fn resync_replication(
        &self,
        name: &str,
        query: &[(String, String)],
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let bucket_name = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };
        // Replication requires versioning for new writes, so resync (existing-object backfill) must
        // require it too — otherwise a backfill could ship existing objects while new writes never
        // replicate, which reads as broken. Refuse on an unversioned bucket with the same guidance.
        match self.meta.get_bucket(&bucket_name).await {
            Ok(Some(b)) if b.versioning != VersioningState::Enabled => {
                return ControlResponse::bad_request(
                    "Enable versioning on this bucket before resyncing — replication only works on versioned buckets.",
                );
            }
            Ok(_) => {}
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        }
        let doc = match self
            .meta
            .get_bucket_config(&bucket_name, ConfigAspect::Replication)
            .await
        {
            Ok(Some(d)) => d,
            Ok(None) => {
                return ControlResponse::bad_request("bucket has no replication configuration");
            }
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };
        let cfg = match cairn_replication::parse_replication(doc.0.as_bytes()) {
            Ok(c) => c,
            Err(e) => {
                return ControlResponse::bad_request(&format!("invalid replication config: {e}"));
            }
        };
        let force = find_query(query, "force").is_some_and(|v| v.eq_ignore_ascii_case("true"));
        let only_encrypted =
            !find_query(query, "only_encrypted").is_some_and(|v| v.eq_ignore_ascii_case("false"));
        let existing_object_replication = cfg
            .rules
            .iter()
            .any(|r| r.enabled && r.existing_object_replication);
        if !existing_object_replication && !force {
            return ControlResponse::bad_request(
                "no enabled rule has existing-object replication (set ExistingObjectReplication=Enabled)",
            );
        }

        // Spawn the repair: the requeue (when forced) and then the backfill, in that order and in
        // one task. The request returns immediately — neither half may block it.
        //
        // The requeue must complete BEFORE the backfill, because the backfill's `INSERT OR IGNORE`
        // has to observe the requeued rows rather than race them; running them in the same task in
        // sequence is what guarantees that without holding the HTTP request open.
        //
        // And the requeue is NOT one statement. A single unbounded UPDATE on a large bucket would
        // hold one group-commit transaction, and therefore every write on the node, for the length
        // of a full-table scan while growing the WAL. `RetryFailedReplication` is not a precedent
        // for that: it touches only the `failed` rows. Instead each submit pages over
        // `REQUEUE_BATCH_KEYS` distinct KEYS — never a bare row count, because a key's terminal rows
        // must move together or an older version re-ships after a newer one — and `requeue_all`
        // threads the page cursor forward until the keyspace is drained, so the Writer drains
        // between batches and no pass rescans what an earlier one already did.
        let meta = self.meta.clone();
        let clock = self.clock.clone();
        let bucket = bucket_name.clone();
        let wake = self.replication_wake.clone();
        let actor = principal.map(|p| p.access_key_id.clone());
        self.spawn_background_task(async move {
            if force {
                requeue_all(&meta, &clock, &bucket, only_encrypted, actor.clone()).await;
                // The requeued entries are due immediately; wake the worker so the repair starts
                // draining now rather than on the next heartbeat.
                if let Some(w) = &wake {
                    w();
                }
            }
            backfill_replication(meta, clock, bucket, cfg, wake, actor).await;
        });

        self.record_activity(
            "ResyncReplication",
            Some(bucket_name.as_str()),
            None,
            principal,
        )
        .await;
        ControlResponse::json(
            StatusCode::ACCEPTED,
            &wire::ReplicationResyncResp {
                started: true,
                forced: force,
                only_encrypted: force && only_encrypted,
                existing_object_replication,
            },
        )
    }

    /// `GET /buckets/{name}/replication/status`: exact waiting/active/failed counters plus a
    /// bounded sample of terminal errors. Waiting includes retries scheduled in the future.
    async fn replication_status(&self, name: &str) -> ControlResponse {
        let bucket_name = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };

        let now = self.clock.now();
        // Exact counts + true lag in one indexed pass (not PAGE_LIMIT-bounded).
        let counts = match self.meta.replication_counts(Some(&bucket_name)).await {
            Ok(c) => c,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };
        // `recent_errors` is a bounded human-readable sample of this bucket's terminal failures.
        let recent_errors = match self.meta.list_failed_replication(PAGE_LIMIT).await {
            Ok(entries) => entries
                .into_iter()
                .filter(|e| e.bucket.as_str() == bucket_name.as_str())
                .map(|e| wire::ReplicationStatusError {
                    key: e.key.as_str().to_owned(),
                    version_id: e.version_id.as_str().to_owned(),
                    error: e.last_error,
                })
                .collect(),
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };

        ControlResponse::json(
            StatusCode::OK,
            &wire::ReplicationStatusResp {
                bucket: bucket_name.as_str().to_owned(),
                pending: counts.pending,
                claimed: counts.claimed,
                failed: counts.failed,
                lag_seconds: replication_lag_seconds(now, counts.oldest_pending_at_ms),
                by_target: counts
                    .by_target
                    .into_iter()
                    .map(target_count_wire)
                    .collect(),
                recent_errors,
            },
        )
    }

    /// `GET /replication/summary`: store-wide replication health (exact counts, true lag, per-target
    /// breakdown) in one indexed pass — the console overview's live snapshot.
    async fn replication_summary(&self) -> ControlResponse {
        let now = self.clock.now();
        let counts = match self.meta.replication_counts(None).await {
            Ok(c) => c,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };
        ControlResponse::json(
            StatusCode::OK,
            &wire::ReplicationSummaryResp {
                pending: counts.pending,
                claimed: counts.claimed,
                failed: counts.failed,
                completed: counts.completed,
                lag_seconds: replication_lag_seconds(now, counts.oldest_pending_at_ms),
                by_target: counts
                    .by_target
                    .into_iter()
                    .map(target_count_wire)
                    .collect(),
            },
        )
    }

    /// Seal a [`RemoteTargetInput`] into a storable [`RemoteTarget`] through the `Crypto` trait
    /// spine the control plane holds (an `Arc<dyn Crypto>`), minting the same
    /// `arn:cairn:replication:<region>:<uuid>:<dest_bucket>` ARN shape as
    /// `cairn_replication::seal_target`. The standalone function takes the concrete `SystemCrypto`,
    /// so the seal is performed here against the trait object instead.
    fn seal_remote_target(
        &self,
        input: RemoteTargetInput,
    ) -> Result<RemoteTarget, ControlResponse> {
        let sealed = self
            .crypto
            .seal(input.secret.as_bytes())
            .map_err(|e| ControlResponse::error_internal(&e.to_string()))?;
        let arn = format!(
            "arn:cairn:replication:{}:{}:{}",
            input.region,
            Uuid::new_v4().simple(),
            input.dest_bucket
        );
        Ok(RemoteTarget {
            arn,
            endpoint: input.endpoint,
            region: input.region,
            dest_bucket: input.dest_bucket,
            access_key_id: input.access_key_id,
            // CRK1 envelope (audit #29): the nonce is inside the ciphertext; store an empty nonce.
            secret_ciphertext: sealed.ciphertext,
            nonce: Vec::new(),
            ca_cert_pem: input.ca_cert_pem,
            insecure_skip_verify: input.insecure_skip_verify,
            reject_ttl_objects: input.reject_ttl_objects,
        })
    }

    // -----------------------------------------------------------------------------------
    // Activity
    // -----------------------------------------------------------------------------------

    async fn activity(&self, query: &[(String, String)]) -> ControlResponse {
        let limit = find_query(query, "limit")
            .and_then(|v| v.parse::<u32>().ok())
            .map_or(PAGE_LIMIT, |v| v.clamp(1, PAGE_LIMIT));
        let entries = match self.meta.list_activity(limit).await {
            Ok(e) => e,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };
        let list = entries
            .into_iter()
            .map(|e| wire::ActivityListEntry {
                action: e.action,
                bucket: e.bucket,
                key: e.key,
                actor: e.actor,
                at_ms: e.at.as_millis(),
            })
            .collect();
        ControlResponse::json(StatusCode::OK, &wire::ActivityListResp { entries: list })
    }

    /// `GET /buckets/{name}/objects/shares[?key=]`: list a bucket's shares (or one key's).
    async fn list_object_shares(&self, name: &str, query: &[(String, String)]) -> ControlResponse {
        let bucket = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };
        let key = find_query(query, "key").and_then(|k| ObjectKey::parse(k).ok());
        let shares = match self.meta.list_shares(&bucket, key.as_ref()).await {
            Ok(s) => s,
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        };
        let now = self.clock.now();
        let records = shares.into_iter().map(|s| share_record(s, now)).collect();
        ControlResponse::json(StatusCode::OK, &wire::ShareListResp { shares: records })
    }

    /// `GET /buckets/{name}/objects/shares/{id}`: one share by stable management id.
    async fn get_object_share(&self, name: &str, id: &str) -> ControlResponse {
        if let Err(resp) = self.require_bucket(name).await {
            return resp;
        }
        match self.meta.get_share_by_id(id).await {
            Ok(Some(s)) if s.bucket.as_str() == name => {
                ControlResponse::json(StatusCode::OK, &share_record(s, self.clock.now()))
            }
            // Absent, or belonging to another bucket: 404 either way — a share is only visible
            // through its own bucket's path, and we never reveal cross-bucket id existence
            // (audit #27).
            Ok(_) => ControlResponse::not_found(),
            Err(e) => ControlResponse::error_internal(&e.to_string()),
        }
    }

    /// `DELETE /buckets/{name}/objects/shares/{id}`: revoke a share. Idempotent.
    async fn revoke_object_share(
        &self,
        name: &str,
        id: &str,
        principal: Option<&Principal>,
    ) -> ControlResponse {
        let bucket = match self.require_bucket(name).await {
            Ok(n) => n,
            Err(resp) => return resp,
        };
        // Scope the id to the path bucket (audit #27): only revoke a share that belongs to this
        // bucket, so an admin for one bucket cannot revoke another bucket's share by id. An id that
        // is absent or belongs to another bucket is an idempotent no-op, not a cross-bucket revoke.
        match self.meta.get_share_by_id(id).await {
            Ok(Some(s)) if s.bucket.as_str() == name => {}
            Ok(_) => return ControlResponse::no_content(),
            Err(e) => return ControlResponse::error_internal(&e.to_string()),
        }
        if let Err(e) = self
            .meta
            .submit(Mutation::RevokeShare {
                id: id.to_owned(),
                now: self.clock.now(),
            })
            .await
        {
            return ControlResponse::error_internal(&e.to_string());
        }
        self.record_activity("RevokeShare", Some(bucket.as_str()), None, principal)
            .await;
        ControlResponse::no_content()
    }

    // -----------------------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------------------

    /// Append an audit/activity entry for a mutating endpoint (best-effort). The `actor` is the
    /// authenticated administrator's Bearer access-key id — a stable, human-recognizable identity
    /// that survives display-name changes — so the audit trail names who performed each mutation
    /// (ARCH 26.3). `None` only when no principal was threaded in (which the admin gate prevents
    /// for every mutating route).
    async fn record_activity(
        &self,
        action: &str,
        bucket: Option<&str>,
        key: Option<&str>,
        principal: Option<&Principal>,
    ) {
        let entry = cairn_types::meta::ActivityEntry {
            id: uuid::Uuid::new_v4().simple().to_string(),
            action: action.to_owned(),
            bucket: bucket.map(str::to_owned),
            key: key.map(str::to_owned),
            size: None,
            etag: None,
            actor: principal.map(|p| p.access_key_id.clone()),
            at: self.clock.now(),
        };
        let _ = self
            .meta
            .submit(Mutation::RecordActivity(Box::new(entry)))
            .await;
    }
}

/// Split a subpath into non-empty segments, ignoring a leading/trailing slash.
fn split_path(subpath: &str) -> Vec<&str> {
    subpath.split('/').filter(|s| !s.is_empty()).collect()
}

/// Whether the principal is an administrator.
fn is_admin(principal: Option<&Principal>) -> bool {
    principal.is_some_and(|p| p.role == Role::Administrator)
}

/// The first value for `name` in the parsed query pairs.
fn find_query<'a>(query: &'a [(String, String)], name: &str) -> Option<&'a str> {
    query
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.as_str())
}

/// Encode the import history's stable `(created_at, id)` keyset as an opaque API cursor.
fn encode_import_cursor(cursor: &ImportJobCursor) -> String {
    format!("{}:{}", cursor.created_at.0, cursor.id)
}

/// Decode a cursor produced by [`encode_import_cursor`].
///
/// Splitting only the first separator also preserves an id containing `:`. Rejecting an empty id
/// prevents a timestamp-only cursor from silently changing page boundaries.
fn decode_import_cursor(raw: &str) -> Option<ImportJobCursor> {
    let (created_at, id) = raw.split_once(':')?;
    if id.is_empty() {
        return None;
    }
    Some(ImportJobCursor {
        created_at: Timestamp(created_at.parse().ok()?),
        id: id.to_owned(),
    })
}

/// Map a stored [`ShareRow`] to the wire view, deriving the `active`/`expired`/`revoked` status.
fn share_record(s: ShareRow, now: Timestamp) -> wire::ShareRecord {
    let status = if s.revoked_at.is_some() {
        "revoked"
    } else if s.expires_at.is_some_and(|e| now.as_millis() > e.0) {
        "expired"
    } else {
        "active"
    };
    wire::ShareRecord {
        id: s.id,
        bucket: s.bucket.as_str().to_owned(),
        key: s.key.as_str().to_owned(),
        version_id: s.version_id.map(|v| v.as_str().to_owned()),
        expires_at_ms: s.expires_at.map(|t| t.0),
        created_at_ms: s.created_at.0,
        created_by: s.created_by.0,
        disposition: match s.disposition {
            ShareDisposition::Attachment => "attachment",
            ShareDisposition::Inline => "inline",
        }
        .to_owned(),
        filename: s.filename,
        status: status.to_owned(),
    }
}

/// Percent-decode a single URL path segment (used for the replication-target ARN, which contains
/// colons a client may encode). Unrecognized escapes are passed through unchanged.
fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            if let (Some(hi), Some(lo)) = (hi, lo) {
                out.push((hi * 16 + lo) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| s.to_owned())
}

/// Build the canned **replication** identity-policy JSON for a destination bucket: a Principal-less
/// per-user policy granting the two actions a dedicated destination credential needs to receive
/// replicated writes — `s3:ReplicateObject` and `s3:ReplicateDelete` — plus scoped `s3:GetObject`
/// for `cairn replication audit --verify` to read back and hash the replica. All three are limited
/// to `arn:aws:s3:::<bucket>/*` (ARCH 20.5); ordinary PutObject/DeleteObject and bucket-wide
/// administration remain absent.
///
/// The destination bucket name is validated up front (a `400` on a bad name); the produced JSON is
/// re-validated through `parse_user_policy` so a future action-spelling drift is caught here rather
/// than failing open. Returns a `500` only if that self-check unexpectedly fails.
fn replication_policy_for_bucket(bucket: &str) -> Result<String, ControlResponse> {
    let bucket = BucketName::parse(bucket).map_err(|e| {
        ControlResponse::bad_request(&format!("invalid replication_policy_bucket: {e}"))
    })?;
    let b = bucket.as_str();
    let policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Sid": "CairnReplicationDestination",
            "Effect": "Allow",
            "Action": [
                "s3:ReplicateObject",
                "s3:ReplicateDelete",
                "s3:GetObject"
            ],
            "Resource": format!("arn:aws:s3:::{b}/*")
        }]
    });
    let json = serde_json::to_string(&policy)
        .unwrap_or_else(|_| "{\"Version\":\"2012-10-17\",\"Statement\":[]}".to_owned());
    // Self-check: the canned document must be a valid identity policy. This guards against a future
    // action-name change silently producing a document the engine would reject.
    cairn_authz::parse_user_policy(&json)
        .map_err(|e| ControlResponse::error_internal(&format!("canned replication policy: {e}")))?;
    Ok(json)
}

/// Total and unprivileged-available bytes of the filesystem holding `path`, or `None` when the
/// platform or the syscall cannot answer. `f_frsize` is the fragment size the totals are counted
/// in; some filesystems report it as zero, in which case `f_bsize` applies.
#[cfg(unix)]
fn disk_stats(path: &std::path::Path) -> Option<(u64, u64)> {
    let v = rustix::fs::statvfs(path).ok()?;
    let frsize = if v.f_frsize > 0 {
        v.f_frsize
    } else {
        v.f_bsize
    };
    Some((v.f_blocks * frsize, v.f_bavail * frsize))
}

#[cfg(not(unix))]
fn disk_stats(_path: &std::path::Path) -> Option<(u64, u64)> {
    None
}

/// The logical/physical compression ratio, defined as `1.0` when nothing is stored.
fn compression_ratio(counts: &StoreCounts) -> f64 {
    if counts.physical_bytes == 0 {
        1.0
    } else {
        counts.logical_bytes as f64 / counts.physical_bytes as f64
    }
}

/// Render a stored config document as JSON: if the document text is itself JSON, return the
/// parsed value so the web console sees structured data; otherwise return it as a JSON string so the
/// response is always valid JSON.
fn config_doc_to_json(doc: &ConfigDoc) -> serde_json::Value {
    serde_json::from_str(&doc.0).unwrap_or_else(|_| serde_json::Value::String(doc.0.clone()))
}

/// A high-entropy URL-safe Bearer secret (32 random bytes, hex-encoded).
fn generate_secret() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Seconds since the oldest still-pending enqueue (`0` when nothing is pending or the time is
/// unknown — a pre-migration row). The replication-lag figure for status/summary responses.
fn replication_lag_seconds(now: cairn_types::time::Timestamp, oldest_pending_at_ms: i64) -> u64 {
    if oldest_pending_at_ms == 0 {
        0
    } else {
        u64::try_from((now.as_millis() - oldest_pending_at_ms).max(0) / 1000).unwrap_or(0)
    }
}

/// Map a store-layer per-target count into its wire DTO.
fn target_count_wire(
    t: cairn_types::meta::ReplicationTargetCounts,
) -> wire::ReplicationTargetCount {
    wire::ReplicationTargetCount {
        target_arn: t.target_arn,
        pending: t.pending,
        claimed: t.claimed,
        failed: t.failed,
    }
}

/// Drive [`Mutation::RequeueReplicationVersions`] to completion for `bucket`, one key page at a
/// time, threading the page cursor forward.
///
/// Each submit pages over at most [`REQUEUE_BATCH_KEYS`] distinct keys, requeues every terminal row
/// of every key in that page in one transaction, and returns the page's last key; this loops with
/// that key as the next `after_key` until a pass returns an empty page. The forward cursor is what
/// keeps a full requeue linear — re-deriving the page from the start of the keyspace on every pass
/// would be quadratic on exactly the large buckets paging exists for.
///
/// Termination is driven by the CURSOR, never by the row count: a page that changed no rows must
/// still advance, or the requeue stops half-way and reports success.
///
/// Runs in the spawned repair task, so a failure is logged rather than returned: the request has
/// already been answered `202 Accepted`, exactly like the backfill that follows it.
async fn requeue_all(
    meta: &Arc<dyn MetadataStore>,
    clock: &Arc<dyn Clock>,
    bucket: &BucketName,
    only_encrypted: bool,
    principal: Option<String>,
) {
    let mut requeued: u64 = 0;
    let mut after_key: Option<String> = None;
    let mut converged = false;
    for _ in 0..REQUEUE_MAX_BATCHES {
        let outcome = meta
            .submit(Mutation::RequeueReplicationVersions {
                bucket: bucket.clone(),
                only_encrypted,
                now: clock.now(),
                after_key: after_key.clone(),
                limit: REQUEUE_BATCH_KEYS,
            })
            .await;
        match outcome {
            Ok(MutationOutcome::RowsRequeued { rows, page_end }) => {
                requeued += rows;
                match page_end {
                    Some(k) => after_key = Some(k),
                    // Empty page: the bucket's keyspace is drained.
                    None => {
                        converged = true;
                        break;
                    }
                }
            }
            // No other outcome is reachable; stop rather than spinning the writer on a mutation
            // that is not reporting progress. NOT convergence — say so.
            Ok(_) => break,
            Err(e) => {
                // The LOUDER of the two non-convergence paths, so it gets at least as much
                // operator-visible signal as the truncation below: a log line alone is invisible to
                // anyone who was not tailing logs at the moment the spawned task failed, and the 202
                // went out long ago. Same shape, same `resume_after` cursor, different action.
                tracing::error!(
                    bucket = %bucket.as_str(),
                    only_encrypted,
                    rows = requeued,
                    resume_after = after_key.as_deref().unwrap_or(""),
                    error = %e,
                    "forced replication resync: requeue FAILED part-way; the rows already requeued \
                     WILL re-ship, keys at or past `resume_after` were NOT requeued and will not — \
                     re-run the resync"
                );
                record_resync_activity(
                    meta,
                    clock,
                    bucket,
                    "ResyncReplicationFailed",
                    after_key,
                    principal,
                )
                .await;
                return;
            }
        }
        // Yield between batches so a very large bucket's repair interleaves with live writes
        // instead of monopolising the queue.
        tokio::task::yield_now().await;
    }
    if !converged {
        // Falling out of the loop with the cursor still set means the batch budget was exhausted (or
        // the mutation stopped reporting progress) with keys left unrequeued. Practically
        // unreachable, but it is the one path that could otherwise report a half-done repair as
        // done — so it is loud, and it is recorded in the activity feed where an operator who was
        // not tailing logs will still see it. The 202 was already sent, so it cannot ride the HTTP
        // response; `resume_after` is the cursor to hand back on a re-run.
        tracing::error!(
            bucket = %bucket.as_str(),
            only_encrypted,
            rows = requeued,
            max_batches = REQUEUE_MAX_BATCHES,
            resume_after = after_key.as_deref().unwrap_or(""),
            "forced replication resync: requeue DID NOT CONVERGE — the batch budget was exhausted \
             with keys still unrequeued. The repair is INCOMPLETE: keys at or past `resume_after` \
             were NOT requeued and will NOT re-ship. Re-run the resync."
        );
        record_resync_activity(
            meta,
            clock,
            bucket,
            "ResyncReplicationTruncated",
            after_key,
            principal,
        )
        .await;
        return;
    }
    tracing::warn!(
        bucket = %bucket.as_str(),
        only_encrypted,
        rows = requeued,
        "forced replication resync: terminal outbox entries requeued for UNCONDITIONAL re-ship \
         (expect a drain surge and destination egress)"
    );
}

/// Surface a background resync's failure or skipped archive work in the activity feed.
///
/// Both non-convergence paths — the batch budget running out and the mutation erroring part-way —
/// leave the repair INCOMPLETE, and both happen inside the spawned task long after the `202
/// Accepted` went out. A `tracing` line reaches only an operator who happened to be tailing logs, so
/// each also lands here, where the console shows it. `key` carries the resume cursor: keys at or
/// past it were not requeued.
///
/// Best-effort by construction — this runs on a path where the store is already misbehaving, and a
/// failure to record the incident must not panic the task or mask the log line above it.
async fn record_resync_activity(
    meta: &Arc<dyn MetadataStore>,
    clock: &Arc<dyn Clock>,
    bucket: &BucketName,
    action: &str,
    resume_after: Option<String>,
    actor: Option<String>,
) {
    let entry = cairn_types::meta::ActivityEntry {
        id: uuid::Uuid::new_v4().simple().to_string(),
        action: action.to_owned(),
        bucket: Some(bucket.as_str().to_owned()),
        key: resume_after,
        size: None,
        etag: None,
        actor,
        at: clock.now(),
    };
    let _ = meta.submit(Mutation::RecordActivity(Box::new(entry))).await;
}

/// Page current objects and enqueue each selected version once per matching target (ARCH 20.5).
///
/// The deterministic `backfill:{rule}:{key}:{version}` ID makes repeat requests idempotent.
/// Enumeration and fan-out are metadata-only; the replication worker transfers the payloads.
async fn backfill_replication(
    meta: Arc<dyn MetadataStore>,
    clock: Arc<dyn Clock>,
    bucket: BucketName,
    cfg: cairn_replication::ReplicationConfig,
    wake: Option<Arc<dyn Fn() + Send + Sync>>,
    mut actor: Option<String>,
) {
    let mut cursor: Option<String> = None;
    let mut enqueue_requests_accepted = 0_u64;
    let mut archived_versions_skipped = 0_u64;
    loop {
        let query = ListQuery {
            prefix: None,
            delimiter: None,
            cursor: cursor.clone(),
            version_id_marker: None,
            start_after: None,
            limit: PAGE_LIMIT,
            visible_at: None,
        };
        let page = match meta.list_current(&bucket, &query).await {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!(bucket = %bucket.as_str(), error = %e,
                    "replication backfill: listing current objects failed");
                return;
            }
        };
        // Load tags only when some enabled backfill rule actually filters on them.
        let needs_tags = cfg.backfill_needs_tags();
        let enqueue_requests_before_page = enqueue_requests_accepted;
        for summary in &page.items {
            let key = &summary.key;
            let tags = if needs_tags {
                meta.get_object_tags(&bucket, key, &summary.version_id)
                    .await
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            let rules = cfg.backfill_rules_for_all(key.as_str(), &tags);
            if rules.is_empty() {
                continue;
            }
            // A reserved archive still lists as STANDARD until the remote version is verified.
            // It is not eligible for replication once the archive locator is present.
            let row = match meta.get_version(&bucket, key, &summary.version_id).await {
                Ok(Some(row)) => row,
                Ok(None) => continue,
                Err(error) => {
                    tracing::warn!(bucket = %bucket.as_str(), %error,
                        "replication backfill: reading source version failed");
                    return;
                }
            };
            let mut archived =
                row.cold_locator.is_some() || row.storage_class == StorageClass::ColdTier;
            if !archived {
                // The deterministic, rule-scoped ID makes fan-out idempotent per target.
                for rule in rules {
                    let id = format!(
                        "backfill:{}:{}:{}",
                        rule.id,
                        key.as_str(),
                        summary.version_id.as_str()
                    );
                    let entry = cairn_replication::outbox_entry_for(
                        id,
                        bucket.clone(),
                        key.clone(),
                        summary.version_id.clone(),
                        cairn_types::meta::ReplicationOp::ObjectCreate,
                        rule.id.clone(),
                        rule.target_arn.clone(),
                        clock.now(),
                        rule.priority,
                    );
                    match meta
                        .submit(Mutation::EnqueueReplication(Box::new(entry)))
                        .await
                    {
                        Ok(_) => enqueue_requests_accepted += 1,
                        // The Writer found an archive reservation or cold version after our read.
                        Err(MetaError::InvalidBucketState) => {
                            archived = true;
                            break;
                        }
                        Err(error) => {
                            tracing::warn!(bucket = %bucket.as_str(), %error,
                                "replication backfill: enqueue failed");
                            return;
                        }
                    }
                }
            }
            if archived {
                if archived_versions_skipped == 0 {
                    record_resync_activity(
                        &meta,
                        &clock,
                        &bucket,
                        "ResyncReplicationSkippedArchived",
                        None,
                        actor.take(),
                    )
                    .await;
                }
                archived_versions_skipped += 1;
            }
        }
        // Wake the worker as each page lands so a large backfill starts draining while it is still
        // enumerating, rather than waiting out the heartbeat (best-effort; the heartbeat is the
        // safety net).
        if enqueue_requests_accepted > enqueue_requests_before_page
            && let Some(w) = &wake
        {
            w();
        }
        match page.next_cursor {
            Some(c) => cursor = Some(c),
            None => break,
        }
    }
    tracing::info!(
        bucket = %bucket.as_str(),
        enqueue_requests_accepted,
        archived_versions_skipped,
        "replication backfill scan finished"
    );
}

#[cfg(test)]
mod resync_incident_tests {
    use super::record_resync_activity;
    use cairn_types::id::BucketName;
    use cairn_types::testing::{InMemoryMetadataStore, TestClock};
    use cairn_types::traits::{Clock, MetadataStore};
    use std::sync::Arc;

    /// BOTH non-convergence paths of a forced requeue must leave an operator-visible record, not
    /// just a log line. They run inside the spawned repair task, long after the `202 Accepted` went
    /// out, so an operator who was not tailing logs at that exact moment has no other way to learn
    /// that the repair is incomplete — and the ERROR path is the louder failure of the two.
    #[tokio::test]
    async fn both_incomplete_requeue_paths_are_recorded_in_the_activity_feed() {
        let meta: Arc<dyn MetadataStore> = Arc::new(InMemoryMetadataStore::new());
        let clock: Arc<dyn Clock> = Arc::new(TestClock::at_secs(7));
        let bucket = BucketName::parse("photos").unwrap();

        for action in ["ResyncReplicationTruncated", "ResyncReplicationFailed"] {
            record_resync_activity(
                &meta,
                &clock,
                &bucket,
                action,
                Some("k/resume-here".to_owned()),
                Some("AKIAOPERATOR".to_owned()),
            )
            .await;
        }

        let feed = meta.list_activity(10).await.unwrap();
        let mut actions: Vec<&str> = feed.iter().map(|e| e.action.as_str()).collect();
        actions.sort_unstable();
        assert_eq!(
            actions,
            vec!["ResyncReplicationFailed", "ResyncReplicationTruncated"],
            "the error path must not be the quieter of the two"
        );
        for e in &feed {
            assert_eq!(e.bucket.as_deref(), Some("photos"));
            assert_eq!(
                e.key.as_deref(),
                Some("k/resume-here"),
                "the resume cursor is the actionable part: keys at or past it were not requeued"
            );
            assert_eq!(e.actor.as_deref(), Some("AKIAOPERATOR"));
        }
    }

    /// RUN-06: control-plane background work (forced resync) is retained and joined under the
    /// shutdown supervisor; an overrunning task is aborted and awaited rather than detached.
    #[tokio::test]
    async fn background_task_registry_joins_completed_and_cancels_overruns_on_shutdown() {
        use super::{ControlService, SystemInfo};
        use cairn_types::testing::{InMemoryBlobStore, StubCrypto};
        use cairn_types::traits::{BlobStore, Crypto, MetadataStore};
        use std::time::Duration;

        let svc = ControlService::new(
            Arc::new(InMemoryMetadataStore::new()) as Arc<dyn MetadataStore>,
            Arc::new(InMemoryBlobStore::new()) as Arc<dyn BlobStore>,
            Arc::new(StubCrypto) as Arc<dyn Crypto>,
            Arc::new(TestClock::default()) as Arc<dyn Clock>,
            SystemInfo {
                version: "test".to_owned(),
                api_addr: "127.0.0.1:7373".to_owned(),
                console_addr: "off".to_owned(),
                api_public_url: None,
                console_public_url: None,
                tls: false,
                data_dir: std::env::temp_dir(),
                started_at: std::time::Instant::now(),
                update_status: Default::default(),
            },
        );
        svc.spawn_background_task(std::future::pending::<()>());
        let report = tokio::time::timeout(
            Duration::from_secs(2),
            svc.stop_background_tasks(Duration::from_millis(20)),
        )
        .await
        .expect("shutdown join must not hang on an overrunning task");
        assert_eq!(report.cancelled, 1);
        assert!(!report.is_complete());

        svc.spawn_background_task(async {});
        let report = svc.stop_background_tasks(Duration::from_secs(1)).await;
        assert_eq!(report.completed, 1);
        assert!(report.is_complete());
    }

    /// NV-06: replication-target edits use the conditional writer mutation against the snapshot
    /// they read; a stale snapshot is rejected instead of clobbering a concurrent change.
    #[tokio::test]
    async fn replication_target_edit_cas_rejects_stale_snapshot() {
        use super::{ControlService, SystemInfo};
        use cairn_types::bucket::{ConfigAspect, ConfigDoc};
        use cairn_types::testing::{InMemoryBlobStore, StubCrypto};
        use cairn_types::traits::{BlobStore, Crypto, MetadataStore};

        let meta = Arc::new(InMemoryMetadataStore::new());
        let svc = ControlService::new(
            meta.clone() as Arc<dyn MetadataStore>,
            Arc::new(InMemoryBlobStore::new()) as Arc<dyn BlobStore>,
            Arc::new(StubCrypto) as Arc<dyn Crypto>,
            Arc::new(TestClock::default()) as Arc<dyn Clock>,
            SystemInfo {
                version: "test".to_owned(),
                api_addr: "127.0.0.1:7373".to_owned(),
                console_addr: "off".to_owned(),
                api_public_url: None,
                console_public_url: None,
                tls: false,
                data_dir: std::env::temp_dir(),
                started_at: std::time::Instant::now(),
                update_status: Default::default(),
            },
        );
        let bucket = BucketName::parse("cas-targets").unwrap();
        assert!(
            svc.store_replication_targets_cas(&bucket, &[], None)
                .await
                .unwrap(),
            "unset aspect matches expected None"
        );
        assert!(
            !svc.store_replication_targets_cas(&bucket, &[], None)
                .await
                .unwrap(),
            "stale None snapshot must not overwrite the stored document"
        );
        assert_eq!(
            meta.get_bucket_config(&bucket, ConfigAspect::ReplicationTargets)
                .await
                .unwrap(),
            Some(ConfigDoc("[]".to_owned()))
        );
        assert!(
            svc.store_replication_targets_cas(&bucket, &[], Some(ConfigDoc("[]".to_owned())))
                .await
                .unwrap(),
            "matching snapshot applies"
        );
    }
}
