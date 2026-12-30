//! An in-memory [`MetadataStore`] double backed by `BTreeMap`s. It implements the *semantics*
//! the real SQLite store must provide — atomic conditional check-and-set, last-writer-wins by
//! submission order, versioning/delete-marker bookkeeping, and bounded listing — without the
//! group-commit machinery (mutations apply atomically under one lock).

use crate::archive::{ArchiveState, ArchiveUpdate, RestoreState};
use crate::auth::Role;
use crate::authz::{Acl, PublicAccessBlock};
use crate::bucket::{
    Bucket, ConfigAspect, ConfigDoc, DefaultRetention, ObjectLockConfiguration, RetentionPeriod,
    VersioningState,
};
use crate::error::MetaError;
use crate::id::{
    BucketIncarnationId, BucketName, MultipartClaimToken, ObjectKey, StoragePath, UploadId, UserId,
    VersionId,
};
use crate::meta::{
    ActivityEntry, BucketCounts, BucketRequestCount, ClaimOutcome, ClaimReleaseOutcome,
    IfNoneMatch, ImportJob, ImportJobListQuery, ImportJobPage, ImportJobRecord, ImportState,
    LATENCY_BUCKETS, ListPage, ListQuery, MAX_IMPORT_JOB_PRUNE_BATCH, MetricsRange,
    MultipartCleanup, MultipartReservation, MultipartSession, MultipartStatus,
    MultipartTerminalOutcome, Mutation, MutationOutcome, ObjectSummary, OidcConfigRecord,
    OidcIdentity, OidcLogin, OidcSessionUser, OpCount, OutboxEntry, PartRecord, Precondition,
    ReplicationCounts, ReplicationStatus, ReplicationTargetCounts, RequestMetricsSeries,
    SessionCredentialRecord, SessionCredentialSummary, ShareLookupHash, ShareRow, StatusCount,
    StoreCounts, TagSummary, TaggedObject, TimePoint, User, UserRecord, UserSessionCredentials,
    UserSigV4Credentials, UserWithBearerHash, WebhookEntry, WebhookStatus, latency_quantile_ms,
};
use crate::object::{
    ETag, ExplicitObjectLockIntent, GovernanceBypass, ObjectLockMode, ObjectLockState,
    ObjectRetention, ObjectVersionRow, StorageClass,
};
use crate::time::Timestamp;
use crate::traits::{MetadataStore, ReconcileOracle};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[path = "replication_upload.rs"]
mod replication_upload;
#[path = "storage.rs"]
mod storage;

type VKey = (String, String, String); // (bucket, key, version_id)

#[derive(Clone)]
struct ArchiveReceipt {
    path: StoragePath,
    size_logical: u64,
    internal_sha256: Option<String>,
    internal_blake3: Option<String>,
    locator: String,
    class: StorageClass,
    acl: Option<Acl>,
    owner: UserId,
    is_latest: bool,
}

impl ArchiveReceipt {
    fn matches_source(&self, row: &ObjectVersionRow) -> bool {
        row.storage_path.as_ref() == Some(&self.path)
            && row.size_logical == self.size_logical
            && row.internal_sha256 == self.internal_sha256
            && row.internal_blake3 == self.internal_blake3
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredObjectLockConfiguration {
    enabled: bool,
    default_retention: Option<StoredDefaultRetention>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredDefaultRetention {
    mode: ObjectLockMode,
    period: RetentionPeriod,
}

#[derive(Default, Clone)]
struct State {
    buckets: BTreeMap<String, Bucket>,
    /// Per-bucket byte quota (`buckets.quota_bytes`), absent when unlimited. Multipart reservations
    /// enforce this together with the committed logical bytes, mirroring the SQL writer.
    bucket_quotas: HashMap<String, u64>,
    config: HashMap<(String, ConfigAspect), ConfigDoc>,
    account_bpa: PublicAccessBlock,
    versions: BTreeMap<VKey, ObjectVersionRow>,
    archive_receipts: HashMap<(BucketIncarnationId, VKey, String), ArchiveReceipt>,
    tags: HashMap<VKey, Vec<(String, String)>>,
    locks: HashMap<VKey, ObjectLockState>,
    /// Test-only representation of a structurally corrupt side row. The SQL backends can contain
    /// partial/unknown legacy rows; the typed double needs an explicit marker to exercise the same
    /// fail-closed read and mutation behavior.
    invalid_lock_rows: HashSet<VKey>,
    multipart: BTreeMap<String, MultipartSession>,
    /// Completion ownership token, present exactly while the corresponding session is completing.
    multipart_claims: BTreeMap<String, MultipartClaimToken>,
    parts: BTreeMap<(String, u16), PartRecord>,
    multipart_reservations: BTreeMap<String, MultipartReservation>,
    multipart_cleanups: BTreeMap<String, MultipartCleanup>,
    outbox: Vec<OutboxEntry>,
    replication_uploads: BTreeMap<String, crate::replication_upload::RemoteMultipartUpload>,
    storage: storage::Journal,
    webhook_outbox: Vec<WebhookEntry>,
    users: BTreeMap<String, UserRecord>,
    session_creds: BTreeMap<String, SessionCredentialRecord>,
    oidc_config: Option<OidcConfigRecord>,
    oidc_identities: BTreeMap<(String, String), OidcIdentity>,
    oidc_sessions: BTreeMap<String, (UserId, Timestamp)>,
    /// Per-user identity policy JSON (`users.policy`), keyed by user id. Absent when the user has no
    /// attached policy; mirrors the real stores' nullable `policy` column without touching the
    /// shared `UserRecord` type.
    user_policies: BTreeMap<String, String>,
    activity: Vec<ActivityEntry>,
    /// Object shares (ARCH 15.8), keyed by stable management id.
    shares: BTreeMap<String, ShareRow>,
    /// Secondary redemption index from the fixed-width token hash to the stable id.
    share_ids_by_hash: BTreeMap<ShareLookupHash, String>,
    /// Request-metrics rollup (ARCH 26.5), keyed by (ts_bucket, operation, bucket, status_class).
    request_metrics: BTreeMap<(i64, String, String, String), MetricCell>,
    /// S3 import jobs (ARCH 27), keyed by job id.
    import_jobs: BTreeMap<String, ImportJobRecord>,
    /// Active import run claim tokens (`import_jobs.run_token`).
    import_run_tokens: BTreeMap<String, String>,
}

impl State {
    fn set_archive(&mut self, update: &ArchiveUpdate) -> Result<MutationOutcome, MetaError> {
        let class = update.validate()?;
        if storage::baseline_state(self).legacy_accounting_hold {
            return Err(MetaError::Engine(
                "storage baseline accounting is held".into(),
            ));
        }
        let not_applied = MutationOutcome::StorageUpdated { applied: false };
        let bucket_name = update.bucket.as_str();
        let Some(bucket) = self.buckets.get(bucket_name) else {
            return Ok(not_applied);
        };
        if bucket.incarnation_id != update.incarnation
            || bucket.versioning == VersioningState::Unversioned
        {
            return Ok(not_applied);
        }
        let version_key = (
            bucket_name.to_owned(),
            update.key.as_str().to_owned(),
            update.version_id.as_str().to_owned(),
        );
        let Some(row) = self.versions.get_mut(&version_key) else {
            return Ok(not_applied);
        };
        let Some(path) = &row.storage_path else {
            return Ok(not_applied);
        };
        if row.id != update.row_id || row.is_delete_marker || row.cold_locator != update.expected {
            return Ok(not_applied);
        }
        if let Some(lifecycle) = &update.lifecycle {
            let old_class = if update.expected.as_deref() == Some(update.next.as_str()) {
                StorageClass::ColdTier
            } else {
                StorageClass::Standard
            };
            if row.storage_class != old_class
                || !row.is_latest
                || self
                    .config
                    .get(&(bucket_name.to_owned(), ConfigAspect::Lifecycle))
                    .is_none_or(|doc| doc.0 != *lifecycle)
            {
                return Ok(not_applied);
            }
        } else if row.storage_class != StorageClass::ColdTier {
            return Ok(not_applied);
        }
        if (update.lifecycle.is_some() || update.reclaim_at.is_some())
            && (bucket.versioning != VersioningState::Enabled
                || row.expire_at.is_some()
                || row.replication_status.is_some()
                || row.replicated_at.is_some()
                || [
                    ConfigAspect::ObjectLock,
                    ConfigAspect::Replication,
                    ConfigAspect::ReplicationTargets,
                ]
                .into_iter()
                .any(|aspect| self.config.contains_key(&(bucket_name.to_owned(), aspect)))
                || self.locks.contains_key(&version_key)
                || self.invalid_lock_rows.contains(&version_key)
                || self.outbox.iter().any(|entry| {
                    entry.bucket == update.bucket
                        && entry.key == update.key
                        && entry.version_id == update.version_id
                }))
        {
            return Ok(not_applied);
        }
        let identity = (
            update.incarnation.clone(),
            version_key,
            update.row_id.clone(),
        );
        let receipt = self.archive_receipts.get(&identity);
        if receipt.map(|receipt| &receipt.locator) != update.expected.as_ref() {
            return Ok(not_applied);
        }
        if receipt.is_some_and(|receipt| {
            receipt.class != row.storage_class
                || receipt.acl != row.acl
                || receipt.owner != row.owner_id
                || receipt.is_latest != row.is_latest
        }) {
            return Ok(not_applied);
        }
        if receipt.is_some_and(|receipt| !receipt.matches_source(row)) {
            return Err(MetaError::Integrity);
        }
        self.archive_receipts.insert(
            identity,
            ArchiveReceipt {
                path: path.clone(),
                size_logical: row.size_logical,
                internal_sha256: row.internal_sha256.clone(),
                internal_blake3: row.internal_blake3.clone(),
                locator: update.next.clone(),
                class,
                acl: row.acl.clone(),
                owner: row.owner_id.clone(),
                is_latest: row.is_latest,
            },
        );
        row.storage_class = class;
        row.cold_locator = Some(update.next.clone());
        Ok(MutationOutcome::StorageUpdated { applied: true })
    }

    fn recover_archive(
        &mut self,
        incarnation: &BucketIncarnationId,
        row: &ObjectVersionRow,
    ) -> Result<Option<ObjectVersionRow>, MetaError> {
        let stub = ArchiveState::from_row(row)?;
        let missing_receipt = if stub.is_some() {
            Err(MetaError::Integrity)
        } else {
            Ok(None)
        };
        if row.storage_path.is_none() || row.is_delete_marker || row.version_id.is_null() {
            return missing_receipt;
        }
        let key = Self::version_key(row);
        let Some(receipt) =
            self.archive_receipts
                .get_mut(&(incarnation.clone(), key.clone(), row.id.clone()))
        else {
            return missing_receipt;
        };
        if !receipt.matches_source(row) {
            return Err(MetaError::Integrity);
        }
        let mut projected = row.clone();
        projected.storage_class = receipt.class;
        projected.cold_locator = Some(receipt.locator.clone());
        projected.acl.clone_from(&receipt.acl);
        projected.is_latest &= receipt.is_latest;
        let mut state = ArchiveState::from_row(&projected)?.ok_or(MetaError::Integrity)?;
        if let Some(stub) = stub {
            if stub.remote_version.is_none()
                || stub.target != state.target
                || stub.remote_key != state.remote_key
                || stub.remote_version != state.remote_version
                || row.owner_id != receipt.owner
            {
                return Err(MetaError::Integrity);
            }
            if matches!(
                state.restore,
                RestoreState::Ready { .. } | RestoreState::Temporary { .. }
            ) {
                state.restore = RestoreState::None;
                let locator = state.encode()?;
                receipt.locator.clone_from(&locator);
                projected.cold_locator = Some(locator);
            }
        }
        Ok(Some(projected))
    }

    fn sync_archive_projection(&mut self, version_key: &VKey) {
        if let Some(bucket) = self.buckets.get(&version_key.0)
            && let Some(row) = self.versions.get(version_key)
            && let Some(receipt) = self.archive_receipts.get_mut(&(
                bucket.incarnation_id.clone(),
                version_key.clone(),
                row.id.clone(),
            ))
        {
            receipt.acl.clone_from(&row.acl);
            receipt.is_latest = row.is_latest;
        }
    }

    fn forget_archive_version(&mut self, version_key: &VKey) {
        if let Some(bucket) = self.buckets.get(&version_key.0)
            && let Some(row) = self.versions.get(version_key)
            && !row.version_id.is_null()
        {
            self.archive_receipts.remove(&(
                bucket.incarnation_id.clone(),
                version_key.clone(),
                row.id.clone(),
            ));
        }
    }

    fn revoke_oidc_user(&mut self, id: &UserId) {
        self.oidc_sessions.retain(|_, (user, _)| user != id);
    }

    fn finish_oidc_login(&mut self, login: &OidcLogin) -> Result<MutationOutcome, MetaError> {
        if let Some(revision) = login.database_revision
            && !self
                .oidc_config
                .as_ref()
                .is_some_and(|record| record.revision == revision && record.settings.enabled)
        {
            return Err(MetaError::PreconditionFailed);
        }
        let link = &login.identity;
        let key = (link.issuer.clone(), link.subject.clone());
        let expires_at = login.expires_at;
        let id = if let Some(existing) = self.oidc_identities.get(&key) {
            if !self
                .users
                .get(&existing.user_id.0)
                .is_some_and(|r| r.user.is_active && r.user.role == Role::Administrator)
            {
                return Ok(MutationOutcome::OidcUserNotAllowed);
            }
            existing.user_id.clone()
        } else {
            let user = &login.user.user;
            if user.id != link.user_id || !user.is_active || user.role != Role::Administrator {
                return Err(MetaError::Integrity);
            }
            if self.users.contains_key(&user.id.0)
                || self
                    .users
                    .values()
                    .any(|r| r.user.access_key_id == user.access_key_id)
            {
                return Err(MetaError::Conflict);
            }
            user.id.clone()
        };
        if self
            .oidc_sessions
            .get(&login.token_hash)
            .is_some_and(|(_, expiry)| *expiry > link.last_login_at)
        {
            return Err(MetaError::Conflict);
        }
        if let Some(existing) = self.oidc_identities.get_mut(&key) {
            existing.email.clone_from(&link.email);
            existing.display_name.clone_from(&link.display_name);
            existing.last_login_at = link.last_login_at;
        } else {
            self.users.insert(id.0.clone(), login.user.clone());
            self.oidc_identities.insert(key, link.clone());
        }
        self.oidc_sessions
            .retain(|_, (_, expiry)| *expiry > link.last_login_at);
        self.oidc_sessions
            .insert(login.token_hash.clone(), (id, expires_at));
        Ok(MutationOutcome::Ack)
    }
}

/// The accumulated metrics for one rollup key in the in-memory double (mirrors the SQL columns).
#[derive(Default, Clone)]
struct MetricCell {
    count: u64,
    bytes_in: u64,
    bytes_out: u64,
    lat_sum_ms: u64,
    lat_hist: [u64; LATENCY_BUCKETS],
}

impl State {
    fn version_key(row: &ObjectVersionRow) -> VKey {
        (
            row.bucket.as_str().to_owned(),
            row.key.as_str().to_owned(),
            row.version_id.as_str().to_owned(),
        )
    }

    fn strict_object_lock_configuration(
        &self,
        bucket: &BucketName,
    ) -> Result<Option<ObjectLockConfiguration>, MetaError> {
        let Some(doc) = self
            .config
            .get(&(bucket.as_str().to_owned(), ConfigAspect::ObjectLock))
        else {
            return Ok(None);
        };
        if self
            .buckets
            .get(bucket.as_str())
            .is_none_or(|stored| stored.versioning != VersioningState::Enabled)
        {
            return Err(MetaError::InvalidBucketState);
        }
        let stored: StoredObjectLockConfiguration =
            serde_json::from_str(&doc.0).map_err(|_| MetaError::InvalidObjectLockState)?;
        if !stored.enabled {
            return Err(MetaError::InvalidObjectLockState);
        }
        let default_retention = stored.default_retention.map(|default| DefaultRetention {
            mode: default.mode,
            period: default.period,
        });
        if let Some(default) = default_retention {
            default
                .validate()
                .map_err(|_| MetaError::InvalidObjectLockState)?;
        }
        Ok(Some(ObjectLockConfiguration {
            enabled: true,
            default_retention,
        }))
    }

    fn strict_lock_state(&self, key: &VKey) -> Result<ObjectLockState, MetaError> {
        if self.invalid_lock_rows.contains(key) {
            return Err(MetaError::InvalidObjectLockState);
        }
        Ok(self.locks.get(key).copied().unwrap_or_default())
    }

    fn validate_explicit_lock_intent(
        &self,
        bucket: &BucketName,
        intent: ExplicitObjectLockIntent,
        now: Timestamp,
        resolve_default: bool,
    ) -> Result<ObjectLockState, MetaError> {
        let config = self.strict_object_lock_configuration(bucket)?;
        let has_explicit_intent = intent.retention.is_some() || intent.legal_hold.is_some();
        if has_explicit_intent && config.is_none() {
            return Err(MetaError::InvalidBucketState);
        }
        if intent
            .retention
            .is_some_and(|retention| retention.retain_until <= now)
        {
            return Err(MetaError::InvalidObjectLockState);
        }
        let retention = match (intent.retention, resolve_default) {
            (Some(retention), _) => Some(retention),
            (None, true) => config
                .and_then(|config| config.default_retention)
                .map(|default| {
                    default
                        .retain_until(now)
                        .map(|retain_until| ObjectRetention {
                            mode: default.mode,
                            retain_until,
                        })
                        .map_err(|_| MetaError::InvalidObjectLockState)
                })
                .transpose()?,
            (None, false) => None,
        };
        Ok(ObjectLockState {
            retention,
            legal_hold: intent.legal_hold.unwrap_or(false),
        })
    }

    fn validate_initial_state(
        &self,
        row: &ObjectVersionRow,
        initial: &crate::meta::InitialObjectState,
    ) -> Result<ObjectLockState, MetaError> {
        // A malformed/disabled Object Lock row fails every object creation closed, including a
        // delete marker. The strict read must happen even when no explicit intent was supplied.
        let _ = self.strict_object_lock_configuration(&row.bucket)?;
        if row.is_delete_marker {
            return Ok(ObjectLockState::default());
        }
        self.validate_explicit_lock_intent(&row.bucket, initial.lock_intent, row.created_at, true)
    }

    fn ensure_version_replacement_unprotected(
        &self,
        row: &ObjectVersionRow,
    ) -> Result<(), MetaError> {
        let key = Self::version_key(row);
        let lock = self.strict_lock_state(&key)?;
        if self.versions.contains_key(&key) && lock.is_protected(row.created_at) {
            return Err(MetaError::ObjectProtected);
        }
        Ok(())
    }

    fn replace_initial_state(
        &mut self,
        key: VKey,
        tags: Vec<(String, String)>,
        lock: ObjectLockState,
    ) {
        if tags.is_empty() {
            self.tags.remove(&key);
        } else {
            self.tags.insert(key.clone(), tags);
        }
        self.replace_lock_state(key, lock);
    }

    fn replace_lock_state(&mut self, key: VKey, lock: ObjectLockState) {
        self.invalid_lock_rows.remove(&key);
        if lock == ObjectLockState::default() {
            self.locks.remove(&key);
        } else {
            self.locks.insert(key, lock);
        }
    }

    fn retention_change_is_weakening(
        current: ObjectRetention,
        replacement: Option<ObjectRetention>,
    ) -> bool {
        let Some(replacement) = replacement else {
            return true;
        };
        replacement.retain_until < current.retain_until
            || (current.mode == ObjectLockMode::Compliance
                && replacement.mode != ObjectLockMode::Compliance)
    }

    fn validate_outbox_inserts(&self, entries: &[OutboxEntry]) -> Result<(), MetaError> {
        let mut ids = HashSet::with_capacity(entries.len());
        for entry in entries {
            if self.outbox.iter().any(|existing| existing.id == entry.id)
                || !ids.insert(entry.id.as_str())
            {
                // Object commits use plain INSERT (unlike the explicitly idempotent
                // EnqueueReplication mutation), so a duplicate id is a late savepoint conflict in
                // both SQL engines. Pre-validating under this double's one atomic mutex produces
                // the same all-or-nothing observable result.
                return Err(MetaError::Conflict);
            }
        }
        Ok(())
    }

    fn validate_initial_tags(tags: &[(String, String)]) -> Result<(), MetaError> {
        let mut keys = HashSet::with_capacity(tags.len());
        if tags.iter().all(|(key, _)| keys.insert(key.as_str())) {
            Ok(())
        } else {
            // The SQL table's version/tag-key primary key rejects this after the object upsert;
            // the enclosing savepoint then rolls the complete object commit back.
            Err(MetaError::Conflict)
        }
    }

    fn latest(&self, bucket: &str, key: &str) -> Option<&ObjectVersionRow> {
        self.versions
            .values()
            .filter(|r| r.bucket.as_str() == bucket && r.key.as_str() == key && r.is_latest)
            .max_by(|a, b| a.version_id.as_str().cmp(b.version_id.as_str()))
    }

    fn demote_all(&mut self, bucket: &str, key: &str) {
        let mut demoted = false;
        for r in self.versions.values_mut() {
            if r.bucket.as_str() == bucket && r.key.as_str() == key && r.is_latest {
                r.is_latest = false;
                demoted = true;
            }
        }
        if demoted && let Some(bucket_row) = self.buckets.get(bucket) {
            for ((incarnation, version, _), receipt) in &mut self.archive_receipts {
                if *incarnation == bucket_row.incarnation_id
                    && version.0 == bucket
                    && version.1 == key
                {
                    receipt.is_latest = false;
                }
            }
        }
    }

    fn check_precondition(
        &self,
        bucket: &str,
        key: &str,
        pc: &Precondition,
    ) -> Result<(), MetaError> {
        if pc.is_unconditional() {
            return Ok(());
        }
        let current = self.latest(bucket, key).filter(|r| !r.is_delete_marker);
        if let Some(want) = &pc.if_match {
            match current {
                Some(r) if r.etag == *want => {}
                _ => return Err(MetaError::PreconditionFailed),
            }
        }
        if let Some(inm) = &pc.if_none_match {
            match inm {
                IfNoneMatch::Any => {
                    if current.is_some() {
                        return Err(MetaError::PreconditionFailed);
                    }
                }
                IfNoneMatch::ETag(e) => {
                    if let Some(r) = current
                        && r.etag == *e
                    {
                        return Err(MetaError::PreconditionFailed);
                    }
                }
            }
        }
        Ok(())
    }

    fn upsert_version(&mut self, row: &ObjectVersionRow) -> Result<Option<StoragePath>, MetaError> {
        let vk: VKey = (
            row.bucket.as_str().to_owned(),
            row.key.as_str().to_owned(),
            row.version_id.as_str().to_owned(),
        );
        let superseded = self.versions.get(&vk).and_then(|r| r.storage_path.clone());
        if let Some(path) = &superseded {
            storage::enqueue_object(self, &row.bucket, path)?;
        }
        self.forget_archive_version(&vk);
        // A replica carries the source's (uuidv7-ordered) version id, which may be older than a
        // version already here; it is latest only if its id is the max for the key (mirrors the SQL
        // store's replica-scoped ordering). A normal write keeps last-write-is-latest.
        let becomes_latest = if !row.is_latest {
            // Explicit historical insertion (sidecar rebuild of a missing older version) must not
            // demote the existing current version. Live writers always pass `is_latest: true`.
            false
        } else if row.replication_status == Some(crate::meta::ReplicationStatus::Replica) {
            let max_other = self
                .versions
                .keys()
                .filter(|(b, k, v)| {
                    b == row.bucket.as_str()
                        && k == row.key.as_str()
                        && v.as_str() != row.version_id.as_str()
                })
                .map(|(_, _, v)| v.as_str())
                .max();
            max_other.is_none_or(|m| row.version_id.as_str() >= m)
        } else {
            true
        };
        if becomes_latest {
            self.demote_all(row.bucket.as_str(), row.key.as_str());
        }
        let mut stored = row.clone();
        stored.is_latest = becomes_latest;
        self.versions.insert(vk, stored);
        Ok(superseded)
    }

    fn multipart_staged_for_bucket(&self, bucket: &str) -> u64 {
        let part_bytes: u64 = self
            .parts
            .iter()
            .filter_map(|((upload, _), part)| {
                self.multipart
                    .get(upload)
                    .filter(|session| session.bucket.as_str() == bucket)
                    .map(|_| part.size)
            })
            .sum();
        let reservation_bytes: u64 = self
            .multipart_reservations
            .values()
            .filter_map(|reservation| {
                self.multipart
                    .get(reservation.upload_id.as_str())
                    .filter(|session| session.bucket.as_str() == bucket)
                    .map(|_| reservation.reserved_bytes)
            })
            .sum();
        let cleanup_bytes: u64 = self
            .multipart_cleanups
            .values()
            .filter(|cleanup| cleanup.bucket.as_str() == bucket)
            .map(|cleanup| cleanup.bytes)
            .sum();
        part_bytes
            .saturating_add(reservation_bytes)
            .saturating_add(cleanup_bytes)
    }

    fn multipart_staged_for_principal(&self, principal: &str) -> u64 {
        let part_bytes: u64 = self
            .parts
            .iter()
            .filter_map(|((upload, _), part)| {
                self.multipart
                    .get(upload)
                    .filter(|session| session.initiated_by.0 == principal)
                    .map(|_| part.size)
            })
            .sum();
        let reservation_bytes: u64 = self
            .multipart_reservations
            .values()
            .filter_map(|reservation| {
                self.multipart
                    .get(reservation.upload_id.as_str())
                    .filter(|session| session.initiated_by.0 == principal)
                    .map(|_| reservation.reserved_bytes)
            })
            .sum();
        let cleanup_bytes: u64 = self
            .multipart_cleanups
            .values()
            .filter(|cleanup| cleanup.principal_id.0 == principal)
            .map(|cleanup| cleanup.bytes)
            .sum();
        part_bytes
            .saturating_add(reservation_bytes)
            .saturating_add(cleanup_bytes)
    }

    fn retire_multipart(&mut self, upload_id: &UploadId) -> Result<(), MetaError> {
        let session = self
            .multipart
            .get(upload_id.as_str())
            .cloned()
            .ok_or(MetaError::MultipartNotActive)?;
        storage::retire_multipart(self, &session)?;
        self.multipart.remove(upload_id.as_str());
        self.multipart_claims.remove(upload_id.as_str());
        self.parts
            .retain(|(upload, _), _| upload != upload_id.as_str());
        self.multipart_reservations
            .retain(|_, reservation| reservation.upload_id != *upload_id);
        Ok(())
    }
}

/// An in-memory metadata store.
#[derive(Default)]
pub struct InMemoryMetadataStore {
    state: Mutex<State>,
    fail_user_policy_reads: AtomicBool,
    fail_replication_config_reads: AtomicBool,
    hang_next_claim_ack: AtomicBool,
    hang_next_replication_done_ack: AtomicBool,
    replication_done_ack_hanging: AtomicBool,
    fail_next_replication_renew: AtomicBool,
    fail_next_complete_ack: AtomicBool,
    hang_next_replication_config_read: AtomicBool,
    replication_config_read_hanging: AtomicBool,
    fail_next_object_put_ack: AtomicBool,
    /// Test-only fault injection for ordinary object publication folds: key (or `*` for any key)
    /// to remaining failures returning `MetaError::OutOfSpace`.
    fail_publish_object_writes: Mutex<HashMap<String, u32>>,
    hang_next_publish_object_ack: AtomicBool,
    publish_object_ack_hanging: AtomicBool,
    hang_next_object_put_ack: AtomicBool,
    object_put_ack_hanging: AtomicBool,
    fail_next_part_record_ack: AtomicBool,
    hang_next_part_record_ack: AtomicBool,
    part_record_ack_hanging: AtomicBool,
    fail_next_storage_admission_ack: AtomicBool,
    reject_next_storage_admission_out_of_space: AtomicBool,
    hang_next_storage_admission_ack: AtomicBool,
    storage_admission_ack_hanging: AtomicBool,
    hang_next_publish_object_write: AtomicBool,
    publish_object_write_hanging: AtomicBool,
    publish_object_write_release: AtomicBool,
    publish_object_write_waker: Mutex<Option<std::task::Waker>>,
    hang_next_multipart_claim_admit: AtomicBool,
    multipart_claim_admit_hanging: AtomicBool,
    multipart_claim_admit_release: AtomicBool,
    multipart_claim_admit_waker: Mutex<Option<std::task::Waker>>,
    hang_next_import_cancel: AtomicBool,
    import_cancel_hanging: AtomicBool,
    import_cancel_release: AtomicBool,
    import_cancel_waker: Mutex<Option<std::task::Waker>>,
    get_multipart_calls: AtomicU64,
    webhook_batch_submits: AtomicU64,
    activity_submits: AtomicU64,
    /// PERF-16 observability: owned vs shared submissions and the shared pointer addresses seen,
    /// so tests can prove the overlay fold and wrappers use `submit_shared` and reuse one `Arc`.
    owned_submit_calls: AtomicU64,
    shared_submit_calls: AtomicU64,
    shared_submit_ptrs: Mutex<Vec<usize>>,
    hang_next_bucket_config_cas: AtomicBool,
    bucket_config_cas_hanging: AtomicBool,
    bucket_config_cas_release: AtomicBool,
    bucket_config_cas_waker: Mutex<Option<std::task::Waker>>,
    hang_next_user_rotate: AtomicBool,
    user_rotate_hanging: AtomicBool,
    user_rotate_release: AtomicBool,
    user_rotate_waker: Mutex<Option<std::task::Waker>>,
}

impl std::fmt::Debug for InMemoryMetadataStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InMemoryMetadataStore")
            .finish_non_exhaustive()
    }
}

impl InMemoryMetadataStore {
    /// A fresh empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of owned [`MetadataStore::submit`] calls received by this double.
    #[must_use]
    pub fn owned_submit_calls(&self) -> u64 {
        self.owned_submit_calls.load(Ordering::Acquire)
    }

    /// Number of shared [`MetadataStore::submit_shared`] calls received by this double.
    #[must_use]
    pub fn shared_submit_calls(&self) -> u64 {
        self.shared_submit_calls.load(Ordering::Acquire)
    }

    /// Pointer addresses of the `Arc<Mutation>` arguments received by `submit_shared`, in call
    /// order. A retry path that clones only the `Arc` repeats the same address.
    #[must_use]
    pub fn shared_submit_ptrs(&self) -> Vec<usize> {
        self.shared_submit_ptrs.lock().unwrap().clone()
    }

    /// Apply one mutation by reference against a transactional clone of the state, then inject any
    /// configured acknowledgement faults. Both owned and shared submissions use this path, so the
    /// double never deep-clones the mutation itself.
    async fn submit_impl(&self, mutation: &Mutation) -> Result<MutationOutcome, MetaError> {
        if let Mutation::PublishObjectWrite { operation, .. } = mutation
            && let Mutation::PutObjectVersion { row, .. } = operation.as_ref()
        {
            let mut failures = self.fail_publish_object_writes.lock().unwrap();
            let mut fail = false;
            if let Some(remaining) = failures.get_mut(row.key.as_str()) {
                if *remaining > 0 {
                    *remaining -= 1;
                    fail = true;
                }
            } else if let Some(remaining) = failures.get_mut("*")
                && *remaining > 0
            {
                *remaining -= 1;
                fail = true;
            }
            if fail {
                return Err(MetaError::OutOfSpace);
            }
        }
        if matches!(mutation, Mutation::EnqueueWebhooks(_)) {
            self.webhook_batch_submits.fetch_add(1, Ordering::AcqRel);
        }
        if matches!(mutation, Mutation::RecordActivity(_)) {
            self.activity_submits.fetch_add(1, Ordering::AcqRel);
        }
        if matches!(
            mutation,
            Mutation::Storage {
                operation: crate::storage::StorageMutation::Reserve { .. },
                ..
            } | Mutation::PublishObjectWrite { .. }
        ) && self
            .reject_next_storage_admission_out_of_space
            .swap(false, Ordering::AcqRel)
        {
            return Err(MetaError::OutOfSpace);
        }
        if matches!(
            mutation,
            Mutation::AdmitStorageWrite { operation, .. }
                if matches!(operation.as_ref(), Mutation::ClaimMultipart { .. })
        ) && self
            .hang_next_multipart_claim_admit
            .swap(false, Ordering::AcqRel)
        {
            self.multipart_claim_admit_hanging
                .store(true, Ordering::Release);
            futures_util::future::poll_fn(|cx| {
                if self.multipart_claim_admit_release.load(Ordering::Acquire) {
                    return std::task::Poll::Ready(());
                }
                *self.multipart_claim_admit_waker.lock().unwrap() = Some(cx.waker().clone());
                if self.multipart_claim_admit_release.load(Ordering::Acquire) {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            })
            .await;
        }
        if matches!(mutation, Mutation::RotateUserCredentials { .. })
            && self.hang_next_user_rotate.swap(false, Ordering::AcqRel)
        {
            self.user_rotate_hanging.store(true, Ordering::Release);
            futures_util::future::poll_fn(|cx| {
                if self.user_rotate_release.load(Ordering::Acquire) {
                    return std::task::Poll::Ready(());
                }
                *self.user_rotate_waker.lock().unwrap() = Some(cx.waker().clone());
                if self.user_rotate_release.load(Ordering::Acquire) {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            })
            .await;
        }
        if matches!(mutation, Mutation::SetBucketConfigCas { .. })
            && self
                .hang_next_bucket_config_cas
                .swap(false, Ordering::AcqRel)
        {
            self.bucket_config_cas_hanging
                .store(true, Ordering::Release);
            futures_util::future::poll_fn(|cx| {
                if self.bucket_config_cas_release.load(Ordering::Acquire) {
                    return std::task::Poll::Ready(());
                }
                *self.bucket_config_cas_waker.lock().unwrap() = Some(cx.waker().clone());
                if self.bucket_config_cas_release.load(Ordering::Acquire) {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            })
            .await;
        }
        if matches!(
            mutation,
            Mutation::SetImportJobState {
                state: ImportState::Cancelled,
                ..
            }
        ) && self.hang_next_import_cancel.swap(false, Ordering::AcqRel)
        {
            self.import_cancel_hanging.store(true, Ordering::Release);
            futures_util::future::poll_fn(|cx| {
                if self.import_cancel_release.load(Ordering::Acquire) {
                    return std::task::Poll::Ready(());
                }
                *self.import_cancel_waker.lock().unwrap() = Some(cx.waker().clone());
                if self.import_cancel_release.load(Ordering::Acquire) {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            })
            .await;
        }
        if matches!(mutation, Mutation::PublishObjectWrite { .. })
            && self
                .hang_next_publish_object_write
                .swap(false, Ordering::AcqRel)
        {
            self.publish_object_write_hanging
                .store(true, Ordering::Release);
            futures_util::future::poll_fn(|cx| {
                if self.publish_object_write_release.load(Ordering::Acquire) {
                    return std::task::Poll::Ready(());
                }
                *self.publish_object_write_waker.lock().unwrap() = Some(cx.waker().clone());
                if self.publish_object_write_release.load(Ordering::Acquire) {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            })
            .await;
        }
        if matches!(mutation, Mutation::RenewReplicationClaim { .. })
            && self
                .fail_next_replication_renew
                .swap(false, Ordering::AcqRel)
        {
            return Err(MetaError::Engine(
                "injected replication renewal failure".to_owned(),
            ));
        }
        if matches!(mutation, Mutation::MarkReplicationDone { .. })
            && self
                .hang_next_replication_done_ack
                .swap(false, Ordering::AcqRel)
        {
            // Re-enter with the injection disarmed, then hang outside the state mutex.
            let outcome = Box::pin(self.submit_impl(mutation)).await?;
            if matches!(
                outcome,
                MutationOutcome::ReplicationClaimUpdated { applied: true }
            ) {
                self.replication_done_ack_hanging
                    .store(true, Ordering::Release);
                return std::future::pending().await;
            }
            return Ok(outcome);
        }
        let is_publish_object_put = matches!(
            mutation,
            Mutation::PublishObjectWrite { operation, .. }
                if matches!(operation.as_ref(), Mutation::PutObjectVersion { .. })
        );
        let outcome = {
            let mut committed = self.state.lock().unwrap();
            let mut transaction = committed.clone();
            let outcome = State::apply(&mut transaction, mutation)?;
            *committed = transaction;
            outcome
        };
        if matches!(
            &outcome,
            MutationOutcome::StorageAdmission(crate::storage::StorageAdmission::Granted(_))
                | MutationOutcome::StorageMultipartClaim {
                    admission: crate::storage::StorageAdmission::Granted(_),
                    ..
                }
        ) {
            let fail = self
                .fail_next_storage_admission_ack
                .swap(false, Ordering::AcqRel);
            if self
                .hang_next_storage_admission_ack
                .swap(false, Ordering::AcqRel)
            {
                self.storage_admission_ack_hanging
                    .store(true, Ordering::Release);
                return std::future::pending().await;
            }
            if fail {
                return Err(MetaError::Engine(
                    "storage admission acknowledgement lost".into(),
                ));
            }
        }
        // Fault injection follows the entire savepoint, including physical intent/debt changes.
        if matches!(&outcome, MutationOutcome::Put { .. }) {
            if self.hang_next_object_put_ack.swap(false, Ordering::AcqRel) {
                self.object_put_ack_hanging.store(true, Ordering::Release);
                return std::future::pending().await;
            }
            if self.fail_next_object_put_ack.swap(false, Ordering::AcqRel) {
                return Err(MetaError::Engine("object put acknowledgement lost".into()));
            }
        }
        if is_publish_object_put
            && self
                .hang_next_publish_object_ack
                .swap(false, Ordering::AcqRel)
        {
            self.publish_object_ack_hanging
                .store(true, Ordering::Release);
            return std::future::pending().await;
        }
        if matches!(
            &outcome,
            MutationOutcome::MultipartTerminal(MultipartTerminalOutcome::Completed { .. })
        ) && self.fail_next_complete_ack.swap(false, Ordering::AcqRel)
        {
            return Err(MetaError::Engine(
                "multipart completion acknowledgement lost".into(),
            ));
        }
        if matches!(&outcome, MutationOutcome::PartRecorded { .. }) {
            let fail = self.fail_next_part_record_ack.swap(false, Ordering::AcqRel);
            if self.hang_next_part_record_ack.swap(false, Ordering::AcqRel) {
                self.part_record_ack_hanging.store(true, Ordering::Release);
                return std::future::pending().await;
            }
            if fail {
                return Err(MetaError::Engine(
                    "multipart part acknowledgement lost".into(),
                ));
            }
        }
        if matches!(
            &outcome,
            MutationOutcome::MultipartClaim(ClaimOutcome::Claimed(_))
                | MutationOutcome::StorageMultipartClaim {
                    claim: ClaimOutcome::Claimed(_),
                    ..
                }
        ) && self.hang_next_claim_ack.swap(false, Ordering::AcqRel)
        {
            return std::future::pending().await;
        }
        Ok(outcome)
    }

    /// Fail the next `count` ordinary object publication folds for `key` (or every key when `key`
    /// is `"*"`) with `MetaError::OutOfSpace`, without applying them.
    pub fn fail_publish_object_writes_for_key(&self, key: &str, count: u32) {
        self.fail_publish_object_writes
            .lock()
            .unwrap()
            .insert(key.to_owned(), count);
    }

    /// Apply the next publish outcome, then suspend its acknowledgement until the waiting task is
    /// dropped (used to fill the bounded overlay fold queue deterministically).
    pub fn hang_next_publish_object_ack(&self) {
        self.publish_object_ack_hanging
            .store(false, Ordering::Release);
        self.hang_next_publish_object_ack
            .store(true, Ordering::Release);
    }

    /// Whether a publish acknowledgement is suspended at the injected barrier.
    #[must_use]
    pub fn publish_object_ack_is_hanging(&self) -> bool {
        self.publish_object_ack_hanging.load(Ordering::Acquire)
    }

    /// Commit the next physical admission, then lose its acknowledgement before a caller can
    /// obtain a creation permit. The retained consumer must resolve its persisted exact plan.
    pub fn fail_next_storage_admission_ack(&self) {
        self.fail_next_storage_admission_ack
            .store(true, Ordering::Release);
    }

    /// Reject the next ordinary physical-write admission or publication before applying its
    /// transaction, as a full metadata filesystem can do.
    pub fn reject_next_storage_admission_out_of_space(&self) {
        self.reject_next_storage_admission_out_of_space
            .store(true, Ordering::Release);
    }

    /// Commit the next admission and hold its acknowledgement until the waiting task is dropped.
    pub fn hang_next_storage_admission_ack(&self) {
        self.storage_admission_ack_hanging
            .store(false, Ordering::Release);
        self.hang_next_storage_admission_ack
            .store(true, Ordering::Release);
    }

    /// Whether the admission has committed and reached the injected acknowledgement barrier.
    #[must_use]
    pub fn storage_admission_ack_is_hanging(&self) -> bool {
        self.storage_admission_ack_hanging.load(Ordering::Acquire)
    }

    /// Hold the next ordinary object publication before it is applied, leaving the acknowledged
    /// write visible only through the protocol overlay until [`Self::release_publish_object_write`].
    pub fn hang_next_publish_object_write(&self) {
        self.publish_object_write_hanging
            .store(false, Ordering::Release);
        self.publish_object_write_release
            .store(false, Ordering::Release);
        self.hang_next_publish_object_write
            .store(true, Ordering::Release);
    }

    /// Whether the injected publication reached the pre-apply barrier.
    #[must_use]
    pub fn publish_object_write_is_hanging(&self) -> bool {
        self.publish_object_write_hanging.load(Ordering::Acquire)
    }

    /// Release a publication held by [`Self::hang_next_publish_object_write`].
    pub fn release_publish_object_write(&self) {
        self.publish_object_write_release
            .store(true, Ordering::Release);
        if let Some(waker) = self.publish_object_write_waker.lock().unwrap().take() {
            waker.wake();
        }
    }

    /// Hold the next multipart completion claim admission before it is applied, so a test can
    /// interleave an authoritative part replacement and cleanup between the pre-claim snapshot
    /// and the claim itself.
    pub fn hang_next_multipart_claim_admit(&self) {
        self.multipart_claim_admit_hanging
            .store(false, Ordering::Release);
        self.multipart_claim_admit_release
            .store(false, Ordering::Release);
        self.hang_next_multipart_claim_admit
            .store(true, Ordering::Release);
    }

    /// Whether the injected multipart claim reached the pre-apply barrier.
    #[must_use]
    pub fn multipart_claim_admit_is_hanging(&self) -> bool {
        self.multipart_claim_admit_hanging.load(Ordering::Acquire)
    }

    /// Release a multipart claim held by [`Self::hang_next_multipart_claim_admit`].
    pub fn release_multipart_claim_admit(&self) {
        self.multipart_claim_admit_release
            .store(true, Ordering::Release);
        if let Some(waker) = self.multipart_claim_admit_waker.lock().unwrap().take() {
            waker.wake();
        }
    }

    /// Hold the next bucket-config CAS before it is applied, to interleave a concurrent edit or
    /// key rewrap between the control plane's read and CAS.
    pub fn hang_next_bucket_config_cas(&self) {
        self.bucket_config_cas_hanging
            .store(false, Ordering::Release);
        self.bucket_config_cas_release
            .store(false, Ordering::Release);
        self.hang_next_bucket_config_cas
            .store(true, Ordering::Release);
    }

    /// Whether the injected bucket-config CAS reached the pre-apply barrier.
    #[must_use]
    pub fn bucket_config_cas_is_hanging(&self) -> bool {
        self.bucket_config_cas_hanging.load(Ordering::Acquire)
    }

    /// Release a bucket-config CAS held by [`Self::hang_next_bucket_config_cas`].
    pub fn release_bucket_config_cas(&self) {
        self.bucket_config_cas_release
            .store(true, Ordering::Release);
        if let Some(waker) = self.bucket_config_cas_waker.lock().unwrap().take() {
            waker.wake();
        }
    }

    /// Hold the next `RotateUserCredentials` before it is applied, to interleave a concurrent
    /// deactivation or second rotation after the control plane's read.
    pub fn hang_next_user_rotate(&self) {
        self.user_rotate_hanging.store(false, Ordering::Release);
        self.user_rotate_release.store(false, Ordering::Release);
        self.hang_next_user_rotate.store(true, Ordering::Release);
    }

    /// Whether the injected credential rotation reached the pre-apply barrier.
    #[must_use]
    pub fn user_rotate_is_hanging(&self) -> bool {
        self.user_rotate_hanging.load(Ordering::Acquire)
    }

    /// Release a credential rotation held by [`Self::hang_next_user_rotate`].
    pub fn release_user_rotate(&self) {
        self.user_rotate_release.store(true, Ordering::Release);
        if let Some(waker) = self.user_rotate_waker.lock().unwrap().take() {
            waker.wake();
        }
    }

    /// Number of matrix-session lookups observed by this double (request-path test seam).
    #[must_use]
    pub fn multipart_session_reads(&self) -> u64 {
        self.get_multipart_calls.load(Ordering::Acquire)
    }

    /// Number of standalone `EnqueueWebhooks` mutations submitted (co-committed webhooks do not
    /// increment this).
    #[must_use]
    pub fn webhook_batch_submits(&self) -> u64 {
        self.webhook_batch_submits.load(Ordering::Acquire)
    }

    /// Number of standalone `RecordActivity` mutations submitted.
    #[must_use]
    pub fn activity_submits(&self) -> u64 {
        self.activity_submits.load(Ordering::Acquire)
    }

    /// Hold the next import-cancel state transition before it is applied, to interleave a
    /// concurrent claim between the control plane's read and CAS.
    pub fn hang_next_import_cancel(&self) {
        self.import_cancel_hanging.store(false, Ordering::Release);
        self.import_cancel_release.store(false, Ordering::Release);
        self.hang_next_import_cancel.store(true, Ordering::Release);
    }

    /// Whether the injected import cancel reached the pre-apply barrier.
    #[must_use]
    pub fn import_cancel_is_hanging(&self) -> bool {
        self.import_cancel_hanging.load(Ordering::Acquire)
    }

    /// Release an import cancel held by [`Self::hang_next_import_cancel`].
    pub fn release_import_cancel(&self) {
        self.import_cancel_release.store(true, Ordering::Release);
        if let Some(waker) = self.import_cancel_waker.lock().unwrap().take() {
            waker.wake();
        }
    }

    /// Apply the next replication completion, then withhold its writer acknowledgement.
    pub fn hang_next_replication_done_ack(&self) {
        self.replication_done_ack_hanging
            .store(false, Ordering::Release);
        self.hang_next_replication_done_ack
            .store(true, Ordering::Release);
    }

    /// Whether the committed replication completion is waiting for its lost acknowledgement.
    #[must_use]
    pub fn replication_done_ack_is_hanging(&self) -> bool {
        self.replication_done_ack_hanging.load(Ordering::Acquire)
    }

    /// Fail the next replication renewal before applying it.
    pub fn fail_next_replication_renew(&self) {
        self.fail_next_replication_renew
            .store(true, Ordering::Release);
    }

    /// Apply the next successful multipart claim, then leave its submit future pending forever.
    ///
    /// Downstream cancellation tests use this to model a durable writer commit whose
    /// acknowledgement is lost without coupling the trait spine to an async runtime.
    pub fn hang_next_multipart_claim_ack(&self) {
        self.hang_next_claim_ack.store(true, Ordering::Release);
    }

    /// Apply the next successful multipart completion, then return an acknowledgement error.
    ///
    /// This exercises callers that receive a concrete `Err` even though the terminal metadata
    /// transaction committed.
    pub fn fail_next_multipart_complete_ack(&self) {
        self.fail_next_complete_ack.store(true, Ordering::Release);
    }

    /// Simulate a metadata read outage for replication intent resolution.
    pub fn set_replication_config_reads_failing(&self, failing: bool) {
        self.fail_replication_config_reads
            .store(failing, Ordering::Release);
    }

    /// Leave the next replication-config read pending forever.
    ///
    /// Protocol cancellation tests arm this after staging so dropping the request exercises the
    /// ordinary object-write guard before metadata submission.
    pub fn hang_next_replication_config_read(&self) {
        self.replication_config_read_hanging
            .store(false, Ordering::Release);
        self.hang_next_replication_config_read
            .store(true, Ordering::Release);
    }

    /// Whether the injected replication-config read has reached its permanent pending point.
    #[must_use]
    pub fn replication_config_read_is_hanging(&self) -> bool {
        self.replication_config_read_hanging.load(Ordering::Acquire)
    }

    /// Apply the next successful object-version put, then return an acknowledgement error.
    ///
    /// Models a durable COMMIT whose response was lost so the protocol must resolve the exact row
    /// and preserve its live blob rather than eagerly unlinking it.
    pub fn fail_next_object_put_ack(&self) {
        self.fail_next_object_put_ack.store(true, Ordering::Release);
    }

    /// Apply the next successful object-version put, then leave its acknowledgement pending
    /// forever. Used to hold an overlay fold in flight while proving unrelated keys do not wait
    /// on the global overlay drain (PERF-05).
    pub fn hang_next_object_put_ack(&self) {
        self.object_put_ack_hanging.store(false, Ordering::Release);
        self.hang_next_object_put_ack.store(true, Ordering::Release);
    }

    /// Whether the injected object-put acknowledgement reached its permanent pending point.
    #[must_use]
    pub fn object_put_ack_is_hanging(&self) -> bool {
        self.object_put_ack_hanging.load(Ordering::Acquire)
    }

    /// Apply the next successful part record, then return an acknowledgement error.
    pub fn fail_next_part_record_ack(&self) {
        self.fail_next_part_record_ack
            .store(true, Ordering::Release);
    }

    /// Apply the next successful part record, then leave its acknowledgement pending forever.
    pub fn hang_next_part_record_ack(&self) {
        self.part_record_ack_hanging.store(false, Ordering::Release);
        self.hang_next_part_record_ack
            .store(true, Ordering::Release);
    }

    /// Whether the injected part-record acknowledgement reached its permanent pending point.
    #[must_use]
    pub fn part_record_ack_is_hanging(&self) -> bool {
        self.part_record_ack_hanging.load(Ordering::Acquire)
    }

    /// Mark one Object Lock side row structurally corrupt.
    ///
    /// The in-memory representation is otherwise fully typed, while real databases may contain a
    /// legacy partial/unknown-mode row. Tests use this seam to require reads and writer mutations to
    /// fail closed exactly like the SQL backends.
    pub fn corrupt_object_lock_row(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) {
        self.state.lock().unwrap().invalid_lock_rows.insert((
            bucket.as_str().to_owned(),
            key.as_str().to_owned(),
            version.as_str().to_owned(),
        ));
    }

    /// Install a raw Object Lock configuration document, bypassing the normal writer guard.
    ///
    /// This models a legacy/corrupt database row so fail-closed and specialized-repair behavior can
    /// be tested without weakening [`Mutation::SetBucketConfig`].
    pub fn install_raw_object_lock_configuration(&self, bucket: &BucketName, document: String) {
        self.state.lock().unwrap().config.insert(
            (bucket.as_str().to_owned(), ConfigAspect::ObjectLock),
            ConfigDoc(document),
        );
    }

    /// Make only [`MetadataStore::get_user_policy`] return an engine error. This narrow fault
    /// injection seam lets authentication/STS tests prove that a credential lookup may succeed
    /// while the subsequent identity-policy read fails, without making the whole metadata double
    /// unavailable.
    pub fn set_fail_user_policy_reads(&self, fail: bool) {
        self.fail_user_policy_reads.store(fail, Ordering::Release);
    }

    /// Snapshot the set of live storage paths and upload sessions, for building a
    /// [`SetReconcileOracle`].
    #[must_use]
    pub fn live_set(&self) -> (HashSet<String>, HashSet<String>, HashSet<String>) {
        let st = self.state.lock().unwrap();
        let paths = st
            .versions
            .values()
            .filter_map(|r| r.storage_path.as_ref().map(|p| p.as_str().to_owned()))
            .collect();
        let uploads = st.multipart.keys().cloned().collect();
        let multipart_paths = st
            .parts
            .values()
            .map(|part| part.storage_path.as_str().to_owned())
            .collect();
        (paths, uploads, multipart_paths)
    }

    /// Build an oracle reflecting the current live set.
    #[must_use]
    pub fn oracle(&self) -> SetReconcileOracle {
        let (paths, uploads, multipart_paths) = self.live_set();
        SetReconcileOracle {
            live_paths: paths,
            live_uploads: uploads,
            live_multipart_paths: multipart_paths,
        }
    }
}

fn key_after(q: &ListQuery) -> Option<&str> {
    q.cursor.as_deref().or(q.start_after.as_deref())
}

fn summarize(r: &ObjectVersionRow) -> ObjectSummary {
    ObjectSummary {
        row_id: r.id.clone(),
        key: r.key.clone(),
        version_id: r.version_id.clone(),
        is_latest: r.is_latest,
        is_delete_marker: r.is_delete_marker,
        etag: r.etag.clone(),
        size: r.size_logical,
        last_modified: r.updated_at,
        expire_at: r.expire_at,
        storage_class: r.storage_class,
        owner_id: r.owner_id.clone(),
    }
}

/// Page a set of rows (already filtered) honouring prefix, delimiter, cursor, and limit.
fn page_rows(
    rows: Vec<&ObjectVersionRow>,
    q: &ListQuery,
    version_listing: bool,
) -> ListPage<ObjectSummary> {
    let prefix = q.prefix.clone().unwrap_or_default();
    let after = key_after(q).map(str::to_owned);
    // A version-id marker (paired with the cursor key) resumes strictly after `(key, marker)`
    // within that key. Versions sort `version_id DESC`, so entries already returned for the marker
    // key have `version_id >= marker`; we exclude exactly those, plus all rows at-or-before the key.
    // Only a version listing has one — the SQL engines null it for `latest_only`, and the
    // current-object path has no per-version resume; keeping it gated here keeps the two in step.
    let vid_marker: Option<(String, String)> = if version_listing {
        q.version_id_marker
            .as_deref()
            .zip(q.cursor.as_deref())
            .map(|(vid, key)| (key.to_owned(), vid.to_owned()))
    } else {
        None
    };
    // An exclusive marker that names a rolled-up CommonPrefix excludes that WHOLE group, not just
    // the marker string: the group was already returned in full, so resuming inside it would
    // re-emit it forever. The marker names a group exactly when it equals the CommonPrefix its own
    // key would roll up to — which keeps a real key that merely ends in the delimiter an ordinary
    // key marker. Mirrors `seek_after` in cairn-meta/cairn-meta-async; the three engines MUST agree
    // on marker semantics or a protocol test passes against this double while production differs.
    // Derived from `start_after` ALONE, never the cursor: both SQL engines gate the group skip on
    // the exclusive channel only, leaving `cursor` on the plain inclusive seek. Reading it from
    // `after` (cursor OR start_after) would make a PAIRED `key-marker`/`version-id-marker` naming a
    // group — or a v2 token whose cursor is exactly a group prefix — filter that whole group away
    // here while production returns it.
    let after_group: Option<String> = q.start_after.as_deref().and_then(|a| {
        let delim = q.delimiter.as_deref().filter(|d| !d.is_empty())?;
        let rest = a.strip_prefix(prefix.as_str())?;
        let idx = rest.find(delim)?;
        if format!("{}{}{}", prefix, &rest[..idx], delim) == a {
            Some(a.to_owned())
        } else {
            None
        }
    });
    let mut ordered: Vec<&ObjectVersionRow> = rows
        .into_iter()
        .filter(|r| r.key.as_str().starts_with(&prefix))
        .filter(|r| match &after_group {
            Some(g) => !r.key.as_str().starts_with(g.as_str()),
            None => true,
        })
        .filter(|r| {
            if version_listing {
                // Version listing keeps the interleaved exclusive-marker semantics: when a
                // version-id marker is in play, the marker key itself is not excluded by the key
                // cursor; its post-marker versions resume below.
                match (&after, &vid_marker) {
                    (Some(a), Some((mk, _))) => {
                        r.key.as_str() > a.as_str() || r.key.as_str() == mk.as_str()
                    }
                    (Some(a), None) => r.key.as_str() > a.as_str(),
                    (None, _) => true,
                }
            } else {
                // Current-object listing mirrors the SQL seek
                // `key >= max(cursor, successor(start_after))`: the v2 continuation `cursor` is an
                // INCLUSIVE lower bound (the first key not yet returned — our own value round-tripped),
                // while `start_after`/`marker` stays EXCLUSIVE. The old code conflated them into one
                // exclusive `after`, which skipped the very key an inclusive cursor names — so emit
                // (below) and consume had to BOTH be inclusive to agree with the SQL engines (#8).
                q.cursor.as_deref().is_none_or(|c| r.key.as_str() >= c)
                    && q.start_after.as_deref().is_none_or(|s| r.key.as_str() > s)
            }
        })
        .filter(|r| match &vid_marker {
            Some((mk, mv)) if r.key.as_str() == mk.as_str() => r.version_id.as_str() < mv.as_str(),
            _ => true,
        })
        .collect();
    ordered.sort_by(|a, b| {
        a.key
            .as_str()
            .cmp(b.key.as_str())
            .then_with(|| b.version_id.as_str().cmp(a.version_id.as_str()))
    });

    // Annotated rather than inferred: `T` would otherwise stay open until the return statement,
    // and the `page.items.last().map(..)` closure below needs the element type before then.
    let mut page: ListPage<ObjectSummary> = ListPage::default();
    let mut seen_cp: HashSet<String> = HashSet::new();
    let limit = q.limit.max(1) as usize;
    let mut last_key: Option<String> = None;

    // Index-based rather than `for r in ordered`: the non-version delimiter branch skips the whole
    // rolled-up group at once (like the SQL `prefix_upper_bound` re-seek), which needs to advance
    // over trailing rows the iterator would otherwise hand back one at a time.
    let mut idx = 0usize;
    while idx < ordered.len() {
        let r = ordered[idx];
        let count = page.items.len() + page.common_prefixes.len();
        if count >= limit {
            page.truncated = true;
            if version_listing {
                // Mirror the real stores: the resume marker names the last ENTRY returned. Keys and
                // CommonPrefixes interleave in one ascending sequence (a group sorts at the position
                // of its first member), so the greater of the two tails is the later-emitted one.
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
                    // A bare (unpaired) prefix marker: exclusive, and skips the whole group.
                    page.next_cursor = last_cp;
                } else if let Some((key, version)) = last_item {
                    page.next_cursor = Some(key);
                    page.next_version_id_marker = Some(version);
                } else {
                    page.next_cursor = last_key.clone();
                }
            } else {
                // Current-object listing resumes at the INCLUSIVE first key not yet returned, exactly
                // as the SQL engines do (`next_cursor = summary.key`, seeked with `key >= cursor`).
                // The delimiter branch below has already advanced `idx` PAST any rolled-up group, so
                // `r` is a real key outside every emitted CommonPrefix — never a member of a group
                // already returned. Emitting the last RETURNED key (exclusive, the old behaviour)
                // would, under a delimiter, land inside the last group and re-roll that prefix on the
                // next page (a duplicate CommonPrefix the SQL engines never produce — GitHub #8).
                page.next_cursor = Some(r.key.as_str().to_owned());
            }
            break;
        }
        // An empty delimiter is "no delimiter" (S3): guard against `"".find` matching at 0.
        if let Some(delim) = q.delimiter.as_deref().filter(|d| !d.is_empty()) {
            let rest = &r.key.as_str()[prefix.len()..];
            if let Some(pos) = rest.find(delim) {
                let cp = format!("{}{}{}", prefix, &rest[..pos], delim);
                if seen_cp.insert(cp.clone()) {
                    page.common_prefixes.push(cp.clone());
                    last_key = Some(r.key.as_str().to_owned());
                }
                if version_listing {
                    idx += 1;
                } else {
                    // Skip the WHOLE group, mirroring the SQL `seek = prefix_upper_bound(cp)`
                    // re-seek: the next iteration lands on the first key past the group, so the
                    // inclusive cursor computed above can never point back inside it.
                    idx += 1;
                    while idx < ordered.len() && ordered[idx].key.as_str().starts_with(cp.as_str())
                    {
                        idx += 1;
                    }
                }
                continue;
            }
        }
        page.items.push(summarize(r));
        last_key = Some(r.key.as_str().to_owned());
        idx += 1;
    }
    page
}

#[async_trait::async_trait]
impl MetadataStore for InMemoryMetadataStore {
    async fn storage_baseline_states(
        &self,
    ) -> Result<Vec<crate::storage_baseline::StorageBaselineState>, MetaError> {
        Ok(vec![storage::baseline_state(&self.state.lock().unwrap())])
    }
    async fn storage_baseline_pending(
        &self,
    ) -> Result<crate::storage_baseline::StorageBaselinePending, MetaError> {
        Ok(storage::baseline_pending(&self.state.lock().unwrap()))
    }
    async fn storage_path_owners(
        &self,
        paths: &[StoragePath],
    ) -> Result<Vec<crate::storage_baseline::StoragePathOwnership>, MetaError> {
        storage::baseline_owners(&self.state.lock().unwrap(), paths)
    }
    async fn enumerate_storage_authority(
        &self,
        cursor: Option<&crate::storage_baseline::StorageAuthorityCursor>,
        limit: u32,
    ) -> Result<crate::storage_baseline::StorageAuthorityPage, MetaError> {
        storage::baseline_authority(&self.state.lock().unwrap(), cursor, limit)
    }

    async fn submit(&self, mutation: Mutation) -> Result<MutationOutcome, MetaError> {
        self.owned_submit_calls.fetch_add(1, Ordering::AcqRel);
        self.submit_impl(&mutation).await
    }

    async fn submit_shared(&self, mutation: Arc<Mutation>) -> Result<MutationOutcome, MetaError> {
        self.shared_submit_calls.fetch_add(1, Ordering::AcqRel);
        self.shared_submit_ptrs
            .lock()
            .unwrap()
            .push(Arc::as_ptr(&mutation) as usize);
        self.submit_impl(mutation.as_ref()).await
    }

    async fn read_probe(&self) -> Result<(), MetaError> {
        // Mirror a real read-pool checkout by acquiring the double's source-of-truth lock. Do not
        // inspect any collection: readiness cost must be independent of the number of rows.
        drop(
            self.state
                .lock()
                .map_err(|e| MetaError::Engine(e.to_string()))?,
        );
        Ok(())
    }

    async fn get_bucket(&self, name: &BucketName) -> Result<Option<Bucket>, MetaError> {
        Ok(self
            .state
            .lock()
            .unwrap()
            .buckets
            .get(name.as_str())
            .cloned())
    }

    async fn list_buckets(&self, owner: Option<&UserId>) -> Result<Vec<Bucket>, MetaError> {
        let st = self.state.lock().unwrap();
        Ok(st
            .buckets
            .values()
            .filter(|b| owner.is_none_or(|o| &b.owner_id == o))
            .cloned()
            .collect())
    }

    async fn get_bucket_config(
        &self,
        name: &BucketName,
        aspect: ConfigAspect,
    ) -> Result<Option<ConfigDoc>, MetaError> {
        if aspect == ConfigAspect::Replication
            && self.fail_replication_config_reads.load(Ordering::Acquire)
        {
            return Err(MetaError::Engine(
                "injected replication configuration read failure".to_owned(),
            ));
        }
        if aspect == ConfigAspect::Replication
            && self
                .hang_next_replication_config_read
                .swap(false, Ordering::AcqRel)
        {
            self.replication_config_read_hanging
                .store(true, Ordering::Release);
            return std::future::pending().await;
        }
        Ok(self
            .state
            .lock()
            .unwrap()
            .config
            .get(&(name.as_str().to_owned(), aspect))
            .cloned())
    }

    async fn get_account_public_access_block(&self) -> Result<PublicAccessBlock, MetaError> {
        Ok(self.state.lock().unwrap().account_bpa)
    }

    async fn get_bucket_quota(&self, bucket: &BucketName) -> Result<Option<u64>, MetaError> {
        Ok(self
            .state
            .lock()
            .unwrap()
            .bucket_quotas
            .get(bucket.as_str())
            .copied())
    }

    async fn get_user_quota(&self, user: &UserId) -> Result<Option<u64>, MetaError> {
        Ok(self
            .state
            .lock()
            .unwrap()
            .users
            .get(&user.0)
            .and_then(|record| record.user.quota_bytes))
    }

    async fn is_bucket_empty(&self, name: &BucketName) -> Result<bool, MetaError> {
        // Empty means NO versions (any version or delete marker) AND no in-progress multipart uploads,
        // matching S3 DeleteBucket semantics (audit #3; multipart added 2026-07).
        let st = self.state.lock().unwrap();
        let has_versions = st
            .versions
            .values()
            .any(|r| r.bucket.as_str() == name.as_str());
        let has_multipart = st
            .multipart
            .values()
            .any(|s| s.bucket.as_str() == name.as_str());
        Ok(!has_versions && !has_multipart)
    }

    async fn current_version(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
    ) -> Result<Option<ObjectVersionRow>, MetaError> {
        Ok(self
            .state
            .lock()
            .unwrap()
            .latest(bucket.as_str(), key.as_str())
            .cloned())
    }

    async fn get_version(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<Option<ObjectVersionRow>, MetaError> {
        let vk = (
            bucket.as_str().to_owned(),
            key.as_str().to_owned(),
            version.as_str().to_owned(),
        );
        Ok(self.state.lock().unwrap().versions.get(&vk).cloned())
    }

    async fn list_current(
        &self,
        bucket: &BucketName,
        query: &ListQuery,
    ) -> Result<ListPage<ObjectSummary>, MetaError> {
        let st = self.state.lock().unwrap();
        let rows: Vec<&ObjectVersionRow> = st
            .versions
            .values()
            .filter(|r| {
                r.bucket.as_str() == bucket.as_str()
                    && r.is_latest
                    && !r.is_delete_marker
                    && query
                        .visible_at
                        .is_none_or(|now| r.expire_at.is_none_or(|expires| expires > now))
            })
            .collect();
        Ok(page_rows(rows, query, false))
    }

    async fn list_versions(
        &self,
        bucket: &BucketName,
        query: &ListQuery,
    ) -> Result<ListPage<ObjectSummary>, MetaError> {
        let st = self.state.lock().unwrap();
        let rows: Vec<&ObjectVersionRow> = st
            .versions
            .values()
            .filter(|r| {
                r.bucket.as_str() == bucket.as_str()
                    && query
                        .visible_at
                        .is_none_or(|now| r.expire_at.is_none_or(|expires| expires > now))
            })
            .collect();
        Ok(page_rows(rows, query, true))
    }

    async fn enumerate_storage_paths(
        &self,
        bucket: &BucketName,
        cursor: Option<&str>,
        batch: u32,
    ) -> Result<ListPage<StoragePath>, MetaError> {
        let st = self.state.lock().unwrap();
        let mut paths: Vec<String> = st
            .versions
            .values()
            .filter(|r| r.bucket.as_str() == bucket.as_str())
            .filter_map(|r| r.storage_path.as_ref().map(|p| p.as_str().to_owned()))
            .filter(|p| cursor.is_none_or(|c| p.as_str() > c))
            .collect();
        paths.sort();
        let truncated = paths.len() > batch as usize;
        paths.truncate(batch as usize);
        let next_cursor = if truncated {
            paths.last().cloned()
        } else {
            None
        };
        Ok(ListPage {
            items: paths.into_iter().map(StoragePath::from_string).collect(),
            common_prefixes: Vec::new(),
            next_cursor,
            next_version_id_marker: None,
            truncated,
        })
    }

    async fn get_object_tags(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<Vec<(String, String)>, MetaError> {
        let vk = (
            bucket.as_str().to_owned(),
            key.as_str().to_owned(),
            version.as_str().to_owned(),
        );
        Ok(self
            .state
            .lock()
            .unwrap()
            .tags
            .get(&vk)
            .cloned()
            .unwrap_or_default())
    }

    async fn get_object_lock(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<ObjectLockState, MetaError> {
        let vk = (
            bucket.as_str().to_owned(),
            key.as_str().to_owned(),
            version.as_str().to_owned(),
        );
        self.state.lock().unwrap().strict_lock_state(&vk)
    }

    async fn get_multipart(
        &self,
        upload: &UploadId,
    ) -> Result<Option<MultipartSession>, MetaError> {
        self.get_multipart_calls.fetch_add(1, Ordering::AcqRel);
        Ok(self
            .state
            .lock()
            .unwrap()
            .multipart
            .get(upload.as_str())
            .cloned())
    }

    async fn list_parts(
        &self,
        upload: &UploadId,
        part_number_marker: u16,
        limit: u32,
    ) -> Result<ListPage<PartRecord>, MetaError> {
        let st = self.state.lock().unwrap();
        let mut items: Vec<PartRecord> = st
            .parts
            .iter()
            .filter(|((u, n), _)| u == upload.as_str() && *n > part_number_marker)
            .map(|(_, p)| p.clone())
            .collect();
        items.sort_by_key(|p| p.part_number);
        let truncated = items.len() > limit as usize;
        items.truncate(limit as usize);
        let next_cursor = if truncated {
            items.last().map(|p| p.part_number.to_string())
        } else {
            None
        };
        Ok(ListPage {
            items,
            common_prefixes: Vec::new(),
            next_cursor,
            next_version_id_marker: None,
            truncated,
        })
    }

    async fn list_multipart_uploads(
        &self,
        bucket: &BucketName,
        query: &ListQuery,
    ) -> Result<ListPage<MultipartSession>, MetaError> {
        let st = self.state.lock().unwrap();
        let prefix = query.prefix.clone().unwrap_or_default();
        // S3 pages this listing on the (key-marker, upload-id-marker) PAIR — mirror the SQL
        // engines exactly: key-marker alone skips that key, the pair resumes mid-key. The
        // `>= prefix` filter is load-bearing parity: both SQL engines seek from
        // `key_marker.unwrap_or(prefix)` and leave the exclusion to the tuple predicate, so only a
        // marker strictly BELOW the prefix may be ignored. A marker EQUAL to the prefix is a real
        // resume point and must be kept — discarding it discarded the upload-id-marker with it and
        // re-served page 1 forever (issue #2).
        let key_marker = query.cursor.as_deref().filter(|c| *c >= prefix.as_str());
        let upload_marker = key_marker.and(query.version_id_marker.as_deref());
        let mut items: Vec<MultipartSession> = st
            .multipart
            .values()
            .filter(|s| {
                s.bucket.as_str() == bucket.as_str()
                    && s.status == MultipartStatus::Active
                    && s.key.as_str().starts_with(&prefix)
                    && match (key_marker, upload_marker) {
                        (None, _) => true,
                        (Some(km), None) => s.key.as_str() > km,
                        (Some(km), Some(uim)) => (s.key.as_str(), s.upload_id.as_str()) > (km, uim),
                    }
            })
            .cloned()
            .collect();
        items.sort_by(|a, b| {
            a.key
                .as_str()
                .cmp(b.key.as_str())
                .then_with(|| a.upload_id.as_str().cmp(b.upload_id.as_str()))
        });
        let limit = query.limit.max(1) as usize;
        let truncated = items.len() > limit;
        items.truncate(limit);
        // The next page resumes strictly after the last returned (key, upload id).
        let (next_cursor, next_upload_marker) = match (truncated, items.last()) {
            (true, Some(s)) => (
                Some(s.key.as_str().to_owned()),
                Some(s.upload_id.as_str().to_owned()),
            ),
            _ => (None, None),
        };
        Ok(ListPage {
            items,
            common_prefixes: Vec::new(),
            next_cursor,
            next_version_id_marker: next_upload_marker,
            truncated,
        })
    }

    async fn enumerate_stale_sessions(
        &self,
        older_than: Timestamp,
        batch: u32,
    ) -> Result<Vec<MultipartSession>, MetaError> {
        let st = self.state.lock().unwrap();
        let mut sessions: Vec<_> = st
            .multipart
            .values()
            .filter(|session| {
                session.status == MultipartStatus::Active && session.updated_at < older_than
            })
            .cloned()
            .collect();
        sessions.sort_by(|a, b| {
            a.updated_at
                .cmp(&b.updated_at)
                .then_with(|| a.upload_id.as_str().cmp(b.upload_id.as_str()))
        });
        sessions.truncate(batch.clamp(1, 1_000) as usize);
        Ok(sessions)
    }

    async fn enumerate_stale_multipart_reservations(
        &self,
        older_than: Timestamp,
        batch: u32,
    ) -> Result<Vec<MultipartReservation>, MetaError> {
        let st = self.state.lock().unwrap();
        let mut reservations: Vec<_> = st
            .multipart_reservations
            .values()
            .filter(|reservation| {
                reservation.created_at < older_than
                    && !storage::reservation_owned(&st, &reservation.attempt_id)
            })
            .cloned()
            .collect();
        reservations.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then_with(|| a.attempt_id.cmp(&b.attempt_id))
        });
        reservations.truncate(batch.clamp(1, 1_000) as usize);
        Ok(reservations)
    }

    async fn list_multipart_cleanups(
        &self,
        limit: u32,
    ) -> Result<Vec<MultipartCleanup>, MetaError> {
        let st = self.state.lock().unwrap();
        let mut cleanups: Vec<_> = st
            .multipart_cleanups
            .values()
            .filter(|row| !storage::exact_quota(&st, &row.id))
            .cloned()
            .collect();
        cleanups.sort_by(|a, b| {
            a.storage_path
                .is_none()
                .cmp(&b.storage_path.is_none())
                .then_with(|| a.created_at.cmp(&b.created_at))
                .then_with(|| a.id.cmp(&b.id))
        });
        cleanups.truncate(limit.clamp(1, 1_000) as usize);
        Ok(cleanups)
    }

    async fn object_replication_status(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<Option<ReplicationStatus>, MetaError> {
        let vk = (
            bucket.as_str().to_owned(),
            key.as_str().to_owned(),
            version.as_str().to_owned(),
        );
        Ok(self
            .state
            .lock()
            .unwrap()
            .versions
            .get(&vk)
            .and_then(|r| r.replication_status))
    }

    async fn has_unreplicated_predecessor(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        before: &VersionId,
        target: Option<&str>,
    ) -> Result<bool, MetaError> {
        // version_id is uuidv7 (time-ordered); a strictly-lower id is an earlier write. A
        // pending/claimed predecessor is still owed and blocks; a `Completed` or terminal `Failed`
        // one is settled and does NOT block (a terminal failure must not freeze newer versions
        // forever — best-effort/at-least-once, ARCH 20.4). Mirrors the SQL `NOT IN
        // ('completed','failed')`. Scoped per target so a later version to target X only waits on
        // earlier versions to the same X (fan-out).
        let st = self.state.lock().unwrap();
        Ok(st.outbox.iter().any(|e| {
            e.bucket.as_str() == bucket.as_str()
                && e.key.as_str() == key.as_str()
                && e.target_arn.as_deref() == target
                && e.version_id.as_str() < before.as_str()
                && !matches!(
                    e.status,
                    ReplicationStatus::Completed | ReplicationStatus::Failed
                )
        }))
    }

    async fn claim_replication_batch(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<OutboxEntry>, MetaError> {
        // Mirror the real stores: claiming is a write that marks entries `claimed` under a lease.
        match self
            .submit(Mutation::ClaimReplicationBatch {
                limit,
                now,
                lease_secs: 300,
            })
            .await?
        {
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
        // Read-only mirror of the claim predicate; no mutation.
        let st = self.state.lock().unwrap();
        let mut due: Vec<OutboxEntry> = st
            .outbox
            .iter()
            .filter(|e| {
                e.next_attempt_at <= now
                    && (e.status == ReplicationStatus::Pending
                        || (e.status == ReplicationStatus::Claimed
                            && e.lease_until.is_some_and(|l| l < now)))
            })
            .cloned()
            .collect();
        due.sort_by(|a, b| {
            b.priority
                .cmp(&a.priority)
                .then(a.next_attempt_at.cmp(&b.next_attempt_at))
        });
        due.truncate(limit as usize);
        Ok(due)
    }

    async fn list_failed_replication(&self, limit: u32) -> Result<Vec<OutboxEntry>, MetaError> {
        let st = self.state.lock().unwrap();
        // Terminal entries are those the engine marked `Failed` (retries exhausted). Return them
        // most-recently-due first, matching the SQLite reader's `ORDER BY next_attempt_at DESC`.
        let mut failed: Vec<OutboxEntry> = st
            .outbox
            .iter()
            .filter(|e| e.status == ReplicationStatus::Failed)
            .cloned()
            .collect();
        failed.sort_by_key(|e| std::cmp::Reverse(e.next_attempt_at));
        failed.truncate(limit as usize);
        Ok(failed)
    }

    async fn replication_counts(
        &self,
        bucket: Option<&BucketName>,
    ) -> Result<ReplicationCounts, MetaError> {
        let st = self.state.lock().unwrap();
        let mut counts = ReplicationCounts::default();
        let mut by_target: std::collections::HashMap<Option<String>, (u64, u64, u64)> =
            std::collections::HashMap::new();
        for e in st
            .outbox
            .iter()
            .filter(|e| bucket.is_none_or(|b| e.bucket.as_str() == b.as_str()))
        {
            match e.status {
                ReplicationStatus::Pending => counts.pending += 1,
                ReplicationStatus::Claimed => counts.claimed += 1,
                ReplicationStatus::Failed => counts.failed += 1,
                ReplicationStatus::Completed => counts.completed += 1,
                ReplicationStatus::Replica => {}
            }
            if e.status == ReplicationStatus::Pending {
                if e.enqueued_at.0 != 0
                    && (counts.oldest_pending_at_ms == 0
                        || e.enqueued_at.0 < counts.oldest_pending_at_ms)
                {
                    counts.oldest_pending_at_ms = e.enqueued_at.0;
                }
                by_target.entry(e.target_arn.clone()).or_default().0 += 1;
            } else if e.status == ReplicationStatus::Claimed {
                by_target.entry(e.target_arn.clone()).or_default().2 += 1;
            } else if e.status == ReplicationStatus::Failed {
                by_target.entry(e.target_arn.clone()).or_default().1 += 1;
            }
        }
        counts.by_target = by_target
            .into_iter()
            .filter(|(_, (p, f, c))| *p > 0 || *f > 0 || *c > 0)
            .map(
                |(target_arn, (pending, failed, claimed))| ReplicationTargetCounts {
                    target_arn,
                    pending,
                    claimed,
                    failed,
                },
            )
            .collect();
        Ok(counts)
    }

    async fn claim_webhook_batch(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<WebhookEntry>, MetaError> {
        match self
            .submit(Mutation::ClaimWebhookBatch {
                limit,
                now,
                lease_secs: 300,
            })
            .await?
        {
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
        let st = self.state.lock().unwrap();
        let mut due: Vec<WebhookEntry> = st
            .webhook_outbox
            .iter()
            .filter(|e| {
                e.next_attempt_at <= now
                    && (e.status == WebhookStatus::Pending
                        || (e.status == WebhookStatus::Claimed
                            && e.lease_until.is_some_and(|l| l < now)))
            })
            .cloned()
            .collect();
        due.sort_by(|a, b| {
            b.priority
                .cmp(&a.priority)
                .then(a.next_attempt_at.cmp(&b.next_attempt_at))
        });
        due.truncate(limit as usize);
        Ok(due)
    }

    async fn list_failed_webhooks(&self, limit: u32) -> Result<Vec<WebhookEntry>, MetaError> {
        let st = self.state.lock().unwrap();
        let mut failed: Vec<WebhookEntry> = st
            .webhook_outbox
            .iter()
            .filter(|e| e.status == WebhookStatus::Failed)
            .cloned()
            .collect();
        failed.sort_by_key(|e| std::cmp::Reverse(e.next_attempt_at));
        failed.truncate(limit as usize);
        Ok(failed)
    }

    async fn user_by_bearer_key(
        &self,
        access_key_id: &str,
    ) -> Result<Option<UserWithBearerHash>, MetaError> {
        let st = self.state.lock().unwrap();
        Ok(st
            .users
            .values()
            .find(|r| r.user.access_key_id == access_key_id)
            .map(|r| UserWithBearerHash {
                user: r.user.clone(),
                secret_hash: r.bearer_secret_hash.clone(),
            }))
    }

    async fn user_by_sigv4_key(
        &self,
        access_key_id: &str,
    ) -> Result<Option<UserSigV4Credentials>, MetaError> {
        let st = self.state.lock().unwrap();
        Ok(st
            .users
            .values()
            .find(|r| r.user.sigv4_access_key_id.as_deref() == Some(access_key_id))
            .and_then(|r| {
                Some(UserSigV4Credentials {
                    user: r.user.clone(),
                    secret_ciphertext: r.sigv4_secret_ciphertext.clone()?,
                    secret_nonce: r.sigv4_secret_nonce.clone()?,
                })
            }))
    }

    async fn user_by_session_key(
        &self,
        access_key_id: &str,
    ) -> Result<Option<UserSessionCredentials>, MetaError> {
        let st = self.state.lock().unwrap();
        let Some(rec) = st.session_creds.get(access_key_id) else {
            return Ok(None);
        };
        let parent = st.users.get(&rec.parent_user_id.to_string());
        Ok(Some(UserSessionCredentials {
            parent_user_id: rec.parent_user_id.clone(),
            parent_display_name: parent
                .map(|p| p.user.display_name.clone())
                .unwrap_or_default(),
            parent_is_active: parent.is_none_or(|p| p.user.is_active),
            secret_ciphertext: rec.secret_ciphertext.clone(),
            secret_nonce: rec.secret_nonce.clone().unwrap_or_default(),
            session_token_hash: rec.session_token_hash.clone(),
            inline_policy: rec.inline_policy.clone(),
            expires_at: rec.expires_at,
        }))
    }

    async fn list_session_credentials(
        &self,
        now: Timestamp,
    ) -> Result<Vec<SessionCredentialSummary>, MetaError> {
        let st = self.state.lock().unwrap();
        let mut out: Vec<SessionCredentialSummary> = st
            .session_creds
            .values()
            .filter(|r| r.expires_at > now)
            .map(|r| SessionCredentialSummary {
                access_key_id: r.access_key_id.clone(),
                parent_user_id: r.parent_user_id.clone(),
                has_inline_policy: r.inline_policy.is_some(),
                created_at: r.created_at,
                expires_at: r.expires_at,
            })
            .collect();
        // Newest first, mirroring the SQL stores.
        out.sort_by_key(|s| std::cmp::Reverse(s.created_at.0));
        Ok(out)
    }

    async fn oidc_config(&self) -> Result<Option<OidcConfigRecord>, MetaError> {
        Ok(self.state.lock().unwrap().oidc_config.clone())
    }

    async fn oidc_identity(
        &self,
        issuer: &str,
        subject: &str,
    ) -> Result<Option<OidcIdentity>, MetaError> {
        Ok(self
            .state
            .lock()
            .unwrap()
            .oidc_identities
            .get(&(issuer.to_owned(), subject.to_owned()))
            .cloned())
    }

    async fn oidc_session_user(
        &self,
        token_hash: &str,
        now: Timestamp,
    ) -> Result<Option<OidcSessionUser>, MetaError> {
        let state = self.state.lock().unwrap();
        let Some((id, _)) = state
            .oidc_sessions
            .get(token_hash)
            .filter(|(_, expiry)| *expiry > now)
        else {
            return Ok(None);
        };
        Ok(state
            .users
            .get(&id.0)
            .filter(|r| r.user.is_active && r.user.role == Role::Administrator)
            .map(|r| OidcSessionUser {
                user_id: r.user.id.clone(),
                display_name: r.user.display_name.clone(),
                access_key_id: r.user.access_key_id.clone(),
                policy: state.user_policies.get(&id.0).cloned(),
            }))
    }

    async fn count_users(&self) -> Result<u64, MetaError> {
        Ok(self.state.lock().unwrap().users.len() as u64)
    }

    async fn list_users(&self) -> Result<Vec<User>, MetaError> {
        Ok(self
            .state
            .lock()
            .unwrap()
            .users
            .values()
            .map(|r| r.user.clone())
            .collect())
    }

    async fn get_user_policy(&self, user_id: &UserId) -> Result<Option<String>, MetaError> {
        if self.fail_user_policy_reads.load(Ordering::Acquire) {
            return Err(MetaError::Engine(
                "injected identity-policy read failure".to_owned(),
            ));
        }
        Ok(self
            .state
            .lock()
            .unwrap()
            .user_policies
            .get(user_id.0.as_str())
            .cloned())
    }

    async fn list_import_jobs(
        &self,
        query: &ImportJobListQuery,
    ) -> Result<ImportJobPage, MetaError> {
        let st = self.state.lock().unwrap();
        let fetch = query.bounded_limit() as usize + 1;
        // Keep only the best `limit + 1` references while scanning. The double is already
        // memory-backed, but its listing must not allocate another history-sized vector.
        let mut selected: Vec<&ImportJobRecord> = Vec::with_capacity(fetch);
        for job in st.import_jobs.values() {
            if query.cursor.as_ref().is_some_and(|cursor| {
                job.created_at > cursor.created_at
                    || (job.created_at == cursor.created_at && job.id >= cursor.id)
            }) {
                continue;
            }
            let pos = selected.partition_point(|other| {
                other.created_at > job.created_at
                    || (other.created_at == job.created_at && other.id > job.id)
            });
            if pos < fetch {
                selected.insert(pos, job);
                if selected.len() > fetch {
                    selected.pop();
                }
            }
        }
        let jobs = selected
            .into_iter()
            .map(ImportJobRecord::to_summary)
            .collect();
        Ok(ImportJobPage::from_overfetch(jobs, query.bounded_limit()))
    }

    async fn next_import_job_id(&self, state: ImportState) -> Result<Option<String>, MetaError> {
        let st = self.state.lock().unwrap();
        Ok(st
            .import_jobs
            .values()
            .filter(|job| job.state == state)
            .min_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)))
            .map(|job| job.id.clone()))
    }

    async fn expired_running_import_job_ids(
        &self,
        now: Timestamp,
    ) -> Result<Vec<String>, MetaError> {
        let st = self.state.lock().unwrap();
        let mut jobs: Vec<&ImportJobRecord> = st
            .import_jobs
            .values()
            .filter(|job| {
                job.state == ImportState::Running
                    && job.lease_until.is_some_and(|until| until < now)
            })
            .collect();
        jobs.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
        Ok(jobs.into_iter().map(|job| job.id.clone()).collect())
    }

    async fn get_import_job(&self, id: &str) -> Result<Option<ImportJob>, MetaError> {
        Ok(self
            .state
            .lock()
            .unwrap()
            .import_jobs
            .get(id)
            .map(ImportJobRecord::to_view))
    }

    async fn get_import_job_record(&self, id: &str) -> Result<Option<ImportJobRecord>, MetaError> {
        Ok(self.state.lock().unwrap().import_jobs.get(id).cloned())
    }

    async fn list_activity(&self, limit: u32) -> Result<Vec<ActivityEntry>, MetaError> {
        let st = self.state.lock().unwrap();
        Ok(st
            .activity
            .iter()
            .rev()
            .take(limit as usize)
            .cloned()
            .collect())
    }

    async fn get_share_by_id(&self, id: &str) -> Result<Option<ShareRow>, MetaError> {
        let st = self.state.lock().unwrap();
        Ok(st.shares.get(id).cloned())
    }

    async fn get_share_by_token_hash(
        &self,
        token_hash: &ShareLookupHash,
    ) -> Result<Option<ShareRow>, MetaError> {
        let st = self.state.lock().unwrap();
        Ok(st
            .share_ids_by_hash
            .get(token_hash)
            .and_then(|id| st.shares.get(id))
            .cloned())
    }

    async fn list_shares(
        &self,
        bucket: &BucketName,
        key: Option<&ObjectKey>,
    ) -> Result<Vec<ShareRow>, MetaError> {
        let st = self.state.lock().unwrap();
        let mut out: Vec<ShareRow> = st
            .shares
            .values()
            .filter(|s| {
                s.bucket.as_str() == bucket.as_str()
                    && key.is_none_or(|k| s.key.as_str() == k.as_str())
            })
            .cloned()
            .collect();
        // Most recent first, matching the SQL stores.
        out.sort_by_key(|s| std::cmp::Reverse(s.created_at.0));
        Ok(out)
    }

    async fn list_tag_summary(
        &self,
        bucket: Option<&BucketName>,
    ) -> Result<Vec<TagSummary>, MetaError> {
        let st = self.state.lock().unwrap();
        let mut counts: BTreeMap<(String, String), u64> = BTreeMap::new();
        for (vkey, tag_list) in &st.tags {
            let Some(v) = st.versions.get(vkey) else {
                continue;
            };
            // Only current objects (latest, non-delete-marker), optionally bucket-scoped.
            if !v.is_latest || v.is_delete_marker {
                continue;
            }
            if bucket.is_some_and(|b| b.as_str() != vkey.0) {
                continue;
            }
            for (k, val) in tag_list {
                *counts.entry((k.clone(), val.clone())).or_insert(0) += 1;
            }
        }
        let mut out: Vec<TagSummary> = counts
            .into_iter()
            .map(|((tag_key, tag_value), object_count)| TagSummary {
                tag_key,
                tag_value,
                object_count,
            })
            .collect();
        out.sort_by(|a, b| {
            b.object_count
                .cmp(&a.object_count)
                .then(a.tag_key.cmp(&b.tag_key))
                .then(a.tag_value.cmp(&b.tag_value))
        });
        Ok(out)
    }

    async fn list_objects_by_tag(
        &self,
        bucket: Option<&BucketName>,
        tag_key: &str,
        tag_value: &str,
        limit: u32,
    ) -> Result<Vec<TaggedObject>, MetaError> {
        let st = self.state.lock().unwrap();
        let mut out: Vec<TaggedObject> = Vec::new();
        for (vkey, tag_list) in &st.tags {
            let Some(v) = st.versions.get(vkey) else {
                continue;
            };
            if !v.is_latest || v.is_delete_marker {
                continue;
            }
            if bucket.is_some_and(|b| b.as_str() != vkey.0) {
                continue;
            }
            if tag_list
                .iter()
                .any(|(k, val)| k == tag_key && val == tag_value)
            {
                out.push(TaggedObject {
                    bucket: vkey.0.clone(),
                    key: vkey.1.clone(),
                    version_id: vkey.2.clone(),
                    size: v.size_logical,
                    last_modified: v.updated_at,
                });
            }
        }
        out.sort_by(|a, b| a.bucket.cmp(&b.bucket).then(a.key.cmp(&b.key)));
        out.truncate(limit as usize);
        Ok(out)
    }

    async fn aggregate_counts(&self) -> Result<StoreCounts, MetaError> {
        let st = self.state.lock().unwrap();
        let mut c = StoreCounts {
            buckets: st.buckets.len() as u64,
            ..Default::default()
        };
        for r in st.versions.values() {
            c.versions += 1;
            if r.is_latest && !r.is_delete_marker {
                c.objects += 1;
            }
            c.logical_bytes += r.size_logical;
            c.physical_bytes += r.size_physical;
        }
        Ok(c)
    }

    async fn bucket_counts(&self) -> Result<Vec<BucketCounts>, MetaError> {
        let st = self.state.lock().unwrap();
        // `st.buckets` is a BTreeMap, so the seed map is already name-ordered with empty
        // buckets present at zero — matching the SQL LEFT JOIN ... GROUP BY semantics.
        let mut by_bucket: BTreeMap<String, BucketCounts> = st
            .buckets
            .keys()
            .map(|name| {
                (
                    name.clone(),
                    BucketCounts {
                        bucket: name.clone(),
                        ..Default::default()
                    },
                )
            })
            .collect();
        for r in st.versions.values() {
            let Some(c) = by_bucket.get_mut(r.bucket.as_str()) else {
                continue;
            };
            if r.is_latest && !r.is_delete_marker {
                c.objects += 1;
            }
            c.logical_bytes += r.size_logical;
            c.physical_bytes += r.size_physical;
        }
        Ok(by_bucket.into_values().collect())
    }

    async fn query_request_metrics(
        &self,
        range: MetricsRange,
        now_secs: i64,
    ) -> Result<RequestMetricsSeries, MetaError> {
        let since = range.since_secs(now_secs);
        let window = range.window_secs().max(1);
        let st = self.state.lock().unwrap();

        // (count, errors, bytes_in, bytes_out, lat_sum) accumulators per dimension.
        let mut tl: BTreeMap<i64, (u64, u64, u64, u64, u64)> = BTreeMap::new();
        let mut by_op: BTreeMap<String, (u64, u64, u64)> = BTreeMap::new(); // count, bytes, lat_sum
        let mut by_bkt: BTreeMap<String, (u64, u64)> = BTreeMap::new(); // count, bytes
        let mut by_st: BTreeMap<String, u64> = BTreeMap::new();
        let (mut t_in, mut t_out, mut t_lat) = (0u64, 0u64, 0u64);
        let mut hist = [0u64; LATENCY_BUCKETS];

        for ((ts, op, bucket, status), c) in &st.request_metrics {
            if *ts < since {
                continue;
            }
            let is_err = status == "4xx" || status == "5xx";
            let bytes = c.bytes_in + c.bytes_out;
            let e = tl.entry((ts / window) * window).or_default();
            e.0 += c.count;
            e.1 += if is_err { c.count } else { 0 };
            e.2 += c.bytes_in;
            e.3 += c.bytes_out;
            e.4 += c.lat_sum_ms;
            let o = by_op.entry(op.clone()).or_default();
            o.0 += c.count;
            o.1 += bytes;
            o.2 += c.lat_sum_ms;
            if !bucket.is_empty() {
                let b = by_bkt.entry(bucket.clone()).or_default();
                b.0 += c.count;
                b.1 += bytes;
            }
            *by_st.entry(status.clone()).or_insert(0) += c.count;
            t_in += c.bytes_in;
            t_out += c.bytes_out;
            t_lat += c.lat_sum_ms;
            for (h, x) in hist.iter_mut().zip(c.lat_hist.iter()) {
                *h += *x;
            }
        }

        let timeline: Vec<TimePoint> = tl
            .into_iter()
            .map(|(ts, (count, errors, bi, bo, lat))| TimePoint {
                ts,
                count,
                errors,
                bytes_in: bi,
                bytes_out: bo,
                latency_avg_ms: lat.checked_div(count).unwrap_or(0),
            })
            .collect();

        let mut by_operation: Vec<OpCount> = by_op
            .into_iter()
            .map(|(operation, (count, bytes, lat))| OpCount {
                operation,
                count,
                bytes,
                latency_avg_ms: lat.checked_div(count).unwrap_or(0),
            })
            .collect();
        by_operation.sort_by(|a, b| b.count.cmp(&a.count).then(a.operation.cmp(&b.operation)));

        let all_buckets: Vec<BucketRequestCount> = by_bkt
            .into_iter()
            .map(|(bucket, (count, bytes))| BucketRequestCount {
                bucket,
                count,
                bytes,
            })
            .collect();
        let active_buckets = all_buckets.len() as u64;
        let mut top_buckets = all_buckets.clone();
        top_buckets.sort_by(|a, b| b.count.cmp(&a.count).then(a.bucket.cmp(&b.bucket)));
        top_buckets.truncate(10);
        // A genuinely different ranking: by bytes transferred, not by count.
        let mut top_buckets_by_bytes = all_buckets;
        top_buckets_by_bytes.sort_by(|a, b| b.bytes.cmp(&a.bytes).then(a.bucket.cmp(&b.bucket)));
        top_buckets_by_bytes.truncate(10);

        let mut by_status: Vec<StatusCount> = by_st
            .into_iter()
            .map(|(status_class, count)| StatusCount {
                status_class,
                count,
            })
            .collect();
        by_status.sort_by(|a, b| {
            b.count
                .cmp(&a.count)
                .then(a.status_class.cmp(&b.status_class))
        });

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
            total_bytes_in: t_in,
            total_bytes_out: t_out,
            latency_avg_ms: t_lat.checked_div(total).unwrap_or(0),
            latency_p95_ms: latency_quantile_ms(&hist, 0.95),
            peak_window_count,
            active_buckets,
            window_secs: window,
        })
    }
}

fn uuid_like(seed: &VersionId) -> String {
    format!("dm-{}", seed.as_str())
}

/// A reconcile oracle backed by snapshot sets of live paths/sessions.
#[derive(Debug, Clone, Default)]
pub struct SetReconcileOracle {
    /// Storage paths a metadata row references.
    pub live_paths: HashSet<String>,
    /// Upload sessions that still exist.
    pub live_uploads: HashSet<String>,
    /// Multipart part paths a committed part row references.
    pub live_multipart_paths: HashSet<String>,
}

#[async_trait::async_trait]
impl ReconcileOracle for SetReconcileOracle {
    async fn live_blobs(&self, candidates: &[StoragePath]) -> Result<Vec<bool>, MetaError> {
        Ok(candidates
            .iter()
            .map(|p| self.live_paths.contains(p.as_str()))
            .collect())
    }

    async fn live_session(&self, upload: &UploadId) -> Result<bool, MetaError> {
        Ok(self.live_uploads.contains(upload.as_str()))
    }

    async fn live_multipart_parts(
        &self,
        candidates: &[StoragePath],
    ) -> Result<Vec<bool>, MetaError> {
        Ok(candidates
            .iter()
            .map(|path| self.live_multipart_paths.contains(path.as_str()))
            .collect())
    }
}

impl State {
    fn record_part(
        st: &mut Self,
        upload_id: UploadId,
        attempt_id: String,
        part: PartRecord,
    ) -> Result<MutationOutcome, MetaError> {
        Ok({
            let session = st
                .multipart
                .get(upload_id.as_str())
                .filter(|session| session.status == MultipartStatus::Active)
                .cloned()
                .ok_or(MetaError::MultipartNotActive)?;
            let reservation = st
                .multipart_reservations
                .get(&attempt_id)
                .filter(|reservation| reservation.upload_id == upload_id)
                .cloned()
                .ok_or(MetaError::MultipartNotActive)?;
            if reservation.part_number != part.part_number
                || reservation.reserved_bytes != part.size
            {
                return Err(MetaError::QuotaExceeded);
            }
            let pk = (upload_id.as_str().to_owned(), part.part_number);
            let cleanup = st.parts.get(&pk).map(|previous| MultipartCleanup {
                id: format!("part:{attempt_id}"),
                upload_id: upload_id.clone(),
                bucket: session.bucket.clone(),
                principal_id: session.initiated_by.clone(),
                bytes: previous.size,
                storage_path: Some(previous.storage_path.clone()),
                created_at: reservation.created_at,
            });
            if let Some(cleanup) = &cleanup {
                st.multipart_cleanups
                    .insert(cleanup.id.clone(), cleanup.clone());
                storage::link_quota(st, cleanup)?;
            }
            st.parts.insert(pk, part);
            st.multipart_reservations.remove(&attempt_id);
            MutationOutcome::PartRecorded { cleanup }
        })
    }
    fn claim_multipart(
        st: &mut Self,
        upload_id: UploadId,
        claim_token: MultipartClaimToken,
    ) -> Result<MutationOutcome, MetaError> {
        Ok({
            let claimed = match st.multipart.get_mut(upload_id.as_str()) {
                Some(session) if session.status == MultipartStatus::Active => {
                    session.status = MultipartStatus::Completing;
                    session.clone()
                }
                Some(_) => {
                    return Ok(MutationOutcome::MultipartClaim(
                        ClaimOutcome::AlreadyClaimed,
                    ));
                }
                None => return Ok(MutationOutcome::MultipartClaim(ClaimOutcome::NotFound)),
            };
            st.multipart_claims
                .insert(upload_id.as_str().to_owned(), claim_token);
            MutationOutcome::MultipartClaim(ClaimOutcome::Claimed(Box::new(claimed)))
        })
    }
    fn apply(st: &mut Self, m: &Mutation) -> Result<MutationOutcome, MetaError> {
        match m {
            Mutation::AdmitStorageWrite {
                plan,
                operation,
                now,
            } => {
                plan.validate_admission(operation.as_ref())?;
                let admission = storage::reserve_joint(st, &plan.bucket, plan, *now)?;
                if matches!(admission, crate::storage::StorageAdmission::NotApplied) {
                    return Ok(MutationOutcome::StorageAdmission(admission));
                }
                match Self::apply_inner(st, operation.as_ref())? {
                    MutationOutcome::MultipartReserved => {
                        Ok(MutationOutcome::StorageAdmission(admission))
                    }
                    MutationOutcome::MultipartClaim(claim) => {
                        let admission = if let crate::meta::ClaimOutcome::Claimed(session) = &claim
                        {
                            if session.bucket != plan.bucket
                                || !matches!(
                                    &plan.target, crate::storage::StorageWriteTarget::Completion { key, .. }
                                        if key == &session.key
                                )
                            {
                                return Err(MetaError::Engine(
                                    "storage completion routing mismatch".into(),
                                ));
                            }
                            admission
                        } else {
                            storage::discard_unacknowledged(st, plan);
                            crate::storage::StorageAdmission::NotApplied
                        };
                        Ok(MutationOutcome::StorageMultipartClaim { admission, claim })
                    }
                    _ => Err(MetaError::Engine(
                        "invalid joint storage admission outcome".into(),
                    )),
                }
            }
            Mutation::PublishObjectWrite {
                plan,
                operation,
                index_spool,
                activity,
                webhooks,
                relaxed,
            } => {
                plan.validate_object_publication(operation.as_ref())?;
                if !storage::object_publication_allowed(st, plan)? {
                    return Ok(MutationOutcome::StoragePublicationNotApplied);
                }
                if *relaxed
                    && let Mutation::PutObjectVersion { row, .. } = operation.as_ref()
                    && row.cold_locator.is_some()
                    && (plan.bucket_incarnation_id.is_none()
                        || st.versions.contains_key(&State::version_key(row)))
                {
                    return Err(MetaError::Integrity);
                }
                let projected = if *relaxed
                    && let Some(incarnation) = &plan.bucket_incarnation_id
                    && let Mutation::PutObjectVersion {
                        row,
                        precondition,
                        initial_state,
                        replication,
                    } = operation.as_ref()
                {
                    st.recover_archive(incarnation, row)?.map(|projected| {
                        Mutation::PutObjectVersion {
                            row: Box::new(projected),
                            precondition: precondition.clone(),
                            initial_state: initial_state.clone(),
                            replication: replication.clone(),
                        }
                    })
                } else {
                    None
                };
                let outcome =
                    Self::apply_inner(st, projected.as_ref().unwrap_or(operation.as_ref()))?;
                if matches!(&outcome, MutationOutcome::Put { .. }) {
                    if let Some(Mutation::PutObjectVersion { row, .. }) = &projected {
                        st.sync_archive_projection(&State::version_key(row));
                    }
                    let mut journal = st.storage.clone();
                    storage::resolve_paths(st, &mut journal, plan, *index_spool)?;
                    st.storage = journal;
                    if let Some(entry) = activity
                        && !st.activity.iter().any(|existing| existing.id == entry.id)
                    {
                        st.activity.push((**entry).clone());
                    }
                    for entry in webhooks {
                        if !st.webhook_outbox.iter().any(|e| e.id == entry.id) {
                            st.webhook_outbox.push(entry.clone());
                        }
                    }
                }
                Ok(outcome)
            }
            Mutation::AbandonObjectWrite { plan, quiescence } => {
                storage::abandon_object(st, plan, quiescence)
            }
            Mutation::PublishStorageWrite {
                plan,
                operation,
                index_spool,
                activity,
                webhooks,
            } => {
                plan.validate_publication(operation.as_ref())?;
                if !storage::owns_publication(st, plan)? {
                    return Ok(MutationOutcome::StoragePublicationNotApplied);
                }
                let outcome = Self::apply_inner(st, operation.as_ref())?;
                if matches!(
                    &outcome,
                    MutationOutcome::Put { .. }
                        | MutationOutcome::PartRecorded { .. }
                        | MutationOutcome::MultipartTerminal(
                            MultipartTerminalOutcome::Completed { .. }
                        )
                ) {
                    storage::consume_published(st, plan, *index_spool)?;
                    if let Some(entry) = activity
                        && !st.activity.iter().any(|existing| existing.id == entry.id)
                    {
                        st.activity.push((**entry).clone());
                    }
                    for entry in webhooks {
                        if !st.webhook_outbox.iter().any(|e| e.id == entry.id) {
                            st.webhook_outbox.push(entry.clone());
                        }
                    }
                }
                Ok(outcome)
            }
            Mutation::DeleteWithActivity {
                operation,
                activity,
                webhooks,
            } => {
                if !matches!(
                    operation.as_ref(),
                    Mutation::DeleteVersion { .. } | Mutation::CreateDeleteMarker { .. }
                ) {
                    return Err(MetaError::Engine(
                        "delete-with-activity requires DeleteVersion or CreateDeleteMarker".into(),
                    ));
                }
                let outcome = Self::apply_inner(st, operation.as_ref())?;
                if matches!(
                    &outcome,
                    MutationOutcome::Deleted { .. }
                        | MutationOutcome::DeleteNotApplied
                        | MutationOutcome::DeleteMarker { .. }
                ) && !st
                    .activity
                    .iter()
                    .any(|existing| existing.id == activity.id)
                {
                    st.activity.push((**activity).clone());
                }
                if matches!(
                    &outcome,
                    MutationOutcome::Deleted { .. }
                        | MutationOutcome::DeleteNotApplied
                        | MutationOutcome::DeleteMarker { .. }
                ) {
                    for entry in webhooks {
                        if !st.webhook_outbox.iter().any(|e| e.id == entry.id) {
                            st.webhook_outbox.push(entry.clone());
                        }
                    }
                }
                Ok(outcome)
            }
            other => {
                crate::storage::validate_unadmitted_mutation(other)?;
                Self::apply_inner(st, other)
            }
        }
    }

    fn apply_inner(st: &mut Self, mutation: &Mutation) -> Result<MutationOutcome, MetaError> {
        if matches!(
            mutation,
            Mutation::ReleaseMultipartReservation { .. }
                | Mutation::ReleaseMultipartCleanup { .. }
                | Mutation::ReleaseMultipartUploadCleanups { .. }
                | Mutation::RecoverMultipartStagingAccounting { .. }
        ) {
            let baseline = storage::baseline_state(st);
            if baseline.legacy_accounting_hold {
                return Ok(MutationOutcome::MultipartAccountingHeld {
                    baseline_id: baseline.baseline_id.ok_or_else(|| {
                        MetaError::Engine("held baseline identity missing".into())
                    })?,
                });
            }
        }

        match mutation {
            Mutation::BeginStorageBaseline { token } => storage::baseline_begin(st, token.clone()),
            Mutation::ClassifyStorageBaseline {
                bucket,
                token,
                paths,
            } => storage::baseline_classify(st, bucket.clone(), token.clone(), paths.clone()),
            Mutation::AuthorizeStorageBaselineRelease { proof } => {
                storage::baseline_authorize(st, proof.token())
            }
            Mutation::FinalizeStorageBaselineLegacy { token, limit } => {
                storage::baseline_finalize(st, token.clone(), *limit)
            }
            Mutation::CompleteStorageBaseline {
                token,
                completed_at,
            } => storage::baseline_complete(st, token.clone(), *completed_at),

            Mutation::AdmitStorageWrite { .. }
            | Mutation::PublishStorageWrite { .. }
            | Mutation::PublishObjectWrite { .. }
            | Mutation::AbandonObjectWrite { .. } => {
                Err(MetaError::Engine("nested storage operation".into()))
            }
            Mutation::DeleteWithActivity { .. } => {
                Err(MetaError::Engine("nested delete operation".into()))
            }
            Mutation::BeginStorageGeneration { generation } => {
                Ok(storage::begin(st, generation.clone()))
            }
            Mutation::PrepareStorageRestore { generation } => {
                storage::prepare_restore(st, generation.clone())
            }
            Mutation::Storage { bucket, operation } => storage::apply(st, bucket, operation),
            Mutation::SetArchive(update) => st.set_archive(update),
            Mutation::ListStorageIntents { generation, limit } => {
                storage::recover(st, generation, *limit)
            }
            Mutation::ClaimStorageCleanup {
                generation,
                limit,
                now,
                lease_secs,
            } => storage::claim(st, generation, *limit, *now, *lease_secs),
            Mutation::ReplicationUpload { bucket, operation } => {
                replication_upload::apply(st, bucket, operation)
            }
            Mutation::ClaimReplicationUploadCleanup {
                limit,
                now,
                lease_secs,
            } => replication_upload::claim(st, *limit, *now, *lease_secs),
            Mutation::GuardObjectVersion {
                bucket,
                key,
                version_id,
                expected_row_id,
                expected_updated_at,
                operation,
            } => {
                let vk = (
                    bucket.as_str().to_owned(),
                    key.as_str().to_owned(),
                    version_id.as_str().to_owned(),
                );
                let matches = st.versions.get(&vk).is_some_and(|row| {
                    row.id.as_str() == expected_row_id.as_str()
                        && row.updated_at == *expected_updated_at
                });
                if !matches {
                    return Err(MetaError::ObjectVersionNotFound);
                }
                match operation.as_ref() {
                    operation @ (Mutation::PutObjectTags { .. }
                    | Mutation::DeleteObjectTags { .. }
                    | Mutation::SetObjectAcl { .. }
                    | Mutation::SetObjectRetention { .. }
                    | Mutation::SetObjectLegalHold { .. }) => State::apply_inner(st, operation),
                    _ => Err(MetaError::Engine(
                        "guarded object version mutation is not metadata-only".into(),
                    )),
                }
            }
            Mutation::PutObjectVersion {
                row,
                precondition,
                initial_state,
                replication,
            } => {
                st.check_precondition(row.bucket.as_str(), row.key.as_str(), precondition)?;
                let _ = st.strict_object_lock_configuration(&row.bucket)?;
                st.ensure_version_replacement_unprotected(row.as_ref())?;
                let lock = st.validate_initial_state(row.as_ref(), initial_state)?;
                let version_id = row.version_id.clone();
                let version_key = State::version_key(row.as_ref());
                let tags = if row.is_delete_marker {
                    Vec::new()
                } else {
                    initial_state.tags.clone()
                };
                State::validate_initial_tags(&tags)?;
                st.validate_outbox_inserts(replication)?;
                let superseded = st.upsert_version(row.as_ref())?;
                if row.cold_locator.is_none() {
                    st.replace_initial_state(version_key, tags, lock);
                } else {
                    st.replace_lock_state(version_key, lock);
                }
                for entry in replication {
                    st.outbox.push(entry.clone());
                }
                let outcome = MutationOutcome::Put {
                    superseded,
                    version_id,
                };
                Ok(outcome)
            }
            Mutation::ResolveObjectWrite {
                bucket,
                key,
                version_id,
                row_id,
                storage_path,
            } => {
                let vk = (
                    bucket.as_str().to_owned(),
                    key.as_str().to_owned(),
                    version_id.as_str().to_owned(),
                );
                let referenced = st.versions.get(&vk).is_some_and(|row| {
                    row.id == *row_id && row.storage_path.as_ref() == Some(storage_path)
                });
                Ok(MutationOutcome::ObjectWriteResolved { referenced })
            }
            Mutation::CreateDeleteMarker {
                bucket,
                key,
                version_id,
                owner_id,
                now,
                bypass,
                expected_current,
                replication,
            } => {
                if let Some(expected) = expected_current {
                    let still_current = st.versions.values().any(|row| {
                        row.bucket == *bucket
                            && row.key == *key
                            && row.version_id == expected.version_id
                            && row.updated_at == expected.updated_at
                            && row.is_latest
                            && !row.is_delete_marker
                    });
                    if !still_current {
                        return Ok(MutationOutcome::DeleteNotApplied);
                    }
                }
                let row = ObjectVersionRow {
                    id: uuid_like(version_id),
                    bucket: bucket.clone(),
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
                    compression: crate::object::CompressionDescriptor::Uncompressed,
                    storage_class: crate::object::StorageClass::Standard,
                    cold_locator: None,
                    owner_id: owner_id.clone(),
                    user_metadata: Vec::new(),
                    acl: None,
                    checksums: Vec::new(),
                    sse_descriptor: None,
                    replication_status: None,
                    internal_blake3: None,
                    internal_sha256: None,
                    replicated_at: None,
                    created_at: *now,
                    updated_at: *now,
                    multipart_parts: None,
                };
                // Presence of a malformed/disabled lock configuration is itself fatal. A generated
                // marker receives neither tags nor default retention.
                let _ = st.strict_object_lock_configuration(bucket)?;
                let vk = State::version_key(&row);
                let current_lock = st.strict_lock_state(&vk)?;
                if st.versions.contains_key(&vk)
                    && (current_lock.legal_hold
                        || current_lock.retention.is_some_and(|retention| {
                            retention.retain_until > *now
                                && (retention.mode == ObjectLockMode::Compliance
                                    || *bypass != GovernanceBypass::Authorized)
                        }))
                {
                    return Ok(MutationOutcome::DeleteProtected);
                }
                st.validate_outbox_inserts(replication)?;
                let freed = st.upsert_version(&row)?;
                st.replace_initial_state(vk, Vec::new(), ObjectLockState::default());
                for entry in replication {
                    st.outbox.push(entry.clone());
                }
                Ok(MutationOutcome::DeleteMarker {
                    version_id: version_id.clone(),
                    freed,
                })
            }
            Mutation::DeleteVersion {
                bucket,
                key,
                version_id,
                expected_row_id,
                expected_updated_at,
                require_sole_key_version,
                now,
                bypass,
            } => {
                let vk = (
                    bucket.as_str().to_owned(),
                    key.as_str().to_owned(),
                    version_id.as_str().to_owned(),
                );
                // Compare-and-delete guards (mirrors the SQL engines): lifecycle must still name
                // the exact metadata row it enumerated. The row id closes the same-version,
                // same-timestamp sentinel-overwrite gap; the timestamp remains defense in depth.
                if let Some(expected) = expected_row_id
                    && st.versions.get(&vk).map(|r| r.id.as_str()) != Some(expected.as_str())
                {
                    return Ok(MutationOutcome::DeleteNotApplied);
                }
                if let Some(expected) = expected_updated_at
                    && st.versions.get(&vk).map(|r| r.updated_at) != Some(*expected)
                {
                    return Ok(MutationOutcome::DeleteNotApplied);
                }
                if *require_sole_key_version {
                    let key_versions = st
                        .versions
                        .values()
                        .filter(|row| row.bucket == *bucket && row.key == *key)
                        .collect::<Vec<_>>();
                    let guarded_marker = key_versions.len() == 1
                        && key_versions[0].version_id == *version_id
                        && key_versions[0].is_latest
                        && key_versions[0].is_delete_marker;
                    if !guarded_marker {
                        return Ok(MutationOutcome::DeleteNotApplied);
                    }
                }
                if !st.versions.contains_key(&vk) {
                    return Ok(MutationOutcome::DeleteNotApplied);
                }
                let _ = st.strict_object_lock_configuration(bucket)?;
                let lock = st.strict_lock_state(&vk)?;
                let protected = lock.legal_hold
                    || lock.retention.is_some_and(|retention| {
                        retention.retain_until > *now
                            && (retention.mode == ObjectLockMode::Compliance
                                || *bypass != GovernanceBypass::Authorized)
                    });
                if protected {
                    return Ok(MutationOutcome::DeleteProtected);
                }
                st.forget_archive_version(&vk);
                let removed = st.versions.remove(&vk);
                st.tags.remove(&vk);
                st.locks.remove(&vk);
                st.invalid_lock_rows.remove(&vk);
                let freed = removed.as_ref().and_then(|r| r.storage_path.clone());
                if let Some(path) = &freed {
                    storage::enqueue_object(st, bucket, path)?;
                }
                let was_latest = removed.as_ref().is_some_and(|r| r.is_latest);
                let mut promoted = false;
                if was_latest
                    && let Some(next) = st
                        .versions
                        .values_mut()
                        .filter(|r| {
                            r.bucket.as_str() == bucket.as_str() && r.key.as_str() == key.as_str()
                        })
                        .max_by(|a, b| a.version_id.as_str().cmp(b.version_id.as_str()))
                {
                    next.is_latest = true;
                    let promoted_key = State::version_key(next);
                    st.sync_archive_projection(&promoted_key);
                    promoted = true;
                }
                Ok(MutationOutcome::Deleted {
                    freed,
                    promoted_latest: promoted,
                })
            }
            Mutation::CreateMultipart { session, limits } => {
                st.validate_explicit_lock_intent(
                    &session.bucket,
                    session.lock_intent,
                    session.created_at,
                    false,
                )?;
                let bucket_active = st
                    .multipart
                    .values()
                    .filter(|existing| existing.bucket == session.bucket)
                    .count() as u32;
                let principal_active = st
                    .multipart
                    .values()
                    .filter(|existing| existing.initiated_by == session.initiated_by)
                    .count() as u32;
                if bucket_active >= limits.max_active_uploads_per_bucket
                    || principal_active >= limits.max_active_uploads_per_principal
                {
                    return Err(MetaError::QuotaExceeded);
                }
                let id = session.upload_id.clone();
                st.multipart
                    .insert(id.as_str().to_owned(), (**session).clone());
                Ok(MutationOutcome::MultipartCreated(id))
            }
            Mutation::ReserveMultipartPart {
                upload_id,
                part_number,
                attempt_id,
                reserved_bytes,
                max_parts_per_upload,
                now,
            } => {
                if storage::baseline_state(st).legacy_accounting_hold {
                    return Err(MetaError::Engine(
                        "storage baseline accounting is held".into(),
                    ));
                }

                let session = st
                    .multipart
                    .get(upload_id.as_str())
                    .filter(|session| session.status == MultipartStatus::Active)
                    .cloned()
                    .ok_or(MetaError::MultipartNotActive)?;
                if let Some(existing) = st.multipart_reservations.get(attempt_id) {
                    if existing.upload_id == *upload_id
                        && existing.part_number == *part_number
                        && existing.reserved_bytes == *reserved_bytes
                    {
                        return Ok(MutationOutcome::MultipartReserved);
                    }
                    return Err(MetaError::QuotaExceeded);
                }
                if st.multipart_reservations.values().any(|reservation| {
                    &reservation.upload_id == upload_id && reservation.part_number == *part_number
                }) {
                    return Err(MetaError::QuotaExceeded);
                }
                let mut part_numbers: HashSet<u16> = st
                    .parts
                    .keys()
                    .filter(|(upload, _)| upload == upload_id.as_str())
                    .map(|(_, number)| *number)
                    .collect();
                part_numbers.extend(
                    st.multipart_reservations
                        .values()
                        .filter(|reservation| &reservation.upload_id == upload_id)
                        .map(|reservation| reservation.part_number),
                );
                if !part_numbers.contains(part_number)
                    && part_numbers.len() >= usize::from(*max_parts_per_upload)
                {
                    return Err(MetaError::QuotaExceeded);
                }

                if let Some(quota) = st.bucket_quotas.get(session.bucket.as_str()) {
                    let committed: u64 = st
                        .versions
                        .values()
                        .filter(|version| version.bucket == session.bucket)
                        .map(|version| version.size_logical)
                        .sum();
                    if committed
                        .saturating_add(st.multipart_staged_for_bucket(session.bucket.as_str()))
                        .saturating_add(*reserved_bytes)
                        > *quota
                    {
                        return Err(MetaError::QuotaExceeded);
                    }
                }
                if let Some(quota) = st
                    .users
                    .get(&session.initiated_by.0)
                    .and_then(|record| record.user.quota_bytes)
                {
                    let committed: u64 = st
                        .versions
                        .values()
                        .filter(|version| version.owner_id == session.initiated_by)
                        .map(|version| version.size_logical)
                        .sum();
                    if committed
                        .saturating_add(st.multipart_staged_for_principal(&session.initiated_by.0))
                        .saturating_add(*reserved_bytes)
                        > quota
                    {
                        return Err(MetaError::QuotaExceeded);
                    }
                }
                if let Some(active) = st.multipart.get_mut(upload_id.as_str()) {
                    active.updated_at = *now;
                }
                st.multipart_reservations.insert(
                    attempt_id.clone(),
                    MultipartReservation {
                        attempt_id: attempt_id.clone(),
                        upload_id: upload_id.clone(),
                        part_number: *part_number,
                        reserved_bytes: *reserved_bytes,
                        created_at: *now,
                    },
                );
                Ok(MutationOutcome::MultipartReserved)
            }
            Mutation::ReleaseMultipartReservation {
                upload_id,
                attempt_id,
            } => {
                if st
                    .multipart_reservations
                    .get(attempt_id)
                    .is_some_and(|reservation| reservation.upload_id == *upload_id)
                    && !storage::reservation_owned(st, attempt_id)
                {
                    st.multipart_reservations.remove(attempt_id);
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::RecordPart {
                upload_id,
                attempt_id,
                part,
            } => Self::record_part(st, upload_id.clone(), attempt_id.clone(), part.clone()),
            Mutation::ResolveMultipartPartWrite {
                upload_id,
                part_number,
                storage_path,
            } => {
                let referenced = st
                    .parts
                    .get(&(upload_id.as_str().to_owned(), *part_number))
                    .is_some_and(|part| part.storage_path == *storage_path);
                Ok(MutationOutcome::MultipartPartWriteResolved { referenced })
            }
            Mutation::ReleaseMultipartCleanup { cleanup_id } => {
                if !storage::exact_quota(st, cleanup_id) {
                    st.multipart_cleanups.remove(cleanup_id);
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::ReleaseMultipartUploadCleanups { upload_id } => {
                let legacy: Vec<_> = st
                    .multipart_cleanups
                    .values()
                    .filter(|cleanup| {
                        cleanup.upload_id == *upload_id && !storage::exact_quota(st, &cleanup.id)
                    })
                    .map(|cleanup| cleanup.id.clone())
                    .collect();
                for id in legacy {
                    st.multipart_cleanups.remove(&id);
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::RecoverMultipartStagingAccounting { limit } => {
                let limit = (*limit).clamp(1, 1_000) as usize;
                let mut reservations: Vec<_> = st
                    .multipart_reservations
                    .values()
                    .filter(|row| !storage::reservation_owned(st, &row.attempt_id))
                    .cloned()
                    .collect();
                reservations.sort_by(|a, b| {
                    a.created_at
                        .cmp(&b.created_at)
                        .then_with(|| a.attempt_id.cmp(&b.attempt_id))
                });
                let mut released = 0u64;
                for reservation in reservations.into_iter().take(limit) {
                    st.multipart_reservations.remove(&reservation.attempt_id);
                    released += 1;
                }
                if released < limit as u64 {
                    let mut cleanups: Vec<_> = st
                        .multipart_cleanups
                        .values()
                        .filter(|row| !storage::exact_quota(st, &row.id))
                        .cloned()
                        .collect();
                    cleanups.sort_by(|a, b| {
                        a.created_at
                            .cmp(&b.created_at)
                            .then_with(|| a.id.cmp(&b.id))
                    });
                    for cleanup in cleanups
                        .into_iter()
                        .take(limit.saturating_sub(released as usize))
                    {
                        st.multipart_cleanups.remove(&cleanup.id);
                        released += 1;
                    }
                }
                Ok(MutationOutcome::MultipartAccountingReleased(released))
            }
            Mutation::ClaimMultipart {
                upload_id,
                claim_token,
            } => Self::claim_multipart(st, upload_id.clone(), claim_token.clone()),
            Mutation::ReleaseMultipartClaim {
                upload_id,
                claim_token,
            } => {
                let owns_claim = st
                    .multipart_claims
                    .get(upload_id.as_str())
                    .is_some_and(|stored| stored == claim_token);
                let outcome = match st.multipart.get_mut(upload_id.as_str()) {
                    Some(s) if s.status == MultipartStatus::Completing && owns_claim => {
                        s.status = MultipartStatus::Active;
                        st.multipart_claims.remove(upload_id.as_str());
                        ClaimReleaseOutcome::Released
                    }
                    Some(_) | None => ClaimReleaseOutcome::NotOwner,
                };
                Ok(MutationOutcome::MultipartClaimRelease(outcome))
            }
            Mutation::RecoverMultipartClaims => {
                for session in st.multipart.values_mut() {
                    if session.status == MultipartStatus::Completing {
                        session.status = MultipartStatus::Active;
                    }
                }
                st.multipart_claims.clear();
                Ok(MutationOutcome::Ack)
            }
            Mutation::CompleteMultipart {
                upload_id,
                claim_token,
                row,
                precondition,
                replication,
            } => {
                let owns_claim = st
                    .multipart_claims
                    .get(upload_id.as_str())
                    .is_some_and(|stored| stored == claim_token);
                if !matches!(
                    st.multipart.get(upload_id.as_str()),
                    Some(s)
                        if s.status == MultipartStatus::Completing
                            && owns_claim
                            && s.bucket == row.bucket
                            && s.key == row.key
                ) {
                    return Ok(MutationOutcome::MultipartTerminal(
                        MultipartTerminalOutcome::NotOwner,
                    ));
                }
                let session = st
                    .multipart
                    .get(upload_id.as_str())
                    .cloned()
                    .ok_or(MetaError::MultipartNotActive)?;
                let initial_state = crate::meta::InitialObjectState {
                    tags: session.initial_tags,
                    lock_intent: session.lock_intent,
                };
                st.check_precondition(row.bucket.as_str(), row.key.as_str(), precondition)?;
                let _ = st.strict_object_lock_configuration(&row.bucket)?;
                st.ensure_version_replacement_unprotected(row.as_ref())?;
                let lock = st.validate_initial_state(row.as_ref(), &initial_state)?;
                let version_id = row.version_id.clone();
                let version_key = State::version_key(row.as_ref());
                let tags = if row.is_delete_marker {
                    Vec::new()
                } else {
                    initial_state.tags
                };
                State::validate_initial_tags(&tags)?;
                st.validate_outbox_inserts(replication)?;
                let superseded = st.upsert_version(row.as_ref())?;
                st.replace_initial_state(version_key, tags, lock);
                st.retire_multipart(upload_id)?;
                for entry in replication {
                    st.outbox.push(entry.clone());
                }
                let outcome =
                    MutationOutcome::MultipartTerminal(MultipartTerminalOutcome::Completed {
                        superseded,
                        version_id,
                    });
                Ok(outcome)
            }
            Mutation::AbortMultipart(upload_id) => {
                let active = matches!(
                    st.multipart.get(upload_id.as_str()),
                    Some(s) if s.status == MultipartStatus::Active
                );
                let outcome = if active {
                    st.retire_multipart(upload_id)?;
                    MultipartTerminalOutcome::Aborted
                } else {
                    MultipartTerminalOutcome::NotOwner
                };
                Ok(MutationOutcome::MultipartTerminal(outcome))
            }
            Mutation::CreateBucket(bucket) => {
                if !bucket.incarnation_id.is_well_formed() {
                    return Err(MetaError::Engine(
                        "bucket creation requires a canonical incarnation id".into(),
                    ));
                }
                if st.buckets.contains_key(bucket.name.as_str())
                    || st
                        .buckets
                        .values()
                        .any(|existing| existing.incarnation_id == bucket.incarnation_id)
                {
                    return Err(MetaError::Conflict);
                }
                st.buckets
                    .insert(bucket.name.as_str().to_owned(), (**bucket).clone());
                Ok(MutationOutcome::Ack)
            }
            Mutation::CreateObjectLockBucket(bucket) => {
                if bucket.versioning != VersioningState::Enabled {
                    return Err(MetaError::InvalidBucketState);
                }
                if !bucket.incarnation_id.is_well_formed() {
                    return Err(MetaError::Engine(
                        "bucket creation requires a canonical incarnation id".into(),
                    ));
                }
                if st.buckets.contains_key(bucket.name.as_str())
                    || st
                        .buckets
                        .values()
                        .any(|existing| existing.incarnation_id == bucket.incarnation_id)
                {
                    return Err(MetaError::Conflict);
                }
                let name = bucket.name.as_str().to_owned();
                let config = ObjectLockConfiguration {
                    enabled: true,
                    default_retention: None,
                };
                let doc = ConfigDoc(
                    serde_json::to_string(&config)
                        .map_err(|error| MetaError::Engine(error.to_string()))?,
                );
                st.buckets.insert(name.clone(), (**bucket).clone());
                st.config.insert((name, ConfigAspect::ObjectLock), doc);
                Ok(MutationOutcome::Ack)
            }
            Mutation::DeleteBucket(name) => {
                // Reject atomically if the bucket still holds objects OR in-progress multipart
                // uploads (mirrors the SQL engines' in-savepoint guard, audit 2026-07).
                let has_versions = st
                    .versions
                    .values()
                    .any(|r| r.bucket.as_str() == name.as_str());
                let has_multipart = st
                    .multipart
                    .values()
                    .any(|s| s.bucket.as_str() == name.as_str());
                if has_versions || has_multipart {
                    return Err(MetaError::NotEmpty);
                }
                storage::cancel_bucket(st, name);
                st.buckets.remove(name.as_str());
                // Mirror the SQL backends, where `DELETE FROM buckets` takes the quota column with
                // it: drop the bucket's quota, and its per-bucket usage-analytics rows, so deleting a
                // bucket takes both with it (non-bucket analytics rows, keyed "", stay).
                st.bucket_quotas.remove(name.as_str());
                st.request_metrics
                    .retain(|(_, _, bucket, _), _| bucket.as_str() != name.as_str());
                st.shares
                    .retain(|_, share| share.bucket.as_str() != name.as_str());
                let retained_share_ids: HashSet<String> = st.shares.keys().cloned().collect();
                st.share_ids_by_hash
                    .retain(|_, id| retained_share_ids.contains(id));
                st.config
                    .retain(|(bucket, _), _| bucket.as_str() != name.as_str());
                Ok(MutationOutcome::Ack)
            }
            Mutation::SetBucketConfig {
                bucket,
                aspect,
                doc,
            } => {
                if *aspect == ConfigAspect::ObjectLock {
                    return Err(MetaError::InvalidBucketState);
                }
                let k = (bucket.as_str().to_owned(), *aspect);
                match doc {
                    Some(d) => {
                        st.config.insert(k, d.clone());
                    }
                    None => {
                        st.config.remove(&k);
                    }
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::SetBucketConfigCas {
                bucket,
                aspect,
                expected,
                doc,
            } => {
                if *aspect == ConfigAspect::ObjectLock {
                    return Err(MetaError::InvalidBucketState);
                }
                let k = (bucket.as_str().to_owned(), *aspect);
                let matches = match (expected, st.config.get(&k)) {
                    (None, None) => true,
                    (Some(expected), Some(current)) => expected.0 == current.0,
                    _ => false,
                };
                if !matches {
                    return Err(MetaError::PreconditionFailed);
                }
                match doc {
                    Some(d) => {
                        st.config.insert(k, d.clone());
                    }
                    None => {
                        st.config.remove(&k);
                    }
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::CompareAndSetBucketConfig {
                bucket,
                aspect,
                expected,
                doc,
            } => {
                if *aspect == ConfigAspect::ObjectLock {
                    return Err(MetaError::InvalidBucketState);
                }
                let k = (bucket.as_str().to_owned(), *aspect);
                let current = st.config.get(&k).map(|d| d.0.clone());
                if current != expected.as_ref().map(|d| d.0.clone()) {
                    return Ok(MutationOutcome::BucketConfigCompareAndSet { applied: false });
                }
                match doc {
                    Some(d) => {
                        st.config.insert(k, d.clone());
                    }
                    None => {
                        st.config.remove(&k);
                    }
                }
                Ok(MutationOutcome::BucketConfigCompareAndSet { applied: true })
            }
            Mutation::UpdateObjectLockConfiguration {
                bucket,
                default_retention,
            } => {
                if let Some(default) = default_retention {
                    default
                        .validate()
                        .map_err(|_| MetaError::InvalidObjectLockState)?;
                }
                let key = (bucket.as_str().to_owned(), ConfigAspect::ObjectLock);
                if !st.config.contains_key(&key)
                    || st
                        .buckets
                        .get(bucket.as_str())
                        .is_none_or(|stored| stored.versioning != VersioningState::Enabled)
                {
                    return Err(MetaError::InvalidBucketState);
                }
                let config = ObjectLockConfiguration {
                    enabled: true,
                    default_retention: *default_retention,
                };
                st.config.insert(
                    key,
                    ConfigDoc(
                        serde_json::to_string(&config)
                            .map_err(|error| MetaError::Engine(error.to_string()))?,
                    ),
                );
                Ok(MutationOutcome::Ack)
            }
            Mutation::SetObjectRetention {
                bucket,
                key,
                version_id,
                retention,
                now,
                bypass,
            } => {
                let vk = (
                    bucket.as_str().to_owned(),
                    key.as_str().to_owned(),
                    version_id.as_str().to_owned(),
                );
                if !st.versions.contains_key(&vk) {
                    return Err(MetaError::ObjectVersionNotFound);
                }
                if st.strict_object_lock_configuration(bucket)?.is_none() {
                    return Err(MetaError::InvalidBucketState);
                }
                if retention
                    .as_ref()
                    .is_some_and(|candidate| candidate.retain_until <= *now)
                {
                    return Err(MetaError::InvalidObjectLockState);
                }
                let mut state = st.strict_lock_state(&vk)?;
                if let Some(current) = state
                    .retention
                    .filter(|current| current.retain_until > *now)
                {
                    let weakening = State::retention_change_is_weakening(current, *retention);
                    if current.mode == ObjectLockMode::Compliance && weakening {
                        return Err(MetaError::ObjectProtected);
                    }
                    if current.mode == ObjectLockMode::Governance
                        && weakening
                        && *bypass != GovernanceBypass::Authorized
                    {
                        return Err(MetaError::ObjectProtected);
                    }
                }
                state.retention = *retention;
                st.replace_lock_state(vk, state);
                Ok(MutationOutcome::Ack)
            }
            Mutation::SetObjectLegalHold {
                bucket,
                key,
                version_id,
                on,
            } => {
                let vk = (
                    bucket.as_str().to_owned(),
                    key.as_str().to_owned(),
                    version_id.as_str().to_owned(),
                );
                if !st.versions.contains_key(&vk) {
                    return Err(MetaError::ObjectVersionNotFound);
                }
                if st.strict_object_lock_configuration(bucket)?.is_none() {
                    return Err(MetaError::InvalidBucketState);
                }
                let mut state = st.strict_lock_state(&vk)?;
                state.legal_hold = *on;
                st.replace_lock_state(vk, state);
                Ok(MutationOutcome::Ack)
            }
            Mutation::SetVersioning { bucket, state } => {
                if *state != VersioningState::Enabled
                    && st
                        .config
                        .contains_key(&(bucket.as_str().to_owned(), ConfigAspect::ObjectLock))
                {
                    return Err(MetaError::InvalidBucketState);
                }
                if *state == VersioningState::Unversioned
                    && st
                        .buckets
                        .get(bucket.as_str())
                        .is_some_and(|b| b.versioning != VersioningState::Unversioned)
                {
                    return Err(MetaError::InvalidBucketState);
                }
                if let Some(b) = st.buckets.get_mut(bucket.as_str()) {
                    b.versioning = *state;
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::SetOwnership { bucket, mode } => {
                if let Some(b) = st.buckets.get_mut(bucket.as_str()) {
                    b.ownership_mode = *mode;
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::SetBucketQuota {
                bucket,
                quota_bytes,
            } => {
                // The double does not enforce the quota (that lives in the SQLite writer's commit
                // transaction); it records the configured value so `get_bucket_quota` reads it back.
                match quota_bytes {
                    Some(q) => {
                        st.bucket_quotas.insert(bucket.as_str().to_owned(), *q);
                    }
                    None => {
                        st.bucket_quotas.remove(bucket.as_str());
                    }
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::SetBucketCompression { bucket, policy } => {
                if let Some(b) = st.buckets.get_mut(bucket.as_str()) {
                    b.compression = *policy;
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::SetUserPolicy { user_id, policy } => {
                st.revoke_oidc_user(user_id);
                match policy {
                    Some(doc) => st
                        .user_policies
                        .insert(user_id.0.as_str().to_owned(), doc.clone()),
                    None => st.user_policies.remove(user_id.0.as_str()),
                };
                Ok(MutationOutcome::Ack)
            }
            Mutation::SetUserQuota {
                user_id,
                quota_bytes,
            } => {
                if let Some(record) = st.users.get_mut(&user_id.0) {
                    record.user.quota_bytes = *quota_bytes;
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::RetryFailedReplication { bucket, now } => {
                for e in &mut st.outbox {
                    if e.status == ReplicationStatus::Failed
                        && bucket
                            .as_ref()
                            .is_none_or(|b| e.bucket.as_str() == b.as_str())
                    {
                        e.status = ReplicationStatus::Pending;
                        e.claim_token = None;
                        e.next_attempt_at = *now;
                        e.attempts = 0;
                        e.lease_until = None;
                    }
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::RequeueReplicationVersions {
                bucket,
                only_encrypted,
                now,
                after_key,
                limit,
            } => {
                // Mirrors both engines: page over KEYS (never rows), then move every terminal row of
                // every key in the page — outbox half and version-ledger half — from the SAME page.
                // `completed`/`failed` only: `replica` is never resurrected, `pending`/`claimed` is
                // live work.
                //
                // The key-atomicity is the whole point and must be faithful here too, because
                // downstream tests trust this double as the reference engine. Taking the first
                // `limit` ROWS in insertion order (what this used to do) can requeue a key's NEWER
                // `completed` version in one batch and its OLDER `failed` version in a later one;
                // the heartbeat ships the newer one in between and the mirror reverts to the old
                // bytes, or resurrects a key deleted by a newer delete marker.
                //
                // `only_encrypted` is a KEY-level predicate in both engines (the correlated EXISTS
                // omits `version_id`), so it is one here too.
                let encrypted_keys: std::collections::HashSet<String> = st
                    .versions
                    .iter()
                    .filter(|((b, _, _), r)| b == bucket.as_str() && r.sse_descriptor.is_some())
                    .map(|((_, k, _), _)| k.clone())
                    .collect();
                let in_scope = |key: &str| !*only_encrypted || encrypted_keys.contains(key);
                let past_cursor = |key: &str| after_key.as_deref().is_none_or(|after| key > after);

                // The page: distinct keys with terminal work, from the UNION of the outbox and the
                // ledger (a key whose outbox row was pruned still has a stamp to reset), ordered,
                // strictly after the cursor, capped at `limit` KEYS.
                let mut page: Vec<String> = st
                    .outbox
                    .iter()
                    .filter(|e| {
                        e.bucket.as_str() == bucket.as_str()
                            && matches!(
                                e.status,
                                ReplicationStatus::Completed | ReplicationStatus::Failed
                            )
                    })
                    .map(|e| e.key.as_str().to_owned())
                    .chain(
                        st.versions
                            .iter()
                            .filter(|((b, _, _), r)| {
                                b == bucket.as_str()
                                    && matches!(
                                        r.replication_status,
                                        Some(ReplicationStatus::Completed)
                                            | Some(ReplicationStatus::Failed)
                                    )
                            })
                            .map(|((_, k, _), _)| k.clone()),
                    )
                    .filter(|k| past_cursor(k) && in_scope(k))
                    .collect();
                page.sort();
                page.dedup();
                page.truncate(*limit as usize);
                let Some(page_end) = page.last().cloned() else {
                    return Ok(MutationOutcome::RowsRequeued {
                        rows: 0,
                        page_end: None,
                    });
                };
                let in_page: std::collections::HashSet<String> = page.into_iter().collect();

                let mut changed = 0u64;
                for e in st.outbox.iter_mut() {
                    if e.bucket.as_str() != bucket.as_str()
                        || !in_page.contains(e.key.as_str())
                        || !matches!(
                            e.status,
                            ReplicationStatus::Completed | ReplicationStatus::Failed
                        )
                    {
                        continue;
                    }
                    e.status = ReplicationStatus::Pending;
                    e.claim_token = None;
                    e.next_attempt_at = *now;
                    e.attempts = 0;
                    e.lease_until = None;
                    changed += 1;
                }
                // `replicated_at` is deliberately untouched — it records when the version last
                // SHIPPED, and the re-ship has not happened yet. Only `MarkReplicationDone` advances
                // it.
                //
                // The ledger half is NARROWER than the outbox half, exactly as in both SQL engines:
                // a version may only be flipped to `pending` if it is CURRENT (the resync backfill
                // enumerates `list_current`, so it will get a fresh entry) or if it still HAS an
                // outbox row for this exact (bucket, key, version_id) (the loop above just requeued
                // it). A non-current version whose outbox row was pruned has nothing that could ever
                // ship it, so marking it `pending` would be the ledger claiming queued work that no
                // queue holds — and the audit's `repair_pending` gauge could then never reach zero.
                //
                // The membership set is taken AFTER the outbox loop and ignores status on purpose:
                // those rows now read `pending`, and the question is only whether a row exists.
                let queued: std::collections::HashSet<(String, String)> = st
                    .outbox
                    .iter()
                    .filter(|e| e.bucket.as_str() == bucket.as_str())
                    .map(|e| (e.key.as_str().to_owned(), e.version_id.as_str().to_owned()))
                    .collect();
                for ((b, k, v), row) in st.versions.iter_mut() {
                    if b != bucket.as_str() || !in_page.contains(k) {
                        continue;
                    }
                    if !matches!(
                        row.replication_status,
                        Some(ReplicationStatus::Completed) | Some(ReplicationStatus::Failed)
                    ) {
                        continue;
                    }
                    if !row.is_latest && !queued.contains(&(k.clone(), v.clone())) {
                        continue;
                    }
                    row.replication_status = Some(ReplicationStatus::Pending);
                    changed += 1;
                }
                Ok(MutationOutcome::RowsRequeued {
                    rows: changed,
                    page_end: Some(page_end),
                })
            }
            Mutation::SetAccountPublicAccessBlock(bpa) => {
                st.account_bpa = *bpa;
                Ok(MutationOutcome::Ack)
            }
            Mutation::PutObjectTags {
                bucket,
                key,
                version_id,
                tags,
            } => {
                st.tags.insert(
                    (
                        bucket.as_str().to_owned(),
                        key.as_str().to_owned(),
                        version_id.as_str().to_owned(),
                    ),
                    tags.clone(),
                );
                Ok(MutationOutcome::Ack)
            }
            Mutation::DeleteObjectTags {
                bucket,
                key,
                version_id,
            } => {
                st.tags.remove(&(
                    bucket.as_str().to_owned(),
                    key.as_str().to_owned(),
                    version_id.as_str().to_owned(),
                ));
                Ok(MutationOutcome::Ack)
            }
            Mutation::SetObjectAcl {
                bucket,
                key,
                version_id,
                acl,
            } => {
                let vk = (
                    bucket.as_str().to_owned(),
                    key.as_str().to_owned(),
                    version_id.as_str().to_owned(),
                );
                if let Some(row) = st.versions.get_mut(&vk) {
                    row.acl = acl.clone();
                }
                st.sync_archive_projection(&vk);
                Ok(MutationOutcome::Ack)
            }
            Mutation::CreateUser(rec) => {
                let id = rec.user.id.clone();
                st.users.insert(id.to_string(), (**rec).clone());
                Ok(MutationOutcome::UserCreated(id))
            }
            Mutation::UpdateUser(rec) => {
                st.revoke_oidc_user(&rec.user.id);
                st.users.insert(rec.user.id.to_string(), (**rec).clone());
                Ok(MutationOutcome::Ack)
            }
            Mutation::DeactivateUser(id) => {
                if let Some(u) = st.users.get_mut(&id.to_string()) {
                    u.user.is_active = false;
                }
                st.revoke_oidc_user(id);
                Ok(MutationOutcome::Ack)
            }
            Mutation::PatchUser {
                user_id,
                role,
                is_active,
                updated_at,
                expected_updated_at,
            } => {
                let Some(record) = st.users.get_mut(user_id.0.as_str()) else {
                    return Err(MetaError::PreconditionFailed);
                };
                if record.user.updated_at != *expected_updated_at
                    || (role.is_none() && is_active.is_none())
                {
                    return Err(MetaError::PreconditionFailed);
                }
                if let Some(role) = role {
                    record.user.role = *role;
                }
                if let Some(active) = is_active {
                    record.user.is_active = *active;
                }
                record.user.updated_at = *updated_at;
                st.revoke_oidc_user(user_id);
                Ok(MutationOutcome::Ack)
            }
            Mutation::RotateUserCredentials {
                user_id,
                secret_hash,
                updated_at,
                expected_updated_at,
                expected_secret_hash,
            } => {
                let Some(record) = st.users.get_mut(user_id.0.as_str()) else {
                    return Err(MetaError::PreconditionFailed);
                };
                if record.user.updated_at != *expected_updated_at
                    || record.bearer_secret_hash.as_str() != expected_secret_hash.as_str()
                {
                    return Err(MetaError::PreconditionFailed);
                }
                record.bearer_secret_hash = secret_hash.clone();
                record.user.updated_at = *updated_at;
                st.revoke_oidc_user(user_id);
                Ok(MutationOutcome::Ack)
            }
            Mutation::DeleteUser(id) => {
                // Mirror the SQL backends, where `DELETE FROM users` takes the policy column with it:
                // drop the user record, its identity policy, and every session credential scoped to
                // it. (user_stats is deliberately preserved by the SQL backends and not modelled
                // here.)
                st.users.remove(&id.to_string());
                st.user_policies.remove(id.0.as_str());
                st.session_creds.retain(|_, r| &r.parent_user_id != id);
                st.revoke_oidc_user(id);
                st.oidc_identities.retain(|_, link| &link.user_id != id);
                Ok(MutationOutcome::Ack)
            }
            Mutation::SetOidcConfig(record) => {
                let current = st.oidc_config.as_ref();
                if current.map_or(0, |r| r.revision) != record.revision {
                    return Err(MetaError::PreconditionFailed);
                }
                let mut updated = (**record).clone();
                updated.revision = record
                    .revision
                    .checked_add(1)
                    .ok_or(MetaError::PreconditionFailed)?;
                if updated.client_secret_sealed.is_none() {
                    updated.client_secret_sealed =
                        current.and_then(|r| r.client_secret_sealed.clone());
                }
                st.oidc_config = Some(updated);
                st.oidc_sessions.clear();
                Ok(MutationOutcome::Ack)
            }
            Mutation::RewrapOidcSecret {
                expected,
                replacement,
            } => {
                let Some(record) = st
                    .oidc_config
                    .as_mut()
                    .filter(|record| record.client_secret_sealed.as_ref() == Some(expected))
                else {
                    return Err(MetaError::PreconditionFailed);
                };
                record.client_secret_sealed = Some(replacement.clone());
                Ok(MutationOutcome::Ack)
            }
            Mutation::FinishOidcLogin(login) => st.finish_oidc_login(login),
            Mutation::DeleteOidcSession(hash) => {
                st.oidc_sessions.remove(hash);
                Ok(MutationOutcome::Ack)
            }
            Mutation::RevokeOidcSessions => {
                st.oidc_sessions.clear();
                Ok(MutationOutcome::Ack)
            }
            Mutation::CreateSessionCredential(rec) => {
                st.session_creds
                    .insert(rec.access_key_id.clone(), (**rec).clone());
                Ok(MutationOutcome::Ack)
            }
            Mutation::CreateImportJob(rec) => {
                st.import_run_tokens.remove(&rec.id);
                st.import_jobs.insert(rec.id.clone(), (**rec).clone());
                Ok(MutationOutcome::Ack)
            }
            Mutation::UpdateImportJobProgress {
                id,
                run_token,
                buckets,
                objects_done,
                objects_total,
                bytes_done,
                bytes_total,
                last_error,
                lease_until,
                updated_at,
            } => {
                let current = st
                    .import_jobs
                    .get(id)
                    .filter(|j| j.state == ImportState::Running)
                    .is_some_and(|_| {
                        st.import_run_tokens.get(id).map(String::as_str) == Some(run_token.as_str())
                    });
                if !current {
                    return Err(MetaError::PreconditionFailed);
                }
                if let Some(j) = st.import_jobs.get_mut(id) {
                    j.buckets = buckets.clone();
                    j.objects_done = *objects_done;
                    j.objects_total = *objects_total;
                    j.bytes_done = *bytes_done;
                    j.bytes_total = *bytes_total;
                    j.last_error = last_error.clone();
                    j.lease_until = *lease_until;
                    j.updated_at = *updated_at;
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::SetImportJobState {
                id,
                state,
                last_error,
                lease_until,
                updated_at,
                allowed_from,
                expected_run_token,
                new_run_token,
            } => {
                if allowed_from.is_empty() {
                    return Err(MetaError::PreconditionFailed);
                }
                let matches = st.import_jobs.get(id).is_some_and(|j| {
                    allowed_from.contains(&j.state)
                        && expected_run_token.as_ref().is_none_or(|expected| {
                            st.import_run_tokens.get(id).map(String::as_str)
                                == Some(expected.as_str())
                        })
                });
                if !matches {
                    return Err(MetaError::PreconditionFailed);
                }
                if let Some(j) = st.import_jobs.get_mut(id) {
                    j.state = *state;
                    j.last_error = last_error.clone();
                    j.lease_until = *lease_until;
                    j.updated_at = *updated_at;
                }
                match new_run_token {
                    Some(token) => {
                        st.import_run_tokens.insert(id.clone(), token.clone());
                    }
                    None => {
                        st.import_run_tokens.remove(id);
                    }
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::PruneImportJobs { before_ms, limit } => {
                let limit = (*limit).clamp(1, MAX_IMPORT_JOB_PRUNE_BATCH) as usize;
                let ids: Vec<String> = st
                    .import_jobs
                    .iter()
                    .filter(|(_, job)| {
                        matches!(
                            job.state,
                            ImportState::Completed | ImportState::Failed | ImportState::Cancelled
                        ) && job.updated_at.0 < *before_ms
                    })
                    .take(limit)
                    .map(|(id, _)| id.clone())
                    .collect();
                for id in &ids {
                    st.import_jobs.remove(id);
                    st.import_run_tokens.remove(id);
                }
                Ok(MutationOutcome::ImportJobsPruned(ids.len() as u64))
            }
            Mutation::DeleteExpiredSessionCredentials { before } => {
                st.session_creds.retain(|_, r| r.expires_at >= *before);
                Ok(MutationOutcome::Ack)
            }
            Mutation::DeleteSessionCredential { access_key_id } => {
                st.session_creds.remove(access_key_id);
                Ok(MutationOutcome::Ack)
            }
            Mutation::RenewReplicationClaim {
                id,
                claim_token,
                now,
                lease_secs,
            } => {
                let until = lease_secs
                    .checked_mul(1000)
                    .and_then(|delta| now.0.checked_add(delta))
                    .filter(|_| *lease_secs > 0)
                    .ok_or_else(|| {
                        MetaError::Engine("invalid replication renewal duration".to_owned())
                    })?;
                let entry = st.outbox.iter_mut().find(|entry| {
                    entry.id.as_str() == id.as_str()
                        && entry.status == ReplicationStatus::Claimed
                        && entry.claim_token.as_ref() == Some(claim_token)
                        && entry.lease_until.is_some_and(|until| until >= *now)
                });
                if let Some(entry) = entry {
                    entry.lease_until = Some(Timestamp(until));
                    Ok(MutationOutcome::ReplicationClaimUpdated { applied: true })
                } else {
                    Ok(MutationOutcome::ReplicationClaimUpdated { applied: false })
                }
            }
            Mutation::ClaimReplicationBatch {
                limit,
                now,
                lease_secs,
            } => {
                let lease_until = Timestamp(now.0 + *lease_secs * 1000);
                // Due = pending, or claimed with an expired lease, and next_attempt_at has passed.
                let mut due: Vec<usize> = st
                    .outbox
                    .iter()
                    .enumerate()
                    .filter(|(_, e)| {
                        e.next_attempt_at <= *now
                            && (e.status == ReplicationStatus::Pending
                                || (e.status == ReplicationStatus::Claimed
                                    && e.lease_until.is_some_and(|l| l < *now)))
                    })
                    .map(|(i, _)| i)
                    .collect();
                // Order by priority DESC, then next_attempt_at ASC (mirroring the SQL claim).
                due.sort_by(|&a, &b| {
                    let (ea, eb) = (&st.outbox[a], &st.outbox[b]);
                    eb.priority
                        .cmp(&ea.priority)
                        .then(ea.next_attempt_at.cmp(&eb.next_attempt_at))
                });
                due.truncate(*limit as usize);
                let mut claimed = Vec::with_capacity(due.len());
                for i in due {
                    let e = &mut st.outbox[i];
                    e.status = ReplicationStatus::Claimed;
                    e.claim_token = Some(crate::id::ReplicationClaimToken::generate());
                    e.lease_until = Some(lease_until);
                    claimed.push(e.clone());
                }
                Ok(MutationOutcome::ReplicationBatch(claimed))
            }
            Mutation::MarkReplicationDone {
                id,
                now,
                claim_token,
            } => {
                if !st.outbox.iter().any(|entry| {
                    entry.id.as_str() == id.as_str()
                        && entry.status == ReplicationStatus::Claimed
                        && entry.claim_token.as_ref() == Some(claim_token)
                        && entry.lease_until.is_some_and(|until| until >= *now)
                }) {
                    return Ok(MutationOutcome::ReplicationClaimUpdated { applied: false });
                }

                let mut coords = None;
                if let Some(e) = st.outbox.iter_mut().find(|e| e.id.as_str() == id.as_str()) {
                    e.status = ReplicationStatus::Completed;
                    e.claim_token = None;
                    e.lease_until = None;
                    coords = Some((e.bucket.clone(), e.key.clone(), e.version_id.clone()));
                }
                // Stamp the version's replication_status too, mirroring the SQL engines' targeted
                // UPDATE inside MarkReplicationDone (audit 2026-07: the double previously updated only
                // the outbox entry, so object_replication_status diverged from the reference engine).
                if let Some((b, k, v)) = coords
                    && let Some(r) = st
                        .versions
                        .values_mut()
                        .find(|r| r.bucket == b && r.key == k && r.version_id == v)
                {
                    // Preserve a Replica marker for loop prevention (mirrors the SQL engines'
                    // `replication_status IS NOT 'replica'` guard).
                    if r.replication_status != Some(ReplicationStatus::Replica) {
                        r.replication_status = Some(ReplicationStatus::Completed);
                        // `replicated_at` moves in the same step as the status in both engines
                        // (schema v23) — it is what lets the replication audit tell a
                        // successful repair from a pre-fix ship.
                        r.replicated_at = Some(*now);
                    }
                }
                Ok(MutationOutcome::ReplicationClaimUpdated { applied: true })
            }
            Mutation::MarkReplicationFailed {
                claim_token,
                now,
                id,
                error,
                next_attempt_at,
            } => {
                if !st.outbox.iter().any(|entry| {
                    entry.id.as_str() == id.as_str()
                        && entry.status == ReplicationStatus::Claimed
                        && entry.claim_token.as_ref() == Some(claim_token)
                        && entry.lease_until.is_some_and(|until| until >= *now)
                }) {
                    return Ok(MutationOutcome::ReplicationClaimUpdated { applied: false });
                }

                let mut terminal_coords = None;
                if let Some(e) = st.outbox.iter_mut().find(|e| e.id.as_str() == id.as_str()) {
                    e.attempts += 1;
                    e.last_error = Some(error.clone());
                    match next_attempt_at {
                        // Reschedule: release the claim back to pending (mirrors the SQL
                        // `status='pending'` reset) so the entry is re-claimable after backoff.
                        Some(t) => {
                            e.next_attempt_at = *t;
                            e.status = ReplicationStatus::Pending;
                            e.claim_token = None;
                            e.lease_until = None;
                        }
                        None => {
                            e.status = ReplicationStatus::Failed;
                            e.claim_token = None;
                            e.lease_until = None;
                            terminal_coords =
                                Some((e.bucket.clone(), e.key.clone(), e.version_id.clone()));
                        }
                    }
                }
                // On a terminal failure, stamp the version failed via a targeted update (mirrors the
                // SQL engines; audit 2026-07).
                if let Some((b, k, v)) = terminal_coords
                    && let Some(r) = st
                        .versions
                        .values_mut()
                        .find(|r| r.bucket == b && r.key == k && r.version_id == v)
                    && r.replication_status != Some(ReplicationStatus::Replica)
                {
                    r.replication_status = Some(ReplicationStatus::Failed);
                }
                Ok(MutationOutcome::ReplicationClaimUpdated { applied: true })
            }
            Mutation::EnqueueReplication(entry) => {
                if entry.operation == crate::ReplicationOp::ObjectCreate
                    && st
                        .versions
                        .get(&(
                            entry.bucket.as_str().to_owned(),
                            entry.key.as_str().to_owned(),
                            entry.version_id.as_str().to_owned(),
                        ))
                        .is_some_and(|row| {
                            row.cold_locator.is_some()
                                || row.storage_class == StorageClass::ColdTier
                        })
                {
                    return Err(MetaError::InvalidBucketState);
                }
                // Idempotent on the entry id (mirrors INSERT OR IGNORE in the SQLite stores).
                if !st.outbox.iter().any(|e| e.id == entry.id) {
                    st.outbox.push((**entry).clone());
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::DeferReplication {
                claim_token,
                now,
                id,
                next_attempt_at,
                last_error,
            } => {
                if !st.outbox.iter().any(|entry| {
                    entry.id.as_str() == id.as_str()
                        && entry.status == ReplicationStatus::Claimed
                        && entry.claim_token.as_ref() == Some(claim_token)
                        && entry.lease_until.is_some_and(|until| until >= *now)
                }) {
                    return Ok(MutationOutcome::ReplicationClaimUpdated { applied: false });
                }

                // Release the claim and re-schedule WITHOUT touching `attempts` (mirrors the SQL
                // DeferReplication). COALESCE: a None last_error leaves the prior value intact.
                if let Some(e) = st.outbox.iter_mut().find(|e| e.id.as_str() == id.as_str()) {
                    e.status = ReplicationStatus::Pending;
                    e.claim_token = None;
                    e.lease_until = None;
                    e.next_attempt_at = *next_attempt_at;
                    if last_error.is_some() {
                        e.last_error = last_error.clone();
                    }
                }
                Ok(MutationOutcome::ReplicationClaimUpdated { applied: true })
            }
            Mutation::RecoverClaimedReplication => {
                // Startup recovery: release every orphaned `claimed` row back to `pending`.
                for e in st.outbox.iter_mut() {
                    if e.status == ReplicationStatus::Claimed {
                        e.status = ReplicationStatus::Pending;
                        e.claim_token = None;
                        e.lease_until = None;
                    }
                }
                for upload in st.replication_uploads.values_mut() {
                    upload.cleanup_token = None;
                    upload.lease_until = None;
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::PruneReplicationOutbox { before_ms } => {
                // Drop terminal (completed/failed) rows older than the horizon; keep outstanding work.
                st.outbox.retain(|e| {
                    !(matches!(
                        e.status,
                        ReplicationStatus::Completed | ReplicationStatus::Failed
                    ) && e.enqueued_at.0 < *before_ms)
                });
                Ok(MutationOutcome::Ack)
            }
            Mutation::PruneEventsOutbox { before_ms } => {
                // Drop terminally-failed webhook rows older than the horizon; keep outstanding work.
                st.webhook_outbox.retain(|e| {
                    !(e.status == WebhookStatus::Failed && e.next_attempt_at.0 < *before_ms)
                });
                Ok(MutationOutcome::Ack)
            }
            Mutation::EnqueueWebhooks(entries) => {
                for entry in entries {
                    if !st.webhook_outbox.iter().any(|e| e.id == entry.id) {
                        st.webhook_outbox.push(entry.clone());
                    }
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::ClaimWebhookBatch {
                limit,
                now,
                lease_secs,
            } => {
                let lease_until = Timestamp(now.0 + lease_secs * 1000);
                let mut due: Vec<usize> = st
                    .webhook_outbox
                    .iter()
                    .enumerate()
                    .filter(|(_, e)| {
                        e.next_attempt_at <= *now
                            && (e.status == WebhookStatus::Pending
                                || (e.status == WebhookStatus::Claimed
                                    && e.lease_until.is_some_and(|l| l < *now)))
                    })
                    .map(|(i, _)| i)
                    .collect();
                due.sort_by(|&a, &b| {
                    let (ea, eb) = (&st.webhook_outbox[a], &st.webhook_outbox[b]);
                    eb.priority
                        .cmp(&ea.priority)
                        .then(ea.next_attempt_at.cmp(&eb.next_attempt_at))
                });
                due.truncate(*limit as usize);
                let mut claimed = Vec::with_capacity(due.len());
                for i in due {
                    let e = &mut st.webhook_outbox[i];
                    e.status = WebhookStatus::Claimed;
                    e.lease_until = Some(lease_until);
                    claimed.push(e.clone());
                }
                Ok(MutationOutcome::WebhookBatch(claimed))
            }
            Mutation::MarkWebhookDone(id) => {
                // Delete the delivered/dropped entry (mirrors the SQLite stores' bounded outbox).
                st.webhook_outbox.retain(|e| e.id.as_str() != id.as_str());
                Ok(MutationOutcome::Ack)
            }
            Mutation::MarkWebhookFailed {
                id,
                error,
                next_attempt_at,
            } => {
                if let Some(e) = st
                    .webhook_outbox
                    .iter_mut()
                    .find(|e| e.id.as_str() == id.as_str())
                {
                    e.attempts += 1;
                    e.last_error = Some(error.clone());
                    match next_attempt_at {
                        Some(t) => {
                            e.next_attempt_at = *t;
                            e.status = WebhookStatus::Pending;
                            e.lease_until = None;
                        }
                        None => e.status = WebhookStatus::Failed,
                    }
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::CreateShare(s) => {
                if st.shares.contains_key(&s.id) || st.share_ids_by_hash.contains_key(&s.token_hash)
                {
                    return Err(MetaError::Conflict);
                }
                let id = s.id.clone();
                let token_hash = s.token_hash;
                st.shares.insert(id.clone(), (**s).clone());
                st.share_ids_by_hash.insert(token_hash, id);
                Ok(MutationOutcome::Ack)
            }
            Mutation::RevokeShare { id, now } => {
                if let Some(s) = st.shares.get_mut(id.as_str())
                    && s.revoked_at.is_none()
                {
                    s.revoked_at = Some(*now);
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::RecordActivity(entry) => {
                st.activity.push((**entry).clone());
                Ok(MutationOutcome::Ack)
            }
            Mutation::RecordRequestMetrics { rows, prune_before } => {
                for r in rows {
                    let cell = st
                        .request_metrics
                        .entry((
                            r.ts_bucket,
                            r.operation.clone(),
                            r.bucket.clone(),
                            r.status_class.clone(),
                        ))
                        .or_default();
                    cell.count += r.count;
                    cell.bytes_in += r.bytes_in;
                    cell.bytes_out += r.bytes_out;
                    cell.lat_sum_ms += r.lat_sum_ms;
                    for i in 0..LATENCY_BUCKETS {
                        cell.lat_hist[i] += r.lat_hist[i];
                    }
                }
                if let Some(before) = prune_before {
                    st.request_metrics.retain(|(ts, ..), _| *ts >= *before);
                }
                Ok(MutationOutcome::Ack)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::OwnershipMode;
    use crate::testing::FixtureMetadataStore;

    #[tokio::test]
    async fn shared_submit_applies_by_reference_and_releases_the_arc() {
        let store = InMemoryMetadataStore::new();
        let bucket = Bucket::new(
            BucketName::parse("shared-inmem").unwrap(),
            UserId("owner".to_owned()),
            Timestamp(1),
            VersioningState::Unversioned,
            OwnershipMode::BucketOwnerEnforced,
            "us-east-1".to_owned(),
            None,
        );
        let mutation = Arc::new(Mutation::CreateBucket(Box::new(bucket.clone())));
        let ptr = Arc::as_ptr(&mutation) as usize;
        store.submit_shared(Arc::clone(&mutation)).await.unwrap();
        assert!(store.get_bucket(&bucket.name).await.unwrap().is_some());
        assert_eq!(Arc::strong_count(&mutation), 1);
        assert_eq!(store.shared_submit_calls(), 1);
        assert_eq!(store.owned_submit_calls(), 0);
        assert_eq!(store.shared_submit_ptrs(), vec![ptr]);

        // The same Arc may be reused, and the owned entry point remains separate.
        store
            .submit_shared(Arc::clone(&mutation))
            .await
            .unwrap_err();
        assert_eq!(store.shared_submit_calls(), 2);
        assert_eq!(store.shared_submit_ptrs(), vec![ptr, ptr]);
        assert_eq!(Arc::strong_count(&mutation), 1);

        store
            .submit(Mutation::DeleteBucket(bucket.name.clone()))
            .await
            .unwrap();
        assert_eq!(store.owned_submit_calls(), 1);
        assert_eq!(store.shared_submit_calls(), 2);
    }

    // The in-memory double must mirror the SQL backends, where `DELETE FROM users` /
    // `DELETE FROM buckets` take the row's policy / quota columns with it. These guard against the
    // double silently diverging — returning a stale `Some(..)` where the real store returns `None`,
    // which would quietly weaken every downstream crate's tests that run against the double.
    #[tokio::test]
    async fn delete_user_clears_identity_policy() {
        let store = InMemoryMetadataStore::new();
        let id = UserId("alice".to_owned());
        store
            .submit(Mutation::SetUserPolicy {
                user_id: id.clone(),
                policy: Some("{\"Version\":\"2012-10-17\"}".to_owned()),
            })
            .await
            .unwrap();
        assert!(store.get_user_policy(&id).await.unwrap().is_some());
        store
            .submit(Mutation::DeleteUser(id.clone()))
            .await
            .unwrap();
        assert_eq!(
            store.get_user_policy(&id).await.unwrap(),
            None,
            "deleting a user must take its identity policy with it (mirrors DELETE FROM users)"
        );
    }

    /// A minimal current-version row for `key`; only the fields listing reads matter.
    fn list_row(bucket: &BucketName, key: &str) -> ObjectVersionRow {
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
            compression: crate::object::CompressionDescriptor::Uncompressed,
            storage_class: crate::object::StorageClass::Standard,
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

    /// GitHub #8: under a delimiter, the double's `next_cursor` must advance PAST the rolled-up
    /// group (an INCLUSIVE first-unreturned-key cursor, mirroring both SQL engines' `key >= cursor`
    /// re-seek), not name the last key it already returned. The old exclusive `next_cursor = last
    /// key returned` pointed INSIDE the final group, so resuming re-rolled that same CommonPrefix —
    /// a duplicate the real stores never emit. Drain a delimiter listing across a page boundary and
    /// assert every prefix and key appears exactly once.
    #[tokio::test]
    async fn delimiter_pagination_advances_past_a_common_prefix() {
        let store = InMemoryMetadataStore::new();
        let bucket = BucketName::parse("photos").unwrap();
        let fixture = store.begin_fixture().await.unwrap();
        store
            .submit(Mutation::CreateBucket(Box::new(Bucket {
                name: bucket.clone(),
                owner_id: UserId::generate(),
                created_at: Timestamp::EPOCH,
                incarnation_id: crate::BucketIncarnationId::generate(),
                versioning: VersioningState::Unversioned,
                ownership_mode: crate::OwnershipMode::BucketOwnerEnforced,
                region: "us-east-1".into(),
                compression: None,
            })))
            .await
            .unwrap();
        // Two groups (a/, b/) then a bare key. With max-keys=2 the first page is exactly the two
        // CommonPrefixes, so the page ENDS on the b/ group — the case the old cursor got wrong.
        for k in ["a/1", "a/2", "b/1", "b/2", "c"] {
            store
                .submit_fixture(
                    &fixture,
                    Mutation::PutObjectVersion {
                        row: Box::new(list_row(&bucket, k)),
                        precondition: Precondition::default(),
                        initial_state: crate::meta::InitialObjectState::default(),
                        replication: Vec::new(),
                    },
                )
                .await
                .unwrap();
        }

        let page1 = store
            .list_current(
                &bucket,
                &ListQuery {
                    delimiter: Some("/".to_owned()),
                    limit: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            page1.common_prefixes,
            vec!["a/".to_owned(), "b/".to_owned()]
        );
        assert!(page1.items.is_empty());
        assert!(page1.truncated);
        // INCLUSIVE cursor = the first key not yet returned, PAST the whole b/ group — exactly what
        // the SQL engines put here. The old double emitted "b/1" (the last key it returned, inside
        // the group), which then re-rolled "b/" on page 2.
        assert_eq!(page1.next_cursor.as_deref(), Some("c"));

        let page2 = store
            .list_current(
                &bucket,
                &ListQuery {
                    delimiter: Some("/".to_owned()),
                    cursor: page1.next_cursor.clone(),
                    limit: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        // The next page is just the bare key: no re-emitted "b/", no skipped "c".
        assert!(
            page2.common_prefixes.is_empty(),
            "resuming must not re-roll an already-returned CommonPrefix, got {:?}",
            page2.common_prefixes
        );
        assert_eq!(
            page2
                .items
                .iter()
                .map(|i| i.key.as_str())
                .collect::<Vec<_>>(),
            vec!["c"]
        );
        assert!(!page2.truncated);
        assert!(page2.next_cursor.is_none());
    }

    /// The inclusive cursor must also round-trip a plain (no-delimiter) listing without skipping the
    /// key it names: page 1 ends by naming the FIRST unreturned key, and consuming that cursor as an
    /// inclusive lower bound (`key >= cursor`) must return it, not step over it.
    #[tokio::test]
    async fn plain_pagination_inclusive_cursor_skips_no_key() {
        let store = InMemoryMetadataStore::new();
        let bucket = BucketName::parse("photos").unwrap();
        let fixture = store.begin_fixture().await.unwrap();
        store
            .submit(Mutation::CreateBucket(Box::new(Bucket {
                name: bucket.clone(),
                owner_id: UserId::generate(),
                created_at: Timestamp::EPOCH,
                incarnation_id: crate::BucketIncarnationId::generate(),
                versioning: VersioningState::Unversioned,
                ownership_mode: crate::OwnershipMode::BucketOwnerEnforced,
                region: "us-east-1".into(),
                compression: None,
            })))
            .await
            .unwrap();
        for k in ["a", "b", "c", "d"] {
            store
                .submit_fixture(
                    &fixture,
                    Mutation::PutObjectVersion {
                        row: Box::new(list_row(&bucket, k)),
                        precondition: Precondition::default(),
                        initial_state: crate::meta::InitialObjectState::default(),
                        replication: Vec::new(),
                    },
                )
                .await
                .unwrap();
        }

        let page1 = store
            .list_current(
                &bucket,
                &ListQuery {
                    limit: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            page1
                .items
                .iter()
                .map(|i| i.key.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b"]
        );
        assert_eq!(page1.next_cursor.as_deref(), Some("c"));

        let page2 = store
            .list_current(
                &bucket,
                &ListQuery {
                    cursor: page1.next_cursor.clone(),
                    limit: 2,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            page2
                .items
                .iter()
                .map(|i| i.key.as_str())
                .collect::<Vec<_>>(),
            vec!["c", "d"],
            "the inclusive cursor must return the key it names, not skip it"
        );
        assert!(!page2.truncated);
    }

    #[tokio::test]
    async fn delete_bucket_clears_quota() {
        let store = InMemoryMetadataStore::new();
        let bucket = BucketName::parse("photos").unwrap();
        store
            .submit(Mutation::CreateBucket(Box::new(Bucket {
                name: bucket.clone(),
                owner_id: UserId::generate(),
                created_at: Timestamp::EPOCH,
                incarnation_id: crate::BucketIncarnationId::generate(),
                versioning: VersioningState::Unversioned,
                ownership_mode: crate::OwnershipMode::BucketOwnerEnforced,
                region: "us-east-1".into(),
                compression: None,
            })))
            .await
            .unwrap();
        store
            .submit(Mutation::SetBucketQuota {
                bucket: bucket.clone(),
                quota_bytes: Some(4096),
            })
            .await
            .unwrap();
        assert_eq!(store.get_bucket_quota(&bucket).await.unwrap(), Some(4096));
        store
            .submit(Mutation::DeleteBucket(bucket.clone()))
            .await
            .unwrap();
        assert_eq!(
            store.get_bucket_quota(&bucket).await.unwrap(),
            None,
            "deleting a bucket must take its quota with it (mirrors DELETE FROM buckets)"
        );
    }
}
