//! [`ShardedMetadataStore`]: partitions the metadata across N independent stores by bucket name
//! (ARCH 30, Phase 3.2), so disjoint buckets commit through N independent single-writers in
//! parallel instead of contending on one. `CAIRN_META_SHARDS` selects N; the default `1` makes
//! this a pure pass-through (every route resolves to the one shard, every fan-out is over one
//! store), so a single-shard deployment is byte-for-byte the unsharded store.
//!
//! ## What shards by bucket and what does not
//! The **per-bucket** tables — `buckets`, `bucket_config`, `bucket_stats`, `object_versions`,
//! `object_tags`, and the per-object `replication_outbox` rows that ride the version write — live
//! on `shard_for_bucket(name)`. The **account-global** tables — `users`, `user_stats`,
//! `account_config`, `activity`, `request_metrics`, and object shares — live on shard 0, so the
//! identity/auth path and the analytics views consult one store. **Multipart** lives on the
//! bucket's shard (so `CompleteMultipart` inserts the version and deletes the session in one
//! transaction on one shard); since the multipart trait methods are keyed only by `upload_id`, the
//! owning shard is encoded into the id at `CreateMultipart` and decoded on every later op.
//!
//! ## Cross-shard operations
//! Reads that span buckets (`list_buckets`, `aggregate_counts`, `bucket_counts`, the global tag
//! browser, the stale-session sweep, the replication peeks) fan out to every shard and merge.
//! Claiming replication work draws from each shard up to the limit. Replication marks are
//! idempotent, so they fan out to every shard and only the owning shard's row changes. A user's
//! byte quota is projected to every shard on update and at startup, so each bucket shard enforces
//! its own buckets' bytes against that projection inside its write transaction; the cross-shard
//! total remains a documented per-shard relaxation versus the single-shard store's exact total.

use crate::SqliteMetadataStore;
use async_trait::async_trait;
use cairn_types::MetaError;
use cairn_types::authz::PublicAccessBlock;
use cairn_types::bucket::{Bucket, ConfigAspect, ConfigDoc};
use cairn_types::id::{BucketName, ObjectKey, StoragePath, UploadId, UserId, VersionId};
use cairn_types::meta::{
    ActivityEntry, BucketCounts, ImportJob, ImportJobListQuery, ImportJobPage, ImportJobRecord,
    ImportState, ListPage, ListQuery, MetricsRange, MultipartCleanup, MultipartReservation,
    MultipartSession, Mutation, MutationOutcome, ObjectSummary, OutboxEntry, PartRecord,
    ReplicationCounts, ReplicationStatus, ReplicationTargetCounts, RequestMetricsSeries,
    SessionCredentialSummary, ShareLookupHash, ShareRow, StoreCounts, TagSummary, TaggedObject,
    User, UserSessionCredentials, UserSigV4Credentials, UserWithBearerHash, WebhookEntry,
};
use cairn_types::object::ObjectVersionRow;
use cairn_types::time::Timestamp;
use cairn_types::traits::{MetadataStore, ReconcileOracle};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Map a bucket name to its shard index with a stable FNV-1a hash. Stable across processes and
/// releases (NOT `std`'s `DefaultHasher`, whose internals may change), so a bucket always maps to
/// the same shard for the life of the data. Returns 0 for the single-shard (pass-through) case.
#[must_use]
pub fn shard_for_bucket(name: &str, shards: usize) -> usize {
    if shards <= 1 {
        return 0;
    }
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in name.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (h % shards as u64) as usize
}

/// Encode a multipart upload's owning shard into its id (`"{shard}~{id}"`) so the later
/// `upload_id`-keyed operations can route without carrying the bucket. A no-op for the
/// single-shard case, so a pass-through deployment never sees a changed id format.
fn encode_upload_shard(shard: usize, id: &str, shards: usize) -> String {
    if shards <= 1 {
        id.to_owned()
    } else {
        format!("{shard}~{id}")
    }
}

/// Decode the owning shard from an `upload_id` produced by [`encode_upload_shard`]. An id without a
/// numeric `"{n}~"` prefix (single-shard, or created before sharding) maps to shard 0.
fn decode_upload_shard(id: &str, shards: usize) -> usize {
    if shards <= 1 {
        return 0;
    }
    match id.split_once('~') {
        Some((n, _)) => n.parse::<usize>().map(|s| s.min(shards - 1)).unwrap_or(0),
        None => 0,
    }
}

/// A metadata store that routes each operation to one of N backing stores by bucket name. See the
/// module docs for the per-bucket / global / cross-shard partitioning.
pub struct ShardedMetadataStore {
    shards: Vec<Arc<dyn MetadataStore>>,
    /// Round-robin start cursor for the cross-shard replication claim fan-out, so a saturated
    /// low-index shard cannot starve higher shards. `Relaxed`: fairness/liveness only, not a
    /// correctness barrier (per-shard claiming is enforced by the SQL lease).
    replication_claim_cursor: AtomicUsize,
    /// Independent cleanup cursor: alternating cleanup/delivery claims must not pin even shards.
    replication_upload_claim_cursor: AtomicUsize,
    storage_cleanup_claim_cursor: AtomicUsize,
    /// The same, for the webhook claim fan-out. A separate cursor from replication on purpose: a
    /// single shared cursor degenerates when the two callers alternate against an even shard count.
    webhook_claim_cursor: AtomicUsize,
}

impl std::fmt::Debug for ShardedMetadataStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardedMetadataStore")
            .field("shards", &self.shards.len())
            .finish()
    }
}

impl ShardedMetadataStore {
    /// Build a router over `shards` (at least one). The first element is the global shard.
    ///
    /// # Panics
    /// Panics if `shards` is empty — the caller (the server stack) always provides ≥1.
    #[must_use]
    pub fn new(shards: Vec<Arc<dyn MetadataStore>>) -> Self {
        assert!(
            !shards.is_empty(),
            "a sharded store needs at least one shard"
        );
        Self {
            shards,
            replication_claim_cursor: AtomicUsize::new(0),
            replication_upload_claim_cursor: AtomicUsize::new(0),
            storage_cleanup_claim_cursor: AtomicUsize::new(0),
            webhook_claim_cursor: AtomicUsize::new(0),
        }
    }

    fn n(&self) -> usize {
        self.shards.len()
    }

    /// The shard index to start the next cross-shard claim fan-out from, advancing `cursor`. Returns
    /// 0 for a single-shard store, so N=1 (pass-through) is byte-for-byte unchanged. Rotating the
    /// start point stops a perpetually-saturated low-index shard from starving higher shards.
    fn rotate_start(&self, cursor: &AtomicUsize) -> usize {
        if self.shards.len() <= 1 {
            return 0;
        }
        cursor.fetch_add(1, Ordering::Relaxed) % self.shards.len()
    }

    /// The shard owning `bucket`.
    fn for_bucket(&self, bucket: &str) -> &Arc<dyn MetadataStore> {
        &self.shards[shard_for_bucket(bucket, self.n())]
    }

    /// The global shard (users, account config, analytics, shares).
    fn global(&self) -> &Arc<dyn MetadataStore> {
        &self.shards[0]
    }

    /// The shard owning a multipart `upload_id` (decoded from its shard prefix).
    fn for_upload(&self, upload: &str) -> &Arc<dyn MetadataStore> {
        &self.shards[decode_upload_shard(upload, self.n())]
    }

    /// Project every existing user quota from the global shard onto all shards. Run at startup so
    /// quotas set before sharding was upgraded (or before a shard existed) are enforced there too.
    ///
    /// # Errors
    /// Returns the first metadata read/write failure.
    pub async fn sync_user_quotas(&self) -> Result<(), MetaError> {
        if self.n() <= 1 {
            return Ok(());
        }
        for user in self.global().list_users().await? {
            let quota = self.global().get_user_quota(&user.id).await?;
            self.submit(Mutation::SetUserQuota {
                user_id: user.id,
                quota_bytes: quota,
            })
            .await?;
        }
        Ok(())
    }
    async fn submit_baseline(
        &self,
        mutation: &Arc<Mutation>,
    ) -> Result<MutationOutcome, MetaError> {
        use cairn_types::storage_baseline::StorageBaselineTransition as Transition;
        let outcome = |status| Ok(MutationOutcome::StorageBaselineUpdated(status));
        let states = self.storage_baseline_states().await?;
        match mutation.as_ref() {
            Mutation::BeginStorageBaseline { token } => {
                if states.iter().any(|state| {
                    state.generation.as_ref() != Some(&token.generation)
                        || (state.matches(token) && state.legacy_release_authorized)
                }) {
                    return outcome(Transition::Stale);
                }
            }
            Mutation::ClassifyStorageBaseline {
                bucket,
                token,
                paths,
            } => {
                if states
                    .iter()
                    .any(|state| !state.matches(token) || state.legacy_release_authorized)
                {
                    return outcome(Transition::Stale);
                }
                let owners = self.storage_path_owners(paths).await?;
                if owners
                    .iter()
                    .any(|owner| owner.bucket.as_ref().is_some_and(|owner| owner != bucket))
                {
                    return Err(MetaError::Engine(
                        "storage classification routing mismatch".into(),
                    ));
                }
                return self
                    .for_bucket(bucket.as_str())
                    .submit_shared(Arc::clone(mutation))
                    .await;
            }
            Mutation::AuthorizeStorageBaselineRelease { proof } => {
                if states.iter().any(|state| !state.matches(proof.token())) {
                    return outcome(Transition::Stale);
                }
                if self.storage_baseline_pending().await?.native_pending() {
                    return outcome(Transition::Blocked);
                }
            }
            Mutation::FinalizeStorageBaselineLegacy { token, limit } => {
                if states
                    .iter()
                    .any(|state| !state.matches(token) || !state.legacy_release_authorized)
                {
                    return outcome(Transition::Stale);
                }
                if self.storage_baseline_pending().await?.native_pending() {
                    return outcome(Transition::Blocked);
                }
                let limit = (*limit).clamp(1, 1000);
                let mut released = 0;
                for shard in &self.shards {
                    if released == limit {
                        break;
                    }
                    match shard
                        .submit(Mutation::FinalizeStorageBaselineLegacy {
                            token: token.clone(),
                            limit: limit - released,
                        })
                        .await?
                    {
                        MutationOutcome::StorageBaselineLegacyPage {
                            released: count, ..
                        } if count <= limit - released => released += count,
                        MutationOutcome::StorageBaselineUpdated(status) => return outcome(status),
                        _ => {
                            return Err(MetaError::Engine(
                                "unexpected baseline legacy release outcome".into(),
                            ));
                        }
                    }
                }
                let pending = self.storage_baseline_pending().await?;
                return Ok(MutationOutcome::StorageBaselineLegacyPage {
                    released,
                    remaining: pending.legacy_reservations || pending.legacy_quota_debt,
                });
            }
            Mutation::CompleteStorageBaseline { token, .. } => {
                if states.iter().any(|state| {
                    !(state.matches(token) && state.legacy_release_authorized)
                        && !(!state.legacy_accounting_hold
                            && state.generation.as_ref() == Some(&token.generation)
                            && state.coverage_identity.as_ref() == Some(&token.baseline_id))
                }) {
                    return outcome(Transition::Stale);
                }
                if self.storage_baseline_pending().await?.any() {
                    return outcome(Transition::Blocked);
                }
            }
            _ => return Err(MetaError::Engine("invalid baseline dispatch".into())),
        }
        let mut applied = false;
        for shard in &self.shards {
            match shard.submit_shared(Arc::clone(mutation)).await? {
                MutationOutcome::StorageBaselineUpdated(Transition::Applied) => applied = true,
                MutationOutcome::StorageBaselineUpdated(Transition::AlreadyApplied) => {}
                MutationOutcome::StorageBaselineUpdated(status) => return outcome(status),
                _ => {
                    return Err(MetaError::Engine(
                        "unexpected baseline transition outcome".into(),
                    ));
                }
            }
        }
        outcome(if applied {
            Transition::Applied
        } else {
            Transition::AlreadyApplied
        })
    }
}

#[async_trait]
impl MetadataStore for ShardedMetadataStore {
    async fn storage_baseline_states(
        &self,
    ) -> Result<Vec<cairn_types::storage_baseline::StorageBaselineState>, MetaError> {
        let mut states = Vec::with_capacity(self.n());
        for shard in &self.shards {
            let state = shard.storage_baseline_states().await?;
            if state.len() != 1 {
                return Err(MetaError::Engine(
                    "invalid physical baseline state count".into(),
                ));
            }
            states.extend(state);
        }
        Ok(states)
    }

    async fn storage_baseline_pending(
        &self,
    ) -> Result<cairn_types::storage_baseline::StorageBaselinePending, MetaError> {
        let mut pending = cairn_types::storage_baseline::StorageBaselinePending::default();
        for shard in &self.shards {
            pending.merge(&shard.storage_baseline_pending().await?);
        }
        Ok(pending)
    }

    async fn storage_path_owners(
        &self,
        paths: &[StoragePath],
    ) -> Result<Vec<cairn_types::storage_baseline::StoragePathOwnership>, MetaError> {
        use cairn_types::storage_baseline::{STORAGE_BASELINE_PAGE_LIMIT, StoragePathOwnership};
        if paths.len() > STORAGE_BASELINE_PAGE_LIMIT {
            return Err(MetaError::Engine(
                "storage ownership page exceeds bound".into(),
            ));
        }
        let mut owners: Vec<_> = paths
            .iter()
            .map(|path| StoragePathOwnership {
                path: path.clone(),
                bucket: None,
                authoritative: false,
                intent: false,
                cleanup: false,
                legacy_debt: false,
            })
            .collect();
        for shard in &self.shards {
            let page = shard.storage_path_owners(paths).await?;
            if page.len() != paths.len() {
                return Err(MetaError::Engine("unaligned storage ownership page".into()));
            }
            for (owner, next) in owners.iter_mut().zip(page) {
                if owner.path != next.path
                    || (owner.bucket.is_some()
                        && next.bucket.is_some()
                        && owner.bucket != next.bucket)
                {
                    return Err(MetaError::Engine(
                        "conflicting storage ownership across shards".into(),
                    ));
                }
                if next.bucket.is_some() {
                    owner.bucket = next.bucket;
                }
                owner.authoritative |= next.authoritative;
                owner.intent |= next.intent;
                owner.cleanup |= next.cleanup;
                owner.legacy_debt |= next.legacy_debt;
            }
        }
        Ok(owners)
    }

    async fn enumerate_storage_authority(
        &self,
        cursor: Option<&cairn_types::storage_baseline::StorageAuthorityCursor>,
        limit: u32,
    ) -> Result<cairn_types::storage_baseline::StorageAuthorityPage, MetaError> {
        use cairn_types::storage_baseline::{
            STORAGE_BASELINE_PAGE_LIMIT, StorageAuthorityCursor, StorageAuthorityPage,
        };
        let mut cursor = cursor.cloned().unwrap_or_default();
        if cursor.shard as usize >= self.n() {
            return Err(MetaError::Engine(
                "invalid storage authority shard cursor".into(),
            ));
        }
        let limit = limit.clamp(1, STORAGE_BASELINE_PAGE_LIMIT as u32) as usize;
        let mut items = Vec::with_capacity(limit);
        loop {
            let shard = cursor.shard;
            cursor.shard = 0;
            let page = self.shards[shard as usize]
                .enumerate_storage_authority(Some(&cursor), (limit - items.len()) as u32)
                .await?;
            if page.items.len() > limit - items.len() {
                return Err(MetaError::Engine(
                    "storage authority page exceeds bound".into(),
                ));
            }
            items.extend(page.items);
            if let Some(mut next) = page.next {
                next.shard = shard;
                return Ok(StorageAuthorityPage {
                    items,
                    next: Some(next),
                });
            }
            if shard as usize + 1 == self.n() {
                return Ok(StorageAuthorityPage { items, next: None });
            }
            cursor = StorageAuthorityCursor {
                shard: shard + 1,
                ..Default::default()
            };
            if items.len() == limit {
                return Ok(StorageAuthorityPage {
                    items,
                    next: Some(cursor),
                });
            }
        }
    }

    async fn submit(&self, mutation: Mutation) -> Result<MutationOutcome, MetaError> {
        self.submit_shared(Arc::new(mutation)).await
    }

    async fn submit_shared(&self, mutation: Arc<Mutation>) -> Result<MutationOutcome, MetaError> {
        // A partial baseline begin must block legacy release BEFORE the first physical dispatch.
        if matches!(
            mutation.as_ref(),
            Mutation::ReleaseMultipartReservation { .. }
                | Mutation::ReleaseMultipartCleanup { .. }
                | Mutation::ReleaseMultipartUploadCleanups { .. }
                | Mutation::RecoverMultipartStagingAccounting { .. }
        ) && let Some(state) = self
            .storage_baseline_states()
            .await?
            .into_iter()
            .find(|state| state.legacy_accounting_hold)
        {
            return Ok(MutationOutcome::MultipartAccountingHeld {
                baseline_id: state
                    .baseline_id
                    .ok_or_else(|| MetaError::Engine("held baseline identity missing".into()))?,
            });
        }
        if matches!(
            mutation.as_ref(),
            Mutation::AdmitStorageWrite { .. }
                | Mutation::ReserveMultipartPart { .. }
                | Mutation::Storage {
                    operation: cairn_types::storage::StorageMutation::Reserve { .. },
                    ..
                }
        ) && self
            .storage_baseline_states()
            .await?
            .iter()
            .any(|state| state.legacy_accounting_hold)
        {
            return Err(MetaError::Engine(
                "storage baseline accounting is held".into(),
            ));
        }

        match mutation.as_ref() {
            Mutation::BeginStorageBaseline { .. }
            | Mutation::ClassifyStorageBaseline { .. }
            | Mutation::AuthorizeStorageBaselineRelease { .. }
            | Mutation::FinalizeStorageBaselineLegacy { .. }
            | Mutation::CompleteStorageBaseline { .. } => {
                self.submit_baseline(&mutation).await
            }

            Mutation::BeginStorageGeneration { generation } => {
                for shard in &self.shards {
                    match shard
                        .submit(Mutation::BeginStorageGeneration {
                            generation: generation.clone(),
                        })
                        .await?
                    {
                        MutationOutcome::Ack => {}
                        _ => {
                            return Err(MetaError::Engine(
                                "unexpected storage generation outcome".to_owned(),
                            ));
                        }
                    }
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::PrepareStorageRestore { generation } => {
                for shard in &self.shards {
                    match shard
                        .submit(Mutation::PrepareStorageRestore {
                            generation: generation.clone(),
                        })
                        .await?
                    {
                        MutationOutcome::Ack => {}
                        _ => {
                            return Err(MetaError::Engine(
                                "unexpected storage restore preparation outcome".to_owned(),
                            ));
                        }
                    }
                }
                Ok(MutationOutcome::Ack)
            }
            Mutation::ListStorageIntents { generation, limit } => {
                let mut remaining = (*limit).clamp(1, 1000);
                let mut batch = Vec::new();
                for shard in &self.shards {
                    if remaining == 0 {
                        break;
                    }
                    match shard
                        .submit(Mutation::ListStorageIntents {
                            generation: generation.clone(),
                            limit: remaining,
                        })
                        .await?
                    {
                        MutationOutcome::StorageIntentBatch(plans)
                            if plans.len() <= remaining as usize =>
                        {
                            remaining -= plans.len() as u32;
                            batch.extend(plans);
                        }
                        _ => {
                            return Err(MetaError::Engine(
                                "unexpected storage recovery outcome".to_owned(),
                            ));
                        }
                    }
                }
                Ok(MutationOutcome::StorageIntentBatch(batch))
            }
            Mutation::ClaimStorageCleanup {
                generation,
                limit,
                now,
                lease_secs,
            } => {
                let mut remaining = (*limit).clamp(1, 1000);
                let mut batch = Vec::new();
                let start = self.rotate_start(&self.storage_cleanup_claim_cursor);
                for offset in 0..self.n() {
                    if remaining == 0 {
                        break;
                    }
                    match self.shards[(start + offset) % self.n()]
                        .submit(Mutation::ClaimStorageCleanup {
                            generation: generation.clone(),
                            limit: remaining,
                            now: *now,
                            lease_secs: *lease_secs,
                        })
                        .await?
                    {
                        MutationOutcome::StorageCleanupBatch(part)
                            if part.len() <= remaining as usize =>
                        {
                            remaining -= part.len() as u32;
                            batch.extend(part);
                        }
                        _ => {
                            return Err(MetaError::Engine(
                                "unexpected storage cleanup outcome".to_owned(),
                            ));
                        }
                    }
                }
                Ok(MutationOutcome::StorageCleanupBatch(batch))
            }
            Mutation::ClaimReplicationUploadCleanup {
                limit,
                now,
                lease_secs,
            } => {
                let mut batch =
                    cairn_types::replication_upload::ReplicationUploadBatch::default();
                let mut remaining = (*limit).clamp(1, 1000);
                let start = self.rotate_start(&self.replication_upload_claim_cursor);
                for offset in 0..self.n() {
                    if remaining == 0 {
                        break;
                    }
                    match self.shards[(start + offset) % self.n()]
                        .submit(Mutation::ClaimReplicationUploadCleanup {
                            limit: remaining,
                            now: *now,
                            lease_secs: *lease_secs,
                        })
                        .await?
                    {
                        MutationOutcome::ReplicationUploadBatch(part) => {
                            remaining -= part.uploads.len() as u32 + part.orphaned;
                            batch.orphaned += part.orphaned;
                            batch.uploads.extend(part.uploads);
                        }
                        _ => {
                            return Err(MetaError::Engine(
                                "unexpected remote upload cleanup outcome".to_owned(),
                            ));
                        }
                    }
                }
                Ok(MutationOutcome::ReplicationUploadBatch(batch))
            }
            Mutation::DeleteBucket(name) => {
                let idx = shard_for_bucket(name.as_str(), self.n());
                if idx == 0 {
                    return self.shards[0]
                        .submit_shared(Arc::clone(&mutation))
                        .await;
                }
                self.global()
                    .submit(Mutation::DeleteBucket(name.clone()))
                    .await?;
                self.shards[idx]
                    .submit_shared(Arc::clone(&mutation))
                    .await
            }

            // Activity is global (shard 0) while publication is per-bucket. Keep the co-commit on a
            // single shard; with more than one, publish first and submit the best-effort activity
            // to the global shard so it is never written into a bucket shard nobody reads. The
            // multi-shard split must reconstruct the per-bucket mutation without the activity; the
            // single-shard path forwards the shared mutation unchanged.
            Mutation::PublishStorageWrite {
                plan,
                operation,
                index_spool,
                activity,
                webhooks,
            } if activity.is_some() && self.shards.len() > 1 => {
                let bucket = plan.bucket.clone();
                let activity = activity.clone().expect("guarded by is_some");
                let outcome = self
                    .for_bucket(bucket.as_str())
                    .submit(Mutation::PublishStorageWrite {
                        plan: plan.clone(),
                        operation: operation.clone(),
                        index_spool: *index_spool,
                        activity: None,
                        webhooks: webhooks.clone(),
                    })
                    .await?;
                if matches!(
                    &outcome,
                    MutationOutcome::Put { .. }
                        | MutationOutcome::PartRecorded { .. }
                        | MutationOutcome::MultipartTerminal(
                            cairn_types::meta::MultipartTerminalOutcome::Completed { .. }
                        )
                ) {
                    let _ = self
                        .global()
                        .submit(Mutation::RecordActivity(activity))
                        .await;
                }
                Ok(outcome)
            }

            Mutation::PublishObjectWrite {
                plan,
                operation,
                index_spool,
                activity,
                webhooks,
                relaxed,
            } if activity.is_some() && self.shards.len() > 1 => {
                let bucket = plan.bucket.clone();
                let activity = activity.clone().expect("guarded by is_some");
                let outcome = self
                    .for_bucket(bucket.as_str())
                    .submit(Mutation::PublishObjectWrite {
                        plan: plan.clone(),
                        operation: operation.clone(),
                        index_spool: *index_spool,
                        activity: None,
                        webhooks: webhooks.clone(),
                        relaxed: *relaxed,
                    })
                    .await?;
                if matches!(&outcome, MutationOutcome::Put { .. }) {
                    let _ = self
                        .global()
                        .submit(Mutation::RecordActivity(activity))
                        .await;
                }
                Ok(outcome)
            }

            // Delete activity is account-global while the delete itself is per-bucket. One shard
            // keeps the co-commit (the common deployment); with more than one, delete first and
            // submit the best-effort activity to the global shard so it is never written into a
            // bucket shard nobody reads.
            Mutation::DeleteWithActivity {
                operation,
                activity,
                webhooks,
            } => {
                let bucket = mutation_bucket(operation.as_ref()).ok_or_else(|| {
                    MetaError::Engine(
                        "delete-with-activity requires DeleteVersion or CreateDeleteMarker".into(),
                    )
                })?;
                let shard = self.for_bucket(&bucket);
                if self.shards.len() == 1 {
                    return shard.submit_shared(Arc::clone(&mutation)).await;
                }
                let outcome = shard.submit((**operation).clone()).await?;
                if matches!(
                    &outcome,
                    MutationOutcome::Deleted { .. }
                        | MutationOutcome::DeleteNotApplied
                        | MutationOutcome::DeleteMarker { .. }
                ) {
                    let _ = self
                        .global()
                        .submit(Mutation::RecordActivity(activity.clone()))
                        .await;
                    if !webhooks.is_empty() {
                        let _ = shard
                            .submit(Mutation::EnqueueWebhooks(webhooks.clone()))
                            .await;
                    }
                }
                Ok(outcome)
            }

            // --- per-bucket object/config mutations: route by the target bucket ---
            Mutation::PutObjectVersion { .. }
            | Mutation::SetArchive(_)
            | Mutation::ResolveObjectWrite { .. }
            | Mutation::CreateDeleteMarker { .. }
            | Mutation::DeleteVersion { .. }
            | Mutation::CreateBucket(_)
            | Mutation::CreateObjectLockBucket(_)
            | Mutation::SetBucketConfig { .. }
            | Mutation::SetBucketConfigCas { .. }
            | Mutation::CompareAndSetBucketConfig { .. }
            | Mutation::UpdateObjectLockConfiguration { .. }
            | Mutation::SetVersioning { .. }
            | Mutation::SetOwnership { .. }
            | Mutation::SetBucketQuota { .. }
            | Mutation::SetBucketCompression { .. }
            | Mutation::GuardObjectVersion { .. }
            | Mutation::PutObjectTags { .. }
            | Mutation::DeleteObjectTags { .. }
            | Mutation::SetObjectAcl { .. }
            | Mutation::SetObjectRetention { .. }
            | Mutation::SetObjectLegalHold { .. }
            | Mutation::EnqueueReplication(_)
            | Mutation::Storage { .. }
            | Mutation::AdmitStorageWrite { .. }
            | Mutation::PublishStorageWrite { .. }
            | Mutation::PublishObjectWrite { .. }
            | Mutation::AbandonObjectWrite { .. }
            | Mutation::ReplicationUpload { .. }
            // Both of its statements are keyed on `bucket_name`, and every outbox row and version
            // row for a bucket lives on that bucket's shard — so this is a single-shard mutation,
            // NOT a fan-out like the id-keyed `MarkReplication*` marks.
            | Mutation::RequeueReplicationVersions { .. } => {
                let bucket =
                    mutation_bucket(mutation.as_ref()).expect("per-bucket mutation has a bucket");
                self.for_bucket(&bucket)
                    .submit_shared(Arc::clone(&mutation))
                    .await
            }

            // --- webhook outbox: one EnqueueWebhooks batch is built for a single object event,
            //     so all its entries share a bucket; route by the first (empty = no-op). ---
            Mutation::EnqueueWebhooks(entries) => match entries.first() {
                Some(e) => {
                    let bucket = e.bucket.as_str().to_owned();
                    self.for_bucket(&bucket)
                        .submit_shared(Arc::clone(&mutation))
                        .await
                }
                None => Ok(MutationOutcome::Ack),
            },

            // --- multipart: route by the (shard-encoded) upload id; encode it at creation ---
            Mutation::CreateMultipart { session, limits } => {
                let shard = shard_for_bucket(session.bucket.as_str(), self.n());
                if self.n() <= 1 {
                    return self.shards[shard]
                        .submit_shared(Arc::clone(&mutation))
                        .await;
                }
                let mut session = session.clone();
                let encoded = encode_upload_shard(shard, session.upload_id.as_str(), self.n());
                session.upload_id = UploadId::from_string(encoded);
                self.shards[shard]
                    .submit(Mutation::CreateMultipart {
                        session,
                        limits: *limits,
                    })
                    .await
            }
            Mutation::ReserveMultipartPart { upload_id, .. }
            | Mutation::ReleaseMultipartReservation { upload_id, .. }
            | Mutation::RecordPart { upload_id, .. }
            | Mutation::ResolveMultipartPartWrite { upload_id, .. }
            | Mutation::ReleaseMultipartUploadCleanups { upload_id, .. }
            | Mutation::ClaimMultipart { upload_id, .. }
            | Mutation::ReleaseMultipartClaim { upload_id, .. }
            | Mutation::CompleteMultipart { upload_id, .. } => {
                self.for_upload(upload_id.as_str())
                    .submit_shared(Arc::clone(&mutation))
                    .await
            }
            Mutation::AbortMultipart(upload_id) => {
                self.for_upload(upload_id.as_str())
                    .submit_shared(Arc::clone(&mutation))
                    .await
            }
            Mutation::ReleaseMultipartCleanup { .. } => {
                let mut outcome = MutationOutcome::Ack;
                for shard in &self.shards {
                    outcome = shard.submit_shared(Arc::clone(&mutation)).await?;
                }
                Ok(outcome)
            }
            Mutation::RecoverMultipartStagingAccounting { limit } => {
                let mut remaining = u64::from((*limit).clamp(1, 1_000));
                let mut released = 0u64;
                for shard in &self.shards {
                    if remaining == 0 {
                        break;
                    }
                    match shard
                        .submit(Mutation::RecoverMultipartStagingAccounting {
                            limit: remaining as u32,
                        })
                        .await?
                    {
                        MutationOutcome::MultipartAccountingReleased(count) => {
                            released += count;
                            remaining = remaining.saturating_sub(count);
                        }
                        _ => {
                            return Err(MetaError::Engine(
                                "multipart accounting recovery returned wrong outcome".to_owned(),
                            ));
                        }
                    }
                }
                Ok(MutationOutcome::MultipartAccountingReleased(released))
            }

            // --- replication/webhook marks/retry: idempotent, so fan out; only the owner's row changes ---
            Mutation::MarkReplicationDone { .. }
            | Mutation::MarkReplicationFailed { .. }
            | Mutation::DeferReplication { .. }
            | Mutation::RenewReplicationClaim { .. } => {
                // An id-based update fans out, but a non-owning shard must not erase the owner's
                // applied result. The unique attempt token prevents unrelated rows from matching.
                let mut applied = false;
                for shard in &self.shards {
                    match shard.submit_shared(Arc::clone(&mutation)).await? {
                        MutationOutcome::ReplicationClaimUpdated { applied: changed } => {
                            applied |= changed
                        }
                        _ => {
                            return Err(MetaError::Engine(
                                "unexpected replication ownership outcome".to_owned(),
                            ));
                        }
                    }
                }
                Ok(MutationOutcome::ReplicationClaimUpdated { applied })
            }
            Mutation::RetryFailedReplication { .. }
            | Mutation::PruneReplicationOutbox { .. }
            | Mutation::PruneEventsOutbox { .. }
            | Mutation::RecoverClaimedReplication
            | Mutation::RecoverMultipartClaims
            | Mutation::MarkWebhookDone(_)
            | Mutation::MarkWebhookFailed { .. } => {
                let mut outcome = MutationOutcome::Ack;
                for s in &self.shards {
                    outcome = s.submit_shared(Arc::clone(&mutation)).await?;
                }
                Ok(outcome)
            }
            // A claim submitted directly drains shard 0 only; the worker uses the fan-out method
            // `claim_replication_batch` / `claim_webhook_batch` for the real cross-shard claim.
            Mutation::ClaimReplicationBatch { .. } | Mutation::ClaimWebhookBatch { .. } => {
                self.global().submit_shared(Arc::clone(&mutation)).await
            }

            // Per-user quota is authoritative on shard 0 but every bucket shard needs the quota
            // projection to enforce it inside its own commit savepoint (STO-15).
            Mutation::SetUserQuota { .. } => {
                let outcome = self
                    .global()
                    .submit_shared(Arc::clone(&mutation))
                    .await?;
                for shard in self.shards.iter().skip(1) {
                    shard.submit_shared(Arc::clone(&mutation)).await?;
                }
                Ok(outcome)
            }
            // Deleting a user must also clear its quota projection on every shard; the global
            // apply removes the authoritative row/sessions (the other shards have none).
            Mutation::DeleteUser(_) => {
                let outcome = self
                    .global()
                    .submit_shared(Arc::clone(&mutation))
                    .await?;
                for shard in self.shards.iter().skip(1) {
                    shard.submit_shared(Arc::clone(&mutation)).await?;
                }
                Ok(outcome)
            }

            // --- account-global mutations: shard 0 ---
            Mutation::SetUserPolicy { .. }
            | Mutation::SetAccountPublicAccessBlock(_)
            | Mutation::CreateUser(_)
            | Mutation::UpdateUser(_)
            | Mutation::PatchUser { .. }
            | Mutation::RotateUserCredentials { .. }
            | Mutation::DeactivateUser(_)
            | Mutation::SetOidcConfig(_)
            | Mutation::RewrapOidcSecret { .. }
            | Mutation::FinishOidcLogin(_)
            | Mutation::DeleteOidcSession(_)
            | Mutation::RevokeOidcSessions
            | Mutation::CreateSessionCredential(_)
            | Mutation::DeleteExpiredSessionCredentials { .. }
            | Mutation::DeleteSessionCredential { .. }
            | Mutation::RecordActivity(_)
            | Mutation::RecordRequestMetrics { .. }
            | Mutation::CreateShare(_)
            | Mutation::RevokeShare { .. }
            | Mutation::CreateImportJob(_)
            | Mutation::UpdateImportJobProgress { .. }
            | Mutation::SetImportJobState { .. }
            | Mutation::PruneImportJobs { .. } => {
                self.global().submit_shared(Arc::clone(&mutation)).await
            }
        }
    }

    async fn read_probe(&self) -> Result<(), MetaError> {
        // Readiness covers every configured read pool, not just shard zero. The number of shards
        // is a validated deployment constant (at most 64), so this remains independent of the
        // number of buckets and objects stored on them.
        for shard in &self.shards {
            shard.read_probe().await?;
        }
        Ok(())
    }

    // --- buckets ---
    async fn get_bucket(&self, name: &BucketName) -> Result<Option<Bucket>, MetaError> {
        self.for_bucket(name.as_str()).get_bucket(name).await
    }

    async fn list_buckets(&self, owner: Option<&UserId>) -> Result<Vec<Bucket>, MetaError> {
        let mut all = Vec::new();
        for s in &self.shards {
            all.extend(s.list_buckets(owner).await?);
        }
        all.sort_by(|a, b| a.name.as_str().cmp(b.name.as_str()));
        Ok(all)
    }

    async fn get_bucket_config(
        &self,
        name: &BucketName,
        aspect: ConfigAspect,
    ) -> Result<Option<ConfigDoc>, MetaError> {
        self.for_bucket(name.as_str())
            .get_bucket_config(name, aspect)
            .await
    }

    async fn get_account_public_access_block(&self) -> Result<PublicAccessBlock, MetaError> {
        self.global().get_account_public_access_block().await
    }

    async fn is_bucket_empty(&self, name: &BucketName) -> Result<bool, MetaError> {
        self.for_bucket(name.as_str()).is_bucket_empty(name).await
    }

    // --- object versions ---
    async fn current_version(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
    ) -> Result<Option<ObjectVersionRow>, MetaError> {
        self.for_bucket(bucket.as_str())
            .current_version(bucket, key)
            .await
    }

    async fn get_version(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<Option<ObjectVersionRow>, MetaError> {
        self.for_bucket(bucket.as_str())
            .get_version(bucket, key, version)
            .await
    }

    async fn list_current(
        &self,
        bucket: &BucketName,
        query: &ListQuery,
    ) -> Result<ListPage<ObjectSummary>, MetaError> {
        self.for_bucket(bucket.as_str())
            .list_current(bucket, query)
            .await
    }

    async fn list_versions(
        &self,
        bucket: &BucketName,
        query: &ListQuery,
    ) -> Result<ListPage<ObjectSummary>, MetaError> {
        self.for_bucket(bucket.as_str())
            .list_versions(bucket, query)
            .await
    }

    async fn enumerate_storage_paths(
        &self,
        bucket: &BucketName,
        cursor: Option<&str>,
        batch: u32,
    ) -> Result<ListPage<StoragePath>, MetaError> {
        self.for_bucket(bucket.as_str())
            .enumerate_storage_paths(bucket, cursor, batch)
            .await
    }

    async fn get_object_tags(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<Vec<(String, String)>, MetaError> {
        self.for_bucket(bucket.as_str())
            .get_object_tags(bucket, key, version)
            .await
    }

    async fn get_object_lock(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<cairn_types::object::ObjectLockState, MetaError> {
        self.for_bucket(bucket.as_str())
            .get_object_lock(bucket, key, version)
            .await
    }

    // --- multipart (on the bucket's shard, keyed by encoded upload id) ---
    async fn get_multipart(
        &self,
        upload: &UploadId,
    ) -> Result<Option<MultipartSession>, MetaError> {
        self.for_upload(upload.as_str()).get_multipart(upload).await
    }

    async fn list_parts(
        &self,
        upload: &UploadId,
        part_number_marker: u16,
        limit: u32,
    ) -> Result<ListPage<PartRecord>, MetaError> {
        self.for_upload(upload.as_str())
            .list_parts(upload, part_number_marker, limit)
            .await
    }

    async fn list_multipart_uploads(
        &self,
        bucket: &BucketName,
        query: &ListQuery,
    ) -> Result<ListPage<MultipartSession>, MetaError> {
        self.for_bucket(bucket.as_str())
            .list_multipart_uploads(bucket, query)
            .await
    }

    async fn enumerate_stale_sessions(
        &self,
        older_than: Timestamp,
        batch: u32,
    ) -> Result<Vec<MultipartSession>, MetaError> {
        let mut all = Vec::new();
        for s in &self.shards {
            all.extend(s.enumerate_stale_sessions(older_than, batch).await?);
        }
        all.sort_by(|a, b| {
            a.updated_at
                .cmp(&b.updated_at)
                .then_with(|| a.upload_id.as_str().cmp(b.upload_id.as_str()))
        });
        all.truncate(batch as usize);
        Ok(all)
    }

    async fn enumerate_stale_multipart_reservations(
        &self,
        older_than: Timestamp,
        batch: u32,
    ) -> Result<Vec<MultipartReservation>, MetaError> {
        let mut all = Vec::new();
        for shard in &self.shards {
            all.extend(
                shard
                    .enumerate_stale_multipart_reservations(older_than, batch)
                    .await?,
            );
        }
        all.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then_with(|| a.attempt_id.cmp(&b.attempt_id))
        });
        all.truncate(batch as usize);
        Ok(all)
    }

    async fn list_multipart_cleanups(
        &self,
        limit: u32,
    ) -> Result<Vec<MultipartCleanup>, MetaError> {
        let mut all = Vec::new();
        for shard in &self.shards {
            all.extend(shard.list_multipart_cleanups(limit).await?);
        }
        all.sort_by(|a, b| {
            a.storage_path
                .is_none()
                .cmp(&b.storage_path.is_none())
                .then_with(|| a.created_at.cmp(&b.created_at))
                .then_with(|| a.id.cmp(&b.id))
        });
        all.truncate(limit as usize);
        Ok(all)
    }

    // --- replication (outbox is per-shard, riding each bucket's version write) ---
    async fn object_replication_status(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<Option<ReplicationStatus>, MetaError> {
        self.for_bucket(bucket.as_str())
            .object_replication_status(bucket, key, version)
            .await
    }

    async fn has_unreplicated_predecessor(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        before: &VersionId,
        target: Option<&str>,
    ) -> Result<bool, MetaError> {
        // The outbox is a per-bucket table, so this key's predecessors live in the same shard.
        self.for_bucket(bucket.as_str())
            .has_unreplicated_predecessor(bucket, key, before, target)
            .await
    }

    async fn claim_replication_batch(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<OutboxEntry>, MetaError> {
        let n = self.shards.len();
        let start = self.rotate_start(&self.replication_claim_cursor);
        let mut claimed = Vec::new();
        for off in 0..n {
            if claimed.len() as u32 >= limit {
                break;
            }
            let remaining = limit - claimed.len() as u32;
            claimed.extend(
                self.shards[(start + off) % n]
                    .claim_replication_batch(remaining, now)
                    .await?,
            );
        }
        Ok(claimed)
    }

    async fn list_due_replication(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<OutboxEntry>, MetaError> {
        let mut all = Vec::new();
        for s in &self.shards {
            all.extend(s.list_due_replication(limit, now).await?);
        }
        all.truncate(limit as usize);
        Ok(all)
    }

    async fn list_failed_replication(&self, limit: u32) -> Result<Vec<OutboxEntry>, MetaError> {
        let mut all = Vec::new();
        for s in &self.shards {
            all.extend(s.list_failed_replication(limit).await?);
        }
        all.truncate(limit as usize);
        Ok(all)
    }

    async fn replication_counts(
        &self,
        bucket: Option<&BucketName>,
    ) -> Result<ReplicationCounts, MetaError> {
        let mut acc = ReplicationCounts::default();
        let mut by_target: std::collections::HashMap<Option<String>, (u64, u64, u64)> =
            std::collections::HashMap::new();
        for s in &self.shards {
            let c = s.replication_counts(bucket).await?;
            acc.pending += c.pending;
            acc.claimed += c.claimed;
            acc.failed += c.failed;
            acc.completed += c.completed;
            // The oldest pending across all shards is the min of the per-shard non-zero values.
            if c.oldest_pending_at_ms != 0
                && (acc.oldest_pending_at_ms == 0
                    || c.oldest_pending_at_ms < acc.oldest_pending_at_ms)
            {
                acc.oldest_pending_at_ms = c.oldest_pending_at_ms;
            }
            for t in c.by_target {
                let e = by_target.entry(t.target_arn).or_default();
                e.0 += t.pending;
                e.1 += t.failed;
                e.2 += t.claimed;
            }
        }
        acc.by_target = by_target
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
        Ok(acc)
    }

    async fn claim_webhook_batch(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<WebhookEntry>, MetaError> {
        let n = self.shards.len();
        let start = self.rotate_start(&self.webhook_claim_cursor);
        let mut claimed = Vec::new();
        for off in 0..n {
            if claimed.len() as u32 >= limit {
                break;
            }
            let remaining = limit - claimed.len() as u32;
            claimed.extend(
                self.shards[(start + off) % n]
                    .claim_webhook_batch(remaining, now)
                    .await?,
            );
        }
        Ok(claimed)
    }

    async fn list_due_webhooks(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<WebhookEntry>, MetaError> {
        let mut all = Vec::new();
        for s in &self.shards {
            all.extend(s.list_due_webhooks(limit, now).await?);
        }
        all.truncate(limit as usize);
        Ok(all)
    }

    async fn list_failed_webhooks(&self, limit: u32) -> Result<Vec<WebhookEntry>, MetaError> {
        let mut all = Vec::new();
        for s in &self.shards {
            all.extend(s.list_failed_webhooks(limit).await?);
        }
        all.truncate(limit as usize);
        Ok(all)
    }

    // --- bucket quota ---
    async fn get_bucket_quota(&self, bucket: &BucketName) -> Result<Option<u64>, MetaError> {
        self.for_bucket(bucket.as_str())
            .get_bucket_quota(bucket)
            .await
    }

    async fn get_user_quota(&self, user: &UserId) -> Result<Option<u64>, MetaError> {
        self.global().get_user_quota(user).await
    }

    // --- users (global, shard 0) ---
    async fn user_by_bearer_key(
        &self,
        access_key_id: &str,
    ) -> Result<Option<UserWithBearerHash>, MetaError> {
        self.global().user_by_bearer_key(access_key_id).await
    }

    async fn user_by_sigv4_key(
        &self,
        access_key_id: &str,
    ) -> Result<Option<UserSigV4Credentials>, MetaError> {
        self.global().user_by_sigv4_key(access_key_id).await
    }

    async fn user_by_session_key(
        &self,
        access_key_id: &str,
    ) -> Result<Option<UserSessionCredentials>, MetaError> {
        self.global().user_by_session_key(access_key_id).await
    }

    async fn list_session_credentials(
        &self,
        now: Timestamp,
    ) -> Result<Vec<SessionCredentialSummary>, MetaError> {
        self.global().list_session_credentials(now).await
    }

    async fn oidc_config(&self) -> Result<Option<cairn_types::meta::OidcConfigRecord>, MetaError> {
        self.global().oidc_config().await
    }

    async fn oidc_identity(
        &self,
        issuer: &str,
        subject: &str,
    ) -> Result<Option<cairn_types::meta::OidcIdentity>, MetaError> {
        self.global().oidc_identity(issuer, subject).await
    }

    async fn oidc_session_user(
        &self,
        token_hash: &str,
        now: Timestamp,
    ) -> Result<Option<cairn_types::meta::OidcSessionUser>, MetaError> {
        self.global().oidc_session_user(token_hash, now).await
    }

    async fn count_users(&self) -> Result<u64, MetaError> {
        self.global().count_users().await
    }

    async fn list_users(&self) -> Result<Vec<User>, MetaError> {
        self.global().list_users().await
    }

    async fn get_user_policy(&self, user_id: &UserId) -> Result<Option<String>, MetaError> {
        self.global().get_user_policy(user_id).await
    }

    // --- import jobs (global, shard 0) ---
    async fn list_import_jobs(
        &self,
        query: &ImportJobListQuery,
    ) -> Result<ImportJobPage, MetaError> {
        self.global().list_import_jobs(query).await
    }

    async fn next_import_job_id(&self, state: ImportState) -> Result<Option<String>, MetaError> {
        self.global().next_import_job_id(state).await
    }

    async fn expired_running_import_job_ids(
        &self,
        now: Timestamp,
    ) -> Result<Vec<String>, MetaError> {
        self.global().expired_running_import_job_ids(now).await
    }

    async fn get_import_job(&self, id: &str) -> Result<Option<ImportJob>, MetaError> {
        self.global().get_import_job(id).await
    }

    async fn get_import_job_record(&self, id: &str) -> Result<Option<ImportJobRecord>, MetaError> {
        self.global().get_import_job_record(id).await
    }

    // --- object shares (global, shard 0) ---
    async fn get_share_by_id(&self, id: &str) -> Result<Option<ShareRow>, MetaError> {
        self.global().get_share_by_id(id).await
    }

    async fn get_share_by_token_hash(
        &self,
        token_hash: &ShareLookupHash,
    ) -> Result<Option<ShareRow>, MetaError> {
        self.global().get_share_by_token_hash(token_hash).await
    }

    async fn list_shares(
        &self,
        bucket: &BucketName,
        key: Option<&ObjectKey>,
    ) -> Result<Vec<ShareRow>, MetaError> {
        self.global().list_shares(bucket, key).await
    }

    // --- object tag browsing (fan out when unscoped) ---
    async fn list_tag_summary(
        &self,
        bucket: Option<&BucketName>,
    ) -> Result<Vec<TagSummary>, MetaError> {
        if let Some(b) = bucket {
            return self.for_bucket(b.as_str()).list_tag_summary(bucket).await;
        }
        // Merge per-shard summaries by (key, value), summing counts, then re-sort by count desc.
        let mut merged: HashMap<(String, String), u64> = HashMap::new();
        for s in &self.shards {
            for t in s.list_tag_summary(None).await? {
                *merged.entry((t.tag_key, t.tag_value)).or_insert(0) += t.object_count;
            }
        }
        let mut out: Vec<TagSummary> = merged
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
                .then_with(|| a.tag_key.cmp(&b.tag_key))
                .then_with(|| a.tag_value.cmp(&b.tag_value))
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
        if let Some(b) = bucket {
            return self
                .for_bucket(b.as_str())
                .list_objects_by_tag(bucket, tag_key, tag_value, limit)
                .await;
        }
        let mut all = Vec::new();
        for s in &self.shards {
            all.extend(
                s.list_objects_by_tag(None, tag_key, tag_value, limit)
                    .await?,
            );
        }
        all.sort_by(|a, b| a.bucket.cmp(&b.bucket).then_with(|| a.key.cmp(&b.key)));
        all.truncate(limit as usize);
        Ok(all)
    }

    // --- audit & aggregates (analytics on shard 0; counts fan out) ---
    async fn list_activity(&self, limit: u32) -> Result<Vec<ActivityEntry>, MetaError> {
        self.global().list_activity(limit).await
    }

    async fn aggregate_counts(&self) -> Result<StoreCounts, MetaError> {
        let mut total = StoreCounts::default();
        for s in &self.shards {
            let c = s.aggregate_counts().await?;
            total.buckets += c.buckets;
            total.objects += c.objects;
            total.versions += c.versions;
            total.logical_bytes += c.logical_bytes;
            total.physical_bytes += c.physical_bytes;
        }
        Ok(total)
    }

    async fn bucket_counts(&self) -> Result<Vec<BucketCounts>, MetaError> {
        let mut all = Vec::new();
        for s in &self.shards {
            all.extend(s.bucket_counts().await?);
        }
        all.sort_by(|a, b| a.bucket.cmp(&b.bucket));
        Ok(all)
    }

    async fn query_request_metrics(
        &self,
        range: MetricsRange,
        now_secs: i64,
    ) -> Result<RequestMetricsSeries, MetaError> {
        self.global().query_request_metrics(range, now_secs).await
    }
}

/// Extract the target bucket name from a per-bucket mutation, for shard routing.
fn mutation_bucket(m: &Mutation) -> Option<String> {
    let b = match m {
        Mutation::ClassifyStorageBaseline { bucket, .. } => bucket.as_str(),
        Mutation::AdmitStorageWrite { plan, .. }
        | Mutation::PublishStorageWrite { plan, .. }
        | Mutation::PublishObjectWrite { plan, .. }
        | Mutation::AbandonObjectWrite { plan, .. } => plan.bucket.as_str(),
        Mutation::Storage { bucket, .. } | Mutation::ReplicationUpload { bucket, .. } => {
            bucket.as_str()
        }
        Mutation::PutObjectVersion { row, .. } => row.bucket.as_str(),
        Mutation::SetArchive(update) => update.bucket.as_str(),
        Mutation::ResolveObjectWrite { bucket, .. } => bucket.as_str(),
        Mutation::CreateDeleteMarker { bucket, .. } => bucket.as_str(),
        Mutation::DeleteVersion { bucket, .. } => bucket.as_str(),
        Mutation::DeleteWithActivity { operation, .. } => return mutation_bucket(operation),
        Mutation::CreateBucket(b) => b.name.as_str(),
        Mutation::CreateObjectLockBucket(b) => b.name.as_str(),
        Mutation::DeleteBucket(name) => name.as_str(),
        Mutation::SetBucketConfig { bucket, .. }
        | Mutation::SetBucketConfigCas { bucket, .. }
        | Mutation::CompareAndSetBucketConfig { bucket, .. } => bucket.as_str(),
        Mutation::UpdateObjectLockConfiguration { bucket, .. } => bucket.as_str(),
        Mutation::SetVersioning { bucket, .. } => bucket.as_str(),
        Mutation::SetOwnership { bucket, .. } => bucket.as_str(),
        Mutation::SetBucketQuota { bucket, .. } => bucket.as_str(),
        Mutation::SetBucketCompression { bucket, .. } => bucket.as_str(),
        Mutation::GuardObjectVersion { bucket, .. } => bucket.as_str(),
        Mutation::PutObjectTags { bucket, .. } => bucket.as_str(),
        Mutation::DeleteObjectTags { bucket, .. } => bucket.as_str(),
        Mutation::SetObjectAcl { bucket, .. } => bucket.as_str(),
        Mutation::SetObjectRetention { bucket, .. } => bucket.as_str(),
        Mutation::SetObjectLegalHold { bucket, .. } => bucket.as_str(),
        Mutation::EnqueueReplication(e) => e.bucket.as_str(),
        Mutation::RequeueReplicationVersions { bucket, .. } => bucket.as_str(),
        // Not per-bucket, so no single target bucket to route by: multipart routes by upload id,
        // webhooks by their first entry, replication/webhook marks & batch claims fan out or hit
        // shard 0, and every account-global table (users, sessions, activity, shares, metrics,
        // account BPA) lands on shard 0. Listed EXPLICITLY (no wildcard) so a new per-bucket
        // Mutation fails to compile here until it is classified — matching `submit`'s exhaustive
        // routing match, which is the other half of the +routing site (see the root AGENTS.md).
        Mutation::CreateMultipart { .. }
        | Mutation::ReserveMultipartPart { .. }
        | Mutation::ReleaseMultipartReservation { .. }
        | Mutation::RecordPart { .. }
        | Mutation::ResolveMultipartPartWrite { .. }
        | Mutation::ReleaseMultipartCleanup { .. }
        | Mutation::ReleaseMultipartUploadCleanups { .. }
        | Mutation::RecoverMultipartStagingAccounting { .. }
        | Mutation::ClaimMultipart { .. }
        | Mutation::ReleaseMultipartClaim { .. }
        | Mutation::RecoverMultipartClaims
        | Mutation::CompleteMultipart { .. }
        | Mutation::AbortMultipart(_)
        | Mutation::SetUserPolicy { .. }
        | Mutation::SetUserQuota { .. }
        | Mutation::SetAccountPublicAccessBlock(_)
        | Mutation::CreateUser(_)
        | Mutation::UpdateUser(_)
        | Mutation::PatchUser { .. }
        | Mutation::RotateUserCredentials { .. }
        | Mutation::DeactivateUser(_)
        | Mutation::DeleteUser(_)
        | Mutation::SetOidcConfig(_)
        | Mutation::RewrapOidcSecret { .. }
        | Mutation::FinishOidcLogin(_)
        | Mutation::DeleteOidcSession(_)
        | Mutation::RevokeOidcSessions
        | Mutation::CreateSessionCredential(_)
        | Mutation::DeleteExpiredSessionCredentials { .. }
        | Mutation::DeleteSessionCredential { .. }
        | Mutation::ClaimReplicationBatch { .. }
        | Mutation::MarkReplicationDone { .. }
        | Mutation::MarkReplicationFailed { .. }
        | Mutation::RetryFailedReplication { .. }
        | Mutation::PruneReplicationOutbox { .. }
        | Mutation::PruneEventsOutbox { .. }
        | Mutation::DeferReplication { .. }
        | Mutation::RenewReplicationClaim { .. }
        | Mutation::BeginStorageBaseline { .. }
        | Mutation::AuthorizeStorageBaselineRelease { .. }
        | Mutation::FinalizeStorageBaselineLegacy { .. }
        | Mutation::CompleteStorageBaseline { .. }
        | Mutation::BeginStorageGeneration { .. }
        | Mutation::PrepareStorageRestore { .. }
        | Mutation::ListStorageIntents { .. }
        | Mutation::ClaimStorageCleanup { .. }
        | Mutation::ClaimReplicationUploadCleanup { .. }
        | Mutation::RecoverClaimedReplication
        | Mutation::EnqueueWebhooks(_)
        | Mutation::ClaimWebhookBatch { .. }
        | Mutation::MarkWebhookDone(_)
        | Mutation::MarkWebhookFailed { .. }
        | Mutation::RecordActivity(_)
        | Mutation::CreateShare(_)
        | Mutation::RevokeShare { .. }
        | Mutation::RecordRequestMetrics { .. }
        | Mutation::CreateImportJob(_)
        | Mutation::UpdateImportJobProgress { .. }
        | Mutation::SetImportJobState { .. }
        | Mutation::PruneImportJobs { .. } => return None,
    };
    Some(b.to_owned())
}

/// A [`ReconcileOracle`] over N shard oracles: each storage path (`"{bucket}/{id}"`) is checked
/// against the oracle of its owning shard, so reconcile never reports a live blob as orphan because
/// it asked the wrong shard. Multipart sessions live on the bucket's shard but are keyed by the
/// shard-encoded upload id, which the per-shard oracle resolves; a sweep that cannot localize a
/// session falls back to asking every shard.
pub struct ShardedReconcileOracle {
    oracles: Vec<Box<dyn ReconcileOracle + Send + Sync>>,
}

impl std::fmt::Debug for ShardedReconcileOracle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardedReconcileOracle")
            .field("shards", &self.oracles.len())
            .finish()
    }
}

impl ShardedReconcileOracle {
    /// Build the oracle from per-shard oracles (same order and count as the store's shards).
    #[must_use]
    pub fn new(oracles: Vec<Box<dyn ReconcileOracle + Send + Sync>>) -> Self {
        assert!(
            !oracles.is_empty(),
            "a sharded oracle needs at least one shard"
        );
        Self { oracles }
    }

    /// The shard index owning `storage_path`, parsed from its `"{bucket}/{id}"` prefix.
    fn shard_for_path(&self, storage_path: &str) -> usize {
        let bucket = storage_path.split('/').next().unwrap_or("");
        shard_for_bucket(bucket, self.oracles.len())
    }
}

#[async_trait]
impl ReconcileOracle for ShardedReconcileOracle {
    async fn live_blobs(&self, candidates: &[StoragePath]) -> Result<Vec<bool>, MetaError> {
        // Group candidates by owning shard, query each shard once, then scatter the answers back
        // into the original order so the caller's path/answer alignment is preserved.
        let n = self.oracles.len();
        let mut buckets: Vec<Vec<usize>> = vec![Vec::new(); n];
        let mut staging = Vec::new();
        for (i, p) in candidates.iter().enumerate() {
            if p.as_str().starts_with(".staging/") {
                // Temporary/spool aliases carry an attempt, not the bucket routing identity.
                // Ask every physical journal; hashing ".staging" would miss another shard's I/O.
                staging.push(i);
            } else {
                buckets[self.shard_for_path(p.as_str())].push(i);
            }
        }
        let mut out = vec![false; candidates.len()];
        for (shard, idxs) in buckets.into_iter().enumerate() {
            if idxs.is_empty() {
                continue;
            }
            let subset: Vec<StoragePath> = idxs.iter().map(|&i| candidates[i].clone()).collect();
            let answers = self.oracles[shard].live_blobs(&subset).await?;
            if answers.len() != subset.len() {
                return Err(MetaError::Engine(
                    "incorrect reconciliation membership count".into(),
                ));
            }
            for (k, &i) in idxs.iter().enumerate() {
                out[i] = answers[k];
            }
        }
        if !staging.is_empty() {
            let subset: Vec<_> = staging
                .iter()
                .map(|&index| candidates[index].clone())
                .collect();
            for oracle in &self.oracles {
                let answers = oracle.live_blobs(&subset).await?;
                if answers.len() != subset.len() {
                    return Err(MetaError::Engine(
                        "incorrect reconciliation membership count".into(),
                    ));
                }
                for (&index, answer) in staging.iter().zip(answers) {
                    out[index] |= answer;
                }
            }
        }
        Ok(out)
    }

    async fn live_session(&self, upload: &UploadId) -> Result<bool, MetaError> {
        let shard = decode_upload_shard(upload.as_str(), self.oracles.len());
        if self.oracles[shard].live_session(upload).await? {
            return Ok(true);
        }
        // Fallback for an id without a decodable shard: ask every shard.
        for (i, o) in self.oracles.iter().enumerate() {
            if i != shard && o.live_session(upload).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn live_multipart_parts(
        &self,
        candidates: &[StoragePath],
    ) -> Result<Vec<bool>, MetaError> {
        let n = self.oracles.len();
        let mut by_shard: Vec<Vec<usize>> = vec![Vec::new(); n];
        let mut unknown = Vec::new();
        for (index, path) in candidates.iter().enumerate() {
            let mut segments = path.as_str().split('/');
            match (segments.next(), segments.next(), segments.next()) {
                (Some(".staging"), Some("multipart"), Some(upload)) if !upload.is_empty() => {
                    by_shard[decode_upload_shard(upload, n)].push(index);
                }
                _ => unknown.push(index),
            }
        }

        let mut out = vec![false; candidates.len()];
        for (shard, indices) in by_shard.into_iter().enumerate() {
            if indices.is_empty() {
                continue;
            }
            let subset: Vec<StoragePath> = indices
                .iter()
                .map(|&index| candidates[index].clone())
                .collect();
            let answers = self.oracles[shard].live_multipart_parts(&subset).await?;
            for (offset, &index) in indices.iter().enumerate() {
                out[index] = answers[offset];
            }
        }

        if !unknown.is_empty() {
            let subset: Vec<StoragePath> = unknown
                .iter()
                .map(|&index| candidates[index].clone())
                .collect();
            for oracle in &self.oracles {
                let answers = oracle.live_multipart_parts(&subset).await?;
                for (offset, &index) in unknown.iter().enumerate() {
                    out[index] |= answers[offset];
                }
            }
        }
        Ok(out)
    }
}

/// Per-shard typed handles (the `sqlite` backend only) so the server can drive one WAL checkpointer
/// and one WAL-size reporter per shard. Empty for the libSQL/Turso backends, which self-manage.
pub type ShardHandles = Vec<Arc<SqliteMetadataStore>>;

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_types::testing::InMemoryMetadataStore;

    #[test]
    fn single_shard_is_passthrough_routing() {
        // Every route resolves to shard 0 when N=1, and the upload id is unchanged.
        assert_eq!(shard_for_bucket("anything", 1), 0);
        assert_eq!(encode_upload_shard(0, "abc", 1), "abc");
        assert_eq!(decode_upload_shard("abc", 1), 0);
    }

    #[test]
    fn mutation_bucket_classifies_per_bucket_and_global() {
        // L1: a per-bucket mutation must resolve to its target bucket so `submit` routes it (rather
        // than panicking on `.expect`), and an account-global one must be None. The `mutation_bucket`
        // match is now exhaustive (no wildcard), so a new Mutation variant fails to compile until it
        // is classified here — this asserts the classification itself is right for both kinds.
        let per_bucket = Mutation::SetObjectLegalHold {
            bucket: BucketName::parse("charlie").unwrap(),
            key: ObjectKey::parse("k").unwrap(),
            version_id: VersionId::null(),
            on: true,
        };
        assert_eq!(mutation_bucket(&per_bucket).as_deref(), Some("charlie"));
        let recovery_probe = Mutation::ResolveObjectWrite {
            bucket: BucketName::parse("delta").unwrap(),
            key: ObjectKey::parse("k").unwrap(),
            version_id: VersionId::null(),
            row_id: "row".to_owned(),
            storage_path: StoragePath::from_string("delta/blob".to_owned()),
        };
        assert_eq!(mutation_bucket(&recovery_probe).as_deref(), Some("delta"));
        assert!(mutation_bucket(&Mutation::RecoverClaimedReplication).is_none());
    }

    #[test]
    fn bucket_routing_is_stable_and_spread() {
        // Stable: same bucket → same shard across calls.
        for name in ["alpha", "bravo", "charlie", "delta", "echo"] {
            let a = shard_for_bucket(name, 8);
            let b = shard_for_bucket(name, 8);
            assert_eq!(a, b, "routing must be deterministic for {name}");
            assert!(a < 8, "shard in range");
        }
        // Spread: a handful of names hit more than one shard (not all in shard 0).
        let shards: std::collections::HashSet<usize> = (0..50)
            .map(|i| shard_for_bucket(&format!("bucket-{i}"), 8))
            .collect();
        assert!(shards.len() > 1, "names should distribute across shards");
    }

    #[test]
    fn upload_shard_round_trips() {
        for shards in [2usize, 4, 16] {
            for shard in 0..shards {
                let enc = encode_upload_shard(shard, "deadbeef", shards);
                assert_eq!(
                    decode_upload_shard(&enc, shards),
                    shard,
                    "shard {shard}/{shards}"
                );
            }
        }
        // A legacy unprefixed id decodes to shard 0.
        assert_eq!(decode_upload_shard("no-prefix", 4), 0);
    }
    #[tokio::test]
    async fn submit_shared_routes_and_fans_out_without_owned_fallback() {
        let stores: Vec<Arc<InMemoryMetadataStore>> = (0..3)
            .map(|_| Arc::new(InMemoryMetadataStore::new()))
            .collect();
        let shards: Vec<Arc<dyn MetadataStore>> = stores
            .iter()
            .map(|store| Arc::clone(store) as Arc<dyn MetadataStore>)
            .collect();
        let sharded = ShardedMetadataStore::new(shards);
        let bucket = BucketName::parse("route-shared").unwrap();
        let mutation = Arc::new(Mutation::SetBucketConfig {
            bucket: bucket.clone(),
            aspect: ConfigAspect::Cors,
            doc: Some(ConfigDoc("{}".into())),
        });
        let ptr = Arc::as_ptr(&mutation) as usize;
        let idx = shard_for_bucket(bucket.as_str(), 3);
        sharded.submit_shared(Arc::clone(&mutation)).await.unwrap();
        for (index, store) in stores.iter().enumerate() {
            if index == idx {
                assert_eq!(store.shared_submit_calls(), 1);
                assert_eq!(store.shared_submit_ptrs(), vec![ptr]);
            } else {
                assert_eq!(store.shared_submit_calls(), 0);
            }
            assert_eq!(store.owned_submit_calls(), 0);
        }

        let fanout = Arc::new(Mutation::SetUserQuota {
            user_id: UserId("shared-user".into()),
            quota_bytes: Some(42),
        });
        let fanout_ptr = Arc::as_ptr(&fanout) as usize;
        sharded.submit_shared(Arc::clone(&fanout)).await.unwrap();
        for (index, store) in stores.iter().enumerate() {
            let expected = if index == idx { 2 } else { 1 };
            assert_eq!(store.shared_submit_calls(), expected);
            assert_eq!(store.shared_submit_ptrs().last().copied(), Some(fanout_ptr));
            assert_eq!(store.owned_submit_calls(), 0);
        }

        // The owned `submit` entry point also routes through the shared path (wrapping once).
        sharded
            .submit(Mutation::SetUserQuota {
                user_id: UserId("shared-user".into()),
                quota_bytes: None,
            })
            .await
            .unwrap();
        for store in &stores {
            assert_eq!(store.owned_submit_calls(), 0);
        }
    }
}
