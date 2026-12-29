//! A read-through cache decorator for the hot, read-mostly config reads consulted on the
//! authorization path (ARCH 11.5 / finding F-10).
//!
//! [`CachedMetadataStore`] wraps any [`MetadataStore`] and memoises only the hot lookups every
//! authorized request reconsults — [`get_bucket`](MetadataStore::get_bucket),
//! [`get_bucket_config`](MetadataStore::get_bucket_config),
//! [`get_account_public_access_block`](MetadataStore::get_account_public_access_block), and the
//! quota-presence checks [`get_bucket_quota`](MetadataStore::get_bucket_quota) /
//! [`get_user_quota`](MetadataStore::get_user_quota) used by the ordinary-write overlay decision.
//! Every other trait method forwards straight to the inner store untouched. Writes flow through [`submit`](MetadataStore::submit), which the
//! decorator inspects to invalidate exactly the entries a mutation could have changed (when in
//! doubt it invalidates the whole affected bucket — correctness over precision).
//!
//! The cache is sharded into [`SHARDS`] independent `Mutex<HashMap<…>>` buckets chosen by key
//! hash, so concurrent authorizers for different buckets rarely contend on the same lock. A
//! coarse byte budget is enforced with an atomic running counter: an insert that would push a
//! shard over its slice of the budget first evicts an arbitrary existing entry from that shard.
//! Values are held behind [`Arc`] so a cache hit is a refcount bump, never a deep copy. Negative
//! results (`None`) are cached too, because "this bucket has no policy" is itself a hot answer.
//!
//! Dependency note: `metrics` is *not* a dependency of `cairn-meta`, and the task forbids adding
//! one gratuitously, so hit/miss accounting is exposed via [`CachedMetadataStore::stats`] (backed
//! by relaxed atomics) for the server to scrape into its own metrics registry rather than emitted
//! through the `metrics` crate from here.

use async_trait::async_trait;
use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

use cairn_types::Policy;
use cairn_types::authz::{Acl, PublicAccessBlock};
use cairn_types::bucket::{Bucket, ConfigAspect, ConfigDoc};
use cairn_types::error::MetaError;
use cairn_types::id::{BucketName, ObjectKey, StoragePath, UploadId, UserId, VersionId};
use cairn_types::meta::{
    ActivityEntry, BucketCounts, ImportJob, ImportJobListQuery, ImportJobPage, ImportJobRecord,
    ImportState, ListPage, ListQuery, MetricsRange, MultipartCleanup, MultipartReservation,
    MultipartSession, Mutation, MutationOutcome, ObjectSummary, OutboxEntry, PartRecord,
    ReplicationCounts, ReplicationStatus, RequestMetricsSeries, SessionCredentialSummary,
    ShareLookupHash, ShareRow, StoreCounts, TagSummary, TaggedObject, User, UserSessionCredentials,
    UserSigV4Credentials, UserWithBearerHash, WebhookEntry,
};
use cairn_types::object::ObjectVersionRow;
use cairn_types::time::Timestamp;
use cairn_types::traits::MetadataStore;

/// Number of lock shards. A power of two keeps the hash-to-shard reduction cheap and the
/// per-shard budget arithmetic exact.
const SHARDS: usize = 16;

/// A rough fixed overhead charged per cached entry on top of its payload, accounting for the
/// key, the `Arc` allocation, and `HashMap` bookkeeping. Only the *relative* budget pressure
/// matters here, so the constant need not be precise.
const ENTRY_OVERHEAD: u64 = 128;

/// Compute the shard index for a hashable key.
fn shard_of<K: Hash>(key: &K) -> usize {
    let mut h = DefaultHasher::new();
    key.hash(&mut h);
    (h.finish() as usize) & (SHARDS - 1)
}

/// One cached config entry: the raw document plus lazily parsed typed forms for the aspects the
/// authorization hot path consults (policy, ACL, bucket Block Public Access). Parsing is cached in
/// the entry itself, so invalidating the config aspect drops the raw document and every typed
/// projection together — there is no second cache to keep coherent.
struct CachedConfigEntry {
    doc: ConfigDoc,
    policy: OnceLock<Result<Policy, String>>,
    acl: OnceLock<Result<Acl, String>>,
    public_access_block: OnceLock<Result<PublicAccessBlock, String>>,
}

impl CachedConfigEntry {
    fn new(doc: ConfigDoc) -> Self {
        Self {
            doc,
            policy: OnceLock::new(),
            acl: OnceLock::new(),
            public_access_block: OnceLock::new(),
        }
    }
}

/// One cached config value: either a present entry or a remembered absence. Both are hot
/// authorization answers worth caching.
type CachedConfig = Option<Arc<CachedConfigEntry>>;

/// One sharded cache over key `K` to `Arc<V>`-style value `Val`, with an approximate byte budget.
struct ShardedCache<K, Val> {
    shards: Vec<Mutex<HashMap<K, (Val, u64)>>>,
    /// Running approximate byte size across all shards.
    size: AtomicU64,
    /// Total budget in bytes; `0` disables caching entirely.
    budget: u64,
}

impl<K, Val> ShardedCache<K, Val>
where
    K: Hash + Eq + Clone,
    Val: Clone,
{
    fn new(budget: u64) -> Self {
        let mut shards = Vec::with_capacity(SHARDS);
        for _ in 0..SHARDS {
            shards.push(Mutex::new(HashMap::new()));
        }
        Self {
            shards,
            size: AtomicU64::new(0),
            budget,
        }
    }

    fn enabled(&self) -> bool {
        self.budget != 0
    }

    fn get(&self, key: &K) -> Option<Val> {
        if !self.enabled() {
            return None;
        }
        let shard = &self.shards[shard_of(key)];
        let guard = shard.lock().unwrap();
        guard.get(key).map(|(v, _)| v.clone())
    }

    /// Insert (or replace) an entry costing `cost` bytes, evicting within the shard to keep the
    /// running total under budget — but only if the invalidation `generation` has not advanced past
    /// `gen_snapshot` (taken by the caller before its inner read). Eviction is intentionally simple
    /// (drop an arbitrary entry): correctness of membership matters here, not eviction optimality.
    ///
    /// The generation re-check happens **inside the shard lock**, which the invalidation paths
    /// (`invalidate` / `invalidate_matching`) also take after bumping the generation. That closes
    /// the read-install TOCTOU: an invalidation racing our inner read either bumps the generation
    /// before we re-check (so we skip the install) or removes our freshly-inserted entry under the
    /// same lock afterward — a stale value can never be pinned past the invalidation.
    fn put_checked(&self, key: K, val: Val, cost: u64, gen_snapshot: u64, generation: &AtomicU64) {
        if !self.enabled() {
            return;
        }
        let cost = cost + ENTRY_OVERHEAD;
        let shard = &self.shards[shard_of(&key)];
        let mut guard = shard.lock().unwrap();

        if generation.load(Ordering::Acquire) != gen_snapshot {
            return;
        }

        // Replace: refund the prior cost first.
        if let Some((_, old_cost)) = guard.remove(&key) {
            self.size.fetch_sub(old_cost, Ordering::Relaxed);
        }

        // Evict arbitrary entries from this shard until adding `cost` fits the budget.
        while self.size.load(Ordering::Relaxed) + cost > self.budget {
            let victim = guard.keys().next().cloned();
            match victim {
                Some(k) => {
                    if let Some((_, c)) = guard.remove(&k) {
                        self.size.fetch_sub(c, Ordering::Relaxed);
                    }
                }
                // This shard is empty but we are still over budget (other shards hold the bytes).
                // Insert anyway rather than spin — the budget is approximate and per-insert
                // eviction keeps it bounded in aggregate.
                None => break,
            }
        }

        guard.insert(key, (val, cost));
        self.size.fetch_add(cost, Ordering::Relaxed);
    }

    /// Drop a single key, refunding its cost.
    fn invalidate(&self, key: &K) {
        if !self.enabled() {
            return;
        }
        let shard = &self.shards[shard_of(key)];
        let mut guard = shard.lock().unwrap();
        if let Some((_, c)) = guard.remove(key) {
            self.size.fetch_sub(c, Ordering::Relaxed);
        }
    }

    /// Drop every key matching `pred` across all shards (used to wipe all aspects of a bucket).
    fn invalidate_matching(&self, pred: impl Fn(&K) -> bool) {
        if !self.enabled() {
            return;
        }
        for shard in &self.shards {
            let mut guard = shard.lock().unwrap();
            let victims: Vec<K> = guard.keys().filter(|k| pred(k)).cloned().collect();
            for k in victims {
                if let Some((_, c)) = guard.remove(&k) {
                    self.size.fetch_sub(c, Ordering::Relaxed);
                }
            }
        }
    }
}

/// A read-through caching decorator over an inner [`MetadataStore`].
///
/// Construct with [`CachedMetadataStore::new`]; a `budget_bytes` of `0` yields a pure
/// pass-through that forwards every call. See the module docs for the caching and invalidation
/// model.
pub struct CachedMetadataStore {
    inner: Arc<dyn MetadataStore>,
    /// `get_bucket` cache, keyed by bucket name. The value caches absence too.
    bucket: ShardedCache<BucketName, Option<Arc<Bucket>>>,
    /// `get_bucket_config` cache, keyed by `(bucket, aspect)`.
    config: ShardedCache<(BucketName, ConfigAspect), CachedConfig>,
    /// `get_bucket_quota` cache, keyed by bucket name (present or absent).
    bucket_quota: ShardedCache<BucketName, Option<u64>>,
    /// `get_user_quota` cache, keyed by user id (present or absent).
    user_quota: ShardedCache<UserId, Option<u64>>,
    /// `get_account_public_access_block` cache (a single account-wide value). The whole
    /// [`PublicAccessBlock`] is four booleans, so it packs into the low 8 bits (bit 0 = "present",
    /// bits 1-4 = the flags) of a lock-free `AtomicU64` whose high bits carry the `account_bpa_gen`
    /// the value was fetched at — a truly lock-free load/store on this very-hot read with no mutex.
    /// `0` means "not cached". A hit is served only when the packed generation still equals the live
    /// `account_bpa_gen`, so an invalidation that races the read-install can never be lost (a stale
    /// install carries an older generation and is simply not served).
    account_bpa: AtomicU64,
    /// Dedicated invalidation generation for `account_bpa`, bumped only on a public-access-block
    /// change. Kept separate from the global `generation` so an unrelated bucket-config invalidation
    /// does not spuriously evict this account-wide value from the very-hot authorization path.
    account_bpa_gen: AtomicU64,
    /// Whether caching is on at all (`budget_bytes != 0`).
    enabled: bool,
    /// Monotonic invalidation epoch, bumped on *every* cache invalidation (both around `submit`
    /// and whenever any aspect is dropped). A cached read snapshots this before calling `inner`
    /// and refuses to install its result if the epoch advanced meanwhile — closing the stale-read
    /// TOCTOU window where a concurrent writer commits while a reader is parked at its inner
    /// `.await` holding a pre-commit snapshot value. See [`CachedMetadataStore::get_bucket_config`].
    generation: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    /// A monotonic epoch shared with the authenticator's credential/policy cache (`cairn-auth`).
    /// Bumped on every user-identity mutation (create / update / deactivate / set-policy) so that
    /// cache — which never observes these mutations directly — drops any entry minted before the
    /// change. Independent of `enabled`: the auth cache must stay coherent even when this config
    /// cache is turned off (`budget_bytes == 0`).
    auth_epoch: Arc<AtomicU64>,
}

/// "Present" bit for the packed account-BPA byte; `0` means "not cached".
const BPA_PRESENT: u8 = 1;

/// Pack an `Option<PublicAccessBlock>` into the single byte stored in `account_bpa` (bit 0 present,
/// bits 1-4 the flags).
fn encode_bpa(v: Option<PublicAccessBlock>) -> u8 {
    match v {
        None => 0,
        Some(b) => {
            BPA_PRESENT
                | (u8::from(b.block_public_acls) << 1)
                | (u8::from(b.ignore_public_acls) << 2)
                | (u8::from(b.block_public_policy) << 3)
                | (u8::from(b.restrict_public_buckets) << 4)
        }
    }
}

/// Unpack a byte produced by [`encode_bpa`]; `None` for the "not cached" sentinel `0`.
fn decode_bpa(x: u8) -> Option<PublicAccessBlock> {
    if x & BPA_PRESENT == 0 {
        return None;
    }
    Some(PublicAccessBlock {
        block_public_acls: x & (1 << 1) != 0,
        ignore_public_acls: x & (1 << 2) != 0,
        block_public_policy: x & (1 << 3) != 0,
        restrict_public_buckets: x & (1 << 4) != 0,
    })
}

impl std::fmt::Debug for CachedMetadataStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachedMetadataStore")
            .field("enabled", &self.enabled)
            .field("hits", &self.hits.load(Ordering::Relaxed))
            .field("misses", &self.misses.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// The cache invalidation a mutation requires, computed before the mutation is moved into the
/// inner store so the decorator never has to deep-clone the full `Mutation` (PERF-16).
#[derive(Debug)]
enum Invalidation {
    None,
    Bucket(BucketName),
    Aspect(BucketName, ConfigAspect),
    AccountBpa,
    UserQuota(UserId),
}

impl CachedMetadataStore {
    /// Wrap `inner`, caching the hot config reads within an approximate `budget_bytes`.
    ///
    /// `budget_bytes == 0` disables the cache entirely: every method forwards straight to
    /// `inner` with no memoisation and no invalidation bookkeeping.
    #[must_use]
    pub fn new(inner: Arc<dyn MetadataStore>, budget_bytes: u64) -> Self {
        // Split the byte budget across the four byte-counted caches. The account-BPA slot is a
        // single small `Copy` value, so it is not charged against the budget.
        let quarter = budget_bytes / 4;
        let bucket_budget = if budget_bytes == 0 { 0 } else { quarter.max(1) };
        let config_budget = if budget_bytes == 0 { 0 } else { quarter.max(1) };
        let bucket_quota_budget = if budget_bytes == 0 { 0 } else { quarter.max(1) };
        let user_quota_budget = if budget_bytes == 0 {
            0
        } else {
            budget_bytes
                .saturating_sub(quarter.saturating_mul(3))
                .max(1)
        };
        Self {
            inner,
            bucket: ShardedCache::new(bucket_budget),
            config: ShardedCache::new(config_budget),
            bucket_quota: ShardedCache::new(bucket_quota_budget),
            user_quota: ShardedCache::new(user_quota_budget),
            account_bpa: AtomicU64::new(0),
            account_bpa_gen: AtomicU64::new(0),
            enabled: budget_bytes != 0,
            generation: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            auth_epoch: Arc::new(AtomicU64::new(0)),
        }
    }

    /// A handle to the shared user-mutation epoch, handed to the authenticator's credential/policy
    /// cache so it can treat any user-identity change as "drop my cached entries" without observing
    /// the mutation stream itself. See the `auth_epoch` field docs.
    #[must_use]
    pub fn auth_epoch_handle(&self) -> Arc<AtomicU64> {
        self.auth_epoch.clone()
    }

    /// Bump the shared auth epoch when `mutation` changes a user's credentials, active state, or
    /// identity policy — the inputs the authenticator caches. Runs regardless of `enabled` (the
    /// auth cache is independent of the config cache). `SetUserQuota` is intentionally excluded:
    /// quota is enforced at write time and is not part of any cached authentication answer.
    fn is_user_mutation(mutation: &Mutation) -> bool {
        matches!(
            mutation,
            Mutation::CreateUser(_)
                | Mutation::UpdateUser(_)
                | Mutation::PatchUser { .. }
                | Mutation::RotateUserCredentials { .. }
                | Mutation::DeactivateUser(_)
                | Mutation::DeleteUser(_)
                | Mutation::FinishOidcLogin(_)
                | Mutation::SetUserPolicy { .. }
        )
    }

    fn note_user_mutation(&self, is_user_mutation: bool) {
        if is_user_mutation {
            self.auth_epoch.fetch_add(1, Ordering::Release);
        }
    }

    /// Cumulative `(hits, misses)` across the cached reads. Exposed in lieu of emitting through
    /// the `metrics` crate (which is not a dependency of this crate); the server scrapes this.
    #[must_use]
    pub fn stats(&self) -> (u64, u64) {
        (
            self.hits.load(Ordering::Relaxed),
            self.misses.load(Ordering::Relaxed),
        )
    }

    /// Fetch (and cache) one bucket config entry with the generation-checked install shared by
    /// raw and typed config reads. A hit returns the cached entry (raw doc + typed projections).
    async fn cached_config_entry(
        &self,
        name: &BucketName,
        aspect: ConfigAspect,
    ) -> Result<Option<Arc<CachedConfigEntry>>, MetaError> {
        let key = (name.clone(), aspect);
        if let Some(cached) = self.config.get(&key) {
            self.hit();
            return Ok(cached);
        }
        self.miss();
        // Snapshot the invalidation epoch *before* reading inner, mirroring `get_bucket`: if a
        // concurrent `submit` invalidates this aspect while we are parked at the `.await`, the
        // epoch advances and we must not install our (now possibly pre-commit, stale) snapshot.
        let gen_before = self.generation();
        let fetched = self.inner.get_bucket_config(name, aspect).await?;
        let entry: CachedConfig = fetched.map(|doc| Arc::new(CachedConfigEntry::new(doc)));
        let cost = Self::config_cost(&entry);
        self.config
            .put_checked(key, entry.clone(), cost, gen_before, &self.generation);
        Ok(entry)
    }

    fn hit(&self) {
        self.hits.fetch_add(1, Ordering::Relaxed);
    }

    fn miss(&self) {
        self.misses.fetch_add(1, Ordering::Relaxed);
    }

    /// Read the current invalidation epoch (snapshot at the start of a cached read).
    ///
    /// Ordering: an `Acquire` load here pairs with the `Release` bump in [`Self::bump_generation`]
    /// so a reader that observes the pre-bump epoch is guaranteed to have started before the
    /// invalidation's effects became visible — the precondition for it being safe to cache.
    fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Advance the invalidation epoch. Called from every invalidation path so that any read in
    /// flight across this point will refuse to cache its (now possibly stale) inner result.
    fn bump_generation(&self) {
        self.generation.fetch_add(1, Ordering::Release);
    }

    /// Approximate the cached byte cost of a config document.
    fn config_cost(entry: &CachedConfig) -> u64 {
        entry.as_ref().map_or(0, |e| e.doc.0.len() as u64)
    }

    /// Approximate the cached byte cost of a bucket row.
    fn bucket_cost(b: &Option<Arc<Bucket>>) -> u64 {
        // A bucket row is small and fixed-ish; charge the name plus a flat estimate.
        b.as_ref()
            .map_or(0, |bk| bk.name.as_str().len() as u64 + 64)
    }

    /// Invalidate everything the cache holds about `bucket`: its `get_bucket` row and every
    /// cached config aspect for it.
    fn invalidate_bucket(&self, bucket: &BucketName) {
        self.bump_generation();
        self.bucket.invalidate(bucket);
        self.bucket_quota.invalidate(bucket);
        let b = bucket.clone();
        self.config.invalidate_matching(move |(name, _)| name == &b);
    }

    /// Drop one user's cached quota presence. Any user row create/delete/update can change the
    /// quota answer; invalidating conservatively keeps quota enforcement exact.
    fn invalidate_user_quota(&self, user: &UserId) {
        self.bump_generation();
        self.user_quota.invalidate(user);
    }

    /// Invalidate one specific config aspect of a bucket (and the bucket row, cheaply, since a
    /// config change never alters the row but keeping them coherent costs nothing).
    fn invalidate_bucket_aspect(&self, bucket: &BucketName, aspect: ConfigAspect) {
        self.bump_generation();
        self.config.invalidate(&(bucket.clone(), aspect));
    }

    /// Public evict for an out-of-band writer that bypasses [`submit`](Self::submit): the #29
    /// key-rewrap worker re-seals a bucket's replication targets via a direct compare-and-swap on the
    /// raw store (to preserve the lost-update witness), so the decorator never sees it. Without this
    /// the cache keeps serving the pre-rewrap (old-key) targets doc, which the control plane can then
    /// re-persist — leaving old-key ciphertext in the DB after re-wrap "finished" (audit 2026-07).
    pub fn invalidate_config_aspect(&self, bucket: &BucketName, aspect: ConfigAspect) {
        if self.enabled {
            self.invalidate_bucket_aspect(bucket, aspect);
        }
    }

    /// Drop the cached account-wide public-access-block. Bumps the dedicated `account_bpa_gen`
    /// first, then clears the slot: a read-install that snapshotted the old generation will carry it
    /// in the packed value and so be rejected on the next hit, even if its `store` lands after this
    /// `store(0)` — the invalidation can never be lost.
    fn invalidate_account_bpa(&self) {
        if self.enabled {
            self.account_bpa_gen.fetch_add(1, Ordering::Release);
            self.account_bpa.store(0, Ordering::Release);
        }
    }

    /// Classify a mutation into the cache invalidation it requires. Conservative by construction:
    /// any mutation naming a bucket whose config *might* change drops that bucket's whole config
    /// set. Returning a small plan lets `submit` move the mutation into the inner store without
    /// deep-cloning it (PERF-16).
    fn invalidation_for(&self, mutation: &Mutation) -> Invalidation {
        if !self.enabled {
            return Invalidation::None;
        }
        match mutation {
            // --- mutations that change a bucket's row and/or config ---
            Mutation::CreateBucket(b) | Mutation::CreateObjectLockBucket(b) => {
                Invalidation::Bucket(b.name.clone())
            }
            Mutation::DeleteBucket(name) => Invalidation::Bucket(name.clone()),
            Mutation::SetBucketConfig { bucket, aspect, .. }
            | Mutation::SetBucketConfigCas { bucket, aspect, .. }
            | Mutation::CompareAndSetBucketConfig { bucket, aspect, .. } => {
                Invalidation::Aspect(bucket.clone(), *aspect)
            }
            Mutation::UpdateObjectLockConfiguration { bucket, .. } => {
                Invalidation::Aspect(bucket.clone(), ConfigAspect::ObjectLock)
            }
            Mutation::SetVersioning { bucket, .. }
            | Mutation::SetOwnership { bucket, .. }
            | Mutation::SetBucketQuota { bucket, .. }
            | Mutation::SetBucketCompression { bucket, .. } => Invalidation::Bucket(bucket.clone()),
            // --- the account-wide public-access-block singleton ---
            Mutation::SetAccountPublicAccessBlock(_) => Invalidation::AccountBpa,

            // --- user quota presence ---
            Mutation::SetUserQuota { user_id, .. } => Invalidation::UserQuota(user_id.clone()),
            Mutation::CreateUser(rec) | Mutation::UpdateUser(rec) => {
                Invalidation::UserQuota(rec.user.id.clone())
            }
            Mutation::FinishOidcLogin(login) => Invalidation::UserQuota(login.user.user.id.clone()),
            Mutation::DeactivateUser(id) | Mutation::DeleteUser(id) => {
                Invalidation::UserQuota(id.clone())
            }
            Mutation::PatchUser { user_id, .. }
            | Mutation::RotateUserCredentials { user_id, .. } => {
                Invalidation::UserQuota(user_id.clone())
            }

            // --- mutations that never touch cached config reads: nothing to do here ---
            // (the user-identity mutations below are handled for the auth cache by
            // `note_user_mutation`, which bumps the shared auth epoch).
            Mutation::PutObjectVersion { .. }
            | Mutation::SetArchive(_)
            | Mutation::ResolveObjectWrite { .. }
            | Mutation::CreateDeleteMarker { .. }
            | Mutation::DeleteVersion { .. }
            | Mutation::DeleteWithActivity { .. }
            | Mutation::CreateMultipart { .. }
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
            | Mutation::GuardObjectVersion { .. }
            | Mutation::PutObjectTags { .. }
            | Mutation::DeleteObjectTags { .. }
            | Mutation::SetObjectAcl { .. }
            | Mutation::SetOidcConfig(_)
            | Mutation::RewrapOidcSecret { .. }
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
            | Mutation::ClassifyStorageBaseline { .. }
            | Mutation::AuthorizeStorageBaselineRelease { .. }
            | Mutation::FinalizeStorageBaselineLegacy { .. }
            | Mutation::CompleteStorageBaseline { .. }
            | Mutation::BeginStorageGeneration { .. }
            | Mutation::PrepareStorageRestore { .. }
            | Mutation::Storage { .. }
            | Mutation::AdmitStorageWrite { .. }
            | Mutation::PublishStorageWrite { .. }
            | Mutation::PublishObjectWrite { .. }
            | Mutation::AbandonObjectWrite { .. }
            | Mutation::ListStorageIntents { .. }
            | Mutation::ClaimStorageCleanup { .. }
            | Mutation::ReplicationUpload { .. }
            | Mutation::ClaimReplicationUploadCleanup { .. }
            | Mutation::RecoverClaimedReplication
            | Mutation::EnqueueReplication(_)
            | Mutation::RequeueReplicationVersions { .. }
            | Mutation::EnqueueWebhooks(_)
            | Mutation::ClaimWebhookBatch { .. }
            | Mutation::MarkWebhookDone(_)
            | Mutation::MarkWebhookFailed { .. }
            | Mutation::RecordActivity(_)
            | Mutation::CreateShare(_)
            | Mutation::RevokeShare { .. }
            | Mutation::SetObjectRetention { .. }
            | Mutation::SetObjectLegalHold { .. }
            | Mutation::RecordRequestMetrics { .. }
            | Mutation::CreateImportJob(_)
            | Mutation::UpdateImportJobProgress { .. }
            | Mutation::SetImportJobState { .. }
            | Mutation::PruneImportJobs { .. } => Invalidation::None,
        }
    }

    /// Apply a precomputed invalidation plan around a write.
    fn apply_invalidation(&self, invalidation: &Invalidation) {
        match invalidation {
            Invalidation::None => {}
            Invalidation::Bucket(bucket) => self.invalidate_bucket(bucket),
            Invalidation::Aspect(bucket, aspect) => {
                self.invalidate_bucket_aspect(bucket, *aspect);
                self.bucket.invalidate(bucket);
            }
            Invalidation::AccountBpa => self.invalidate_account_bpa(),
            Invalidation::UserQuota(user_id) => self.invalidate_user_quota(user_id),
        }
    }
}

#[async_trait]
impl MetadataStore for CachedMetadataStore {
    async fn storage_baseline_states(
        &self,
    ) -> Result<Vec<cairn_types::storage_baseline::StorageBaselineState>, MetaError> {
        self.inner.storage_baseline_states().await
    }
    async fn storage_baseline_pending(
        &self,
    ) -> Result<cairn_types::storage_baseline::StorageBaselinePending, MetaError> {
        self.inner.storage_baseline_pending().await
    }
    async fn storage_path_owners(
        &self,
        paths: &[StoragePath],
    ) -> Result<Vec<cairn_types::storage_baseline::StoragePathOwnership>, MetaError> {
        self.inner.storage_path_owners(paths).await
    }
    async fn enumerate_storage_authority(
        &self,
        cursor: Option<&cairn_types::storage_baseline::StorageAuthorityCursor>,
        limit: u32,
    ) -> Result<cairn_types::storage_baseline::StorageAuthorityPage, MetaError> {
        self.inner.enumerate_storage_authority(cursor, limit).await
    }

    async fn submit(&self, mutation: Mutation) -> Result<MutationOutcome, MetaError> {
        // Invalidate around the write so no reader can repopulate a stale entry from a snapshot
        // taken before the commit: drop before forwarding, and again after it lands. The auth
        // epoch is bumped on the same before/after schedule so the authenticator's cache cannot
        // serve a credential/policy minted from a pre-commit view. Invalidation is precomputed and
        // the mutation is moved (never deep-cloned) into the inner store (PERF-16).
        let user_mutation = Self::is_user_mutation(&mutation);
        let invalidation = self.invalidation_for(&mutation);
        self.note_user_mutation(user_mutation);
        self.apply_invalidation(&invalidation);
        let outcome = self.inner.submit(mutation).await;
        if outcome.is_ok() {
            self.note_user_mutation(user_mutation);
            self.apply_invalidation(&invalidation);
        }
        outcome
    }

    async fn submit_shared(&self, mutation: Arc<Mutation>) -> Result<MutationOutcome, MetaError> {
        // Same before/after invalidation schedule as `submit`, forwarding the shared mutation
        // through the decorator chain with only an Arc clone (PERF-16).
        let user_mutation = Self::is_user_mutation(mutation.as_ref());
        let invalidation = self.invalidation_for(mutation.as_ref());
        self.note_user_mutation(user_mutation);
        self.apply_invalidation(&invalidation);
        let outcome = self.inner.submit_shared(Arc::clone(&mutation)).await;
        if outcome.is_ok() {
            self.note_user_mutation(user_mutation);
            self.apply_invalidation(&invalidation);
        }
        outcome
    }

    async fn read_probe(&self) -> Result<(), MetaError> {
        // A readiness probe must exercise the real read pool every time; caching a successful
        // result would conceal a subsequently wedged or failed backend.
        self.inner.read_probe().await
    }

    // --- cached reads ---

    async fn get_bucket(&self, name: &BucketName) -> Result<Option<Bucket>, MetaError> {
        if let Some(cached) = self.bucket.get(name) {
            self.hit();
            return Ok(cached.as_deref().cloned());
        }
        self.miss();
        // Snapshot the invalidation epoch *before* reading inner. If a concurrent `submit`
        // invalidates this entry while we are parked at the `.await` below, the epoch advances
        // and we must not install our (now possibly pre-commit, stale) snapshot.
        let gen_before = self.generation();
        let fetched = self.inner.get_bucket(name).await?;
        let arc = fetched.clone().map(Arc::new);
        let cost = Self::bucket_cost(&arc);
        // The generation re-check is now atomic with the install (inside the shard lock), closing
        // the window where an invalidation between the check and the insert could pin a stale value.
        self.bucket
            .put_checked(name.clone(), arc, cost, gen_before, &self.generation);
        Ok(fetched)
    }

    async fn get_bucket_config(
        &self,
        name: &BucketName,
        aspect: ConfigAspect,
    ) -> Result<Option<ConfigDoc>, MetaError> {
        Ok(self
            .cached_config_entry(name, aspect)
            .await?
            .map(|entry| entry.doc.clone()))
    }

    async fn get_bucket_policy(&self, name: &BucketName) -> Result<Option<Policy>, MetaError> {
        let Some(entry) = self.cached_config_entry(name, ConfigAspect::Policy).await? else {
            return Ok(None);
        };
        let parsed = entry.policy.get_or_init(|| {
            cairn_types::policy::parse_policy(&entry.doc.0).map_err(|error| error.to_string())
        });
        parsed
            .clone()
            .map(Some)
            .map_err(|error| MetaError::Engine(format!("invalid stored bucket policy: {error}")))
    }

    async fn get_bucket_acl(&self, name: &BucketName) -> Result<Option<Acl>, MetaError> {
        let Some(entry) = self.cached_config_entry(name, ConfigAspect::Acl).await? else {
            return Ok(None);
        };
        let parsed = entry
            .acl
            .get_or_init(|| serde_json::from_str(&entry.doc.0).map_err(|e| e.to_string()));
        parsed
            .clone()
            .map(Some)
            .map_err(|error| MetaError::Engine(format!("invalid stored bucket ACL: {error}")))
    }

    async fn get_bucket_public_access_block(
        &self,
        name: &BucketName,
    ) -> Result<Option<PublicAccessBlock>, MetaError> {
        let Some(entry) = self
            .cached_config_entry(name, ConfigAspect::PublicAccessBlock)
            .await?
        else {
            return Ok(None);
        };
        let parsed = entry
            .public_access_block
            .get_or_init(|| serde_json::from_str(&entry.doc.0).map_err(|e| e.to_string()));
        (*parsed).clone().map(Some).map_err(|error| {
            MetaError::Engine(format!(
                "invalid stored public access block config: {error}"
            ))
        })
    }

    async fn get_account_public_access_block(&self) -> Result<PublicAccessBlock, MetaError> {
        if self.enabled {
            // Lock-free load of the packed value; serve only while its generation is still current,
            // so a stale install (carrying an older generation) is never served.
            let packed = self.account_bpa.load(Ordering::Acquire);
            if packed != 0
                && (packed >> 8) == self.account_bpa_gen.load(Ordering::Acquire)
                && let Some(cached) = decode_bpa((packed & 0xff) as u8)
            {
                self.hit();
                return Ok(cached);
            }
        }
        self.miss();
        // Snapshot the dedicated generation BEFORE the inner read, then tag the installed value with
        // it. An invalidation racing the read bumps the generation, so our tagged value carries the
        // stale generation and the hit path above refuses to serve it — the invalidation is never
        // lost, even though the store is lock-free and unconditional.
        let gen_before = self.account_bpa_gen.load(Ordering::Acquire);
        let fetched = self.inner.get_account_public_access_block().await?;
        if self.enabled {
            let packed = (gen_before << 8) | u64::from(encode_bpa(Some(fetched)));
            self.account_bpa.store(packed, Ordering::Release);
        }
        Ok(fetched)
    }

    // --- everything below forwards straight to the inner store ---

    async fn list_buckets(&self, owner: Option<&UserId>) -> Result<Vec<Bucket>, MetaError> {
        self.inner.list_buckets(owner).await
    }

    async fn is_bucket_empty(&self, name: &BucketName) -> Result<bool, MetaError> {
        self.inner.is_bucket_empty(name).await
    }

    async fn current_version(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
    ) -> Result<Option<ObjectVersionRow>, MetaError> {
        self.inner.current_version(bucket, key).await
    }

    async fn get_version(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<Option<ObjectVersionRow>, MetaError> {
        self.inner.get_version(bucket, key, version).await
    }

    async fn list_current(
        &self,
        bucket: &BucketName,
        query: &ListQuery,
    ) -> Result<ListPage<ObjectSummary>, MetaError> {
        self.inner.list_current(bucket, query).await
    }

    async fn list_versions(
        &self,
        bucket: &BucketName,
        query: &ListQuery,
    ) -> Result<ListPage<ObjectSummary>, MetaError> {
        self.inner.list_versions(bucket, query).await
    }

    async fn enumerate_storage_paths(
        &self,
        bucket: &BucketName,
        cursor: Option<&str>,
        batch: u32,
    ) -> Result<ListPage<StoragePath>, MetaError> {
        self.inner
            .enumerate_storage_paths(bucket, cursor, batch)
            .await
    }

    async fn get_object_tags(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<Vec<(String, String)>, MetaError> {
        self.inner.get_object_tags(bucket, key, version).await
    }

    async fn get_object_lock(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<cairn_types::object::ObjectLockState, MetaError> {
        self.inner.get_object_lock(bucket, key, version).await
    }

    async fn get_multipart(
        &self,
        upload: &UploadId,
    ) -> Result<Option<MultipartSession>, MetaError> {
        self.inner.get_multipart(upload).await
    }

    async fn list_parts(
        &self,
        upload: &UploadId,
        part_number_marker: u16,
        limit: u32,
    ) -> Result<ListPage<PartRecord>, MetaError> {
        self.inner
            .list_parts(upload, part_number_marker, limit)
            .await
    }

    async fn list_multipart_uploads(
        &self,
        bucket: &BucketName,
        query: &ListQuery,
    ) -> Result<ListPage<MultipartSession>, MetaError> {
        self.inner.list_multipart_uploads(bucket, query).await
    }

    async fn enumerate_stale_sessions(
        &self,
        older_than: Timestamp,
        batch: u32,
    ) -> Result<Vec<MultipartSession>, MetaError> {
        self.inner.enumerate_stale_sessions(older_than, batch).await
    }

    async fn enumerate_stale_multipart_reservations(
        &self,
        older_than: Timestamp,
        batch: u32,
    ) -> Result<Vec<MultipartReservation>, MetaError> {
        self.inner
            .enumerate_stale_multipart_reservations(older_than, batch)
            .await
    }

    async fn list_multipart_cleanups(
        &self,
        limit: u32,
    ) -> Result<Vec<MultipartCleanup>, MetaError> {
        self.inner.list_multipart_cleanups(limit).await
    }

    async fn object_replication_status(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<Option<ReplicationStatus>, MetaError> {
        self.inner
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
        self.inner
            .has_unreplicated_predecessor(bucket, key, before, target)
            .await
    }

    async fn claim_replication_batch(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<OutboxEntry>, MetaError> {
        self.inner.claim_replication_batch(limit, now).await
    }

    async fn list_due_replication(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<OutboxEntry>, MetaError> {
        self.inner.list_due_replication(limit, now).await
    }

    async fn list_failed_replication(&self, limit: u32) -> Result<Vec<OutboxEntry>, MetaError> {
        self.inner.list_failed_replication(limit).await
    }

    async fn replication_counts(
        &self,
        bucket: Option<&BucketName>,
    ) -> Result<ReplicationCounts, MetaError> {
        self.inner.replication_counts(bucket).await
    }

    async fn claim_webhook_batch(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<WebhookEntry>, MetaError> {
        self.inner.claim_webhook_batch(limit, now).await
    }

    async fn list_due_webhooks(
        &self,
        limit: u32,
        now: Timestamp,
    ) -> Result<Vec<WebhookEntry>, MetaError> {
        self.inner.list_due_webhooks(limit, now).await
    }

    async fn list_failed_webhooks(&self, limit: u32) -> Result<Vec<WebhookEntry>, MetaError> {
        self.inner.list_failed_webhooks(limit).await
    }

    async fn get_bucket_quota(&self, bucket: &BucketName) -> Result<Option<u64>, MetaError> {
        if let Some(cached) = self.bucket_quota.get(bucket) {
            self.hit();
            return Ok(cached);
        }
        self.miss();
        let gen_before = self.generation();
        let fetched = self.inner.get_bucket_quota(bucket).await?;
        self.bucket_quota
            .put_checked(bucket.clone(), fetched, 16, gen_before, &self.generation);
        Ok(fetched)
    }

    async fn get_user_quota(&self, user: &UserId) -> Result<Option<u64>, MetaError> {
        if let Some(cached) = self.user_quota.get(user) {
            self.hit();
            return Ok(cached);
        }
        self.miss();
        let gen_before = self.generation();
        let fetched = self.inner.get_user_quota(user).await?;
        self.user_quota
            .put_checked(user.clone(), fetched, 16, gen_before, &self.generation);
        Ok(fetched)
    }

    async fn user_by_bearer_key(
        &self,
        access_key_id: &str,
    ) -> Result<Option<UserWithBearerHash>, MetaError> {
        self.inner.user_by_bearer_key(access_key_id).await
    }

    async fn user_by_sigv4_key(
        &self,
        access_key_id: &str,
    ) -> Result<Option<UserSigV4Credentials>, MetaError> {
        self.inner.user_by_sigv4_key(access_key_id).await
    }

    async fn user_by_session_key(
        &self,
        access_key_id: &str,
    ) -> Result<Option<UserSessionCredentials>, MetaError> {
        self.inner.user_by_session_key(access_key_id).await
    }

    async fn list_session_credentials(
        &self,
        now: Timestamp,
    ) -> Result<Vec<SessionCredentialSummary>, MetaError> {
        self.inner.list_session_credentials(now).await
    }

    async fn oidc_config(&self) -> Result<Option<cairn_types::meta::OidcConfigRecord>, MetaError> {
        self.inner.oidc_config().await
    }

    async fn oidc_identity(
        &self,
        issuer: &str,
        subject: &str,
    ) -> Result<Option<cairn_types::meta::OidcIdentity>, MetaError> {
        self.inner.oidc_identity(issuer, subject).await
    }

    async fn oidc_session_user(
        &self,
        token_hash: &str,
        now: Timestamp,
    ) -> Result<Option<cairn_types::meta::OidcSessionUser>, MetaError> {
        self.inner.oidc_session_user(token_hash, now).await
    }

    async fn count_users(&self) -> Result<u64, MetaError> {
        self.inner.count_users().await
    }

    async fn list_users(&self) -> Result<Vec<User>, MetaError> {
        self.inner.list_users().await
    }

    async fn get_user_policy(&self, user_id: &UserId) -> Result<Option<String>, MetaError> {
        self.inner.get_user_policy(user_id).await
    }

    async fn list_import_jobs(
        &self,
        query: &ImportJobListQuery,
    ) -> Result<ImportJobPage, MetaError> {
        self.inner.list_import_jobs(query).await
    }

    async fn next_import_job_id(&self, state: ImportState) -> Result<Option<String>, MetaError> {
        self.inner.next_import_job_id(state).await
    }

    async fn expired_running_import_job_ids(
        &self,
        now: Timestamp,
    ) -> Result<Vec<String>, MetaError> {
        self.inner.expired_running_import_job_ids(now).await
    }

    async fn get_import_job(&self, id: &str) -> Result<Option<ImportJob>, MetaError> {
        self.inner.get_import_job(id).await
    }

    async fn get_import_job_record(&self, id: &str) -> Result<Option<ImportJobRecord>, MetaError> {
        self.inner.get_import_job_record(id).await
    }

    async fn list_activity(&self, limit: u32) -> Result<Vec<ActivityEntry>, MetaError> {
        self.inner.list_activity(limit).await
    }

    async fn get_share_by_id(&self, id: &str) -> Result<Option<ShareRow>, MetaError> {
        // Shares are uncached so a revoke takes effect immediately on the next fetch.
        self.inner.get_share_by_id(id).await
    }

    async fn get_share_by_token_hash(
        &self,
        token_hash: &ShareLookupHash,
    ) -> Result<Option<ShareRow>, MetaError> {
        self.inner.get_share_by_token_hash(token_hash).await
    }

    async fn list_shares(
        &self,
        bucket: &BucketName,
        key: Option<&ObjectKey>,
    ) -> Result<Vec<ShareRow>, MetaError> {
        self.inner.list_shares(bucket, key).await
    }

    async fn list_tag_summary(
        &self,
        bucket: Option<&BucketName>,
    ) -> Result<Vec<TagSummary>, MetaError> {
        self.inner.list_tag_summary(bucket).await
    }

    async fn list_objects_by_tag(
        &self,
        bucket: Option<&BucketName>,
        tag_key: &str,
        tag_value: &str,
        limit: u32,
    ) -> Result<Vec<TaggedObject>, MetaError> {
        self.inner
            .list_objects_by_tag(bucket, tag_key, tag_value, limit)
            .await
    }

    async fn aggregate_counts(&self) -> Result<StoreCounts, MetaError> {
        self.inner.aggregate_counts().await
    }

    async fn bucket_counts(&self) -> Result<Vec<BucketCounts>, MetaError> {
        self.inner.bucket_counts().await
    }

    async fn query_request_metrics(
        &self,
        range: MetricsRange,
        now_secs: i64,
    ) -> Result<RequestMetricsSeries, MetaError> {
        self.inner.query_request_metrics(range, now_secs).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_types::authz::OwnershipMode;
    use cairn_types::bucket::VersioningState;
    use cairn_types::testing::InMemoryMetadataStore;
    use std::sync::atomic::AtomicU64;

    #[test]
    fn invalidation_plan_matches_cache_effects() {
        let store = Arc::new(CountingStore::new());
        let cache = CachedMetadataStore::new(store, 64 * 1024);
        let bucket = BucketName::parse("plan-bucket").unwrap();
        let plan = cache.invalidation_for(&Mutation::SetBucketConfig {
            bucket: bucket.clone(),
            aspect: ConfigAspect::Policy,
            doc: None,
        });
        assert!(matches!(
            plan,
            Invalidation::Aspect(name, ConfigAspect::Policy) if name == bucket
        ));
        assert!(matches!(
            cache.invalidation_for(&Mutation::DeleteBucket(bucket.clone())),
            Invalidation::Bucket(name) if name == bucket
        ));
        assert!(matches!(
            cache.invalidation_for(&Mutation::SetAccountPublicAccessBlock(
                PublicAccessBlock::default()
            )),
            Invalidation::AccountBpa
        ));
        assert!(matches!(
            cache.invalidation_for(&Mutation::SetUserQuota {
                user_id: UserId("u".to_owned()),
                quota_bytes: None,
            }),
            Invalidation::UserQuota(id) if id == UserId("u".to_owned())
        ));
    }

    #[test]
    fn bpa_packing_round_trips_every_flag_combination() {
        // The "not cached" sentinel decodes to None.
        assert_eq!(decode_bpa(0), None);
        // Every one of the 16 flag combinations survives encode → decode, and "present" is set.
        for bits in 0u8..16 {
            let bpa = PublicAccessBlock {
                block_public_acls: bits & 1 != 0,
                ignore_public_acls: bits & 2 != 0,
                block_public_policy: bits & 4 != 0,
                restrict_public_buckets: bits & 8 != 0,
            };
            let encoded = encode_bpa(Some(bpa));
            assert_ne!(encoded & BPA_PRESENT, 0, "present bit must be set");
            assert_eq!(decode_bpa(encoded), Some(bpa), "round-trip must be exact");
        }
    }

    /// A `SetAccountPublicAccessBlock` that lands while a BPA read is parked between its generation
    /// snapshot and its install must NOT be lost: the next read must serve the new value, not the
    /// stale one the parked read installs. Guards the lock-free account-BPA fix (audit #6).
    #[tokio::test]
    async fn account_bpa_lost_invalidation_is_closed() {
        let counting = Arc::new(CountingStore::new());
        counting
            .submit(Mutation::SetAccountPublicAccessBlock(
                PublicAccessBlock::default(),
            ))
            .await
            .unwrap();
        let cache = Arc::new(CachedMetadataStore::new(counting.clone(), 64 * 1024));

        // Gate the next BPA read so it parks mid-flight (generation already snapshotted).
        counting.bpa_gated.store(true, Ordering::Release);
        let cache2 = cache.clone();
        let read =
            tokio::spawn(async move { cache2.get_account_public_access_block().await.unwrap() });

        // Once the read is parked inside the inner store, invalidate + flip the value to all-true.
        counting.bpa_entered.notified().await;
        cache
            .submit(Mutation::SetAccountPublicAccessBlock(PublicAccessBlock {
                block_public_acls: true,
                ignore_public_acls: true,
                block_public_policy: true,
                restrict_public_buckets: true,
            }))
            .await
            .unwrap();
        // Release the parked read; it installs the OLD value tagged with the now-stale generation.
        counting.bpa_gated.store(false, Ordering::Release);
        counting.bpa_release.notify_one();
        let observed = read.await.unwrap();
        assert!(
            !observed.block_public_acls,
            "the in-flight read returns the pre-change value"
        );

        // The next read must reflect the post-invalidation value, not the stale install.
        let fresh = cache.get_account_public_access_block().await.unwrap();
        assert!(
            fresh.block_public_acls,
            "lost-invalidation: a read after the racing invalidation must serve the NEW value"
        );
    }

    /// An inner store that forwards to an [`InMemoryMetadataStore`] while counting how often each
    /// cached read actually reaches it. Lets a test assert a hit served from the cache without a
    /// second inner call.
    struct CountingStore {
        inner: InMemoryMetadataStore,
        submit_owned: AtomicU64,
        submit_shared: AtomicU64,
        read_probe: AtomicU64,
        get_bucket: AtomicU64,
        get_config: AtomicU64,
        get_bpa: AtomicU64,
        get_bucket_quota: AtomicU64,
        get_user_quota: AtomicU64,
        // When `bpa_gated` is set, `get_account_public_access_block` signals `bpa_entered` and then
        // parks on `bpa_release`, letting a test interleave an invalidation mid-read.
        bpa_gated: std::sync::atomic::AtomicBool,
        bpa_entered: tokio::sync::Notify,
        bpa_release: tokio::sync::Notify,
    }

    impl CountingStore {
        fn new() -> Self {
            Self {
                inner: InMemoryMetadataStore::new(),
                submit_owned: AtomicU64::new(0),
                submit_shared: AtomicU64::new(0),
                read_probe: AtomicU64::new(0),
                get_bucket: AtomicU64::new(0),
                get_config: AtomicU64::new(0),
                get_bpa: AtomicU64::new(0),
                get_bucket_quota: AtomicU64::new(0),
                get_user_quota: AtomicU64::new(0),
                bpa_gated: std::sync::atomic::AtomicBool::new(false),
                bpa_entered: tokio::sync::Notify::new(),
                bpa_release: tokio::sync::Notify::new(),
            }
        }
    }

    impl std::fmt::Debug for CountingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("CountingStore").finish_non_exhaustive()
        }
    }

    #[async_trait]
    impl MetadataStore for CountingStore {
        async fn submit(&self, mutation: Mutation) -> Result<MutationOutcome, MetaError> {
            self.submit_owned.fetch_add(1, Ordering::Relaxed);
            self.inner.submit(mutation).await
        }
        async fn submit_shared(
            &self,
            mutation: Arc<Mutation>,
        ) -> Result<MutationOutcome, MetaError> {
            self.submit_shared.fetch_add(1, Ordering::Relaxed);
            self.inner.submit_shared(mutation).await
        }
        async fn read_probe(&self) -> Result<(), MetaError> {
            self.read_probe.fetch_add(1, Ordering::Relaxed);
            self.inner.read_probe().await
        }
        async fn get_bucket(&self, name: &BucketName) -> Result<Option<Bucket>, MetaError> {
            self.get_bucket.fetch_add(1, Ordering::Relaxed);
            self.inner.get_bucket(name).await
        }
        async fn list_buckets(&self, owner: Option<&UserId>) -> Result<Vec<Bucket>, MetaError> {
            self.inner.list_buckets(owner).await
        }
        async fn get_bucket_config(
            &self,
            name: &BucketName,
            aspect: ConfigAspect,
        ) -> Result<Option<ConfigDoc>, MetaError> {
            self.get_config.fetch_add(1, Ordering::Relaxed);
            self.inner.get_bucket_config(name, aspect).await
        }
        async fn get_account_public_access_block(&self) -> Result<PublicAccessBlock, MetaError> {
            self.get_bpa.fetch_add(1, Ordering::Relaxed);
            // Capture the value first so a change interleaved during the gate does not affect what
            // THIS in-flight read returns (modeling a read that observed the pre-change state).
            let v = self.inner.get_account_public_access_block().await?;
            if self.bpa_gated.load(Ordering::Acquire) {
                self.bpa_entered.notify_one();
                self.bpa_release.notified().await;
            }
            Ok(v)
        }
        async fn is_bucket_empty(&self, name: &BucketName) -> Result<bool, MetaError> {
            self.inner.is_bucket_empty(name).await
        }
        async fn current_version(
            &self,
            bucket: &BucketName,
            key: &ObjectKey,
        ) -> Result<Option<ObjectVersionRow>, MetaError> {
            self.inner.current_version(bucket, key).await
        }
        async fn get_version(
            &self,
            bucket: &BucketName,
            key: &ObjectKey,
            version: &VersionId,
        ) -> Result<Option<ObjectVersionRow>, MetaError> {
            self.inner.get_version(bucket, key, version).await
        }
        async fn list_current(
            &self,
            bucket: &BucketName,
            query: &ListQuery,
        ) -> Result<ListPage<ObjectSummary>, MetaError> {
            self.inner.list_current(bucket, query).await
        }
        async fn list_versions(
            &self,
            bucket: &BucketName,
            query: &ListQuery,
        ) -> Result<ListPage<ObjectSummary>, MetaError> {
            self.inner.list_versions(bucket, query).await
        }
        async fn enumerate_storage_paths(
            &self,
            bucket: &BucketName,
            cursor: Option<&str>,
            batch: u32,
        ) -> Result<ListPage<StoragePath>, MetaError> {
            self.inner
                .enumerate_storage_paths(bucket, cursor, batch)
                .await
        }
        async fn get_object_tags(
            &self,
            bucket: &BucketName,
            key: &ObjectKey,
            version: &VersionId,
        ) -> Result<Vec<(String, String)>, MetaError> {
            self.inner.get_object_tags(bucket, key, version).await
        }
        async fn get_object_lock(
            &self,
            bucket: &BucketName,
            key: &ObjectKey,
            version: &VersionId,
        ) -> Result<cairn_types::object::ObjectLockState, MetaError> {
            self.inner.get_object_lock(bucket, key, version).await
        }
        async fn get_multipart(
            &self,
            upload: &UploadId,
        ) -> Result<Option<MultipartSession>, MetaError> {
            self.inner.get_multipart(upload).await
        }
        async fn list_parts(
            &self,
            upload: &UploadId,
            part_number_marker: u16,
            limit: u32,
        ) -> Result<ListPage<PartRecord>, MetaError> {
            self.inner
                .list_parts(upload, part_number_marker, limit)
                .await
        }
        async fn list_multipart_uploads(
            &self,
            bucket: &BucketName,
            query: &ListQuery,
        ) -> Result<ListPage<MultipartSession>, MetaError> {
            self.inner.list_multipart_uploads(bucket, query).await
        }
        async fn enumerate_stale_sessions(
            &self,
            older_than: Timestamp,
            batch: u32,
        ) -> Result<Vec<MultipartSession>, MetaError> {
            self.inner.enumerate_stale_sessions(older_than, batch).await
        }
        async fn enumerate_stale_multipart_reservations(
            &self,
            older_than: Timestamp,
            batch: u32,
        ) -> Result<Vec<MultipartReservation>, MetaError> {
            self.inner
                .enumerate_stale_multipart_reservations(older_than, batch)
                .await
        }
        async fn list_multipart_cleanups(
            &self,
            limit: u32,
        ) -> Result<Vec<MultipartCleanup>, MetaError> {
            self.inner.list_multipart_cleanups(limit).await
        }
        async fn object_replication_status(
            &self,
            bucket: &BucketName,
            key: &ObjectKey,
            version: &VersionId,
        ) -> Result<Option<ReplicationStatus>, MetaError> {
            self.inner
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
            self.inner
                .has_unreplicated_predecessor(bucket, key, before, target)
                .await
        }
        async fn claim_replication_batch(
            &self,
            limit: u32,
            now: Timestamp,
        ) -> Result<Vec<OutboxEntry>, MetaError> {
            self.inner.claim_replication_batch(limit, now).await
        }
        async fn list_due_replication(
            &self,
            limit: u32,
            now: Timestamp,
        ) -> Result<Vec<OutboxEntry>, MetaError> {
            self.inner.list_due_replication(limit, now).await
        }
        async fn list_failed_replication(&self, limit: u32) -> Result<Vec<OutboxEntry>, MetaError> {
            self.inner.list_failed_replication(limit).await
        }
        async fn replication_counts(
            &self,
            bucket: Option<&BucketName>,
        ) -> Result<ReplicationCounts, MetaError> {
            self.inner.replication_counts(bucket).await
        }
        async fn claim_webhook_batch(
            &self,
            limit: u32,
            now: Timestamp,
        ) -> Result<Vec<WebhookEntry>, MetaError> {
            self.inner.claim_webhook_batch(limit, now).await
        }
        async fn list_due_webhooks(
            &self,
            limit: u32,
            now: Timestamp,
        ) -> Result<Vec<WebhookEntry>, MetaError> {
            self.inner.list_due_webhooks(limit, now).await
        }
        async fn list_failed_webhooks(&self, limit: u32) -> Result<Vec<WebhookEntry>, MetaError> {
            self.inner.list_failed_webhooks(limit).await
        }
        async fn get_bucket_quota(&self, bucket: &BucketName) -> Result<Option<u64>, MetaError> {
            self.get_bucket_quota.fetch_add(1, Ordering::Relaxed);
            self.inner.get_bucket_quota(bucket).await
        }

        async fn get_user_quota(&self, user: &UserId) -> Result<Option<u64>, MetaError> {
            self.get_user_quota.fetch_add(1, Ordering::Relaxed);
            self.inner.get_user_quota(user).await
        }
        async fn user_by_bearer_key(
            &self,
            access_key_id: &str,
        ) -> Result<Option<UserWithBearerHash>, MetaError> {
            self.inner.user_by_bearer_key(access_key_id).await
        }
        async fn user_by_sigv4_key(
            &self,
            access_key_id: &str,
        ) -> Result<Option<UserSigV4Credentials>, MetaError> {
            self.inner.user_by_sigv4_key(access_key_id).await
        }
        async fn user_by_session_key(
            &self,
            access_key_id: &str,
        ) -> Result<Option<UserSessionCredentials>, MetaError> {
            self.inner.user_by_session_key(access_key_id).await
        }
        async fn list_session_credentials(
            &self,
            now: Timestamp,
        ) -> Result<Vec<SessionCredentialSummary>, MetaError> {
            self.inner.list_session_credentials(now).await
        }
        async fn oidc_config(
            &self,
        ) -> Result<Option<cairn_types::meta::OidcConfigRecord>, MetaError> {
            self.inner.oidc_config().await
        }

        async fn oidc_identity(
            &self,
            issuer: &str,
            subject: &str,
        ) -> Result<Option<cairn_types::meta::OidcIdentity>, MetaError> {
            self.inner.oidc_identity(issuer, subject).await
        }

        async fn oidc_session_user(
            &self,
            token_hash: &str,
            now: Timestamp,
        ) -> Result<Option<cairn_types::meta::OidcSessionUser>, MetaError> {
            self.inner.oidc_session_user(token_hash, now).await
        }

        async fn count_users(&self) -> Result<u64, MetaError> {
            self.inner.count_users().await
        }
        async fn list_users(&self) -> Result<Vec<User>, MetaError> {
            self.inner.list_users().await
        }
        async fn get_user_policy(&self, user_id: &UserId) -> Result<Option<String>, MetaError> {
            self.inner.get_user_policy(user_id).await
        }
        async fn list_import_jobs(
            &self,
            query: &ImportJobListQuery,
        ) -> Result<ImportJobPage, MetaError> {
            self.inner.list_import_jobs(query).await
        }
        async fn next_import_job_id(
            &self,
            state: ImportState,
        ) -> Result<Option<String>, MetaError> {
            self.inner.next_import_job_id(state).await
        }
        async fn expired_running_import_job_ids(
            &self,
            now: Timestamp,
        ) -> Result<Vec<String>, MetaError> {
            self.inner.expired_running_import_job_ids(now).await
        }
        async fn get_import_job(&self, id: &str) -> Result<Option<ImportJob>, MetaError> {
            self.inner.get_import_job(id).await
        }
        async fn get_import_job_record(
            &self,
            id: &str,
        ) -> Result<Option<ImportJobRecord>, MetaError> {
            self.inner.get_import_job_record(id).await
        }
        async fn list_activity(&self, limit: u32) -> Result<Vec<ActivityEntry>, MetaError> {
            self.inner.list_activity(limit).await
        }
        async fn get_share_by_id(&self, id: &str) -> Result<Option<ShareRow>, MetaError> {
            self.inner.get_share_by_id(id).await
        }
        async fn get_share_by_token_hash(
            &self,
            token_hash: &ShareLookupHash,
        ) -> Result<Option<ShareRow>, MetaError> {
            self.inner.get_share_by_token_hash(token_hash).await
        }
        async fn list_shares(
            &self,
            bucket: &BucketName,
            key: Option<&ObjectKey>,
        ) -> Result<Vec<ShareRow>, MetaError> {
            self.inner.list_shares(bucket, key).await
        }
        async fn list_tag_summary(
            &self,
            bucket: Option<&BucketName>,
        ) -> Result<Vec<TagSummary>, MetaError> {
            self.inner.list_tag_summary(bucket).await
        }
        async fn list_objects_by_tag(
            &self,
            bucket: Option<&BucketName>,
            tag_key: &str,
            tag_value: &str,
            limit: u32,
        ) -> Result<Vec<TaggedObject>, MetaError> {
            self.inner
                .list_objects_by_tag(bucket, tag_key, tag_value, limit)
                .await
        }
        async fn aggregate_counts(&self) -> Result<StoreCounts, MetaError> {
            self.inner.aggregate_counts().await
        }
        async fn bucket_counts(&self) -> Result<Vec<BucketCounts>, MetaError> {
            self.inner.bucket_counts().await
        }
        async fn query_request_metrics(
            &self,
            range: MetricsRange,
            now_secs: i64,
        ) -> Result<RequestMetricsSeries, MetaError> {
            self.inner.query_request_metrics(range, now_secs).await
        }
    }

    fn bucket_name(s: &str) -> BucketName {
        BucketName::parse(s).expect("valid bucket name")
    }

    fn make_bucket(name: &BucketName) -> Bucket {
        Bucket {
            name: name.clone(),
            owner_id: UserId("owner".into()),
            created_at: Timestamp::from_secs(1),
            incarnation_id: cairn_types::BucketIncarnationId::generate(),
            versioning: VersioningState::Unversioned,
            ownership_mode: OwnershipMode::BucketOwnerEnforced,
            region: "us-east-1".into(),
            compression: None,
        }
    }

    async fn seed_bucket(store: &CountingStore, name: &BucketName) {
        store
            .submit(Mutation::CreateBucket(Box::new(make_bucket(name))))
            .await
            .expect("create bucket");
    }

    #[tokio::test]
    async fn delete_and_recreate_invalidates_cached_bucket_incarnation() {
        let counting = Arc::new(CountingStore::new());
        let name = bucket_name("cache-reincarnate");
        seed_bucket(&counting, &name).await;
        let cache = CachedMetadataStore::new(counting.clone(), 64 * 1024);
        let first = cache.get_bucket(&name).await.unwrap().unwrap();
        cache
            .submit(Mutation::DeleteBucket(name.clone()))
            .await
            .unwrap();
        assert!(cache.get_bucket(&name).await.unwrap().is_none());
        let mut next = make_bucket(&name);
        next.incarnation_id = cairn_types::BucketIncarnationId::generate();
        cache
            .submit(Mutation::CreateBucket(Box::new(next.clone())))
            .await
            .unwrap();
        let recreated = cache.get_bucket(&name).await.unwrap().unwrap();
        assert_eq!(recreated.incarnation_id, next.incarnation_id);
        assert_ne!(recreated.incarnation_id, first.incarnation_id);
    }

    #[tokio::test]
    async fn readiness_probe_always_reaches_the_inner_read_path() {
        let counting = Arc::new(CountingStore::new());
        let cache = CachedMetadataStore::new(counting.clone(), 64 * 1024);

        cache.read_probe().await.unwrap();
        cache.read_probe().await.unwrap();

        assert_eq!(
            counting.read_probe.load(Ordering::Relaxed),
            2,
            "a cached readiness success would conceal a later backend failure"
        );
        assert_eq!(
            cache.stats(),
            (0, 0),
            "readiness must not participate in the metadata value cache"
        );
    }

    /// (a) A second read of the same config is served from the cache without re-hitting inner.
    #[tokio::test]
    async fn hit_serves_without_second_inner_call() {
        let counting = Arc::new(CountingStore::new());
        let name = bucket_name("hot-bucket");
        seed_bucket(&counting, &name).await;
        counting
            .submit(Mutation::SetBucketConfig {
                bucket: name.clone(),
                aspect: ConfigAspect::Policy,
                doc: Some(ConfigDoc("{\"v\":1}".into())),
            })
            .await
            .expect("set config");

        let cache = CachedMetadataStore::new(counting.clone(), 64 * 1024);

        let first = cache
            .get_bucket_config(&name, ConfigAspect::Policy)
            .await
            .unwrap();
        let second = cache
            .get_bucket_config(&name, ConfigAspect::Policy)
            .await
            .unwrap();

        assert_eq!(first, second);
        assert_eq!(first, Some(ConfigDoc("{\"v\":1}".into())));
        // Only the first call reached the inner store.
        assert_eq!(counting.get_config.load(Ordering::Relaxed), 1);
        let (hits, misses) = cache.stats();
        assert_eq!((hits, misses), (1, 1));

        // Negative results cache too: a missing aspect is fetched once, then served from cache.
        let none1 = cache
            .get_bucket_config(&name, ConfigAspect::Cors)
            .await
            .unwrap();
        let none2 = cache
            .get_bucket_config(&name, ConfigAspect::Cors)
            .await
            .unwrap();
        assert_eq!(none1, None);
        assert_eq!(none2, None);
        // get_config saw exactly one more call (the first Cors fetch).
        assert_eq!(counting.get_config.load(Ordering::Relaxed), 2);

        // get_bucket and account-BPA also cache.
        let _ = cache.get_bucket(&name).await.unwrap();
        let _ = cache.get_bucket(&name).await.unwrap();
        assert_eq!(counting.get_bucket.load(Ordering::Relaxed), 1);
        let _ = cache.get_account_public_access_block().await.unwrap();
        let _ = cache.get_account_public_access_block().await.unwrap();
        assert_eq!(counting.get_bpa.load(Ordering::Relaxed), 1);
    }

    /// The public out-of-band evict (used by the #29 key-rewrap worker, which re-seals replication
    /// targets via a raw-store CAS that bypasses `submit`) drops the cached aspect so the next read
    /// re-fetches the freshly-re-sealed doc (audit 2026-07).
    #[tokio::test]
    async fn invalidate_config_aspect_evicts_out_of_band() {
        let counting = Arc::new(CountingStore::new());
        let name = bucket_name("rewrap-bucket");
        seed_bucket(&counting, &name).await;
        counting
            .submit(Mutation::SetBucketConfig {
                bucket: name.clone(),
                aspect: ConfigAspect::ReplicationTargets,
                doc: Some(ConfigDoc("old-key-doc".into())),
            })
            .await
            .expect("set config");

        let cache = CachedMetadataStore::new(counting.clone(), 64 * 1024);
        // Prime the cache: first read misses (reaches the store), second is served from cache.
        let _ = cache
            .get_bucket_config(&name, ConfigAspect::ReplicationTargets)
            .await
            .unwrap();
        let _ = cache
            .get_bucket_config(&name, ConfigAspect::ReplicationTargets)
            .await
            .unwrap();
        assert_eq!(counting.get_config.load(Ordering::Relaxed), 1);

        // Out-of-band evict — the next read must reach the inner store again.
        cache.invalidate_config_aspect(&name, ConfigAspect::ReplicationTargets);
        let _ = cache
            .get_bucket_config(&name, ConfigAspect::ReplicationTargets)
            .await
            .unwrap();
        assert_eq!(
            counting.get_config.load(Ordering::Relaxed),
            2,
            "after eviction the read re-fetches from the store"
        );
    }

    /// (b) A submit that changes a bucket's policy invalidates it so the next read re-fetches.
    #[tokio::test]
    async fn submit_invalidates_changed_bucket() {
        let counting = Arc::new(CountingStore::new());
        let name = bucket_name("mut-bucket");
        seed_bucket(&counting, &name).await;
        counting
            .submit(Mutation::SetBucketConfig {
                bucket: name.clone(),
                aspect: ConfigAspect::Policy,
                doc: Some(ConfigDoc("old".into())),
            })
            .await
            .expect("set config");

        let cache = CachedMetadataStore::new(counting.clone(), 64 * 1024);

        // Prime the cache.
        let v0 = cache
            .get_bucket_config(&name, ConfigAspect::Policy)
            .await
            .unwrap();
        assert_eq!(v0, Some(ConfigDoc("old".into())));
        assert_eq!(counting.get_config.load(Ordering::Relaxed), 1);

        // Change the policy through the decorator: this must invalidate the cached entry.
        cache
            .submit(Mutation::SetBucketConfig {
                bucket: name.clone(),
                aspect: ConfigAspect::Policy,
                doc: Some(ConfigDoc("new".into())),
            })
            .await
            .expect("update config");

        // Next read re-reads inner and sees the new value.
        let v1 = cache
            .get_bucket_config(&name, ConfigAspect::Policy)
            .await
            .unwrap();
        assert_eq!(v1, Some(ConfigDoc("new".into())));
        assert_eq!(
            counting.get_config.load(Ordering::Relaxed),
            2,
            "must have re-read inner after invalidation"
        );
    }

    #[tokio::test]
    async fn shared_submit_invalidates_and_forwards_without_owned_submit() {
        let counting = Arc::new(CountingStore::new());
        let name = bucket_name("shared-mut-bucket");
        seed_bucket(&counting, &name).await;
        counting
            .submit(Mutation::SetBucketConfig {
                bucket: name.clone(),
                aspect: ConfigAspect::Policy,
                doc: Some(ConfigDoc("old".into())),
            })
            .await
            .expect("set config");
        let cache = CachedMetadataStore::new(counting.clone(), 64 * 1024);
        assert_eq!(
            cache
                .get_bucket_config(&name, ConfigAspect::Policy)
                .await
                .unwrap(),
            Some(ConfigDoc("old".into()))
        );
        let owned_before = counting.submit_owned.load(Ordering::Relaxed);
        let shared_before = counting.submit_shared.load(Ordering::Relaxed);
        cache
            .submit_shared(Arc::new(Mutation::SetBucketConfig {
                bucket: name.clone(),
                aspect: ConfigAspect::Policy,
                doc: Some(ConfigDoc("new".into())),
            }))
            .await
            .expect("shared update config");
        assert_eq!(
            counting.submit_shared.load(Ordering::Relaxed),
            shared_before + 1
        );
        assert_eq!(
            counting.submit_owned.load(Ordering::Relaxed),
            owned_before,
            "cached submit_shared must not fall back to the inner owned submit"
        );
        assert_eq!(
            cache
                .get_bucket_config(&name, ConfigAspect::Policy)
                .await
                .unwrap(),
            Some(ConfigDoc("new".into())),
            "shared submission must invalidate cached reads exactly like submit"
        );
    }

    #[tokio::test]
    async fn quota_presence_caches_and_invalidates_on_quota_and_user_changes() {
        let counting = Arc::new(CountingStore::new());
        let name = bucket_name("quota-bucket");
        seed_bucket(&counting, &name).await;
        let user_id = UserId("quota-user".into());
        counting
            .submit(Mutation::CreateUser(Box::new(
                cairn_types::meta::UserRecord {
                    user: cairn_types::meta::User {
                        id: user_id.clone(),
                        display_name: "Quota User".into(),
                        access_key_id: "quota-key".into(),
                        sigv4_access_key_id: None,
                        role: cairn_types::auth::Role::Member,
                        is_active: true,
                        quota_bytes: None,
                        created_at: Timestamp(1),
                        updated_at: Timestamp(1),
                    },
                    bearer_secret_hash: "hash".into(),
                    sigv4_secret_ciphertext: None,
                    sigv4_secret_nonce: None,
                },
            )))
            .await
            .unwrap();

        let cache = CachedMetadataStore::new(counting.clone(), 64 * 1024);
        assert_eq!(cache.get_bucket_quota(&name).await.unwrap(), None);
        assert_eq!(cache.get_bucket_quota(&name).await.unwrap(), None);
        assert_eq!(counting.get_bucket_quota.load(Ordering::Relaxed), 1);

        assert_eq!(cache.get_user_quota(&user_id).await.unwrap(), None);
        assert_eq!(cache.get_user_quota(&user_id).await.unwrap(), None);
        assert_eq!(counting.get_user_quota.load(Ordering::Relaxed), 1);

        cache
            .submit(Mutation::SetBucketQuota {
                bucket: name.clone(),
                quota_bytes: Some(4096),
            })
            .await
            .unwrap();
        assert_eq!(cache.get_bucket_quota(&name).await.unwrap(), Some(4096));
        assert_eq!(counting.get_bucket_quota.load(Ordering::Relaxed), 2);

        cache
            .submit(Mutation::SetUserQuota {
                user_id: user_id.clone(),
                quota_bytes: Some(8192),
            })
            .await
            .unwrap();
        assert_eq!(cache.get_user_quota(&user_id).await.unwrap(), Some(8192));
        assert_eq!(counting.get_user_quota.load(Ordering::Relaxed), 2);

        cache
            .submit(Mutation::DeleteUser(user_id.clone()))
            .await
            .unwrap();
        assert_eq!(cache.get_user_quota(&user_id).await.unwrap(), None);
        assert_eq!(counting.get_user_quota.load(Ordering::Relaxed), 3);
    }

    /// (c) `budget_bytes == 0` is a pure pass-through: every read hits inner, nothing is cached.
    #[tokio::test]
    async fn zero_budget_always_forwards() {
        let counting = Arc::new(CountingStore::new());
        let name = bucket_name("nocache");
        seed_bucket(&counting, &name).await;
        counting
            .submit(Mutation::SetBucketConfig {
                bucket: name.clone(),
                aspect: ConfigAspect::Policy,
                doc: Some(ConfigDoc("x".into())),
            })
            .await
            .expect("set config");

        let cache = CachedMetadataStore::new(counting.clone(), 0);

        for _ in 0..3 {
            let _ = cache
                .get_bucket_config(&name, ConfigAspect::Policy)
                .await
                .unwrap();
            let _ = cache.get_bucket(&name).await.unwrap();
            let _ = cache.get_account_public_access_block().await.unwrap();
        }

        assert_eq!(counting.get_config.load(Ordering::Relaxed), 3);
        assert_eq!(counting.get_bucket.load(Ordering::Relaxed), 3);
        assert_eq!(counting.get_bpa.load(Ordering::Relaxed), 3);
        // Pass-through records misses, never hits.
        let (hits, misses) = cache.stats();
        assert_eq!(hits, 0);
        assert_eq!(misses, 9);
    }

    #[tokio::test]
    async fn typed_policy_and_bpa_reads_cache_and_invalidate_with_the_aspect() {
        let counting = Arc::new(CountingStore::new());
        let name = bucket_name("typed-config");
        seed_bucket(&counting, &name).await;
        let first_policy = r#"{"Version":"2012-10-17","Statement":[{"Sid":"one","Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::typed-config/*"}]}"#;
        counting
            .submit(Mutation::SetBucketConfig {
                bucket: name.clone(),
                aspect: ConfigAspect::Policy,
                doc: Some(ConfigDoc(first_policy.to_owned())),
            })
            .await
            .expect("set policy");
        counting
            .submit(Mutation::SetBucketConfig {
                bucket: name.clone(),
                aspect: ConfigAspect::PublicAccessBlock,
                doc: Some(ConfigDoc(
                    r#"{"block_public_acls":true,"ignore_public_acls":false,"block_public_policy":false,"restrict_public_buckets":false}"#
                        .to_owned(),
                )),
            })
            .await
            .expect("set bpa");

        let cache = CachedMetadataStore::new(counting.clone(), 64 * 1024);
        let first = cache.get_bucket_policy(&name).await.unwrap().unwrap();
        let second = cache.get_bucket_policy(&name).await.unwrap().unwrap();
        assert_eq!(first, second);
        assert_eq!(second.statements[0].sid.as_deref(), Some("one"));
        assert_eq!(
            counting.get_config.load(Ordering::Relaxed),
            1,
            "typed policy read uses the config cache entry"
        );

        let bpa = cache
            .get_bucket_public_access_block(&name)
            .await
            .unwrap()
            .unwrap();
        let bpa_again = cache
            .get_bucket_public_access_block(&name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bpa, bpa_again);
        assert!(bpa.block_public_acls);
        assert_eq!(counting.get_config.load(Ordering::Relaxed), 2);

        // Replacing the policy through the decorator invalidates the typed projection too.
        let second_policy = r#"{"Version":"2012-10-17","Statement":[{"Sid":"two","Effect":"Allow","Principal":{"AWS":"bob"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::typed-config/*"}]}"#;
        cache
            .submit(Mutation::SetBucketConfig {
                bucket: name.clone(),
                aspect: ConfigAspect::Policy,
                doc: Some(ConfigDoc(second_policy.to_owned())),
            })
            .await
            .expect("replace policy");
        let refreshed = cache.get_bucket_policy(&name).await.unwrap().unwrap();
        assert_eq!(
            refreshed.statements[0].sid.as_deref(),
            Some("two"),
            "typed cache must be invalidated with the config aspect"
        );
        assert_eq!(counting.get_config.load(Ordering::Relaxed), 3);
    }
}
