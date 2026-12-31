//! Bounded in-memory overlay for acknowledged object writes whose SQLite fold is still pending.
//!
//! An ordinary PUT acknowledges after the data file (and its metadata) is durable. The index fold
//! follows asynchronously so the acknowledgement never waits for the Writer. Until that fold lands,
//! reads resolve the newest row from this overlay and every mutation that needs the index drains it
//! first. The overlay is bounded; when it is full the caller falls back to the synchronous path.
//!
//! The fold task is the only writer of overlay entries into the metadata store, and it processes
//! the FIFO queue in order, so version visibility and the index's eventual state match the order in
//! which objects were acknowledged.

use cairn_types::error::MetaError;
use cairn_types::meta::{Mutation, MutationOutcome};
use cairn_types::object::ObjectVersionRow;
use cairn_types::traits::MetadataStore;
use cairn_types::{Bucket, BucketIncarnationId, BucketName, ObjectKey};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

/// The bucket incarnation an acknowledged row belongs to. A bucket deleted and re-created under
/// the same name is a different incarnation; a row from the old one must never be served for the
/// new one, even if its fold has not been resolved yet. The immutable bucket-incarnation id makes
/// same-millisecond same-owner recreation a distinct bucket (STO-19).
struct Latest {
    incarnation_id: BucketIncarnationId,
    row: Arc<ObjectVersionRow>,
    /// The version's initial tag set, acknowledged with the row. Tag reads and tag-conditioned
    /// authorization observe it until the index fold lands (STO-06).
    tags: Arc<Vec<(String, String)>>,
}

/// A pending row plus its acknowledged initial tag set.
pub type LatestWithTags = (Arc<ObjectVersionRow>, Arc<Vec<(String, String)>>);

/// A reserved slot in the bounded acknowledgement fold queue. Holding it guarantees the matching
/// [`Overlay::acknowledge_reserved`] cannot fail or wait, so metadata finalization may safely
/// commit before the row becomes visible.
pub struct AcknowledgeReservation<'a>(tokio::sync::mpsc::Permit<'a, QueueItem>);

impl std::fmt::Debug for AcknowledgeReservation<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AcknowledgeReservation(<reserved>)")
    }
}

/// One acknowledged write waiting for its index fold.
struct FoldItem {
    bucket: BucketName,
    key: ObjectKey,
    row_id: String,
    /// Shared so a fold attempt (and its retry) clones only the `Arc` (PERF-16); the benchmarked
    /// publication mutation is never deep-cloned on the acknowledgement/fold path.
    mutation: Arc<Mutation>,
    /// When the write was acknowledged, so the fold histogram measures acknowledgement-to-index.
    enqueued_at: Instant,
}

/// A request to wait until every prior write has been folded.
struct Barrier(tokio::sync::oneshot::Sender<Result<(), MetaError>>);

enum QueueItem {
    // Boxed: a FoldItem carries a full publication mutation (256+ bytes), and the queue is a
    // single-producer channel whose entries are almost always this variant.
    Write(Box<FoldItem>),
    Barrier(Barrier),
    /// Drain every earlier write, acknowledge, and stop the fold task (RUN-07 shutdown join).
    Shutdown(tokio::sync::oneshot::Sender<()>),
}

/// Striped per-key serialization. Every object mutation and every index-dependent read takes the
/// key's stripe, so a conditional write, a delete, or a drain cannot interleave with an
/// acknowledgement of the same key.
const STRIPES: usize = 256;

/// A retained fold that exhausted its retries. The exact row identity is tracked so a barrier fails
/// closed while any retained row remains instead of relying on a transient counter delta across the
/// barrier.
type FailedFold = (BucketName, ObjectKey, String);

/// The overlay itself.
pub struct Overlay {
    latest: RwLock<HashMap<(BucketName, ObjectKey), Latest>>,
    /// Fast-path emptiness hint for `latest` (PERF-07): avoids a key clone and map lock on every
    /// GET/HEAD when the overlay holds nothing.
    pending: AtomicUsize,
    /// Wakes `wait_key` waiters when a retained row is forgotten (PERF-06) instead of polling.
    changed: tokio::sync::watch::Sender<u64>,
    tx: tokio::sync::mpsc::Sender<QueueItem>,
    /// Retained handle to the fold task so shutdown can join it before final checkpoint (RUN-07).
    /// A `tokio::sync::Mutex` keeps the handle stored if a caller cancels a shutdown await.
    fold: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    stripes: Box<[tokio::sync::Mutex<()>]>,
    /// Rows whose fold exhausted its retries. A retained row is still served from `latest`, so a
    /// barrier that covers it must report failure instead of pretending the index is complete.
    failed: Mutex<HashSet<FailedFold>>,
}

impl std::fmt::Debug for Overlay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Overlay").finish_non_exhaustive()
    }
}

impl Overlay {
    /// Start the fold task and return the shared overlay.
    #[must_use]
    pub fn start(meta: Arc<dyn MetadataStore>, capacity: usize) -> Arc<Self> {
        let (tx, rx) = tokio::sync::mpsc::channel::<QueueItem>(capacity.max(1));
        let (changed, _) = tokio::sync::watch::channel(0u64);
        let overlay = Arc::new(Self {
            latest: RwLock::new(HashMap::new()),
            pending: AtomicUsize::new(0),
            changed,
            tx,
            fold: tokio::sync::Mutex::new(None),
            stripes: (0..STRIPES)
                .map(|_| tokio::sync::Mutex::new(()))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            failed: Mutex::new(HashSet::new()),
        });
        let fold = Arc::downgrade(&overlay);
        let handle = tokio::spawn(async move {
            fold_loop(meta, fold, rx).await;
        });
        *overlay
            .fold
            .try_lock()
            .expect("fresh overlay fold-handle lock is uncontended") = Some(handle);
        overlay
    }

    /// Wait until this key has no acknowledged-but-unfolded row. A synchronous publication for the
    /// same key uses this instead of draining the whole queue, so one slow fold never stalls every
    /// other key's writes. Uses the change notification rather than a 1 ms poll (PERF-06).
    pub async fn wait_key(&self, bucket: &Bucket, key: &ObjectKey) -> Result<(), MetaError> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let mut changed = self.changed.subscribe();
        loop {
            if let Some(row) = self.latest(bucket, key) {
                if self.has_failed(&bucket.name, key, &row.id) {
                    return Err(MetaError::Engine(
                        "object index fold failed for this key; the index is incomplete until the next rebuild"
                            .into(),
                    ));
                }
            } else {
                return Ok(());
            }
            match tokio::time::timeout_at(deadline, changed.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => {
                    return Err(MetaError::Engine(
                        "object index fold queue is closed".into(),
                    ));
                }
                Err(_) => {
                    return Err(MetaError::Engine(
                        "object index fold did not catch up for this key within 30s".into(),
                    ));
                }
            }
        }
    }

    /// Join the fold task after draining every acknowledged write (RUN-07): the server calls this
    /// before its final checkpoint so no post-ack fold is lost to runtime teardown.
    pub async fn shutdown(&self) -> Result<(), MetaError> {
        let mut guard = self.fold.lock().await;
        let Some(handle) = guard.as_mut() else {
            return Ok(());
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let sent = self.tx.send(QueueItem::Shutdown(tx)).await.is_ok();
        if sent
            && tokio::time::timeout(Duration::from_secs(30), rx)
                .await
                .is_err()
        {
            handle.abort();
            let _ = handle.await;
            *guard = None;
            return Err(MetaError::Engine(
                "object index fold shutdown did not complete within 30s".into(),
            ));
        }
        let outcome = match handle.await {
            Ok(()) => Ok(()),
            Err(error) if error.is_cancelled() => Err(MetaError::Engine(
                "object index fold task was cancelled".into(),
            )),
            Err(error) => Err(MetaError::Engine(format!(
                "object index fold task stopped unexpectedly: {error}"
            ))),
        };
        *guard = None;
        outcome
    }

    fn has_failed(&self, bucket: &BucketName, key: &ObjectKey, row_id: &str) -> bool {
        self.failed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains(&(bucket.clone(), key.clone(), row_id.to_owned()))
    }

    fn failed_is_empty(&self) -> bool {
        self.failed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_empty()
    }

    /// The key's stripe, held across the acknowledgement or a drain.
    pub async fn stripe(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
    ) -> tokio::sync::MutexGuard<'_, ()> {
        let mut hash = 0xcbf2_9ce4_8422_2325_u64;
        for byte in bucket.as_str().bytes().chain(key.as_str().bytes()) {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        let index = (hash % STRIPES as u64) as usize;
        self.stripes[index].lock().await
    }

    /// Publish under the same write guard as the map change. An older fold must never store a
    /// stale zero after a new acknowledgement: GET and wait_key would both skip that row.
    fn record_pending_len(&self, latest: &HashMap<(BucketName, ObjectKey), Latest>) {
        let len = latest.len();
        self.pending.store(len, Ordering::Release);
        metrics::gauge!("cairn_overlay_pending").set(len as f64);
    }

    /// Insert one overlay row while keeping the fast-path count coherent.
    #[cfg(test)]
    fn insert_latest(&self, bucket: &Bucket, key: &ObjectKey, row: Arc<ObjectVersionRow>) {
        self.insert_latest_with_tags(bucket, key, row, Vec::new());
    }

    fn insert_latest_with_tags(
        &self,
        bucket: &Bucket,
        key: &ObjectKey,
        row: Arc<ObjectVersionRow>,
        tags: Vec<(String, String)>,
    ) {
        let lookup = (bucket.name.clone(), key.clone());
        let entry = Latest {
            incarnation_id: bucket.incarnation_id.clone(),
            row,
            tags: Arc::new(tags),
        };
        let mut latest = self
            .latest
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        latest.insert(lookup, entry);
        self.record_pending_len(&latest);
    }

    /// The newest acknowledged row for a key that is not yet folded, provided it belongs to the
    /// caller's bucket incarnation.
    #[must_use]
    pub fn latest(&self, bucket: &Bucket, key: &ObjectKey) -> Option<Arc<ObjectVersionRow>> {
        self.latest_with_tags(bucket, key).map(|(row, _)| row)
    }

    /// The newest acknowledged row and its initial tags for a key that is not yet folded.
    #[must_use]
    pub fn latest_with_tags(&self, bucket: &Bucket, key: &ObjectKey) -> Option<LatestWithTags> {
        // PERF-07: the common GET/HEAD path pays one atomic load when the overlay is empty.
        if self.pending.load(Ordering::Acquire) == 0 {
            return None;
        }
        // Clone outside the lock so the hot lookup never allocates while holding the map lock.
        let lookup = (bucket.name.clone(), key.clone());
        self.latest
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&lookup)
            .filter(|entry| entry.incarnation_id == bucket.incarnation_id)
            .map(|entry| (Arc::clone(&entry.row), Arc::clone(&entry.tags)))
    }

    /// Reserve the fold queue slot before a potentially irreversible metadata finalization
    /// (STO-03). Once this future resolves, the slot is held and the subsequent
    /// [`Self::acknowledge_reserved`] is synchronous, so an acknowledgement can never fail after
    /// the committed metadata record was written.
    pub async fn reserve_acknowledgement(&self) -> Result<AcknowledgeReservation<'_>, MetaError> {
        self.tx
            .reserve()
            .await
            .map(AcknowledgeReservation)
            .map_err(|_| MetaError::Engine("object index fold queue is closed".into()))
    }

    /// Insert and queue `row` using a previously reserved queue slot. The caller holds the key's
    /// stripe. This is synchronous and cannot fail: capacity was reserved before the committed
    /// metadata record was finalized.
    pub fn acknowledge_reserved(
        &self,
        reservation: AcknowledgeReservation<'_>,
        bucket: &Bucket,
        key: &ObjectKey,
        row: Arc<ObjectVersionRow>,
        mutation: Mutation,
        tags: Vec<(String, String)>,
    ) {
        self.insert_latest_with_tags(bucket, key, Arc::clone(&row), tags);
        let item = QueueItem::Write(Box::new(FoldItem {
            bucket: bucket.name.clone(),
            key: key.clone(),
            row_id: row.id.clone(),
            mutation: Arc::new(mutation),
            enqueued_at: Instant::now(),
        }));
        reservation.0.send(item);
    }

    /// Acknowledge `row` and queue its fold. The caller holds the key's stripe.
    ///
    /// The queue slot is reserved before the in-memory row is inserted: if this future is cancelled
    /// (or the fold queue is closed) while waiting for capacity, `latest` is never updated and no
    /// ghost row can be served for an acknowledgement that never queued its fold. Once the permit is
    /// held, insertion and send are synchronous and cannot be cancelled between them.
    pub async fn acknowledge(
        &self,
        bucket: &Bucket,
        key: &ObjectKey,
        row: Arc<ObjectVersionRow>,
        mutation: Mutation,
        tags: Vec<(String, String)>,
    ) -> Result<(), MetaError> {
        let reservation = self.reserve_acknowledgement().await?;
        self.acknowledge_reserved(reservation, bucket, key, row, mutation, tags);
        Ok(())
    }

    /// Wait until every acknowledged write has been folded. Mutations and LIST call this before
    /// consulting the index so they never act on a stale view. Any retained fold failure fails the
    /// barrier closed: a row left in `latest` after retry exhaustion is not in the index, so a caller
    /// must not proceed as if the index were complete.
    pub async fn drain(&self) -> Result<(), MetaError> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.tx.send(QueueItem::Barrier(Barrier(tx))).await.is_err() {
            return Err(MetaError::Engine(
                "object index fold queue is closed".into(),
            ));
        }
        let outcome = match tokio::time::timeout(Duration::from_secs(30), rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(MetaError::Engine("object index fold aborted".into())),
            Err(_) => Err(MetaError::Engine(
                "object index fold did not catch up within 30s".into(),
            )),
        };
        outcome?;
        if !self.failed_is_empty() {
            return Err(MetaError::Engine(
                "object index fold failed; the index is incomplete until the next rebuild".into(),
            ));
        }
        Ok(())
    }

    fn mark_failed(&self, bucket: &BucketName, key: &ObjectKey, row_id: &str) {
        let mut failed = self
            .failed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        failed.insert((bucket.clone(), key.clone(), row_id.to_owned()));
        metrics::gauge!("cairn_overlay_failed").set(failed.len() as f64);
    }

    fn forget(&self, bucket: &BucketName, key: &ObjectKey, row_id: &str) {
        let lookup = (bucket.clone(), key.clone());
        {
            let mut latest = self
                .latest
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if latest
                .get(&lookup)
                .is_some_and(|entry| entry.row.id == row_id)
            {
                latest.remove(&lookup);
                self.record_pending_len(&latest);
            }
        }
        {
            let mut failed = self
                .failed
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if !failed.is_empty() {
                failed.remove(&(lookup.0, lookup.1, row_id.to_owned()));
            }
        }
        // PERF-06: wake every synchronous publication waiting for this key to fold.
        self.changed.send_modify(|seq| *seq = seq.wrapping_add(1));
    }
}

#[async_trait::async_trait]
impl cairn_types::coordinator::PendingWriteDrain for Overlay {
    async fn drain_pending(&self) -> Result<(), MetaError> {
        self.drain().await
    }
}

/// Drive the index fold as a continuous pipeline.
///
/// The previous shape assembled a batch of up to 64 items, submitted them together, and waited for
/// every ack before reading the next batch. That left the Writer idle between batches: it applied a
/// batch, the fold task woke, rebuilt the batch, and only then did new work arrive. Under a steady
/// write load the Writer therefore never stayed saturated.
///
/// This loop keeps a bounded window of submissions in flight at all times. Completions are harvested
/// as they arrive, so one slow row never delays the rows behind it, and the Writer always has queued
/// work to coalesce into its next commit.
///
/// Same-key folds are serialized: later writes to a key wait in a bounded deferred queue while an
/// earlier fold for that key is in flight or retrying, so a transient failure and retry of A can
/// never commit after a later B for the same key. Different keys still fold concurrently within the
/// bounded window.
///
/// A barrier stops admission, waits for every prior write (in-flight and deferred) to settle, and
/// only then reports, so nothing queued after it can fold before it completes.
async fn fold_loop(
    meta: Arc<dyn MetadataStore>,
    overlay: std::sync::Weak<Overlay>,
    mut rx: tokio::sync::mpsc::Receiver<QueueItem>,
) {
    use futures_util::StreamExt;
    use futures_util::stream::FuturesUnordered;

    let mut inflight: FuturesUnordered<Fold> = FuturesUnordered::new();
    let mut active_keys: HashSet<(BucketName, ObjectKey)> = HashSet::new();
    let mut deferred: VecDeque<FoldItem> = VecDeque::new();
    let mut barriers: VecDeque<Barrier> = VecDeque::new();
    let mut closed = false;
    loop {
        if let Some(barrier) = barriers.pop_front() {
            while !inflight.is_empty() || !deferred.is_empty() {
                launch_ready(&meta, &mut inflight, &mut active_keys, &mut deferred);
                if let Some((item, attempts, result)) = inflight.next().await {
                    settle(
                        &meta,
                        &overlay,
                        &mut inflight,
                        &mut active_keys,
                        item,
                        attempts,
                        result,
                    )
                    .await;
                } else {
                    // Every deferred item must belong to an active key, and an active key must have
                    // an in-flight fold. If no fold is left, no prior write remains.
                    deferred.clear();
                    break;
                }
            }
            let _ = barrier.0.send(Ok(()));
            continue;
        }
        if closed {
            while !inflight.is_empty() || !deferred.is_empty() {
                launch_ready(&meta, &mut inflight, &mut active_keys, &mut deferred);
                if let Some((item, attempts, result)) = inflight.next().await {
                    settle(
                        &meta,
                        &overlay,
                        &mut inflight,
                        &mut active_keys,
                        item,
                        attempts,
                        result,
                    )
                    .await;
                } else {
                    deferred.clear();
                    break;
                }
            }
            return;
        }
        if inflight.len() + deferred.len() >= MAX_IN_FLIGHT {
            let (item, attempts, result) = inflight
                .next()
                .await
                .expect("in-flight window is not empty");
            settle(
                &meta,
                &overlay,
                &mut inflight,
                &mut active_keys,
                item,
                attempts,
                result,
            )
            .await;
            launch_ready(&meta, &mut inflight, &mut active_keys, &mut deferred);
            continue;
        }
        tokio::select! {
            biased;
            // Harvest first: a completed fold frees a slot and keeps the window moving.
            Some((item, attempts, result)) = inflight.next(), if !inflight.is_empty() => {
                settle(
                    &meta,
                    &overlay,
                    &mut inflight,
                    &mut active_keys,
                    item,
                    attempts,
                    result,
                )
                .await;
                launch_ready(&meta, &mut inflight, &mut active_keys, &mut deferred);
            }
            maybe = rx.recv() => match maybe {
                Some(QueueItem::Write(item)) => {
                    deferred.push_back(*item);
                    launch_ready(&meta, &mut inflight, &mut active_keys, &mut deferred);
                }
                Some(QueueItem::Barrier(barrier)) => barriers.push_back(barrier),
                Some(QueueItem::Shutdown(done)) => {
                    // FIFO channel: every earlier write is already in `inflight`/`deferred`. Drain
                    // it (respecting same-key serialization), then acknowledge and stop (RUN-07).
                    while !inflight.is_empty() || !deferred.is_empty() {
                        launch_ready(&meta, &mut inflight, &mut active_keys, &mut deferred);
                        if let Some((item, attempts, result)) = inflight.next().await {
                            settle(
                                &meta,
                                &overlay,
                                &mut inflight,
                                &mut active_keys,
                                item,
                                attempts,
                                result,
                            )
                            .await;
                        } else {
                            deferred.clear();
                            break;
                        }
                    }
                    let _ = done.send(());
                    return;
                }
                None => closed = true,
            },
        }
    }
}

/// Submit deferred writes whose key has no earlier fold in flight, up to the bounded window. Stops
/// reading the bounded channel while the window is full; deferred entries are bounded by the
/// in-flight window and channel capacity.
fn launch_ready(
    meta: &Arc<dyn MetadataStore>,
    inflight: &mut futures_util::stream::FuturesUnordered<Fold>,
    active_keys: &mut HashSet<(BucketName, ObjectKey)>,
    deferred: &mut VecDeque<FoldItem>,
) {
    if deferred.is_empty() {
        return;
    }
    let mut remaining = VecDeque::new();
    while let Some(item) = deferred.pop_front() {
        if inflight.len() >= MAX_IN_FLIGHT {
            remaining.push_back(item);
            remaining.append(deferred);
            break;
        }
        let key = (item.bucket.clone(), item.key.clone());
        if active_keys.contains(&key) {
            remaining.push_back(item);
        } else {
            active_keys.insert(key);
            inflight.push(submit(meta, item, 0));
        }
    }
    *deferred = remaining;
}

/// Rows submitted but not yet acknowledged. Large enough to keep the Writer's own 256-row batch
/// full several times over, small enough to bound memory while the fold stalls.
const MAX_IN_FLIGHT: usize = 1024;
/// A row that keeps failing is retried a few times without blocking its neighbours, then left in
/// the overlay for reads and repaired by the startup rebuild.
const MAX_ATTEMPTS: u32 = 4;

type Fold = std::pin::Pin<
    Box<
        dyn std::future::Future<Output = (FoldItem, u32, Result<MutationOutcome, MetaError>)>
            + Send,
    >,
>;

fn submit(meta: &Arc<dyn MetadataStore>, item: FoldItem, attempts: u32) -> Fold {
    let meta = Arc::clone(meta);
    let mutation = Arc::clone(&item.mutation);
    Box::pin(async move { (item, attempts, meta.submit_shared(mutation).await) })
}

/// Apply one fold outcome: forget the overlay row on success, or requeue a bounded retry. A key
/// stays active while its fold is retrying so later same-key writes cannot overtake it.
async fn settle(
    meta: &Arc<dyn MetadataStore>,
    overlay: &std::sync::Weak<Overlay>,
    inflight: &mut futures_util::stream::FuturesUnordered<Fold>,
    active_keys: &mut HashSet<(BucketName, ObjectKey)>,
    item: FoldItem,
    attempts: u32,
    result: Result<MutationOutcome, MetaError>,
) {
    let key = (item.bucket.clone(), item.key.clone());
    let forget = match result {
        Ok(MutationOutcome::StoragePublicationNotApplied) => {
            // A vanished bucket can never apply, and neither can a row from a previous incarnation
            // of a bucket that was deleted and re-created under the same name; a conflicting path
            // inside the same incarnation is retried instead.
            match meta.get_bucket(&item.bucket).await {
                Ok(None) => true,
                Ok(Some(current)) => match item.mutation.as_ref() {
                    Mutation::PublishObjectWrite { plan, .. } => plan
                        .bucket_incarnation_matches(
                            &current.incarnation_id,
                            &current.owner_id,
                            current.created_at,
                        )
                        .is_ok_and(|matches| !matches),
                    _ => false,
                },
                Err(_) => false,
            }
        }
        Ok(_) => true,
        Err(error) => {
            let error = match error {
                MetaError::Engine(_) => "metadata_engine_error",
                MetaError::OutOfSpace => "metadata_out_of_space",
                MetaError::WriterClosed => "metadata_writer_closed",
                MetaError::Integrity => "metadata_integrity_error",
                MetaError::Conflict => "metadata_conflict",
                _ => "metadata_operation_failed",
            };
            tracing::warn!(
                row_id = item.row_id.as_str(),
                error,
                attempt = attempts + 1,
                "Object index fold attempt failed"
            );
            false
        }
    };
    if forget {
        if let Some(overlay) = overlay.upgrade() {
            overlay.forget(&item.bucket, &item.key, &item.row_id);
        }
        active_keys.remove(&key);
        metrics::histogram!("cairn_overlay_fold_seconds")
            .record(item.enqueued_at.elapsed().as_secs_f64());
        return;
    }
    if attempts + 1 < MAX_ATTEMPTS {
        inflight.push(submit(meta, item, attempts + 1));
        return;
    }
    if let Some(overlay) = overlay.upgrade() {
        overlay.mark_failed(&item.bucket, &item.key, &item.row_id);
    }
    active_keys.remove(&key);
    metrics::counter!("cairn_overlay_fold_failures_total").increment(1);
    tracing::error!(
        row_id = item.row_id.as_str(),
        "Object index fold exhausted retries; retaining the overlay entry"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_types::blob::IndexSpoolState;
    use cairn_types::id::StoragePath;
    use cairn_types::meta::{InitialObjectState, Precondition};
    use cairn_types::object::{CompressionDescriptor, ETag, MultipartPartRecord, StorageClass};
    use cairn_types::storage::{
        StorageIntentPath, StoragePathRole, StorageToken, StorageWritePlan, StorageWriteTarget,
    };
    use cairn_types::testing::InMemoryMetadataStore;
    use cairn_types::{
        Bucket, ObjectVersionRow, OwnershipMode, Timestamp, UserId, VersionId, VersioningState,
    };

    fn bucket() -> Bucket {
        Bucket::new(
            BucketName::parse("overlay-bucket").unwrap(),
            UserId("owner".to_owned()),
            Timestamp(1),
            VersioningState::Unversioned,
            OwnershipMode::BucketOwnerEnforced,
            "us-east-1".to_owned(),
            None,
        )
    }

    fn row(bucket: &Bucket, key: &ObjectKey) -> ObjectVersionRow {
        ObjectVersionRow {
            id: "a".repeat(32),
            bucket: bucket.name.clone(),
            key: key.clone(),
            version_id: VersionId::null(),
            is_latest: true,
            is_delete_marker: false,
            size_logical: 1,
            size_physical: 1,
            etag: ETag::from_string("etag".to_owned()),
            content_type: "application/octet-stream".to_owned(),
            content_encoding: None,
            cache_control: None,
            content_disposition: None,
            content_language: None,
            expires: None,
            expire_at: None,
            storage_path: None,
            compression: CompressionDescriptor::Uncompressed,
            storage_class: StorageClass::Standard,
            cold_locator: None,
            owner_id: bucket.owner_id.clone(),
            user_metadata: Vec::new(),
            acl: None,
            checksums: Vec::new(),
            sse_descriptor: None,
            internal_blake3: None,
            internal_sha256: None,
            replication_status: None,
            replicated_at: None,
            multipart_parts: None::<Vec<MultipartPartRecord>>,
            created_at: Timestamp(1),
            updated_at: Timestamp(1),
        }
    }

    #[tokio::test]
    async fn waiting_for_one_key_does_not_wait_for_an_unrelated_pending_key() {
        let meta = Arc::new(InMemoryMetadataStore::new());
        let overlay = Overlay::start(meta, 8);
        let bucket = bucket();
        let key_a = ObjectKey::parse("a").unwrap();
        let key_b = ObjectKey::parse("b").unwrap();
        overlay.insert_latest(&bucket, &key_b, Arc::new(row(&bucket, &key_b)));

        // Key A has no pending row even though key B does; the per-key barrier returns.
        tokio::time::timeout(Duration::from_secs(1), overlay.wait_key(&bucket, &key_a))
            .await
            .expect("unrelated pending key must not block")
            .unwrap();
        // Key B itself still blocks until its row is gone.
        assert!(
            tokio::time::timeout(Duration::from_millis(20), overlay.wait_key(&bucket, &key_b))
                .await
                .is_err()
        );
        overlay.forget(&bucket.name, &key_b, &"a".repeat(32));
        overlay.wait_key(&bucket, &key_b).await.unwrap();
    }

    async fn journaled_store(bucket: &Bucket) -> (Arc<InMemoryMetadataStore>, StorageToken) {
        let meta = Arc::new(InMemoryMetadataStore::new());
        meta.submit(Mutation::CreateBucket(Box::new(bucket.clone())))
            .await
            .unwrap();
        let generation = StorageToken::generate();
        meta.submit(Mutation::BeginStorageGeneration {
            generation: generation.clone(),
        })
        .await
        .unwrap();
        (meta, generation)
    }

    fn publication(
        bucket: &Bucket,
        key: &ObjectKey,
        row: ObjectVersionRow,
        generation: &StorageToken,
    ) -> (Mutation, Arc<ObjectVersionRow>) {
        let attempt = StorageToken::generate();
        let storage_path =
            StoragePath::from_string(format!("{}/{}", bucket.name.as_str(), attempt.as_str()));
        let mut row = row;
        row.storage_path = Some(storage_path.clone());
        let row = Arc::new(row);
        let id = attempt.as_str();
        let paths = vec![
            StorageIntentPath {
                role: StoragePathRole::Temporary,
                path: StoragePath::from_string(format!(".staging/{id}.tmp")),
            },
            StorageIntentPath {
                role: StoragePathRole::Temporary,
                path: StoragePath::from_string(format!(".staging/{id}.meta.tmp")),
            },
            StorageIntentPath {
                role: StoragePathRole::Final,
                path: storage_path.clone(),
            },
            StorageIntentPath {
                role: StoragePathRole::ObjectMetadata,
                path: StoragePath::from_string(format!("{}.meta", storage_path.as_str())),
            },
            StorageIntentPath {
                role: StoragePathRole::IndexSpool,
                path: StoragePath::from_string(format!(".staging/{id}.index.tmp")),
            },
        ];
        let plan = StorageWritePlan {
            attempt,
            generation: generation.clone(),
            bucket: bucket.name.clone(),
            bucket_owner: Some(bucket.owner_id.clone()),
            bucket_created_at: Some(bucket.created_at),
            bucket_incarnation_id: Some(bucket.incarnation_id.clone()),
            target: StorageWriteTarget::Object {
                key: key.clone(),
                version_id: row.version_id.clone(),
                row_id: row.id.clone(),
            },
            paths,
        };
        let mutation = Mutation::PublishObjectWrite {
            plan: Box::new(plan),
            operation: Box::new(Mutation::PutObjectVersion {
                row: Box::new((*row).clone()),
                precondition: Precondition::default(),
                initial_state: InitialObjectState::default(),
                replication: Vec::new(),
            }),
            index_spool: IndexSpoolState::NeverCreated,
            activity: None,
            webhooks: Vec::new(),
            relaxed: false,
        };
        (mutation, row)
    }

    #[tokio::test]
    async fn cancelled_acknowledge_does_not_insert_a_ghost_row() {
        let bucket = bucket();
        let key = ObjectKey::parse("key").unwrap();
        let (meta, generation) = journaled_store(&bucket).await;
        meta.hang_next_publish_object_ack();
        let overlay = Overlay::start(meta.clone(), 1);

        let make_row = |suffix: char| {
            let mut row = row(&bucket, &key);
            row.id = format!("{}{}", suffix, "0".repeat(31));
            row
        };
        let (m1, r1) = publication(&bucket, &key, make_row('1'), &generation);
        overlay
            .acknowledge(&bucket, &key, r1, m1, Vec::new())
            .await
            .unwrap();
        // Wait for the first fold to reach the hanging acknowledgement, freeing the channel slot.
        for _ in 0..1000 {
            if meta.publish_object_ack_is_hanging() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(meta.publish_object_ack_is_hanging());

        // Start a barrier that awaits the hanging first fold directly, so the fold loop stops
        // reading the bounded queue. The second acknowledgement fills the capacity-one channel and
        // the third parks awaiting a slot.
        let barrier_task = tokio::spawn({
            let overlay = overlay.clone();
            async move { overlay.drain().await }
        });
        tokio::time::sleep(Duration::from_millis(10)).await;

        let (m2, r2) = publication(&bucket, &key, make_row('2'), &generation);
        overlay
            .acknowledge(&bucket, &key, r2.clone(), m2, Vec::new())
            .await
            .unwrap();
        assert_eq!(overlay.latest(&bucket, &key).unwrap().id, r2.id);

        // Capacity is one and the fold loop is parked on the barrier, so the third
        // acknowledgement parks awaiting a queue slot and is cancelled before it can send.
        let (m3, r3) = publication(&bucket, &key, make_row('3'), &generation);
        let cancelled = tokio::time::timeout(
            Duration::from_millis(20),
            overlay.acknowledge(&bucket, &key, r3, m3, Vec::new()),
        )
        .await;
        assert!(
            cancelled.is_err(),
            "third acknowledgement must wait for capacity"
        );
        barrier_task.abort();
        assert_eq!(
            overlay.latest(&bucket, &key).unwrap().id,
            r2.id,
            "a cancelled acknowledgement must not leave a phantom row"
        );
    }

    #[tokio::test]
    async fn retained_fold_failure_fails_every_later_drain() {
        let bucket = bucket();
        let key = ObjectKey::parse("stuck").unwrap();
        let (meta, generation) = journaled_store(&bucket).await;
        meta.fail_publish_object_writes_for_key("stuck", 100);
        let overlay = Overlay::start(meta.clone(), 8);
        let row = row(&bucket, &key);
        let (mutation, row) = publication(&bucket, &key, row, &generation);
        overlay
            .acknowledge(&bucket, &key, row.clone(), mutation, Vec::new())
            .await
            .unwrap();
        // The first barrier covers the retries; after retry exhaustion the row is retained.
        assert!(overlay.drain().await.is_err());
        assert_eq!(overlay.latest(&bucket, &key).unwrap().id, row.id);
        // A later barrier must still fail closed rather than reporting a complete index.
        assert!(overlay.drain().await.is_err());
        assert!(overlay.wait_key(&bucket, &key).await.is_err());
    }

    #[tokio::test]
    async fn retained_fold_failure_refuses_bucket_delete() {
        use crate::request::S3Request;
        use crate::service::S3Service;
        use cairn_types::auth::ClientSource;
        use cairn_types::testing::{AllowAll, InMemoryBlobStore, TestClock};

        let bucket = bucket();
        let key = ObjectKey::parse("stuck").unwrap();
        let (meta, generation) = journaled_store(&bucket).await;
        meta.fail_publish_object_writes_for_key("stuck", 100);
        let overlay = Overlay::start(meta.clone(), 8);
        let (mutation, row) = publication(&bucket, &key, row(&bucket, &key), &generation);
        overlay
            .acknowledge(&bucket, &key, row, mutation, Vec::new())
            .await
            .unwrap();
        assert!(overlay.drain().await.is_err());

        let svc = S3Service::new(
            meta.clone(),
            Arc::new(InMemoryBlobStore::new()),
            Arc::new(AllowAll),
            Arc::new(TestClock::default()),
            Arc::new(cairn_crypto::SystemCrypto::new([7u8; 32].into())),
            "us-east-1".to_owned(),
            1024,
        )
        .with_overlay(overlay);
        let request = S3Request {
            method: http::Method::DELETE,
            bucket: Some(bucket.name.clone()),
            key: None,
            query: Vec::new(),
            headers: Vec::new(),
            principal: None,
            source: ClientSource::Direct("127.0.0.1".parse().unwrap()),
            secure: true,
            request_id: "test".to_owned(),
        };
        let response = svc
            .handle(request, Box::pin(futures_util::stream::empty()))
            .await;
        assert_eq!(response.status, http::StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            meta.get_bucket(&bucket.name).await.unwrap().is_some(),
            "a bucket with an acknowledged-but-unfolded row must not be deleted"
        );
    }

    #[tokio::test]
    async fn fold_retry_does_not_reorder_same_key_writes() {
        let bucket = bucket();
        let key = ObjectKey::parse("ordered").unwrap();
        let (meta, generation) = journaled_store(&bucket).await;
        meta.fail_publish_object_writes_for_key("ordered", 1);
        let overlay = Overlay::start(meta.clone(), 8);
        let mut row_a = row(&bucket, &key);
        row_a.id = format!("{}a", "1".repeat(31));
        let mut row_b = row(&bucket, &key);
        row_b.id = format!("{}b", "1".repeat(31));
        let (mutation_a, row_a) = publication(&bucket, &key, row_a, &generation);
        let (mutation_b, row_b) = publication(&bucket, &key, row_b, &generation);
        overlay
            .acknowledge(&bucket, &key, row_a.clone(), mutation_a, Vec::new())
            .await
            .unwrap();
        overlay
            .acknowledge(&bucket, &key, row_b.clone(), mutation_b, Vec::new())
            .await
            .unwrap();
        overlay.drain().await.unwrap();
        let current = meta
            .current_version(&bucket.name, &key)
            .await
            .unwrap()
            .expect("published row");
        assert_eq!(
            current.id, row_b.id,
            "B, acknowledged after A, must remain the final row after A's retry"
        );
    }

    #[tokio::test]
    async fn finishing_last_fold_cannot_hide_a_new_acknowledgement() {
        let overlay = Overlay::start(Arc::new(InMemoryMetadataStore::new()), 8);
        let bucket = bucket();
        let old = ObjectKey::parse("folding").unwrap();
        let new = ObjectKey::parse("just-written").unwrap();
        let folded = Arc::new(row(&bucket, &old));
        overlay.insert_latest(&bucket, &old, folded.clone());
        let pending = Arc::new(row(&bucket, &new));
        let tags = vec![("color".to_owned(), "blue".to_owned())];

        std::thread::scope(|scope| {
            // Stop the fold between removing its row and completing its failure bookkeeping.
            // The next PUT can now acknowledge on another stripe before the fold finishes.
            let hold = overlay.failed.lock().unwrap();
            let finishing = scope.spawn(|| overlay.forget(&bucket.name, &old, &folded.id));
            let deadline = Instant::now() + Duration::from_secs(5);
            while !overlay.latest.read().unwrap().is_empty() {
                assert!(Instant::now() < deadline, "fold did not remove the old row");
                std::thread::yield_now();
            }
            overlay.insert_latest_with_tags(&bucket, &new, pending.clone(), tags.clone());
            drop(hold);
            finishing.join().unwrap();
        });

        let (visible, visible_tags) = overlay
            .latest_with_tags(&bucket, &new)
            .expect("an older fold hid the newly acknowledged row");
        assert!(Arc::ptr_eq(&visible, &pending));
        assert_eq!(*visible_tags, tags);
        overlay.forget(&bucket.name, &new, &pending.id);
        assert!(overlay.latest(&bucket, &new).is_none());
    }

    #[tokio::test]
    async fn latest_checks_bucket_incarnation_and_fast_path_tracks_pending() {
        let meta = Arc::new(InMemoryMetadataStore::new());
        let overlay = Overlay::start(meta, 8);
        let bucket = bucket();
        let key = ObjectKey::parse("k").unwrap();
        // PERF-07: an empty overlay fast-paths to None.
        assert!(overlay.latest(&bucket, &key).is_none());
        overlay.insert_latest(&bucket, &key, Arc::new(row(&bucket, &key)));
        assert!(overlay.latest(&bucket, &key).is_some());
        // STO-19: same name, owner and creation millisecond with a new incarnation is a different
        // bucket, so the previous incarnation's overlay row must not be visible.
        let mut recreated = bucket.clone();
        recreated.owner_id = UserId("other".to_owned());
        recreated.created_at = Timestamp(1);
        recreated.incarnation_id = BucketIncarnationId::generate();
        assert!(overlay.latest(&recreated, &key).is_none());
        overlay.forget(&bucket.name, &key, &"a".repeat(32));
        assert!(overlay.latest(&bucket, &key).is_none());
    }

    #[tokio::test]
    async fn stale_incarnation_publication_is_not_applied_and_fold_forgets_overlay_row() {
        let old_bucket = bucket();
        let key = ObjectKey::parse("stale").unwrap();
        let (meta, generation) = journaled_store(&old_bucket).await;
        let (mutation, row) = publication(&old_bucket, &key, row(&old_bucket, &key), &generation);
        // Recreate the bucket at the same owner and creation millisecond with a new incarnation.
        meta.submit(Mutation::DeleteBucket(old_bucket.name.clone()))
            .await
            .unwrap();
        let mut recreated = old_bucket.clone();
        recreated.incarnation_id = BucketIncarnationId::generate();
        meta.submit(Mutation::CreateBucket(Box::new(recreated.clone())))
            .await
            .unwrap();
        let refused = meta.submit(mutation.clone()).await.unwrap();
        assert_eq!(
            refused,
            MutationOutcome::StoragePublicationNotApplied,
            "a new plan bound to the previous incarnation must not publish"
        );

        let overlay = Overlay::start(meta.clone(), 8);
        overlay
            .acknowledge(&old_bucket, &key, row, mutation, Vec::new())
            .await
            .unwrap();
        overlay.drain().await.unwrap();
        assert!(
            overlay.latest(&old_bucket, &key).is_none(),
            "settle must forget an overlay row whose bucket incarnation vanished"
        );
        assert!(overlay.latest(&recreated, &key).is_none());
        assert!(
            meta.current_version(&old_bucket.name, &key)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn shutdown_joins_the_fold_task_after_draining_writes() {
        let meta = Arc::new(InMemoryMetadataStore::new());
        let overlay = Overlay::start(meta.clone(), 8);
        let bucket = bucket();
        let key = ObjectKey::parse("k").unwrap();
        let row = Arc::new(row(&bucket, &key));
        let item = FoldItem {
            bucket: bucket.name.clone(),
            key: key.clone(),
            row_id: row.id.clone(),
            mutation: Arc::new(Mutation::PutObjectVersion {
                row: Box::new((*row).clone()),
                precondition: cairn_types::Precondition::default(),
                initial_state: cairn_types::InitialObjectState::default(),
                replication: Vec::new(),
            }),
            enqueued_at: Instant::now(),
        };
        overlay.insert_latest(&bucket, &key, row);
        overlay
            .tx
            .send(QueueItem::Write(Box::new(item)))
            .await
            .unwrap();
        tokio::task::yield_now().await;
        overlay.shutdown().await.unwrap();
        let stored = meta
            .get_version(&bucket.name, &key, &VersionId::null())
            .await
            .unwrap();
        assert!(
            stored.is_some(),
            "shutdown must drain the queued fold before joining"
        );
        // Shutdown is idempotent.
        overlay.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn fold_success_uses_shared_submission_not_owned_fallback() {
        let bucket = bucket();
        let key = ObjectKey::parse("shared-success").unwrap();
        let (meta, generation) = journaled_store(&bucket).await;
        let owned_before = meta.owned_submit_calls();
        let shared_before = meta.shared_submit_calls();
        let overlay = Overlay::start(meta.clone(), 8);
        let (mutation, row) = publication(&bucket, &key, row(&bucket, &key), &generation);
        overlay
            .acknowledge(&bucket, &key, row, mutation, Vec::new())
            .await
            .unwrap();
        overlay.drain().await.unwrap();
        assert_eq!(
            meta.owned_submit_calls(),
            owned_before,
            "the overlay fold success path must not fall back to owned submit"
        );
        assert_eq!(meta.shared_submit_calls(), shared_before + 1);
        assert!(
            meta.current_version(&bucket.name, &key)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn fold_retries_reuse_the_same_shared_mutation_without_owned_fallback() {
        let bucket = bucket();
        let key = ObjectKey::parse("shared-retry").unwrap();
        let (meta, generation) = journaled_store(&bucket).await;
        meta.fail_publish_object_writes_for_key(key.as_str(), 2);
        let owned_before = meta.owned_submit_calls();
        let shared_before = meta.shared_submit_calls();
        let overlay = Overlay::start(meta.clone(), 8);
        let (mutation, row) = publication(&bucket, &key, row(&bucket, &key), &generation);
        overlay
            .acknowledge(&bucket, &key, row, mutation, Vec::new())
            .await
            .unwrap();
        overlay.drain().await.unwrap();
        assert_eq!(
            meta.owned_submit_calls(),
            owned_before,
            "fold retries must not fall back to owned submit"
        );
        let ptrs = meta.shared_submit_ptrs();
        let attempt_ptrs = &ptrs[shared_before as usize..];
        assert_eq!(
            attempt_ptrs.len(),
            3,
            "two failed attempts plus the successful retry"
        );
        assert!(
            attempt_ptrs.iter().all(|ptr| *ptr == attempt_ptrs[0]),
            "every retry must submit a clone of the same Arc<Mutation>, not rebuild it"
        );
        assert_eq!(meta.shared_submit_calls(), shared_before + 3);
        assert!(
            meta.current_version(&bucket.name, &key)
                .await
                .unwrap()
                .is_some()
        );
    }
}
