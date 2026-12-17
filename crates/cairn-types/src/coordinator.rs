//! In-process contribution fences shared by the S3 data plane and the management plane.
//!
//! The overlay keeps the SQLite index fold off the ordinary PUT acknowledgement path. Bucket
//! delete/recreate and quota changes must not interleave with that acknowledgement: this module
//! provides the small, runtime-agnostic async read/write fence both planes take around their
//! publish/delete/quota critical sections, plus the drain seam the control plane uses to observe
//! acknowledged-but-unfolded writes before force-delete operations.

use async_trait::async_trait;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

/// A drain seam implemented by the acknowledged-write overlay so the control plane can fold pending
/// writes before an operation that reads or deletes the object index.
#[async_trait]
pub trait PendingWriteDrain: Send + Sync {
    /// Wait until every acknowledged write has folded; an incomplete index fails closed.
    async fn drain_pending(&self) -> Result<(), crate::error::MetaError>;
}

const FENCE_STRIPES: usize = 4096;

/// Sharded in-process read/write fences keyed by bucket name or object-owner id. Readers share a
/// stripe; an exclusive holder waits for every reader and blocks new readers until it releases.
/// Striping avoids unbounded per-name state; collisions only serialize unrelated short critical
/// sections.
pub struct WriteFence {
    stripes: Box<[Arc<AsyncRwLock>]>,
}

impl std::fmt::Debug for WriteFence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteFence").finish_non_exhaustive()
    }
}

impl Default for WriteFence {
    fn default() -> Self {
        Self::new()
    }
}

impl WriteFence {
    /// Construct a fence with no held entries.
    #[must_use]
    pub fn new() -> Self {
        Self {
            stripes: (0..FENCE_STRIPES)
                .map(|_| AsyncRwLock::new())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        }
    }

    fn stripe(&self, key: &str) -> Arc<AsyncRwLock> {
        let mut hash = 0xcbf2_9ce4_8422_2325_u64;
        for byte in key.bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        Arc::clone(&self.stripes[(hash % FENCE_STRIPES as u64) as usize])
    }

    /// Shared access for publishing/acknowledging objects in `bucket`.
    pub async fn read_bucket(&self, bucket: &str) -> WriteFenceGuard {
        let mut key = String::with_capacity(bucket.len() + 2);
        key.push_str("b:");
        key.push_str(bucket);
        Acquire {
            lock: self.stripe(&key),
            write: false,
            waiter: None,
        }
        .await
    }

    /// Exclusive access for deleting, recreating, or reconfiguring quota on `bucket`.
    pub async fn write_bucket(&self, bucket: &str) -> WriteFenceGuard {
        let mut key = String::with_capacity(bucket.len() + 2);
        key.push_str("b:");
        key.push_str(bucket);
        Acquire {
            lock: self.stripe(&key),
            write: true,
            waiter: None,
        }
        .await
    }

    /// Shared access for object writes charged to `owner` (user quota check/ack).
    pub async fn read_user(&self, owner: &str) -> WriteFenceGuard {
        let mut key = String::with_capacity(owner.len() + 2);
        key.push_str("u:");
        key.push_str(owner);
        Acquire {
            lock: self.stripe(&key),
            write: false,
            waiter: None,
        }
        .await
    }

    /// Exclusive access for changing `owner`'s user quota.
    pub async fn write_user(&self, owner: &str) -> WriteFenceGuard {
        let mut key = String::with_capacity(owner.len() + 2);
        key.push_str("u:");
        key.push_str(owner);
        Acquire {
            lock: self.stripe(&key),
            write: true,
            waiter: None,
        }
        .await
    }
}

/// RAII fence guard; releases its shared/exclusive slot on drop.
pub struct WriteFenceGuard {
    lock: Arc<AsyncRwLock>,
    write: bool,
}

impl std::fmt::Debug for WriteFenceGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteFenceGuard")
            .field("write", &self.write)
            .finish()
    }
}

impl Drop for WriteFenceGuard {
    fn drop(&mut self) {
        self.lock.release(self.write);
    }
}

struct AsyncRwLock {
    state: Mutex<RwState>,
}

struct RwState {
    readers: usize,
    writer: bool,
    queue: VecDeque<(bool, Arc<Waiter>)>,
}

impl AsyncRwLock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(RwState {
                readers: 0,
                writer: false,
                queue: VecDeque::new(),
            }),
        })
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, RwState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn release(&self, write: bool) {
        let mut state = self.lock_state();
        if write {
            state.writer = false;
        } else {
            state.readers = state.readers.saturating_sub(1);
        }
        dispatch(&mut state);
    }
}

struct Waiter {
    granted: AtomicBool,
    cancelled: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

impl Waiter {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            granted: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
            waker: Mutex::new(None),
        })
    }

    fn granted(&self) -> bool {
        self.granted.load(Ordering::Acquire)
    }

    fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    fn grant(&self) {
        self.granted.store(true, Ordering::Release);
        let waker = self
            .waker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// Grant queued waiters in FIFO order: an exclusive waiter needs zero readers; queued readers are
/// released in a batch while no writer is at the front. Cancelled waiters are skipped.
fn dispatch(state: &mut RwState) {
    loop {
        while state
            .queue
            .front()
            .is_some_and(|(_, waiter)| waiter.cancelled())
        {
            state.queue.pop_front();
        }
        if state.writer {
            return;
        }
        let Some((write, _)) = state.queue.front() else {
            return;
        };
        if *write {
            if state.readers != 0 {
                return;
            }
            let (_, waiter) = state.queue.pop_front().expect("queued writer");
            state.writer = true;
            waiter.grant();
            continue;
        }
        while state
            .queue
            .front()
            .is_some_and(|(write, waiter)| !*write && !waiter.cancelled())
        {
            let (_, waiter) = state.queue.pop_front().expect("queued reader");
            state.readers += 1;
            waiter.grant();
        }
        // A writer behind this reader batch must wait for these readers to release.
        if state
            .queue
            .front()
            .is_some_and(|(write, waiter)| *write && !waiter.cancelled())
        {
            return;
        }
    }
}

struct Acquire {
    lock: Arc<AsyncRwLock>,
    write: bool,
    waiter: Option<Arc<Waiter>>,
}

impl Future for Acquire {
    type Output = WriteFenceGuard;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.waiter.is_none() {
            let mut state = self.lock.lock_state();
            let queue_empty = state.queue.is_empty();
            let can_acquire = queue_empty && !state.writer && (!self.write || state.readers == 0);
            if can_acquire {
                if self.write {
                    state.writer = true;
                } else {
                    state.readers += 1;
                }
                drop(state);
                return Poll::Ready(WriteFenceGuard {
                    lock: Arc::clone(&self.lock),
                    write: self.write,
                });
            }
            let waiter = Waiter::new();
            state.queue.push_back((self.write, Arc::clone(&waiter)));
            dispatch(&mut state);
            drop(state);
            self.waiter = Some(waiter);
        }
        let waiter = self.waiter.as_ref().expect("waiter installed");
        if waiter.granted() {
            self.waiter = None;
            return Poll::Ready(WriteFenceGuard {
                lock: Arc::clone(&self.lock),
                write: self.write,
            });
        }
        let mut waker = waiter
            .waker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if waiter.granted() {
            drop(waker);
            self.waiter = None;
            return Poll::Ready(WriteFenceGuard {
                lock: Arc::clone(&self.lock),
                write: self.write,
            });
        }
        *waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for Acquire {
    fn drop(&mut self) {
        let Some(waiter) = self.waiter.take() else {
            return;
        };
        waiter.cancelled.store(true, Ordering::Release);
        let mut state = self.lock.lock_state();
        if waiter.granted() {
            // The permit was granted between the last poll and cancellation; return it.
            if self.write {
                state.writer = false;
            } else {
                state.readers = state.readers.saturating_sub(1);
            }
        }
        dispatch(&mut state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn exclusive_waits_for_readers_and_blocks_new_readers() {
        let fence = Arc::new(WriteFence::new());
        let read = fence.read_bucket("b").await;
        let writer = tokio::spawn({
            let fence = fence.clone();
            async move {
                let _guard = fence.write_bucket("b").await;
                true
            }
        });
        tokio::task::yield_now().await;
        assert!(!writer.is_finished());
        drop(read);
        for _ in 0..1000 {
            if writer.is_finished() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(writer.is_finished(), "writer must wake after readers drop");
        assert!(writer.await.unwrap());
    }

    #[tokio::test]
    async fn cancelled_waiter_does_not_block_the_fence() {
        let fence = Arc::new(WriteFence::new());
        let read = fence.read_bucket("b").await;
        let writer = tokio::spawn({
            let fence = fence.clone();
            async move {
                let _guard = fence.write_bucket("b").await;
                true
            }
        });
        tokio::task::yield_now().await;
        writer.abort();
        let _ = writer.await;
        // A reader queued behind the cancelled writer must still make progress after release.
        let read2 = tokio::spawn({
            let fence = fence.clone();
            async move {
                let _guard = fence.read_bucket("b").await;
                1usize
            }
        });
        tokio::task::yield_now().await;
        drop(read);
        for _ in 0..1000 {
            if read2.is_finished() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            read2.is_finished(),
            "reader must not be blocked by a cancelled writer"
        );
        assert_eq!(read2.await.unwrap(), 1);
    }
}
