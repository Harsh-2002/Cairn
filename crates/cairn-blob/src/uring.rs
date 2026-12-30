//! The io_uring blob-I/O backend (feature `io-uring`).
//!
//! `tokio-uring` requires a *current-thread* io_uring runtime: its file operations submit to a
//! per-thread `io_uring` instance and cannot run on the server's multi-threaded work-stealing
//! tokio runtime. We therefore stand up a **dedicated io_uring executor** — one (or more) OS
//! threads, each running a `tokio_uring` runtime — and dispatch the durable staging file ops to
//! it, bridging results back to the async caller over a oneshot channel. The caller's runtime
//! keeps consuming the request body and doing compression/encryption/hashing exactly as before;
//! data writes and file syncs run on the io_uring threads. A reusable owned buffer coalesces
//! small writes. Namespace operations use leased synchronous syscalls with anchored descriptors;
//! cleanup is exclusively journal-owned.
//!
//! The durable-commit ordering is preserved byte-for-byte with the `tokio::fs` path: write the
//! payload, **fsync the file**, **rename** it into the bucket directory, then **fsync that
//! directory** (the F-1 ordering, ARCH 8.2). Data writes and file sync use io_uring; the anchored
//! rename runs in a leased blocking job, followed by the shared directory-sync coalescer.

use crate::namespace::AnchoredPath;
use crate::owned_file::FileOwner;
use crate::timing::{ObjectWriteStage, ObjectWriteTimings};
use cairn_types::{error::BlobError, storage::io::StorageIoLease};
use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::Instant;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

const WRITE_BATCH: usize = 256 * 1024;
/// At most 64 admitted staging writers, each with one lazy batch holding up to 256 KiB
/// of payload (16 MiB process-wide). The slot covers queueing, kernel I/O and acknowledgement;
/// caller input, allocator overhead, ring memory and the page cache are outside this bound.
const STAGING_SLOTS: usize = 64;

/// Map a `std::io::Error` from an io_uring op into a [`BlobError`], preserving the `OutOfSpace`
/// classification the rest of the crate relies on (ENOSPC == raw errno 28).
pub(crate) fn io_err(e: std::io::Error) -> BlobError {
    if e.kind() == std::io::ErrorKind::StorageFull || e.raw_os_error() == Some(28) {
        BlobError::OutOfSpace
    } else {
        BlobError::Io(e.to_string())
    }
}

/// A unit of work handed to the io_uring executor. It is a boxed closure that, when run *on* the
/// executor thread (inside the `tokio_uring` runtime), produces a future. The future is `'static`
/// because it is spawned with `tokio_uring::spawn` (i.e. `spawn_local`) and owns everything it
/// touches; results travel back over a oneshot the closure captures.
type Job = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()>>> + Send>;

/// Handle to the dedicated io_uring executor. Cloneable and cheap; all clones share one set of
/// runtime threads. The process holds a single lazily-started executor (see [`executor`]).
#[derive(Clone)]
pub(crate) struct UringExecutor {
    tx: mpsc::UnboundedSender<Job>,
    staging_slots: Arc<Semaphore>,
}

impl std::fmt::Debug for UringExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UringExecutor").finish_non_exhaustive()
    }
}

enum StartupError {
    Unavailable(io::Error),
    Failed(io::Error),
}

impl StartupError {
    fn runtime(error: io::Error) -> Self {
        use rustix::io::Errno;
        match error.raw_os_error().map(Errno::from_raw_os_error) {
            Some(Errno::PERM | Errno::ACCESS | Errno::NOSYS | Errno::INVAL | Errno::NOTSUP) => {
                Self::Unavailable(error)
            }
            _ => Self::Failed(error),
        }
    }

    fn to_blob_error(&self) -> BlobError {
        let (Self::Unavailable(error) | Self::Failed(error)) = self;
        BlobError::Io(format!("initialize io_uring executor: {error}"))
    }
}

impl UringExecutor {
    /// Start the executor: spawn `threads` OS threads, each running a `tokio_uring` runtime that
    /// drains the shared job queue and runs each job as a local task. The number of threads is
    /// kept small (it is I/O, not CPU, bound); one thread is sufficient for correctness, more add
    /// submission-side parallelism for many concurrent staging commits.
    fn start(
        threads: NonZeroUsize,
        create_runtime: fn() -> io::Result<tokio_uring::Runtime>,
    ) -> Result<Self, StartupError> {
        // Every production job holds a staging slot until it ends, bounding the queue as well as
        // the detached jobs already running.
        let (tx, rx) = mpsc::unbounded_channel::<Job>();
        let rx = Arc::new(tokio::sync::Mutex::new(rx));
        let mut workers = Vec::new();
        let started = (|| {
            for i in 0..threads.get() {
                let rx = rx.clone();
                let (ready, wait) = std::sync::mpsc::sync_channel(1);
                let worker = std::thread::Builder::new()
                    .name(format!("cairn-uring-{i}"))
                    .spawn(move || {
                        let runtime = match create_runtime() {
                            Ok(runtime) => runtime,
                            Err(error) => {
                                let _ = ready.send(Err(StartupError::runtime(error)));
                                return;
                            }
                        };
                        if ready.send(Ok(())).is_err() {
                            return;
                        }
                        runtime.block_on(async move {
                            loop {
                                // Release the receiver lock before spawning so sibling threads
                                // can dequeue while this thread's writes are in flight.
                                let job = rx.lock().await.recv().await;
                                let Some(job) = job else { break };
                                tokio_uring::spawn(job());
                            }
                        });
                    })
                    .map_err(StartupError::Failed)?;
                workers.push(worker);
                wait.recv().map_err(|_| {
                    StartupError::Failed(io::Error::other("io_uring worker stopped during startup"))
                })??;
            }
            Ok(())
        })();
        if let Err(error) = started {
            drop(tx);
            for worker in workers {
                let _ = worker.join();
            }
            return Err(error);
        }
        Ok(Self {
            tx,
            staging_slots: Arc::new(Semaphore::new(STAGING_SLOTS)),
        })
    }

    /// Spawn a long-lived future-producing closure onto an executor thread *without* awaiting its
    /// completion. The closure runs as a local task inside the `tokio_uring` runtime and drives
    /// itself; this is used for the per-staging-file writer task, which lives until it receives a
    /// terminal command and therefore must not block the caller. The caller learns the task is
    /// ready (and its eventual result) through channels the closure captures, not through this
    /// call's return.
    fn spawn_detached<F, Fut>(&self, f: F) -> Result<(), BlobError>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        let job: Job = Box::new(move || Box::pin(f()));
        self.tx
            .send(job)
            .map_err(|_| BlobError::Io("io_uring executor stopped".into()))
    }
}

/// The process-wide io_uring executor, started on first use. A single shared executor avoids
/// spawning a fresh runtime per `LocalBlobStore` (which clones freely), and its threads live for
/// the process lifetime — appropriate for a long-running server data plane.
static EXECUTOR: OnceLock<Result<UringExecutor, StartupError>> = OnceLock::new();

fn initialize(threads: NonZeroUsize) -> &'static Result<UringExecutor, StartupError> {
    EXECUTOR.get_or_init(|| {
        UringExecutor::start(threads, || {
            tokio_uring::Runtime::new(&tokio_uring::builder())
        })
    })
}

pub(crate) fn preflight(threads: NonZeroUsize) -> Result<bool, BlobError> {
    select_writer(initialize(threads))
}

fn select_writer(started: &Result<UringExecutor, StartupError>) -> Result<bool, BlobError> {
    match started {
        Ok(_) => Ok(true),
        Err(StartupError::Unavailable(error)) => {
            tracing::warn!(%error, "io_uring unavailable at startup; using the blocking staging writer");
            Ok(false)
        }
        Err(error) => Err(error.to_blob_error()),
    }
}

fn executor() -> Result<&'static UringExecutor, BlobError> {
    initialize(NonZeroUsize::MIN)
        .as_ref()
        .map_err(StartupError::to_blob_error)
}

type BatchResult = (Result<(), BlobError>, Vec<u8>);

/// Buffers transformed bytes on the caller's runtime and hands a full batch to the detached
/// ring writer. A partial batch is flushed before sync; abort leaves the provisional name
/// to journal recovery.
pub(crate) struct UringStaging {
    /// `None` after handing off a batch until a successful acknowledgement restores the buffer.
    /// A cancelled or failed flush cannot be followed by another write or publication.
    buffer: Option<Vec<u8>>,
    cmd_tx: mpsc::Sender<WriteCmd>,
    owner: FileOwner,
    /// Receives the result of the terminal command (commit/abort/fsync) so the caller can confirm
    /// the writer task wound down.
    final_rx: Option<oneshot::Receiver<Result<(), BlobError>>>,
    // Both the caller and worker hold this permit while either can retain the allocated buffer.
    _slot: Arc<OwnedSemaphorePermit>,
}

enum WriteCmd {
    Batch(Vec<u8>, oneshot::Sender<BatchResult>),
    Commit {
        destination: AnchoredPath,
        replace: bool,
        reply: oneshot::Sender<Result<(), BlobError>>,
        timing: Option<(Arc<ObjectWriteTimings>, Instant)>,
    },
    FsyncInPlace(oneshot::Sender<Result<(), BlobError>>),
    Sync(oneshot::Sender<Result<(), BlobError>>),
    Rename(AnchoredPath, oneshot::Sender<Result<(), BlobError>>),
    Abort(oneshot::Sender<Result<(), BlobError>>),
}

impl UringStaging {
    /// Namespace creation is synchronous on the blocking pool. Kernel-ring operations are limited
    /// to this locked file's data and durability, so process death cannot leave a late create or
    /// rename queued behind the release of the node lock.
    pub(crate) async fn create(
        staging: AnchoredPath,
        lease: StorageIoLease,
    ) -> Result<Self, BlobError> {
        Self::create_on(executor()?, staging, lease).await
    }

    async fn create_on(
        executor: &UringExecutor,
        staging: AnchoredPath,
        lease: StorageIoLease,
    ) -> Result<Self, BlobError> {
        let slot = executor
            .staging_slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| BlobError::Io("io_uring staging admission closed".into()))?;
        let path = staging.clone();
        let operation = lease.try_child()?;
        let (owner, slot) = tokio::task::spawn_blocking(move || {
            let _operation = operation;
            let owner = FileOwner::new(path.create_new().map_err(io_err)?, lease);
            Ok::<_, BlobError>((owner, slot))
        })
        .await
        .map_err(|error| BlobError::Io(error.to_string()))??;
        let slot = Arc::new(slot);
        let worker_slot = slot.clone();
        let worker_owner = owner.child().map_err(io_err)?;
        let (cmd_tx, cmd_rx) = mpsc::channel(1);
        let (ready_tx, ready_rx) = oneshot::channel();
        let (final_tx, final_rx) = oneshot::channel();
        executor.spawn_detached(move || async move {
            let _slot = worker_slot;
            writer_task(staging, worker_owner, cmd_rx, ready_tx, final_tx).await;
        })?;
        ready_rx
            .await
            .map_err(|_| BlobError::Io("io_uring staging task ended early".into()))??;
        Ok(Self {
            buffer: Some(Vec::new()),
            cmd_tx,
            owner,
            final_rx: Some(final_rx),
            _slot: slot,
        })
    }

    pub(crate) async fn write_all(&mut self, mut bytes: &[u8]) -> Result<(), BlobError> {
        while !bytes.is_empty() {
            let buffer = self.buffer.as_mut().ok_or_else(interrupted_write)?;
            if buffer.capacity() == 0 {
                buffer.reserve_exact(WRITE_BATCH);
            }
            let used = bytes.len().min(WRITE_BATCH - buffer.len());
            buffer.extend_from_slice(&bytes[..used]);
            bytes = &bytes[used..];
            if buffer.len() == WRITE_BATCH {
                self.flush().await?;
            }
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), BlobError> {
        let buffer = self.buffer.take().ok_or_else(interrupted_write)?;
        if buffer.is_empty() {
            self.buffer = Some(buffer);
            return Ok(());
        }
        let _operation = self.owner.child().map_err(io_err)?;
        let (reply, result) = oneshot::channel();
        self.cmd_tx
            .send(WriteCmd::Batch(buffer, reply))
            .await
            .map_err(|_| BlobError::Io("io_uring staging writer stopped".into()))?;
        let (result, mut buffer) = result
            .await
            .map_err(|_| BlobError::Io("io_uring write acknowledgement lost".into()))?;
        result?;
        buffer.clear();
        self.buffer = Some(buffer);
        Ok(())
    }

    pub(crate) async fn commit(
        mut self,
        destination: AnchoredPath,
        replace: bool,
        timing: Option<Arc<ObjectWriteTimings>>,
    ) -> Result<(), BlobError> {
        {
            let timer = timing
                .as_ref()
                .map(|t| t.start(ObjectWriteStage::FinalizeFlush));
            self.flush().await?;
            if let Some(timer) = timer {
                timer.complete();
            }
        }
        let _operation = self.owner.child().map_err(io_err)?;
        let (reply, result) = oneshot::channel();
        self.cmd_tx
            .send(WriteCmd::Commit {
                destination,
                replace,
                reply,
                timing: timing.map(|t| (t, Instant::now())),
            })
            .await
            .map_err(|_| BlobError::Io("io_uring staging writer stopped".into()))?;
        result
            .await
            .map_err(|_| BlobError::Io("io_uring commit acknowledgement lost".into()))??;
        self.terminal().await
    }

    pub(crate) async fn fsync_in_place(mut self) -> Result<(), BlobError> {
        self.flush().await?;
        let _operation = self.owner.child().map_err(io_err)?;
        let (reply, result) = oneshot::channel();
        self.cmd_tx
            .send(WriteCmd::FsyncInPlace(reply))
            .await
            .map_err(|_| BlobError::Io("io_uring staging writer stopped".into()))?;
        result
            .await
            .map_err(|_| BlobError::Io("io_uring sync acknowledgement lost".into()))??;
        self.terminal().await
    }

    /// fsync without closing or renaming, so another file's commit can run concurrently.
    pub(crate) async fn sync_retained(&mut self) -> Result<(), BlobError> {
        self.flush().await?;
        let _operation = self.owner.child().map_err(io_err)?;
        let (reply, result) = oneshot::channel();
        self.cmd_tx
            .send(WriteCmd::Sync(reply))
            .await
            .map_err(|_| BlobError::Io("io_uring staging writer stopped".into()))?;
        result
            .await
            .map_err(|_| BlobError::Io("io_uring sync acknowledgement lost".into()))?
    }

    /// Rename an already-fsynced staging file and wind the writer task down.
    pub(crate) async fn rename_retained(
        mut self,
        destination: AnchoredPath,
    ) -> Result<(), BlobError> {
        let _operation = self.owner.child().map_err(io_err)?;
        let (reply, result) = oneshot::channel();
        self.cmd_tx
            .send(WriteCmd::Rename(destination, reply))
            .await
            .map_err(|_| BlobError::Io("io_uring staging writer stopped".into()))?;
        result
            .await
            .map_err(|_| BlobError::Io("io_uring rename acknowledgement lost".into()))??;
        self.terminal().await
    }

    pub(crate) async fn abort(mut self) {
        let (reply, result) = oneshot::channel();
        if self.cmd_tx.send(WriteCmd::Abort(reply)).await.is_ok() {
            let _ = result.await;
        }
        let _ = self.terminal().await;
    }

    async fn terminal(&mut self) -> Result<(), BlobError> {
        if let Some(result) = self.final_rx.take() {
            result
                .await
                .map_err(|_| BlobError::Io("io_uring staging task ended early".into()))?
        } else {
            Ok(())
        }
    }
}

fn interrupted_write() -> BlobError {
    BlobError::Io("io_uring staging write failed or was interrupted".into())
}

/// This detached task drives every kernel operation it starts to completion even after the
/// request's channel closes. The original locked descriptor and its node lifetime remain in
/// `owner`.
async fn writer_task(
    staging: AnchoredPath,
    owner: FileOwner,
    mut commands: tokio::sync::mpsc::Receiver<WriteCmd>,
    ready: oneshot::Sender<Result<(), BlobError>>,
    final_result: oneshot::Sender<Result<(), BlobError>>,
) {
    let file = match owner.file.try_clone() {
        Ok(file) => tokio_uring::fs::File::from_std(file),
        Err(error) => {
            let _ = ready.send(Err(io_err(error)));
            return;
        }
    };
    let _ = ready.send(Ok(()));
    let mut offset = 0;
    while let Some(command) = commands.recv().await {
        match command {
            WriteCmd::Batch(bytes, reply) => {
                // Losing the acknowledgement poisons the caller's staging handle. A batch
                // still in the command queue cannot contribute to any successful publication.
                if reply.is_closed() {
                    break;
                }
                let len = bytes.len() as u64;
                let (result, bytes) = file.write_all_at(bytes, offset).await;
                let failed = result.is_err();
                if reply.send((result.map_err(io_err), bytes)).is_err() || failed {
                    // A failed or abandoned batch may already be on disk. Close without
                    // syncing or renaming; the journal owns the provisional file.
                    break;
                }
                offset += len;
            }
            WriteCmd::Commit {
                destination,
                replace,
                reply,
                timing,
            } => {
                let timing = timing.map(|(t, queued)| {
                    t.record_elapsed(ObjectWriteStage::FinalizeQueue, queued.elapsed(), true);
                    t
                });
                let synced = {
                    let timer = timing
                        .as_ref()
                        .map(|t| t.start(ObjectWriteStage::FinalizeSync));
                    let result = file.sync_data().await.map_err(io_err);
                    if let Some(timer) = timer
                        && result.is_ok()
                    {
                        timer.complete();
                    }
                    result
                };
                let closed = file.close().await.map_err(io_err);
                let result = match synced.and(closed) {
                    Ok(()) => owner
                        .run(move |_| {
                            let timer = timing
                                .as_ref()
                                .map(|t| t.start(ObjectWriteStage::FinalizeRename));
                            let renamed = if replace {
                                staging.replace_to(&destination)
                            } else {
                                staging.rename_to(&destination)
                            };
                            if let Some(timer) = timer
                                && renamed.is_ok()
                            {
                                timer.complete();
                            }
                            renamed
                        })
                        .await
                        .map_err(io_err),
                    Err(error) => {
                        drop(staging);
                        drop(destination);
                        Err(error)
                    }
                };
                // The completed task must not retain file/directory fences after waking callers
                // which can immediately publish and retire their final cleanup debt.
                let _lease = owner.into_lease();
                let _ = reply.send(result.clone_shallow());
                let _ = final_result.send(result);
                return;
            }
            WriteCmd::FsyncInPlace(reply) => {
                let result = file.sync_data().await.map_err(io_err);
                let closed = file.close().await.map_err(io_err);
                let result = result.and(closed);
                drop(staging);
                let _lease = owner.into_lease();
                let _ = reply.send(result.clone_shallow());
                let _ = final_result.send(result);
                return;
            }
            WriteCmd::Sync(reply) => {
                let result = file.sync_data().await.map_err(io_err);
                let failed = result.is_err();
                let _ = reply.send(result);
                if failed {
                    break;
                }
            }
            WriteCmd::Rename(destination, reply) => {
                let closed = file.close().await.map_err(io_err);
                let result = match closed {
                    Ok(()) => owner
                        .run(move |_| staging.rename_to(&destination))
                        .await
                        .map_err(io_err),
                    Err(error) => {
                        drop(staging);
                        drop(destination);
                        Err(error)
                    }
                };
                let _lease = owner.into_lease();
                let _ = reply.send(result.clone_shallow());
                let _ = final_result.send(result);
                return;
            }
            WriteCmd::Abort(reply) => {
                let result = file.close().await.map_err(io_err);
                drop(staging);
                let _lease = owner.into_lease();
                let _ = reply.send(result.clone_shallow());
                let _ = final_result.send(result);
                return;
            }
        }
    }
    let result = file.close().await.map_err(io_err);
    drop(staging);
    let _lease = owner.into_lease();
    let _ = final_result.send(result);
}

/// `BlobError` is not `Clone`; this gives us a cheap shallow clone for the two-sink fan-out
/// (per-command reply + terminal channel) without adding a `Clone` impl to the shared error type.
trait CloneShallow {
    fn clone_shallow(&self) -> Self;
}
impl CloneShallow for Result<(), BlobError> {
    fn clone_shallow(&self) -> Self {
        match self {
            Ok(()) => Ok(()),
            Err(e) => Err(clone_blob_error(e)),
        }
    }
}

fn clone_blob_error(e: &BlobError) -> BlobError {
    match e {
        BlobError::Io(s) => BlobError::Io(s.clone()),
        BlobError::OutOfSpace => BlobError::OutOfSpace,
        BlobError::SizeExceeded => BlobError::SizeExceeded,
        BlobError::NotFound => BlobError::NotFound,
        BlobError::Corruption(s) => BlobError::Corruption(s.clone()),
        // Body errors never originate from the executor-side commit; map to Io defensively.
        other => BlobError::Io(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_types::storage::{StorageToken, io::StorageIoWatch};
    use futures_util::FutureExt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Wake, Waker};

    fn staging_pipe() -> (UringStaging, mpsc::Receiver<WriteCmd>) {
        let (cmd_tx, receiver) = mpsc::channel(1);
        let owner = FileOwner::new(
            tempfile::tempfile().unwrap(),
            crate::owned_file::test_lease(),
        );
        let slot = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
        (
            UringStaging {
                buffer: Some(Vec::new()),
                cmd_tx,
                owner,
                final_rx: None,
                _slot: Arc::new(slot),
            },
            receiver,
        )
    }

    #[test]
    fn denied_ring_selects_blocking_writer_but_resource_failure_is_fatal() {
        use rustix::io::Errno;
        let denied = UringExecutor::start(NonZeroUsize::MIN, || Err(Errno::PERM.into()));
        assert!(!select_writer(&denied).unwrap());
        let exhausted = UringExecutor::start(NonZeroUsize::MIN, || Err(Errno::NOMEM.into()));
        assert!(select_writer(&exhausted).is_err());
    }

    #[tokio::test]
    async fn cancelled_create_leaves_a_queued_job_holding_its_slot_and_lease() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("staged");
        let staging = AnchoredPath::fixture(&source);
        let (mut watch, lease) = StorageIoWatch::new(
            StorageToken::generate(),
            StorageToken::generate(),
            Arc::new(()),
        );
        let (tx, mut jobs) = mpsc::unbounded_channel();
        let slots = Arc::new(Semaphore::new(1));
        let executor = UringExecutor {
            tx,
            staging_slots: slots.clone(),
        };
        let create_executor = executor.clone();
        let create =
            tokio::spawn(
                async move { UringStaging::create_on(&create_executor, staging, lease).await },
            );
        let job = jobs.recv().await.unwrap();
        create.abort();
        assert!(matches!(create.await, Err(error) if error.is_cancelled()));

        assert!(slots.try_acquire().is_err());
        let waiting_path = dir.path().join("waiting");
        let waiting = UringStaging::create_on(
            &executor,
            AnchoredPath::fixture(&waiting_path),
            crate::owned_file::test_lease(),
        );
        // Drop a waiter deterministically while the only slot is still held.
        assert!(waiting.now_or_never().is_none());
        assert!(!waiting_path.exists());
        assert!(matches!(
            jobs.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert!(watch.quiescent().now_or_never().is_none());
        let file = crate::open_readonly_nofollow(&source).unwrap();
        assert!(crate::try_lock_exclusive(&file).is_err());

        drop(job);
        assert!(slots.try_acquire().is_ok());
        assert!(watch.quiescent().now_or_never().is_some());
        crate::try_lock_exclusive(&file).unwrap();
    }

    #[tokio::test]
    async fn coalesces_small_writes_and_syncs_only_after_the_reused_tail_buffer() {
        let (mut writer, mut commands) = staging_pipe();
        writer.write_all(b"prefix").await.unwrap();
        assert!(matches!(
            commands.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        let remaining = vec![17; WRITE_BATCH - 6 + 11];
        let produce = async {
            writer.write_all(&remaining).await.unwrap();
            writer.write_all(b"trailer").await.unwrap();
            writer.fsync_in_place().await.unwrap();
        };
        let consume = async {
            let WriteCmd::Batch(full, reply) = commands.recv().await.unwrap() else {
                panic!("expected a full batch");
            };
            assert_eq!(full.len(), WRITE_BATCH);
            assert_eq!(&full[..6], b"prefix");
            assert_eq!(&full[6..], &remaining[..WRITE_BATCH - 6]);
            let allocation = full.as_ptr();
            reply.send((Ok(()), full)).unwrap();
            let WriteCmd::Batch(tail, reply) = commands.recv().await.unwrap() else {
                panic!("expected the buffered tail before sync");
            };
            assert_eq!(tail.as_ptr(), allocation);
            assert_eq!(&tail[..11], &[17; 11]);
            assert_eq!(&tail[11..], b"trailer");
            reply.send((Ok(()), tail)).unwrap();
            let WriteCmd::FsyncInPlace(reply) = commands.recv().await.unwrap() else {
                panic!("expected a sync after the tail acknowledgement");
            };
            reply.send(Ok(())).unwrap();
        };
        tokio::join!(produce, consume);
    }

    #[tokio::test]
    async fn cancelled_batch_cannot_be_synced_or_retried() {
        let (mut writer, mut commands) = staging_pipe();
        let payload = vec![17; WRITE_BATCH];
        assert!(writer.write_all(&payload).now_or_never().is_none());
        let WriteCmd::Batch(batch, reply) = commands.try_recv().unwrap() else {
            panic!("expected the outstanding batch");
        };
        assert_eq!(batch, payload);
        assert!(writer.write_all(b"retry").await.is_err());
        assert!(writer.fsync_in_place().await.is_err());
        assert!(reply.send((Ok(()), batch)).is_err());
        assert!(commands.recv().await.is_none());
    }

    #[tokio::test]
    async fn cancelled_queued_batch_closes_without_writing_and_unblocks_the_next_writer() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("staging");
        let staging = AnchoredPath::fixture(&source);
        let (mut watch, lease) = StorageIoWatch::new(
            StorageToken::generate(),
            StorageToken::generate(),
            Arc::new(()),
        );
        let owner = FileOwner::new(staging.create_new().unwrap(), lease);
        let worker_owner = owner.child().unwrap();
        let slots = Arc::new(Semaphore::new(1));
        let slot = Arc::new(slots.clone().try_acquire_owned().unwrap());
        let (cmd_tx, commands) = mpsc::channel(1);
        let (ready, ready_rx) = oneshot::channel();
        let (done, done_rx) = oneshot::channel();
        let mut writer = UringStaging {
            buffer: Some(Vec::new()),
            cmd_tx,
            owner,
            final_rx: Some(done_rx),
            _slot: slot.clone(),
        };
        let payload = vec![0x39; WRITE_BATCH];
        // Poll through the send but abandon the acknowledgement before scheduling the consumer.
        assert!(writer.write_all(&payload).now_or_never().is_none());
        assert_eq!(commands.len(), 1, "one full batch must be queued");
        drop(writer);
        assert!(slots.try_acquire().is_err());
        assert!(watch.quiescent().now_or_never().is_none());
        let file = crate::open_readonly_nofollow(&source).unwrap();
        assert!(crate::try_lock_exclusive(&file).is_err());

        let executor = UringExecutor {
            staging_slots: slots,
            ..executor().unwrap().clone()
        };
        let next_path = root.path().join("next");
        let mut next = std::pin::pin!(UringStaging::create_on(
            &executor,
            AnchoredPath::fixture(&next_path),
            crate::owned_file::test_lease(),
        ));
        assert!(next.as_mut().now_or_never().is_none());
        assert!(!next_path.exists(), "next writer must wait for admission");

        executor
            .spawn_detached(move || async move {
                let _slot = slot;
                writer_task(staging, worker_owner, commands, ready, done).await;
            })
            .unwrap();
        ready_rx.await.unwrap().unwrap();
        let mut next = next.await.unwrap();
        assert!(watch.quiescent().now_or_never().is_some());
        crate::try_lock_exclusive(&file).unwrap();
        assert_eq!(
            file.metadata().unwrap().len(),
            0,
            "abandoned batch reached disk"
        );
        next.write_all(&payload).await.unwrap();
        let destination = root.path().join("published");
        next.commit(AnchoredPath::fixture(&destination), false, None)
            .await
            .unwrap();
        assert_eq!(std::fs::read(destination).unwrap(), payload);
    }

    #[tokio::test]
    async fn sampled_ring_commit_distinguishes_a_failed_rename_from_a_failed_sync() {
        for collision in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let source = root.path().join("staging");
            let destination = root.path().join("destination");
            if collision {
                std::fs::write(&destination, b"already present").unwrap();
            }
            let mut writer = UringStaging::create(
                AnchoredPath::fixture(&source),
                crate::owned_file::test_lease(),
            )
            .await
            .unwrap();
            writer.write_all(b"unsent tail").await.unwrap();
            let timing = Arc::new(ObjectWriteTimings::default());
            let result = writer
                .commit(
                    AnchoredPath::fixture(&destination),
                    false,
                    Some(timing.clone()),
                )
                .await;
            assert_eq!(result.is_err(), collision);
            let samples = timing.drain();
            assert_eq!(
                samples
                    .iter()
                    .map(|s| (s.stage, s.completed))
                    .collect::<Vec<_>>(),
                [
                    (ObjectWriteStage::FinalizeFlush, true),
                    (ObjectWriteStage::FinalizeQueue, true),
                    (ObjectWriteStage::FinalizeSync, true),
                    (ObjectWriteStage::FinalizeRename, !collision),
                ]
            );
            if collision {
                assert_eq!(std::fs::read(&destination).unwrap(), b"already present");
                assert_eq!(std::fs::read(&source).unwrap(), b"unsent tail");
            } else {
                assert_eq!(std::fs::read(&destination).unwrap(), b"unsent tail");
                assert!(!source.exists());
            }
        }
    }

    #[tokio::test]
    async fn short_kernel_write_never_publishes_a_partial_batch() {
        // Restrict only the re-executed test, before its ring threads exist. Ignoring
        // SIGXFSZ lets the retry beyond the limit return EFBIG instead of killing it.
        const CHILD: &str = "CAIRN_TEST_URING_SHORT_WRITE";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new("bash")
                .args([
                    "-ec",
                    "trap '' XFSZ; ulimit -f 128; exec \"$@\"",
                    "short-write",
                ])
                .arg(std::env::current_exe().unwrap())
                .arg("short_kernel_write_never_publishes_a_partial_batch")
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success(), "short-write subprocess failed: {status}");
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("staging");
        let destination = root.path().join("published");
        let mut writer = UringStaging::create(
            AnchoredPath::fixture(&path),
            crate::owned_file::test_lease(),
        )
        .await
        .unwrap();
        assert!(writer.write_all(&vec![0x39; WRITE_BATCH]).await.is_err());
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 128 * 1024);
        assert!(writer.write_all(b"retry").await.is_err());
        assert!(
            writer
                .commit(AnchoredPath::fixture(&destination), false, None)
                .await
                .is_err()
        );
        assert!(!destination.exists());
    }

    #[tokio::test]
    async fn tail_enospc_returns_out_of_space_without_sending_sync() {
        let (mut writer, mut commands) = staging_pipe();
        writer.write_all(b"tail").await.unwrap();
        let consume = async {
            let WriteCmd::Batch(bytes, reply) = commands.recv().await.unwrap() else {
                panic!("expected a buffered tail");
            };
            reply
                .send((Err(io_err(rustix::io::Errno::NOSPC.into())), bytes))
                .unwrap();
            assert!(commands.recv().await.is_none());
        };
        let (result, ()) = tokio::join!(writer.fsync_in_place(), consume);
        assert!(matches!(result, Err(BlobError::OutOfSpace)));
    }

    #[tokio::test]
    async fn terminal_acknowledgements_release_file_and_directory_fences_before_waking() {
        enum Terminal {
            Commit,
            Sync,
            Abort,
            ChannelClosed,
        }
        struct Probe {
            directories: Vec<std::path::PathBuf>,
            file: std::path::PathBuf,
            watch: Mutex<StorageIoWatch>,
            wakes: AtomicUsize,
        }
        impl Wake for Probe {
            fn wake(self: Arc<Self>) {
                for path in self.directories.iter().chain(std::iter::once(&self.file)) {
                    let file = crate::open_readonly_nofollow(path).unwrap();
                    crate::try_lock_exclusive(&file)
                        .expect("terminal acknowledgement retained a completed descriptor fence");
                }
                assert!(
                    self.watch
                        .lock()
                        .unwrap()
                        .quiescent()
                        .now_or_never()
                        .is_none(),
                    "the terminal task must retain its I/O lease through the acknowledgement"
                );
                self.wakes.fetch_add(1, Ordering::SeqCst);
            }
        }
        for terminal in [
            Terminal::Commit,
            Terminal::Sync,
            Terminal::Abort,
            Terminal::ChannelClosed,
        ] {
            let root = tempfile::tempdir().unwrap();
            let session = root.path().join("session");
            let bucket = root.path().join("bucket");
            std::fs::create_dir(&session).unwrap();
            std::fs::create_dir(&bucket).unwrap();
            let source_path = session.join("source");
            let final_path = bucket.join("final");
            let staging = AnchoredPath::fixture(&source_path);
            rustix::fs::flock(&*staging.parent, rustix::fs::FlockOperation::LockShared).unwrap();
            let file = staging.create_new().unwrap();
            let (mut watch, lease) = StorageIoWatch::new(
                StorageToken::generate(),
                StorageToken::generate(),
                Arc::new(()),
            );
            let owner = FileOwner::new(file, lease);
            let is_commit = matches!(terminal, Terminal::Commit);
            let is_closed = matches!(terminal, Terminal::ChannelClosed);
            let probe = Arc::new(Probe {
                directories: vec![session, bucket],
                file: if is_commit {
                    final_path.clone()
                } else {
                    source_path
                },
                watch: Mutex::new(watch.clone()),
                wakes: AtomicUsize::new(0),
            });
            let waker = Waker::from(probe.clone());
            let (commands, receiver) = tokio::sync::mpsc::channel(1);
            let (ready, ready_rx) = oneshot::channel();
            let (done, mut done_rx) = oneshot::channel();
            let (ended, ended_rx) = oneshot::channel();
            assert!(
                Pin::new(&mut done_rx)
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            executor()
                .unwrap()
                .spawn_detached(move || async move {
                    writer_task(staging, owner, receiver, ready, done).await;
                    ended.send(()).unwrap();
                })
                .unwrap();
            ready_rx.await.unwrap().unwrap();
            let (reply, mut reply_rx) = oneshot::channel();
            if !is_closed {
                assert!(
                    Pin::new(&mut reply_rx)
                        .poll(&mut Context::from_waker(&waker))
                        .is_pending()
                );
            }
            let command = match terminal {
                Terminal::Commit => {
                    let destination = AnchoredPath::fixture(&final_path);
                    rustix::fs::flock(&*destination.parent, rustix::fs::FlockOperation::LockShared)
                        .unwrap();
                    Some(WriteCmd::Commit {
                        destination,
                        replace: false,
                        reply,
                        timing: None,
                    })
                }
                Terminal::Sync => Some(WriteCmd::FsyncInPlace(reply)),
                Terminal::Abort => Some(WriteCmd::Abort(reply)),
                Terminal::ChannelClosed => {
                    drop(reply);
                    None
                }
            };
            if let Some(command) = command {
                commands.send(command).await.unwrap();
            }
            drop(commands);
            // Do not poll either terminal receiver again before the worker finishes: their
            // custom wakers inspect the exact synchronous send boundary on the ring executor.
            ended_rx.await.unwrap();
            done_rx.try_recv().unwrap().unwrap();
            if !is_closed {
                reply_rx.try_recv().unwrap().unwrap();
            }
            assert_eq!(
                probe.wakes.load(Ordering::SeqCst),
                if is_closed { 1 } else { 2 }
            );
            assert!(watch.quiescent().now_or_never().is_some());
        }
    }
}
