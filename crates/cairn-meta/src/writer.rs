//! The single, serialized, group-committing writer (ARCH 7.2). All mutations are submitted
//! to one writer task that owns the only write connection. It drains its queue, applies every
//! waiting mutation in one transaction — each wrapped in its own savepoint so a logical
//! failure rolls back only itself — commits once with a single durability barrier, and only
//! then acknowledges every caller whose mutation was in that batch.

use crate::apply::apply;
use crate::model::engine_err;
use cairn_types::MetaError;
use cairn_types::meta::{Mutation, MutationOutcome};
use rusqlite::Connection;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

type Ack = oneshot::Sender<Result<MutationOutcome, MetaError>>;
type WriteRequest = (Arc<Mutation>, Ack, Instant);

const MAX_BATCH: usize = 256;

/// Upper bound on the per-commit samples buffered between server scrapes. The server drains this
/// buffer into the `cairn_writer_commit_seconds`/`cairn_writer_batch_size` histograms on its 15s
/// tick; a bound keeps memory flat if the server ever stops draining, retaining the most recent
/// samples (the oldest are dropped) — the ones a stress gate cares about.
const MAX_COMMIT_SAMPLES: usize = 8192;

/// One group-commit outcome, recorded after the durability barrier and drained by the server into
/// the writer histograms. Together they show group-commit health under load: `commit_seconds`
/// climbing identifies time spent in COMMIT; `batch_size` collapsing to 1 under concurrency means
/// the batching broke.
#[derive(Debug, Clone, Copy)]
pub struct CommitSample {
    /// Number of mutations coalesced into the batch (published as `cairn_writer_batch_size`).
    pub batch_size: usize,
    /// Wall time of the single `COMMIT` durability barrier (published as
    /// `cairn_writer_commit_seconds`).
    pub commit_seconds: f64,
}

/// One completed writer stage. Fixed stage names avoid request/bucket label cardinality.
#[derive(Debug, Clone, Copy)]
pub struct WriterStageSample {
    /// admission, queue, begin, apply, commit, or checkpoint.
    pub stage: &'static str,
    /// Wall time, including scheduler delays; not an isolated CPU or fsync measurement.
    pub seconds: f64,
    /// Whether this stage succeeded; apply also includes expected mutation rejections.
    pub success: bool,
}

const MAX_STAGE_SAMPLES: usize = 1024;

#[derive(Debug, Default)]
struct StageBuffer {
    rings: [VecDeque<WriterStageSample>; 6],
    dropped: u64,
    last_slow_warning: [Option<Instant>; 6],
}

impl StageBuffer {
    fn should_warn(&mut self, index: usize, seconds: f64, now: Instant) -> bool {
        if seconds < 1.0
            || self.last_slow_warning[index]
                .is_some_and(|last| now.duration_since(last) < Duration::from_secs(1))
        {
            return false;
        }
        self.last_slow_warning[index] = Some(now);
        true
    }
}

type StageSamples = Mutex<StageBuffer>;

fn stage_index(stage: &str) -> usize {
    match stage {
        "admission" => 0,
        "queue" => 1,
        "begin" => 2,
        "apply" => 3,
        "commit" => 4,
        "checkpoint" => 5,
        _ => unreachable!("writer stages are fixed"),
    }
}

fn record_stage(samples: &StageSamples, stage: &'static str, start: Instant, success: bool) {
    let now = Instant::now();
    let seconds = now.duration_since(start).as_secs_f64();
    let mut q = samples.lock().unwrap_or_else(|p| p.into_inner());
    let index = stage_index(stage);
    if q.rings[index].len() >= MAX_STAGE_SAMPLES {
        q.rings[index].pop_front();
        q.dropped = q.dropped.saturating_add(1);
    }
    q.rings[index].push_back(WriterStageSample {
        stage,
        seconds,
        success,
    });
    let warn = q.should_warn(index, seconds, now);
    drop(q);
    if warn {
        tracing::warn!(stage, seconds, success, "slow metadata writer stage");
    }
}

/// The result of a `PRAGMA wal_checkpoint(TRUNCATE)` run on the writer thread (ARCH 8.4/11.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalCheckpointStats {
    /// `true` if the checkpoint could not complete because the WAL was in use by a reader.
    pub busy: bool,
    /// Total frames in the WAL at the start of the checkpoint.
    pub log_frames: u64,
    /// Frames successfully moved into the database file (and, for TRUNCATE, reset to zero).
    pub checkpointed_frames: u64,
}

/// A boxed write closure run on the writer thread, serialized with mutations (audit #29 re-wrap).
/// The closure owns its own typed reply channel (so [`Writer::run_exec`] can return any `T`), and
/// is run under a panic guard so a panicking closure cannot wedge the single writer thread.
type ExecJob = Box<dyn FnOnce(&Connection) + Send>;

/// A control message multiplexed onto the writer's queue so it runs on the writer thread,
/// serialized with — and never contending against — ordinary mutations.
enum Control {
    /// Run a truncating WAL checkpoint and report its frame counts.
    Checkpoint(oneshot::Sender<Result<WalCheckpointStats, MetaError>>),
    /// Run a final truncating checkpoint, close the owned SQLite connection, then acknowledge.
    ///
    /// This is reserved for offline database-generation replacement. The caller must own the only
    /// live Writer handle; any subsequently queued work is deliberately refused.
    CheckpointAndShutdown(oneshot::Sender<Result<WalCheckpointStats, MetaError>>),
    /// A liveness probe: the writer simply acks, proving its thread is draining the queue. Used by
    /// the readiness check so `/readyz` reflects a responsive writer, not just a readable pool.
    Probe(oneshot::Sender<()>),
    /// Run an arbitrary write closure on the writer's connection, serialized with all mutations
    /// (so it never races them or hits SQLITE_BUSY). Used by the master-key re-wrap worker to
    /// re-seal stored secrets and update the rotation state tables (audit #29, sqlite-only). The
    /// closure carries its own typed reply channel and is run under a panic guard.
    Exec(ExecJob),
}

/// One unit of work for the writer loop: either a batched mutation or a control message.
///
/// The `Write` variant is intrinsically large (it carries a `Mutation`) and is the hot path;
/// boxing it to equalise variant sizes would add a heap allocation per write for no benefit,
/// since control messages are rare. So the size disparity is accepted deliberately.
#[allow(clippy::large_enum_variant)]
enum Job {
    Write(WriteRequest),
    Control(Control),
}

/// A handle to the writer task. Cloneable; the writer shuts down when the last handle drops.
#[derive(Clone, Debug)]
pub struct Writer {
    tx: mpsc::Sender<Job>,
    /// Number of mutations enqueued but not yet drained into a commit batch. Incremented on
    /// `submit` and decremented as the writer loop pulls each job off the channel. Exposed via
    /// [`Writer::queue_depth`] for the `cairn_writer_queue_depth` gauge (ARCH 26.2). This is the
    /// inbound backlog signal — a sustained nonzero depth means writes are arriving faster than the
    /// single writer can commit them.
    queue_depth: Arc<AtomicUsize>,
    /// Bounded ring of per-commit samples recorded by the writer loop after each durable batch, and
    /// drained by the server via [`Writer::drain_commit_samples`] into the writer histograms. Off
    /// the fsync barrier: the sample is pushed only after `COMMIT` returns. Mirrors how the config
    /// cache exposes counts the server mirrors into the registry (this crate has no `metrics` dep).
    commit_samples: Arc<Mutex<VecDeque<CommitSample>>>,
    stage_samples: Arc<StageSamples>,
    /// While `true`, new mutations park before reserving a queue slot. The server's WAL
    /// checkpointer raises this when the log reaches its backpressure high-water mark and clears
    /// it after a truncating checkpoint drains the log. Existing in-flight mutations finish.
    writes_paused: tokio::sync::watch::Sender<bool>,
}

impl Writer {
    /// Spawn the writer on a dedicated OS thread owning `conn`. `linger` optionally waits a
    /// short window to enlarge batches under bursty load (group-commit linger).
    pub fn spawn(conn: Connection, linger: Option<Duration>, synchronous_full: bool) -> Writer {
        let (tx, rx) = mpsc::channel::<Job>(4096);
        let queue_depth = Arc::new(AtomicUsize::new(0));
        let loop_depth = queue_depth.clone();
        let commit_samples = Arc::new(Mutex::new(VecDeque::new()));
        let loop_samples = commit_samples.clone();
        let stage_samples = Arc::new(Mutex::new(StageBuffer::default()));
        let loop_stages = stage_samples.clone();
        let (writes_paused, _) = tokio::sync::watch::channel(false);
        std::thread::Builder::new()
            .name("cairn-meta-writer".to_owned())
            .spawn(move || {
                writer_loop(
                    conn,
                    rx,
                    linger,
                    synchronous_full,
                    &loop_depth,
                    &loop_samples,
                    &loop_stages,
                )
            })
            .expect("spawn writer thread");
        Writer {
            tx,
            queue_depth,
            commit_samples,
            stage_samples,
            writes_paused,
        }
    }

    /// The current inbound write-queue depth: mutations submitted but not yet pulled into a commit
    /// batch by the writer loop. Published as the `cairn_writer_queue_depth` gauge.
    #[must_use]
    pub fn queue_depth(&self) -> usize {
        self.queue_depth.load(Ordering::Relaxed)
    }

    /// Drain the per-commit samples buffered since the last call, oldest first. The server calls
    /// this on its metrics tick and records each into the `cairn_writer_commit_seconds` and
    /// `cairn_writer_batch_size` histograms — the same expose-and-mirror shape as the config
    /// cache's counters, since this crate takes no `metrics` dependency.
    #[must_use]
    pub fn drain_commit_samples(&self) -> Vec<CommitSample> {
        let mut q = lock_samples(&self.commit_samples);
        q.drain(..).collect()
    }

    /// Drain bounded completed-stage samples on the existing server metrics tick.
    #[must_use]
    pub fn drain_stage_samples(&self) -> Vec<WriterStageSample> {
        self.stage_samples
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .rings
            .iter_mut()
            .flat_map(|ring| ring.drain(..))
            .collect()
    }

    /// Cumulative evictions from bounded per-stage buffers since this writer started.
    #[must_use]
    pub fn dropped_stage_samples(&self) -> u64 {
        self.stage_samples
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .dropped
    }

    /// Pause or resume admission of new mutations. The WAL checkpointer raises this at the
    /// backpressure high-water mark so writers cannot grow the log faster than a reader-pinned
    /// checkpoint can drain it. In-flight mutations and control messages are unaffected.
    pub fn set_writes_paused(&self, paused: bool) {
        self.writes_paused.send_replace(paused);
    }

    /// Wait until the checkpointer has cleared the high-water pause. A closed watch (writer
    /// shutting down) releases the waiter so `submit` can surface `WriterClosed` naturally.
    async fn wait_for_admission(&self) {
        // Fast path: an ordinary write must not pay for a watch subscription. The sender's current
        // value is a cheap borrow; only a paused writer subscribes to wait for the resume signal.
        if !*self.writes_paused.borrow() {
            return;
        }
        let mut paused = self.writes_paused.subscribe();
        while *paused.borrow() && paused.changed().await.is_ok() {}
    }

    /// Submit a mutation; the returned future resolves only after the batch containing it has
    /// been made durable.
    pub async fn submit(&self, mutation: Mutation) -> Result<MutationOutcome, MetaError> {
        self.submit_shared(Arc::new(mutation)).await
    }

    /// Submit a shared mutation without copying it into the writer queue. The queue and batch
    /// apply hold the same `Arc<Mutation>`; apply consumes it only by reference.
    pub async fn submit_shared(
        &self,
        mutation: Arc<Mutation>,
    ) -> Result<MutationOutcome, MetaError> {
        self.wait_for_admission().await;
        let (ack_tx, ack_rx) = oneshot::channel();
        let start = Instant::now();
        // Reserve before incrementing: a cancelled admission must not strand queue-depth counts.
        let permit = self.tx.reserve().await.map_err(|_| {
            record_stage(&self.stage_samples, "admission", start, false);
            MetaError::WriterClosed
        })?;
        record_stage(&self.stage_samples, "admission", start, true);
        self.queue_depth.fetch_add(1, Ordering::Relaxed);
        permit.send(Job::Write((mutation, ack_tx, Instant::now())));
        ack_rx.await.map_err(|_| MetaError::WriterClosed)?
    }

    /// Probe that the writer thread is alive and draining its queue. Enqueues a control message and
    /// awaits its ack; resolving proves the writer is responsive (the readiness check uses this so
    /// `/readyz` does not report ready while the writer is wedged). Cheap: no database work.
    ///
    /// # Errors
    /// Returns [`MetaError::WriterClosed`] if the writer has shut down.
    pub async fn probe(&self) -> Result<(), MetaError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(Job::Control(Control::Probe(reply_tx)))
            .await
            .map_err(|_| MetaError::WriterClosed)?;
        reply_rx.await.map_err(|_| MetaError::WriterClosed)
    }

    /// Run a truncating WAL checkpoint on the writer thread — the only thread that owns the
    /// write connection — so it is serialized with mutations rather than racing them
    /// (ARCH 8.4/11.2). Resolves with the checkpoint's frame counts.
    pub async fn checkpoint(&self) -> Result<WalCheckpointStats, MetaError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(Job::Control(Control::Checkpoint(reply_tx)))
            .await
            .map_err(|_| MetaError::WriterClosed)?;
        reply_rx.await.map_err(|_| MetaError::WriterClosed)?
    }

    /// Run one final truncating checkpoint and wait until the writer's SQLite connection is closed.
    ///
    /// This consumes the handle and is intended only for an offline owner that has already closed
    /// every read pool and knows no other Writer clone exists.
    pub async fn checkpoint_and_shutdown(self) -> Result<WalCheckpointStats, MetaError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(Job::Control(Control::CheckpointAndShutdown(reply_tx)))
            .await
            .map_err(|_| MetaError::WriterClosed)?;
        reply_rx.await.map_err(|_| MetaError::WriterClosed)?
    }

    /// Run a write closure on the writer thread (the only owner of the write connection),
    /// serialized with mutations. Used by the master-key re-wrap worker (audit #29, sqlite-only).
    ///
    /// # Errors
    /// [`MetaError::WriterClosed`] if the writer has shut down, or whatever the closure returns.
    pub async fn run_exec<F, T>(&self, f: F) -> Result<T, MetaError>
    where
        F: FnOnce(&Connection) -> Result<T, MetaError> + Send + 'static,
        T: Send + 'static,
    {
        let (reply_tx, reply_rx) = oneshot::channel();
        let job: ExecJob = Box::new(move |conn| {
            // The closure owns the reply channel, so `run_exec` can return any `T`. A panic inside
            // `f` is caught in `run_control`; the dropped sender then surfaces as `WriterClosed`.
            let _ = reply_tx.send(f(conn));
        });
        self.tx
            .send(Job::Control(Control::Exec(job)))
            .await
            .map_err(|_| MetaError::WriterClosed)?;
        reply_rx.await.map_err(|_| MetaError::WriterClosed)?
    }
}

/// Lock the commit-sample buffer, recovering the inner guard if a holder panicked. The buffer is
/// only ever held for a brief push/drain with no panic path, so poisoning is not expected — but
/// recovering keeps a stray panic from wedging both the writer's recording and the server's drain.
fn lock_samples(
    samples: &Mutex<VecDeque<CommitSample>>,
) -> std::sync::MutexGuard<'_, VecDeque<CommitSample>> {
    samples.lock().unwrap_or_else(|p| p.into_inner())
}

fn writer_loop(
    conn: Connection,
    mut rx: mpsc::Receiver<Job>,
    linger: Option<Duration>,
    synchronous_full: bool,
    queue_depth: &AtomicUsize,
    commit_samples: &Mutex<VecDeque<CommitSample>>,
    stage_samples: &StageSamples,
) {
    loop {
        // Block for the first job; None means every handle dropped — shut down.
        let Some(first) = rx.blocking_recv() else {
            break;
        };
        let first = match first {
            Job::Control(Control::CheckpointAndShutdown(reply)) => {
                let result = timed_checkpoint(&conn, stage_samples);
                drop(conn);
                let _ = reply.send(result);
                return;
            }
            // A control message that arrives alone is handled directly, with no write batch.
            Job::Control(ctl) => {
                run_control(&conn, ctl, stage_samples);
                continue;
            }
            // This write job is now drained off the inbound queue.
            Job::Write(req) => {
                queue_depth.fetch_sub(1, Ordering::Relaxed);
                req
            }
        };

        let mut batch: Vec<WriteRequest> = Vec::with_capacity(MAX_BATCH);
        batch.push(first);
        // Control messages drained while assembling the batch are deferred until after the
        // commit, preserving submission order and keeping each off the write transaction.
        let mut deferred: Vec<Control> = Vec::new();

        // Opportunistically drain everything already queued.
        drain_available(&mut rx, &mut batch, &mut deferred, queue_depth);

        // Optional linger to enlarge the batch under bursty load.
        if let Some(d) = linger
            && batch.len() < MAX_BATCH
        {
            std::thread::sleep(d);
            drain_available(&mut rx, &mut batch, &mut deferred, queue_depth);
        }

        commit_batch(
            &conn,
            batch,
            commit_samples,
            stage_samples,
            synchronous_full,
        );
        for ctl in deferred {
            match ctl {
                Control::CheckpointAndShutdown(reply) => {
                    let result = timed_checkpoint(&conn, stage_samples);
                    drop(conn);
                    let _ = reply.send(result);
                    return;
                }
                other => run_control(&conn, other, stage_samples),
            }
        }
    }
}

fn drain_available(
    rx: &mut mpsc::Receiver<Job>,
    batch: &mut Vec<WriteRequest>,
    deferred: &mut Vec<Control>,
    queue_depth: &AtomicUsize,
) {
    while batch.len() < MAX_BATCH {
        match rx.try_recv() {
            Ok(Job::Write(req)) => {
                queue_depth.fetch_sub(1, Ordering::Relaxed);
                batch.push(req);
            }
            Ok(Job::Control(ctl)) => deferred.push(ctl),
            Err(_) => break,
        }
    }
}

/// Execute a control message on the writer thread, outside any write transaction.
fn run_control(conn: &Connection, ctl: Control, stage_samples: &StageSamples) {
    match ctl {
        Control::Checkpoint(reply) => {
            let _ = reply.send(timed_checkpoint(conn, stage_samples));
        }
        // Handled directly by `writer_loop`, which must drop the connection before acknowledging.
        Control::CheckpointAndShutdown(_) => unreachable!("shutdown is handled by writer_loop"),
        Control::Probe(reply) => {
            let _ = reply.send(());
        }
        Control::Exec(job) => {
            // Run arbitrary re-wrap closures under a panic guard: a panicking job must not unwind
            // and kill the single writer thread (audit #29). On panic the job's reply sender is
            // dropped, so its caller observes `WriterClosed` while the writer keeps draining.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| job(conn)));
        }
    }
}

fn timed_checkpoint(
    conn: &Connection,
    samples: &StageSamples,
) -> Result<WalCheckpointStats, MetaError> {
    let start = Instant::now();
    let result = run_checkpoint(conn);
    record_stage(samples, "checkpoint", start, result.is_ok());
    result
}

/// Run `PRAGMA wal_checkpoint(TRUNCATE)`, which returns one row of `(busy, log, checkpointed)`.
///
/// This runs on the writer thread, serialized with commit batches (`Control::Checkpoint` in the job
/// loop), so a TRUNCATE that blocks stalls every queued mutation behind it. The writer connection
/// carries a 5s `busy_timeout` (for its `BEGIN IMMEDIATE`s); using that here would freeze every
/// PUT/DELETE/CompleteMPU for up to five seconds while a reader finishes. Returning `busy`
/// immediately is almost as bad under sustained read load: the read pool keeps at least one
/// snapshot active, so every tick loses the race and the WAL only truncates after the workload
/// stops. A short fixed wait is the middle ground — it lets a normal millisecond-scale read finish
/// so the checkpoint can truncate, while bounding the worst-case writer stall.
const CHECKPOINT_BUSY_TIMEOUT: Duration = Duration::from_millis(100);

/// The writer connection's default `busy_timeout` (`SqliteOptions::busy_timeout_ms`), restored
/// after a checkpoint when the previous value cannot be read back. Never fall back to 0: that would
/// silently strip the commit path's busy window for the rest of the process.
const DEFAULT_WRITER_BUSY_TIMEOUT: Duration = Duration::from_millis(5000);

/// The `busy_timeout` to restore after a checkpoint: the value read before it, or the default when
/// the read failed (or reported a negative value).
fn busy_timeout_to_restore(previous_ms: rusqlite::Result<i64>) -> Duration {
    match previous_ms {
        Ok(ms) if ms >= 0 => Duration::from_millis(ms as u64),
        _ => DEFAULT_WRITER_BUSY_TIMEOUT,
    }
}

fn run_checkpoint(conn: &Connection) -> Result<WalCheckpointStats, MetaError> {
    let restore = busy_timeout_to_restore(conn.query_row("PRAGMA busy_timeout", [], |r| r.get(0)));
    let _ = conn.busy_timeout(CHECKPOINT_BUSY_TIMEOUT);
    let stats = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
        Ok(WalCheckpointStats {
            busy: r.get::<_, i64>(0)? != 0,
            log_frames: r.get::<_, i64>(1)?.max(0) as u64,
            checkpointed_frames: r.get::<_, i64>(2)?.max(0) as u64,
        })
    });
    // Restore the connection's busy_timeout regardless of the checkpoint outcome.
    let _ = conn.busy_timeout(restore);
    stats.map_err(engine_err)
}

/// Transaction errors remain ambiguous. Preserve an observed capacity cause even if SQLite
/// automatically rolled back and a later ROLLBACK reports that its savepoint no longer exists.
fn rollback_failure(error: MetaError, rollback: MetaError) -> MetaError {
    if matches!(error, MetaError::OutOfSpace) || matches!(rollback, MetaError::OutOfSpace) {
        MetaError::OutOfSpace
    } else {
        MetaError::Engine(format!("{error}; rollback failed: {rollback}"))
    }
}

/// Apply a batch in one transaction with a savepoint per mutation, commit once, then ack.
fn commit_batch(
    conn: &Connection,
    batch: Vec<WriteRequest>,
    commit_samples: &Mutex<VecDeque<CommitSample>>,
    stage_samples: &StageSamples,
    synchronous_full: bool,
) {
    // The number of mutations coalesced into this batch — the `cairn_writer_batch_size` observation,
    // captured before `batch` is consumed below.
    let batch_size = batch.len();
    for (_, _, enqueued) in &batch {
        record_stage(stage_samples, "queue", *enqueued, true);
    }
    // Keep the archive fence independent of both the configured mode and the
    // recoverable-only allowlist. A mixed receipt batch always requires FULL.
    let archive_fence = batch
        .iter()
        .any(|(mutation, _, _)| matches!(mutation.as_ref(), Mutation::SetArchive(_)));
    let relaxed = !archive_fence
        && (!synchronous_full
            || batch.iter().all(|(mutation, _, _)| {
                matches!(
                    mutation.as_ref(),
                    Mutation::PublishObjectWrite { .. }
                        | Mutation::AbandonObjectWrite { .. }
                        | Mutation::Storage { .. }
                        | Mutation::ClaimStorageCleanup { .. }
                )
            }));
    let configure = conn.execute_batch(if relaxed {
        "PRAGMA synchronous=NORMAL"
    } else {
        "PRAGMA synchronous=FULL"
    });
    let begin_start = Instant::now();
    // Never acknowledge a receipt on the strength of an earlier NORMAL setting if the
    // connection rejected the requested durability barrier.
    let begin = configure.and_then(|()| conn.execute_batch("BEGIN IMMEDIATE"));
    record_stage(stage_samples, "begin", begin_start, begin.is_ok());
    if let Err(e) = begin {
        // Could not even begin; fail the whole batch.
        let error = engine_err(e);
        for (_, ack, _) in batch {
            let _ = ack.send(Err(error.clone()));
        }
        return;
    }

    let apply_start = Instant::now();
    let mut acks: Vec<(Ack, Result<MutationOutcome, MetaError>)> = Vec::with_capacity(batch.len());
    let mut iter = batch.into_iter().enumerate();
    // A savepoint RELEASE/ROLLBACK that itself fails (audit #17) leaves the transaction's
    // per-mutation isolation untrustworthy: a failed ROLLBACK-TO can leave a failed mutation's
    // partial writes live, and committing would persist them. When that happens we record the
    // error and stop processing, so the block below aborts the WHOLE transaction instead of
    // committing suspect state.
    let abort: Option<MetaError> = loop {
        let Some((idx, (mutation, ack, _))) = iter.next() else {
            break None;
        };
        let sp = format!("sp{idx}");
        if let Err(e) = conn.execute_batch(&format!("SAVEPOINT {sp}")) {
            let error = engine_err(e);
            acks.push((ack, Err(error.clone())));
            break Some(error);
        }
        match apply(conn, mutation.as_ref()) {
            Ok(outcome) => {
                if let Err(e) = conn.execute_batch(&format!("RELEASE {sp}")) {
                    let error = engine_err(e);
                    acks.push((ack, Err(error.clone())));
                    break Some(error);
                }
                acks.push((ack, Ok(outcome)));
            }
            Err(e) => {
                // Roll back only this mutation; the rest of the batch is unaffected — unless the
                // rollback itself fails, in which case the whole batch must abort.
                if let Err(re) = conn.execute_batch(&format!("ROLLBACK TO {sp}; RELEASE {sp}")) {
                    let error = rollback_failure(e, engine_err(re));
                    acks.push((ack, Err(error.clone())));
                    break Some(error);
                }
                acks.push((ack, Err(e)));
            }
        }
    };

    record_stage(
        stage_samples,
        "apply",
        apply_start,
        abort.is_none() && acks.iter().all(|(_, r)| r.is_ok()),
    );
    if let Some(error) = abort {
        // Abort the entire transaction and fail every submitter — those already applied and those
        // not yet reached (still in `iter`) — rather than commit a transaction whose savepoint
        // bookkeeping is broken (#17).
        let error = match conn.execute_batch("ROLLBACK") {
            Ok(()) => error,
            Err(rollback) => rollback_failure(error, engine_err(rollback)),
        };
        for (ack, _) in acks {
            let _ = ack.send(Err(error.clone()));
        }
        for (_, (_, ack, _)) in iter {
            let _ = ack.send(Err(error.clone()));
        }
        return;
    }

    // One commit = one durability barrier covering every surviving mutation in the batch. Time only
    // the COMMIT call (including scheduler and I/O waits) for `cairn_writer_commit_seconds`.
    let commit_start = Instant::now();
    let commit = conn.execute_batch("COMMIT");
    let commit_seconds = commit_start.elapsed().as_secs_f64();
    record_stage(stage_samples, "commit", commit_start, commit.is_ok());
    match commit {
        Ok(()) => {
            // Record the sample off the barrier — the COMMIT has already returned — so metrics never
            // sit on the fsync path. Push the newest, evicting the oldest if the ring is full.
            let mut q = lock_samples(commit_samples);
            if q.len() >= MAX_COMMIT_SAMPLES {
                q.pop_front();
            }
            q.push_back(CommitSample {
                batch_size,
                commit_seconds,
            });
            drop(q);
            for (ack, result) in acks {
                let _ = ack.send(result);
            }
        }
        Err(e) => {
            let error = engine_err(e);
            let error = match conn.execute_batch("ROLLBACK") {
                Ok(()) => error,
                Err(rollback) => rollback_failure(error, engine_err(rollback)),
            };
            for (ack, _) in acks {
                let _ = ack.send(Err(error.clone()));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sqlite_full_preserves_capacity_through_automatic_batch_rollback() {
        use cairn_types::bucket::{ConfigAspect, ConfigDoc};

        // Pin this private in-memory database to its existing pages. The oversized document
        // makes SQLite emit real SQLITE_FULL and automatically roll back the whole transaction.
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE bucket_config (bucket_name TEXT, aspect TEXT, doc TEXT,
            PRIMARY KEY(bucket_name,aspect));
            INSERT INTO bucket_config VALUES ('capacity','policy','original');",
        )
        .unwrap();
        let pages: i64 = conn
            .query_row("PRAGMA page_count", [], |row| row.get(0))
            .unwrap();
        conn.execute_batch(&format!("PRAGMA max_page_count={pages}"))
            .unwrap();
        let bucket = cairn_types::BucketName::parse("capacity").unwrap();
        let config = |aspect, doc| Mutation::SetBucketConfig {
            bucket: bucket.clone(),
            aspect,
            doc: Some(ConfigDoc(doc)),
        };
        let mut batch = Vec::new();
        let mut replies = Vec::new();
        for mutation in [
            config(ConfigAspect::Policy, "first".into()),
            config(ConfigAspect::Cors, "x".repeat(256 * 1024)),
            config(ConfigAspect::Lifecycle, "last".into()),
        ] {
            let (ack, reply) = oneshot::channel();
            batch.push((Arc::new(mutation), ack, Instant::now()));
            replies.push(reply);
        }
        let commits = Mutex::new(VecDeque::new());
        let stages = Mutex::new(StageBuffer::default());
        commit_batch(&conn, batch, &commits, &stages, true);
        for reply in replies {
            assert!(matches!(reply.await.unwrap(), Err(MetaError::OutOfSpace)));
        }
        assert!(conn.is_autocommit());
        assert_eq!(
            conn.query_row("SELECT doc FROM bucket_config", [], |row| row
                .get::<_, String>(0))
                .unwrap(),
            "original"
        );
        assert_eq!(
            conn.query_row("SELECT COUNT(*) FROM bucket_config", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            1
        );

        // Failed ROLLBACK-TO after SQLite's automatic rollback must not strand the writer.
        conn.execute_batch("PRAGMA max_page_count=1024").unwrap();
        let (ack, reply) = oneshot::channel();
        commit_batch(
            &conn,
            vec![(
                Arc::new(config(ConfigAspect::Policy, "recovered".into())),
                ack,
                Instant::now(),
            )],
            &commits,
            &stages,
            true,
        );
        assert!(reply.await.unwrap().is_ok());
        assert_eq!(
            conn.query_row("SELECT doc FROM bucket_config", [], |row| row
                .get::<_, String>(0))
                .unwrap(),
            "recovered"
        );
    }

    /// Small opt-in diagnostic; no S3 listener, disk corpus, or sustained workload.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "bounded writer timing comparison; run explicitly with --nocapture"]
    async fn bounded_writer_queue_diagnostic() {
        for delay_ms in [0, 50] {
            let conn = Connection::open_in_memory().unwrap();
            crate::schema::run_migrations(&conn).unwrap();
            let writer = Writer::spawn(conn, None, true);
            let (entered_tx, entered_rx) = oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = writer.clone();
            let blocked = tokio::spawn(async move {
                blocker
                    .run_exec(move |_| {
                        entered_tx.send(()).unwrap();
                        release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                        std::thread::sleep(Duration::from_millis(delay_ms));
                        Ok(())
                    })
                    .await
                    .unwrap();
            });
            entered_rx.await.unwrap();
            let started = Instant::now();
            let mut jobs = tokio::task::JoinSet::new();
            for worker in 0..16 {
                let writer = writer.clone();
                jobs.spawn(async move {
                    for iteration in 0..32 {
                        let name =
                            cairn_types::BucketName::parse(&format!("bench-{worker}-{iteration}"))
                                .unwrap();
                        writer
                            .submit(Mutation::CreateBucket(Box::new(
                                cairn_types::bucket::Bucket {
                                    name: name.clone(),
                                    owner_id: cairn_types::UserId("owner".to_owned()),
                                    created_at: cairn_types::Timestamp(1),
                                    incarnation_id: cairn_types::BucketIncarnationId::generate(),
                                    versioning: cairn_types::bucket::VersioningState::Enabled,
                                    ownership_mode: cairn_types::OwnershipMode::BucketOwnerEnforced,
                                    region: "us-east-1".to_owned(),
                                    compression: None,
                                },
                            )))
                            .await
                            .unwrap();
                        writer.submit(Mutation::DeleteBucket(name)).await.unwrap();
                    }
                });
            }
            tokio::time::timeout(Duration::from_secs(5), async {
                while writer.queue_depth() < 16 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            release_tx.send(()).unwrap();
            blocked.await.unwrap();
            while let Some(result) = jobs.join_next().await {
                result.unwrap();
            }
            let wall = started.elapsed();
            let samples = writer.drain_stage_samples();
            let mut queue: Vec<_> = samples
                .iter()
                .filter(|s| s.stage == "queue")
                .map(|s| s.seconds)
                .collect();
            queue.sort_by(f64::total_cmp);
            let max_commit = samples
                .iter()
                .filter(|s| s.stage == "commit")
                .map(|s| s.seconds)
                .fold(0.0, f64::max);
            assert_eq!(queue.len(), 1024);
            assert!(samples.iter().all(|s| s.success));
            assert_eq!(writer.dropped_stage_samples(), 0);
            if delay_ms > 0 {
                assert!(queue[1023] >= 0.050);
            }
            eprintln!(
                "writer diagnostic: delay_ms={delay_ms} mutations=1024 workers=16 wall_ms={:.3} queue_median_ms={:.3} queue_max_ms={:.3} commit_max_ms={:.3}",
                wall.as_secs_f64() * 1000.0,
                queue[512] * 1000.0,
                queue[1023] * 1000.0,
                max_commit * 1000.0
            );
            writer.checkpoint_and_shutdown().await.unwrap();
        }
    }

    #[test]
    fn slow_stage_warnings_survive_sampling_without_flooding_recovery() {
        let mut buffer = StageBuffer::default();
        let now = Instant::now();
        let queue = stage_index("queue");
        assert!(!buffer.should_warn(queue, 0.5, now));
        assert!(buffer.should_warn(queue, 5.0, now));
        for _ in 0..4096 {
            assert!(!buffer.should_warn(queue, 5.0, now + Duration::from_millis(999)));
        }
        // Another stage is independent; draining samples must not reset the warning budget.
        assert!(buffer.should_warn(stage_index("admission"), 5.0, now));
        buffer.rings.iter_mut().for_each(VecDeque::clear);
        assert!(!buffer.should_warn(queue, 5.0, now + Duration::from_millis(999)));
        assert!(buffer.should_warn(queue, 1.0, now + Duration::from_secs(1)));
    }

    #[tokio::test]
    async fn cancelled_admission_does_not_inflate_queue_depth() {
        let (tx, _rx) = mpsc::channel(1);
        let (writes_paused, _) = tokio::sync::watch::channel(false);
        let writer = Writer {
            tx,
            queue_depth: Arc::new(AtomicUsize::new(0)),
            commit_samples: Arc::new(Mutex::new(VecDeque::new())),
            stage_samples: Arc::new(Mutex::new(StageBuffer::default())),
            writes_paused,
        };
        let (reply, _) = oneshot::channel();
        writer
            .tx
            .send(Job::Control(Control::Probe(reply)))
            .await
            .unwrap();
        let mutation = Mutation::DeleteBucket(cairn_types::BucketName::parse("absent").unwrap());
        assert!(
            tokio::time::timeout(Duration::from_millis(10), writer.submit(mutation))
                .await
                .is_err()
        );
        assert_eq!(writer.queue_depth(), 0);
        assert!(writer.drain_stage_samples().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn paused_writer_holds_new_submissions_until_resumed() {
        let conn = Connection::open_in_memory().unwrap();
        crate::schema::run_migrations(&conn).unwrap();
        let writer = Writer::spawn(conn, None, true);
        writer.set_writes_paused(true);

        let mutation = Mutation::DeleteBucket(cairn_types::BucketName::parse("absent").unwrap());
        let mut blocked = tokio::spawn({
            let writer = writer.clone();
            async move { writer.submit(mutation).await }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut blocked)
                .await
                .is_err(),
            "a paused writer must not admit a new mutation"
        );

        writer.set_writes_paused(false);
        let result = tokio::time::timeout(Duration::from_secs(2), blocked)
            .await
            .expect("resuming admission releases the waiter")
            .expect("join the submit task");
        assert!(
            result.is_ok(),
            "the released mutation must complete: {result:?}"
        );
        writer.checkpoint_and_shutdown().await.unwrap();
    }

    #[test]
    fn stage_samples_remain_bounded_without_evicting_other_stages() {
        let samples = Mutex::new(StageBuffer::default());
        record_stage(&samples, "checkpoint", Instant::now(), false);
        for _ in 0..MAX_STAGE_SAMPLES + 100 {
            record_stage(&samples, "queue", Instant::now(), true);
        }
        let q = samples.lock().unwrap();
        assert_eq!(q.rings[stage_index("queue")].len(), MAX_STAGE_SAMPLES);
        assert_eq!(q.rings[stage_index("checkpoint")].len(), 1);
        assert!(!q.rings[stage_index("checkpoint")][0].success);
        assert_eq!(q.dropped, 100);
        assert!(q.rings.iter().map(VecDeque::len).sum::<usize>() <= 6 * MAX_STAGE_SAMPLES);
    }

    #[tokio::test]
    async fn synchronous_normal_mode_applies_to_non_relaxed_batches() {
        let conn = Connection::open_in_memory().unwrap();
        crate::schema::run_migrations(&conn).unwrap();
        let stages = Mutex::new(StageBuffer::default());
        let commits = Mutex::new(VecDeque::new());
        let delete = || Mutation::DeleteBucket(cairn_types::BucketName::parse("absent").unwrap());

        let (ack, result) = oneshot::channel();
        commit_batch(
            &conn,
            vec![(Arc::new(delete()), ack, Instant::now())],
            &commits,
            &stages,
            false,
        );
        let _ = result.await;
        assert_eq!(
            conn.query_row("PRAGMA synchronous", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            1,
            "CAIRN_META_SYNCHRONOUS=normal must use NORMAL even for a non-relaxed batch"
        );

        let (ack, result) = oneshot::channel();
        commit_batch(
            &conn,
            vec![(Arc::new(delete()), ack, Instant::now())],
            &commits,
            &stages,
            true,
        );
        let _ = result.await;
        assert_eq!(
            conn.query_row("PRAGMA synchronous", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            2,
            "the default full mode keeps the full barrier for a non-relaxed batch"
        );
    }

    #[tokio::test]
    async fn archive_receipt_forces_full_for_the_whole_batch_in_either_mode() {
        use cairn_types::archive::ArchiveUpdate;

        let conn = Connection::open_in_memory().unwrap();
        crate::schema::run_migrations(&conn).unwrap();
        let stages = Mutex::new(StageBuffer::default());
        let commits = Mutex::new(VecDeque::new());
        let cleanup = Arc::new(Mutation::ClaimStorageCleanup {
            generation: cairn_types::storage::StorageToken::generate(),
            limit: 1,
            now: cairn_types::Timestamp::EPOCH,
            lease_secs: 60,
        });
        // The barrier is chosen before applying any savepoint, even if a stale
        // or malformed receipt is rejected. Its batch-mates must still commit.
        let receipt = Arc::new(Mutation::SetArchive(Box::new(ArchiveUpdate {
            bucket: cairn_types::BucketName::parse("absent").unwrap(),
            incarnation: cairn_types::BucketIncarnationId::from_string("a".repeat(32)),
            key: cairn_types::ObjectKey::parse("key").unwrap(),
            version_id: cairn_types::VersionId::from_string("v1".to_owned()),
            row_id: "missing".to_owned(),
            expected: None,
            next: String::new(),
            lifecycle: None,
            reclaim_at: None,
        })));
        for full in [true, false] {
            for include_receipt in [false, true, false] {
                let (ack, result) = oneshot::channel();
                let mut batch = vec![(cleanup.clone(), ack, Instant::now())];
                let (archive_ack, archive_result) = oneshot::channel();
                if include_receipt {
                    batch.push((receipt.clone(), archive_ack, Instant::now()));
                }
                commit_batch(&conn, batch, &commits, &stages, full);
                result.await.unwrap().unwrap();
                if include_receipt {
                    assert!(archive_result.await.unwrap().is_err());
                }
                let level: i64 = conn
                    .query_row("PRAGMA synchronous", [], |row| row.get(0))
                    .unwrap();
                assert_eq!(level, if include_receipt { 2 } else { 1 });
            }
        }
    }

    #[tokio::test]
    async fn queued_delay_is_separate_from_transaction_stages_and_failed_mutations() {
        let conn = Connection::open_in_memory().unwrap();
        crate::schema::run_migrations(&conn).unwrap();
        conn.execute_batch("INSERT INTO multipart_uploads
            (id,bucket_name,key,owner_id,initiated_by,created_at,updated_at,status,content_type,user_metadata)
            VALUES ('pending','absent','key','owner','owner',0,0,'active','text/plain','[]');").unwrap();
        let stages = Mutex::new(StageBuffer::default());
        let commits = Mutex::new(VecDeque::new());
        let (ack, result) = oneshot::channel();
        let queued = Instant::now() - Duration::from_millis(20);
        commit_batch(
            &conn,
            vec![(
                Arc::new(Mutation::DeleteBucket(
                    cairn_types::BucketName::parse("absent").unwrap(),
                )),
                ack,
                queued,
            )],
            &commits,
            &stages,
            true,
        );
        assert!(result.await.unwrap().is_err());
        let guard = stages.lock().unwrap();
        let q: Vec<_> = guard.rings.iter().flatten().collect();
        assert_eq!(
            q.iter().map(|s| s.stage).collect::<Vec<_>>(),
            vec!["queue", "begin", "apply", "commit"]
        );
        assert!(q[0].seconds >= 0.020);
        assert!(q[1].success);
        assert!(!q[2].success);
        assert!(
            q[3].success,
            "savepoint failure must not prevent batch commit"
        );
    }

    #[test]
    fn checkpoint_reports_frames_and_busy_state() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("ckpt.sqlite");

        // A WAL writer connection that accumulates frames without auto-truncating.
        let writer = Connection::open(&db).unwrap();
        writer
            .execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;")
            .unwrap();
        writer
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB);")
            .unwrap();
        for i in 0..200 {
            writer
                .execute("INSERT INTO t (id, v) VALUES (?1, zeroblob(4096))", [i])
                .unwrap();
        }

        // A second connection pins the WAL with an open read snapshot, so the WAL still holds
        // its frames and a TRUNCATE checkpoint reports itself busy rather than fully truncating.
        let reader = Connection::open(&db).unwrap();
        reader
            .execute_batch("BEGIN; SELECT COUNT(*) FROM t;")
            .unwrap();

        let pinned = run_checkpoint(&writer).unwrap();
        assert!(pinned.log_frames > 0, "WAL should hold frames: {pinned:?}");
        assert!(
            pinned.busy,
            "an open reader blocks the truncate: {pinned:?}"
        );

        // Release the reader; now the truncate can complete cleanly and report its frames.
        reader.execute_batch("COMMIT").unwrap();
        let clean = run_checkpoint(&writer).unwrap();
        assert!(!clean.busy, "no reader: truncate is uncontended: {clean:?}");
        assert!(
            clean.checkpointed_frames <= clean.log_frames,
            "checkpointed cannot exceed total frames: {clean:?}"
        );
    }

    /// A contended TRUNCATE on a connection with the production 5s `busy_timeout` must NOT busy-wait
    /// it out — it runs on the writer thread, so a stall freezes every queued mutation. `run_checkpoint`
    /// drops the busy handler for the checkpoint, so a pinned reader yields `busy` promptly instead of
    /// after ~5s. Without that fix this test would sit for the full timeout before returning.
    #[test]
    fn contended_truncate_does_not_busy_wait_the_writer() {
        use std::time::Instant;

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("ckpt-timeout.sqlite");

        // A writer connection configured like production: WAL + a 5s busy_timeout.
        let writer = Connection::open(&db).unwrap();
        writer.busy_timeout(Duration::from_millis(5000)).unwrap();
        writer
            .execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;")
            .unwrap();
        writer
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB);")
            .unwrap();
        for i in 0..200 {
            writer
                .execute("INSERT INTO t (id, v) VALUES (?1, zeroblob(4096))", [i])
                .unwrap();
        }

        // Pin the WAL with an open read snapshot so the TRUNCATE is contended.
        let reader = Connection::open(&db).unwrap();
        reader
            .execute_batch("BEGIN; SELECT COUNT(*) FROM t;")
            .unwrap();

        let start = Instant::now();
        let pinned = run_checkpoint(&writer).unwrap();
        let elapsed = start.elapsed();

        assert!(pinned.busy, "a pinned reader must report busy: {pinned:?}");
        // Old behaviour busy-waits ~5s; the fix waits only the bounded 100ms grace for a reader.
        assert!(
            elapsed < Duration::from_secs(2),
            "contended TRUNCATE must not busy-wait the writer (took {elapsed:?})"
        );
        assert!(
            elapsed >= Duration::from_millis(80),
            "the checkpoint must give a reader the bounded grace period (took {elapsed:?})"
        );
        // The connection's busy_timeout is restored, so commits still get their 5s window.
        let restored: i64 = writer
            .query_row("PRAGMA busy_timeout", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            restored, 5000,
            "busy_timeout must be restored after a checkpoint"
        );
    }

    /// An unreadable previous `busy_timeout` must restore the configured default, never zero.
    #[test]
    fn busy_timeout_restore_never_falls_back_to_zero() {
        assert_eq!(
            busy_timeout_to_restore(Ok(1234)),
            Duration::from_millis(1234)
        );
        assert_eq!(busy_timeout_to_restore(Ok(0)), Duration::ZERO);
        assert_eq!(
            busy_timeout_to_restore(Err(rusqlite::Error::QueryReturnedNoRows)),
            DEFAULT_WRITER_BUSY_TIMEOUT
        );
        assert_eq!(busy_timeout_to_restore(Ok(-1)), DEFAULT_WRITER_BUSY_TIMEOUT);
        assert_eq!(DEFAULT_WRITER_BUSY_TIMEOUT, Duration::from_millis(5000));
    }
}
