//! Background subsystems (ARCH 6.4): the multipart-upload sweeper, the lifecycle scanner, the
//! WAL checkpointer, and the store-metrics refresher. Each runs on a configurable interval
//! against the shared engine stack. Replication workers are wired once a remote sink is
//! configured.

use crate::config::{Config, ReplicationTarget};
use crate::stack::AppStack;
use cairn_crypto::SystemClock;
use cairn_lifecycle::{BucketLifecycle, LifecycleScanner};
use cairn_replication::{BucketRoutedSink, HttpS3Sink, SinkRouter};
use cairn_types::bucket::{ConfigAspect, ObjectTtlConfig};
use cairn_types::error::{MetaError, ReplicationError};
use cairn_types::id::{BucketName, ObjectKey, VersionId};
use cairn_types::meta::{MultipartTerminalOutcome, Mutation, MutationOutcome};
use cairn_types::replication::ReplicatedObject;
use cairn_types::traits::Clock;
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// Maximum batches one event-driven drain may claim before yielding to its heartbeat. Shutdown is
/// checked between every batch, so a signalled worker never starts another claim pass.
const MAX_DRAIN_PASSES: u32 = 50;
const MULTIPART_SWEEP_PAGE: u32 = 1_000;
const MULTIPART_SWEEP_MAX_ITEMS: usize = 10_000;
const MULTIPART_SWEEP_MAX_DURATION: Duration = Duration::from_secs(30);
const STORAGE_CLEANUP_IDLE_INTERVAL: Duration = Duration::from_secs(1);

struct ManagedTask {
    name: String,
    handle: JoinHandle<()>,
}

#[derive(Default, Debug, PartialEq, Eq)]
struct TaskShutdownReport {
    completed: usize,
    cancelled: usize,
    failed: usize,
}

#[derive(Default)]
struct TaskSet {
    tasks: Vec<ManagedTask>,
}

impl Drop for TaskSet {
    fn drop(&mut self) {
        // `JoinHandle` detaches when merely dropped. Abort first so cancellation of the outer
        // server future cannot accidentally orphan a worker outside the retained supervisor.
        for task in &self.tasks {
            task.handle.abort();
        }
    }
}

impl TaskSet {
    fn spawn(&mut self, name: impl Into<String>, task: impl Future<Output = ()> + Send + 'static) {
        self.tasks.push(ManagedTask {
            name: name.into(),
            handle: tokio::spawn(task),
        });
    }

    /// Join every cooperative worker until one shared deadline, then abort and join whatever
    /// remains. Tasks run concurrently while this method awaits them; sequentially observing their
    /// handles does not serialize their work.
    async fn join_or_abort(&mut self, grace: Duration) -> TaskShutdownReport {
        let deadline = tokio::time::Instant::now() + grace;
        let mut report = TaskShutdownReport::default();
        let mut joined = 0usize;

        while joined < self.tasks.len() {
            let task = &mut self.tasks[joined];
            match tokio::time::timeout_at(deadline, &mut task.handle).await {
                Ok(Ok(())) => report.completed += 1,
                Ok(Err(error)) => {
                    report.failed += 1;
                    tracing::warn!(
                        task = %task.name,
                        error = if error.is_cancelled() { "task_cancelled" } else { "task_panicked" },
                        "background task exited unexpectedly during shutdown"
                    );
                }
                Err(_) => break,
            }
            joined += 1;
        }

        let remaining = self.tasks.split_off(joined);
        self.tasks.clear();
        for task in remaining {
            let was_running = !task.handle.is_finished();
            if was_running {
                task.handle.abort();
            }
            match task.handle.await {
                Ok(()) => report.completed += 1,
                Err(error) if error.is_cancelled() => {
                    report.cancelled += 1;
                    tracing::warn!(
                        task = %task.name,
                        "background task exceeded the shutdown deadline and was cancelled"
                    );
                }
                Err(_) => {
                    report.failed += 1;
                    tracing::warn!(
                        task = %task.name,
                        error = "task_panicked",
                        "background task exited unexpectedly during shutdown"
                    );
                }
            }
        }
        report
    }
}

impl TaskShutdownReport {
    fn merge(&mut self, other: Self) {
        self.completed += other.completed;
        self.cancelled += other.cancelled;
        self.failed += other.failed;
    }

    fn is_complete(&self) -> bool {
        self.cancelled == 0 && self.failed == 0
    }
}

/// Outcome of the ordered final durability tail.
///
/// A report is complete only when every enabled flush/checkpoint finished successfully. Keeping
/// this explicit prevents the process-level shutdown log from claiming success after a best-effort
/// error or deadline cancellation.
#[derive(Default, Debug, PartialEq, Eq)]
pub(crate) struct FinalizeReport {
    request_metric_flushes: usize,
    request_metric_failures: usize,
    seal_counter_flushes: usize,
    seal_counter_failures: usize,
    checkpoints: usize,
    checkpoint_busy: usize,
    checkpoint_failures: usize,
    timed_out: bool,
}

impl FinalizeReport {
    pub(crate) fn is_complete(&self) -> bool {
        !self.timed_out
            && self.request_metric_failures == 0
            && self.seal_counter_failures == 0
            && self.checkpoint_busy == 0
            && self.checkpoint_failures == 0
    }

    pub(crate) fn log_outcome(&self) {
        if self.is_complete() {
            tracing::info!(
                request_metric_flushes = self.request_metric_flushes,
                seal_counter_flushes = self.seal_counter_flushes,
                checkpoints = self.checkpoints,
                "final metrics/counter flush and SQLite checkpoints complete"
            );
        } else {
            tracing::error!(
                timed_out = self.timed_out,
                request_metric_failures = self.request_metric_failures,
                seal_counter_failures = self.seal_counter_failures,
                checkpoint_busy = self.checkpoint_busy,
                checkpoint_failures = self.checkpoint_failures,
                "final shutdown durability work incomplete"
            );
        }
    }
}

/// Retained ownership of every task spawned by [`spawn`].
///
/// On shutdown, workers first observe the shared signal and stop starting new passes. The
/// supervisor then joins them under one deadline, cancels any overrun, and only after no worker can
/// race a final drain does it flush in-memory metrics, persist master-key counters, and checkpoint
/// every concrete SQLite shard.
pub(crate) struct BackgroundTasks {
    tasks: TaskSet,
    /// Workers that must remain alive until every accepted HTTP request has been joined or
    /// cancelled. In particular, a timed-out CompleteMultipart future enqueues its claim release
    /// from `Drop`, which can happen at the very end of the HTTP drain.
    request_tail_tasks: TaskSet,
    stack: Arc<AppStack>,
    request_metrics_retention_secs: Option<i64>,
}

/// A stopped worker set that still owns the resources needed by the ordered final durability tail.
pub(crate) struct StoppedBackgroundTasks {
    worker_report: TaskShutdownReport,
    request_tail_tasks: TaskSet,
    stack: Arc<AppStack>,
    request_metrics_retention_secs: Option<i64>,
}

/// The complete background-side shutdown result: cooperative worker drain plus final persistence.
pub(crate) struct BackgroundShutdownReport {
    worker_report: TaskShutdownReport,
    finalization: FinalizeReport,
}

impl BackgroundShutdownReport {
    pub(crate) fn is_complete(&self) -> bool {
        self.worker_report.is_complete() && self.finalization.is_complete()
    }
}

impl BackgroundTasks {
    fn new(stack: Arc<AppStack>, request_metrics_retention_secs: Option<i64>) -> Self {
        Self {
            tasks: TaskSet::default(),
            request_tail_tasks: TaskSet::default(),
            stack,
            request_metrics_retention_secs,
        }
    }

    fn spawn(&mut self, name: impl Into<String>, task: impl Future<Output = ()> + Send + 'static) {
        self.tasks.spawn(name, task);
    }

    fn spawn_request_tail(
        &mut self,
        name: impl Into<String>,
        task: impl Future<Output = ()> + Send + 'static,
    ) {
        self.request_tail_tasks.spawn(name, task);
    }

    /// Stop and join/cancel workers, retaining the durability resources needed for the final flush.
    pub(crate) async fn stop(mut self, worker_grace: Duration) -> StoppedBackgroundTasks {
        let report = self.tasks.join_or_abort(worker_grace).await;
        if report.is_complete() {
            tracing::info!(
                completed = report.completed,
                "background workers stopped cooperatively"
            );
        } else {
            tracing::error!(
                completed = report.completed,
                cancelled = report.cancelled,
                failed = report.failed,
                "background worker shutdown incomplete"
            );
        }
        StoppedBackgroundTasks {
            worker_report: report,
            request_tail_tasks: self.request_tail_tasks,
            stack: self.stack,
            request_metrics_retention_secs: self.request_metrics_retention_secs,
        }
    }
}

impl StoppedBackgroundTasks {
    /// Run only after both ordinary background workers and in-flight HTTP requests have drained.
    /// First join the request-tail workers that consume cancellation callbacks, then run the final
    /// persistence tail. This order ensures neither multipart ownership nor request metrics can
    /// change after their final drains.
    pub(crate) async fn finalize(
        mut self,
        request_tail_grace: Duration,
        final_flush_grace: Duration,
    ) -> BackgroundShutdownReport {
        let mut tail_report = self
            .request_tail_tasks
            .join_or_abort(request_tail_grace)
            .await;
        if !self.stack.multipart_claim_recovery.is_complete() {
            tail_report.failed += 1;
        }
        if tail_report.is_complete() {
            tracing::info!(
                completed = tail_report.completed,
                "request-tail workers drained cooperatively"
            );
        } else {
            tracing::error!(
                completed = tail_report.completed,
                cancelled = tail_report.cancelled,
                failed = tail_report.failed,
                "request-tail worker shutdown incomplete"
            );
        }
        self.worker_report.merge(tail_report);
        let finalization = match tokio::time::timeout(final_flush_grace, async {
            // RUN-07: join the detached overlay fold task after draining acknowledged writes,
            // before the final checkpoint can observe a stale index.
            let mut overlay_failed = false;
            if let Some(overlay) = self.stack.overlay.as_ref()
                && let Err(error) = overlay.shutdown().await
            {
                overlay_failed = true;
                tracing::error!(
                    error = metadata_error_code(&error),
                    "Object index fold did not finish during shutdown"
                );
            }
            let report = finalize_shutdown(&self.stack, self.request_metrics_retention_secs).await;
            (overlay_failed, report)
        })
        .await
        {
            Ok((overlay_failed, report)) => {
                if overlay_failed {
                    self.worker_report.failed += 1;
                }
                report
            }
            Err(_) => {
                tracing::error!(
                    timeout_seconds = final_flush_grace.as_secs(),
                    "final overlay join, metrics/counter flush and WAL checkpoint exceeded the shutdown deadline"
                );
                FinalizeReport {
                    timed_out: true,
                    ..FinalizeReport::default()
                }
            }
        };
        finalization.log_outcome();
        BackgroundShutdownReport {
            worker_report: self.worker_report,
            finalization,
        }
    }
}

/// Spawn the background tasks, reading their intervals and the multipart lifetime from the
/// configured 28.2 knobs. Every handle is retained in the returned supervisor. `shutdown` is the
/// server's graceful-shutdown signal; workers check it before starting another pass or claim batch.
/// A pass that cannot finish within the server's bounded grace is cancelled, leaving its durable
/// lease/cursor for startup recovery.
pub(crate) fn spawn(
    stack: Arc<AppStack>,
    cfg: &Config,
    metrics: metrics_exporter_prometheus::PrometheusHandle,
    shutdown: watch::Receiver<bool>,
) -> BackgroundTasks {
    let sweep_interval = Duration::from_secs(cfg.multipart_sweep_interval_secs);
    #[allow(clippy::cast_possible_wrap)]
    let multipart_lifetime_secs = cfg.multipart_upload_lifetime_secs as i64;
    let lifecycle_interval = Duration::from_secs(cfg.lifecycle_interval_secs);
    let checkpoint_interval = Duration::from_secs(cfg.wal_checkpoint_interval_secs);
    #[allow(clippy::cast_possible_wrap)]
    let request_metrics_retention_secs = cfg
        .request_metrics_enabled
        .then_some((cfg.request_metrics_retention_days as i64) * 86_400);
    let mut tasks = BackgroundTasks::new(stack.clone(), request_metrics_retention_secs);

    // Unlike periodic workers, storage-commit recovery remains alive through the HTTP drain:
    // cancelling CompleteMultipart, PUT, or Copy at the request-timeout or shutdown deadline drops
    // its protocol guard and synchronously queues exact recovery at that moment. After both accept
    // loops and ordinary workers (including direct S3 import producers) have joined/cancelled,
    // `server::serve` sends the FIFO drain sentinel. This retained worker is then joined before
    // the final metrics/counter/WAL tail.
    tasks.spawn_request_tail(
        "storage commit cancellation recovery",
        stack
            .multipart_claim_recovery
            .worker(stack.meta.clone(), stack.blob.clone()),
    );

    tasks.spawn(
        "multipart sweeper",
        sweeper_loop(
            stack.clone(),
            sweep_interval,
            multipart_lifetime_secs,
            shutdown.clone(),
        ),
    );
    tasks.spawn(
        "lifecycle scanner",
        lifecycle_loop(stack.clone(), lifecycle_interval, shutdown.clone()),
    );
    tasks.spawn(
        "object TTL scanner",
        ttl_loop(
            stack.clone(),
            Duration::from_secs(cfg.object_ttl_interval_secs),
            shutdown.clone(),
        ),
    );
    // Single-worker invariant (NV-02): this is the ONLY webhook delivery loop/claim site. The
    // webhook-outbox claim lease carries no owner token or fencing generation, and done/failed are
    // keyed only by entry id. Do not spawn a second loop, process, or concurrent claimer against
    // the same metadata store until claim-token fencing is implemented.
    tasks.spawn(
        "webhook delivery",
        webhook_loop(
            stack.clone(),
            Duration::from_secs(cfg.webhook_interval_secs),
            shutdown.clone(),
        ),
    );
    // The S3-import worker: claims pending import jobs and runs them into this node.
    tasks.spawn(
        "S3 import worker",
        crate::import_run::import_loop(
            stack.clone(),
            crate::import_run::ImportLoopConfig {
                poll_interval_secs: cfg.import_poll_interval_secs,
                retention_secs: cfg.import_retention_secs,
                default_workers: cfg.import_default_workers,
                max_workers: cfg.import_max_workers,
                global_max_inflight: cfg.import_global_max_inflight,
                timeouts: cfg.import_timeouts(),
                root_access_key: cfg.root_access_key.clone(),
            },
            stack.import_notify.clone(),
            shutdown.clone(),
        ),
    );
    // The integrity scrub is opt-in (I/O-heavy): only spawned when an interval is configured.
    if cfg.scrub_interval_secs > 0 {
        tasks.spawn(
            "integrity scrub",
            scrub_loop(
                stack.clone(),
                Duration::from_secs(cfg.scrub_interval_secs),
                cfg.scrub_bytes_per_sec,
                shutdown.clone(),
            ),
        );
    }
    // The release update check (ARCH 28): opt-out, best-effort. Dials the configured feed through the
    // SSRF guard on a slow cadence and publishes the result for `GET /system`. Never spawned when off.
    if cfg.update_check_enabled {
        tasks.spawn(
            "release update check",
            update_check_loop(
                stack.clone(),
                cfg.update_check_url.clone(),
                Duration::from_secs(cfg.update_check_interval_secs),
                cfg.allow_internal_endpoints,
                shutdown.clone(),
            ),
        );
    }
    // The WAL checkpointer drives inherent methods on the concrete `SqliteMetadataStore`, so it
    // runs only for the `sqlite` backend (where `stack.store` holds one handle per shard). The
    // libSQL and Turso engines self-manage their WAL, so the loop is not spawned for them.
    if !stack.store.is_empty() {
        tasks.spawn(
            "WAL checkpointer",
            checkpoint_loop(
                stack.clone(),
                checkpoint_interval,
                cfg.wal_checkpoint_size_bytes,
                cfg.wal_backpressure_bytes,
                shutdown.clone(),
            ),
        );
        // Master-key re-wrap + seal-count flush (audit #29, Phase D/E), one per sqlite shard,
        // sharing the one master-key ring. Disabled when the interval is 0.
        for (shard, store) in stack.store.iter().enumerate() {
            if cfg.key_rewrap_interval_secs > 0 {
                tasks.spawn(
                    format!("master-key re-wrap shard {shard}"),
                    crate::key_rewrap::rewrap_loop(
                        store.clone(),
                        stack.crypto.clone(),
                        stack.meta_cache.clone(),
                        cfg.key_rewrap_interval_secs,
                        shutdown.clone(),
                    ),
                );
            }
            if cfg.key_counter_sync_secs > 0 {
                tasks.spawn(
                    format!("master-key counter sync shard {shard}"),
                    crate::key_rewrap::counter_sync_loop(
                        store.clone(),
                        stack.crypto.clone(),
                        cfg.key_counter_sync_secs,
                        shutdown.clone(),
                    ),
                );
            }
        }
    } else {
        tracing::info!(
            "no external WAL checkpointer: libSQL uses SQLite's built-in autocheckpoint; Turso self-manages its WAL"
        );
    }

    // Replication worker POOL. Three shapes, chosen by configuration:
    //
    //  * MULTI-TARGET — `CAIRN_REPLICATION_TARGETS` names a set of destinations, each shipped
    //    through its own sink; the single-target `CAIRN_REPLICATION_*` keys, if present, build a
    //    default sink for any source bucket matching no named target.
    //  * SINGLE-TARGET — the original node->node path: one endpoint + credentials, per-source
    //    destination bucket resolved each drain from each bucket's rule.
    //  * PER-BUCKET STORED TARGETS (default) — no env sink; destinations come from each bucket's
    //    sealed `ConfigAspect::ReplicationTargets`, discovered fresh each drain.
    //
    // `replication_worker_concurrency` tasks run the chosen shape concurrently; per-key, per-target
    // ordering is preserved by the durable claim lease + predecessor check regardless of pool size.
    // Each worker is event-driven (a write-path pulse on `stack.replication_notify`) with the
    // interval as a safety-net heartbeat, and stops on the shutdown signal. Outbox entries accumulate
    // (never silently dropped) until a sink is configured (ARCH 20).
    let interval = Duration::from_secs(cfg.replication_interval_secs);
    let opts = cairn_replication::ReplicationOpts {
        batch_size: cfg.replication_batch_size,
        max_attempts: cfg.replication_max_attempts,
        base_backoff_secs: cfg.replication_base_backoff_secs,
        max_backoff_secs: cfg.replication_max_backoff_secs,
    };
    // Exactly one process-wide weighted byte budget is created here and cloned through every
    // worker and sink shape below. Worker count, destination fan-out, and per-drain sink rebuilds
    // therefore cannot multiply the configured replication memory allowance.
    let sink_runtime = cfg.replication_sink_runtime();
    let concurrency = cfg.replication_worker_concurrency.max(1);
    let targets = cfg.parse_replication_targets().unwrap_or_default();
    let single_cfg = single_target_sink_cfg(cfg);
    let shape = if !targets.is_empty() {
        "multi-target"
    } else if single_cfg.is_some() {
        "single-target"
    } else {
        "per-bucket stored targets"
    };
    for _ in 0..concurrency {
        let notify = stack.replication_notify.clone();
        let sd = shutdown.clone();
        let worker = ReplicationWorkerRuntime {
            interval,
            notify,
            shutdown: sd,
            opts,
            sink_runtime: sink_runtime.clone(),
        };
        if !targets.is_empty() {
            tasks.spawn(
                "replication worker",
                multi_target_replication_loop(
                    stack.clone(),
                    targets.clone(),
                    single_cfg.clone(),
                    worker,
                ),
            );
        } else if let Some(sink_cfg) = single_cfg.clone() {
            tasks.spawn(
                "replication worker",
                replication_loop(stack.clone(), sink_cfg, worker),
            );
        } else {
            tasks.spawn(
                "replication worker",
                multi_target_replication_loop(stack.clone(), Vec::new(), None, worker),
            );
        }
    }
    tracing::info!(
        workers = concurrency,
        shape,
        "replication worker pool enabled"
    );
    // Reclaim terminal outbox rows so the table stays a bounded work queue (ARCH 20.3): completed
    // rows carry no further information and would otherwise accumulate one-per-replicated-object
    // forever, and genuinely-stale failures are auto-cleared.
    tasks.spawn(
        "replication outbox pruner",
        replication_prune_loop(
            stack.clone(),
            cfg.replication_retention_secs,
            shutdown.clone(),
        ),
    );
    // Reclaim terminally-failed webhook-outbox rows so a dead/misconfigured sink can't bloat the
    // metadata DB without bound (audit 2026-07; ARCH 20.3 bounded-work-queue contract).
    tasks.spawn(
        "webhook outbox pruner",
        events_outbox_prune_loop(
            stack.clone(),
            cfg.events_outbox_retention_secs,
            shutdown.clone(),
        ),
    );
    // Request-metrics flush loop (ARCH 26.5). Gated on the subsystem being enabled: when off, the
    // hot path accumulates nothing and there is nothing to flush. Otherwise it periodically drains
    // the in-process aggregator into a batched upsert and prunes rows past the retention horizon.
    if cfg.request_metrics_enabled {
        metrics::counter!("cairn_request_metrics_flush_failures_total").absolute(0);
        let flush_interval = Duration::from_secs(cfg.request_metrics_flush_secs.max(1));
        let retention_secs =
            request_metrics_retention_secs.expect("enabled request metrics have retention");
        tasks.spawn(
            "request metrics flush",
            request_metrics_flush_loop(
                stack.clone(),
                flush_interval,
                retention_secs,
                shutdown.clone(),
            ),
        );
        tracing::info!(
            flush_secs = flush_interval.as_secs(),
            retention_days = cfg.request_metrics_retention_days,
            "Request history enabled"
        );
    }

    // The encrypted-suspect audit gauges (ARCH 20.5/26.4) — OPT-IN, and off unless the operator has
    // supplied a cutoff via `CAIRN_REPLICATION_AUDIT_BEFORE`. Unset means the loop is never spawned:
    // no version walk, no gauges, no warning, zero cost. See `replication_audit_loop` for why a
    // cutoff-less gauge is not a conservative default but a broken signal.
    //
    // Deliberately NOT part of `metrics_loop` either way: it is a full version-row enumeration, and
    // `object_versions.replication_status` has no index (adding one is a migration, which this
    // remediation deliberately avoids).
    match cfg.replication_audit_before.as_deref() {
        None => tracing::debug!(
            "encrypted-suspect replication audit disabled (set CAIRN_REPLICATION_AUDIT_BEFORE to \
             the moment this node was upgraded past the SSE replication defect to enable it)"
        ),
        Some(raw) => match crate::replication_audit::parse_cutoff(raw) {
            // Config validation already rejected an unparseable value at load; this arm cannot fire
            // on a validated config, and refuses to guess a cutoff if it somehow does.
            Err(_) => {
                tracing::error!(
                    error = "invalid_replication_audit_cutoff",
                    "CAIRN_REPLICATION_AUDIT_BEFORE must be an RFC 3339 timestamp or Unix epoch seconds; the audit will not run"
                );
            }
            Ok(cutoff) => {
                tracing::info!(
                    created_before = cutoff.0,
                    "encrypted-suspect replication audit enabled"
                );
                tasks.spawn(
                    "encrypted replication audit",
                    replication_audit_loop(
                        stack.clone(),
                        cutoff,
                        cfg.replication_allow_plaintext_sse_over_http,
                        cfg.replication_endpoint.clone(),
                        shutdown.clone(),
                    ),
                );
            }
        },
    }

    tasks.spawn(
        "histogram upkeep",
        histogram_upkeep(shutdown.clone(), move || metrics.run_upkeep()),
    );
    tasks.spawn("metrics refresher", metrics_loop(stack, shutdown));
    tasks
}

// install_recorder does not start the exporter's maintenance task. Drain raw observations
// at its normal five-second cadence even when no one scrapes or a store refresh stalls.
async fn histogram_upkeep(
    mut shutdown: watch::Receiver<bool>,
    mut drain: impl FnMut() + Send + 'static,
) {
    while wait_for_interval_or_shutdown(Duration::from_secs(5), &mut shutdown).await {
        // A cold distribution can take tens of milliseconds to aggregate. Keep this off
        // request workers and wait for completion before scheduling another drain.
        drain = match tokio::task::spawn_blocking(move || {
            drain();
            drain
        })
        .await
        {
            Ok(next) => next,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(_) => return,
        };
    }
}

/// Wait for one periodic interval unless shutdown wins. The biased select is deliberate: if the
/// timer and signal become ready together, shutdown wins and the caller does not start a new pass.
pub(crate) async fn wait_for_interval_or_shutdown(
    interval: Duration,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    if *shutdown.borrow() {
        return false;
    }
    tokio::select! {
        biased;
        changed = shutdown.changed() => {
            let _ = changed;
            false
        }
        () = tokio::time::sleep(interval) => true,
    }
}

/// Bounded log code that never includes backend error text.
pub(crate) fn metadata_error_code(error: &MetaError) -> &'static str {
    match error {
        MetaError::Engine(_) => "metadata_engine_error",
        MetaError::OutOfSpace => "metadata_out_of_space",
        MetaError::WriterClosed => "metadata_writer_closed",
        MetaError::Integrity => "metadata_integrity_error",
        MetaError::Conflict => "metadata_conflict",
        _ => "metadata_operation_failed",
    }
}

/// Drain one request-metrics snapshot through the writer. Background and final shutdown flushes
/// share this seam so their retention and empty-drain behavior cannot drift.
async fn flush_request_metrics_once(
    stack: &AppStack,
    retention_secs: i64,
) -> Result<(), MetaError> {
    let rows = stack.request_metrics.drain();
    if rows.is_empty() {
        return Ok(());
    }
    let now_secs = SystemClock::new().now().as_secs();
    stack
        .meta
        .submit(Mutation::RecordRequestMetrics {
            rows,
            prune_before: Some(now_secs - retention_secs),
        })
        .await
        .inspect_err(|_| {
            metrics::counter!("cairn_request_metrics_flush_failures_total").increment(1);
        })?;
    Ok(())
}

/// The final, ordered durability tail after every worker has joined or been cancelled:
///
/// 1. drain request metrics while no periodic flusher can race the accumulator;
/// 2. persist the active master-key seal counter on every SQLite shard;
/// 3. checkpoint every SQLite WAL after both preceding writer mutations.
async fn finalize_shutdown(
    stack: &AppStack,
    request_metrics_retention_secs: Option<i64>,
) -> FinalizeReport {
    let mut report = FinalizeReport::default();
    if let Some(retention_secs) = request_metrics_retention_secs {
        match flush_request_metrics_once(stack, retention_secs).await {
            Ok(()) => report.request_metric_flushes += 1,
            Err(error) => {
                report.request_metric_failures += 1;
                tracing::error!(
                    error = metadata_error_code(&error),
                    "Could not save the final request history batch during shutdown"
                );
            }
        }
    }

    for (shard, store) in stack.store.iter().enumerate() {
        match crate::key_rewrap::sync_seal_count(store, &stack.crypto).await {
            Ok(()) => report.seal_counter_flushes += 1,
            Err(error) => {
                report.seal_counter_failures += 1;
                tracing::error!(
                    error = metadata_error_code(&error),
                    shard,
                    "Could not save the final master-key seal count"
                );
            }
        }
    }

    for (shard, store) in stack.store.iter().enumerate() {
        match store.checkpoint().await {
            Ok(stats) => {
                if stats.busy {
                    report.checkpoint_busy += 1;
                    tracing::warn!(
                        shard,
                        log_frames = stats.log_frames,
                        checkpointed_frames = stats.checkpointed_frames,
                        "final SQLite checkpoint remained busy"
                    );
                } else {
                    report.checkpoints += 1;
                    tracing::info!(
                        shard,
                        checkpointed_frames = stats.checkpointed_frames,
                        "final SQLite checkpoint complete"
                    );
                }
            }
            Err(error) => {
                report.checkpoint_failures += 1;
                tracing::error!(
                    error = metadata_error_code(&error),
                    shard,
                    "Could not run the final SQLite checkpoint"
                );
            }
        }
    }
    report
}

/// How long after startup the first encrypted-suspect audit pass runs. Long enough that it never
/// competes with the startup reconcile/readiness path (ARCH 8), short enough that an operator who
/// restarts a node to pick up the fix sees the number within the same maintenance window.
const AUDIT_FIRST_PASS_DELAY: Duration = Duration::from_secs(300);

/// The steady-state cadence of the encrypted-suspect audit pass: **every 6 hours**.
///
/// This is a deliberate choice, not a default. The pass walks every version of every bucket that has
/// an enabled replication rule and reads each candidate's row, and there is **no index** on
/// `object_versions.replication_status` — creating one would be a schema migration, which this
/// remediation explicitly does not take. Six hours keeps the cost off the per-scrape path entirely
/// (a Prometheus scrape must never trigger a table walk) while still being far faster than the
/// human loop it feeds: an operator reads this gauge on a dashboard, decides to run a repair, and
/// watches it fall over hours.
///
/// The cost is genuinely two-sided and both halves matter. Buckets without an enabled replication
/// rule are skipped before any version is read, so on a store that does not replicate — the
/// overwhelming majority — a pass costs one `list_buckets` plus one config read per bucket. A bucket
/// that **does** replicate costs a full version listing *plus one `get_version` point query per
/// listed version*, because the listing page carries no `sse_descriptor`. On a large replicated
/// bucket that per-version query is the pass, which is the other reason this is opt-in and slow.
const AUDIT_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);

/// Periodically count the **encrypted + terminally replicated** version population created before
/// `created_before` and publish it as gauges, so the field damage from the pre-release-X plaintext
/// seam is visible on a dashboard rather than only from a CLI an operator has to know to run
/// (ARCH 20.5, 26.4). Spawned only when the operator has set `CAIRN_REPLICATION_AUDIT_BEFORE`.
///
/// `cairn_replication_unreplicated` does **not** cover this: those versions are `completed`: the
/// engine believes they shipped, and the replica exists — it is just the wrong bytes. That is
/// exactly why it needs its own signal.
///
/// Three gauges, because one cannot express convergence. A forced requeue moves damaged rows to
/// `pending`, which the suspect predicate excludes — so the suspect gauge falls to zero the moment
/// the repair is *queued*, before a byte re-ships, and would then appear to regress as entries
/// complete. `…_repair_pending_versions` counts the in-flight population, and it genuinely reaches
/// zero: a version is only ever moved to `pending` when something can actually ship it (it is
/// current, so the resync backfill re-enqueues it, or it still has an outbox row).
/// `…_non_current_suspect_versions` is the third, and it is the FLOOR of the suspect gauge —
/// versions the backfill cannot reach (TRAP 2). The reachable done-state is therefore
/// `repair_pending == 0` **and** `suspect == non_current_suspect`; demanding `suspect == 0` where
/// non-current suspects exist would be alerting on something only a destination rebuild can fix.
async fn replication_audit_loop(
    stack: Arc<AppStack>,
    created_before: cairn_types::time::Timestamp,
    allow_plaintext_sse_over_http: bool,
    env_endpoint: Option<String>,
    mut shutdown: watch::Receiver<bool>,
) {
    if !wait_for_interval_or_shutdown(AUDIT_FIRST_PASS_DELAY, &mut shutdown).await {
        return;
    }
    loop {
        let started = std::time::Instant::now();
        // `sample_limit = 0`: the gauge path wants counts, and materializes no sample list.
        match crate::replication_audit::audit_store(
            stack.meta.as_ref(),
            None,
            created_before,
            0,
            allow_plaintext_sse_over_http,
            env_endpoint.as_deref(),
            None,
        )
        .await
        {
            Ok(report) => {
                metrics::gauge!("cairn_replication_encrypted_suspect_versions")
                    .set(report.present_and_suspect as f64);
                metrics::gauge!("cairn_replication_encrypted_absent_versions")
                    .set(report.absent as f64);
                metrics::gauge!("cairn_replication_encrypted_repair_pending_versions")
                    .set(report.repair_pending as f64);
                // The FLOOR of the suspect gauge. Non-current suspects are unrepairable by any
                // command (TRAP 2 — the backfill enumerates current versions only), so without this
                // series an operator cannot write a convergent alert on the suspect count: it stops
                // falling here, not at zero.
                metrics::gauge!("cairn_replication_encrypted_non_current_suspect_versions")
                    .set(report.non_current_suspect as f64);
                metrics::gauge!("cairn_replication_audit_pass_seconds")
                    .set(started.elapsed().as_secs_f64());
                // Bounded by the cutoff, so this is a real, convergent alarm rather than a
                // permanent one: it stops firing when the repair finishes.
                if report.present_and_suspect > 0 {
                    tracing::warn!(
                        suspect = report.present_and_suspect,
                        absent = report.absent,
                        repair_pending = report.repair_pending,
                        created_before = created_before.0,
                        "encrypted versions created before the audit cutoff are stamped replicated \
                         but may hold CIPHERTEXT on the mirror; run `cairn replication audit` \
                         (docs/operations.md 8.7)"
                    );
                }
            }
            Err(_) => tracing::warn!(
                error = "replication_audit_scan_failed",
                "Encrypted-replica audit could not complete its scan"
            ),
        }
        if !wait_for_interval_or_shutdown(AUDIT_INTERVAL, &mut shutdown).await {
            return;
        }
    }
}

/// Periodically flush the in-process request-metrics aggregator into the rollup table and prune
/// rows past the retention horizon (ARCH 26.5). Each tick drains the accumulated counts and submits
/// a single `RecordRequestMetrics` mutation through the single writer. Each nonempty flush also
/// prunes older rows. Idle ticks do not submit a mutation, so idle history ages out on the next
/// nonempty flush.
async fn request_metrics_flush_loop(
    stack: Arc<AppStack>,
    interval: Duration,
    retention_secs: i64,
    mut shutdown: watch::Receiver<bool>,
) {
    while wait_for_interval_or_shutdown(interval, &mut shutdown).await {
        if let Err(e) = flush_request_metrics_once(&stack, retention_secs).await {
            tracing::warn!(
                error = metadata_error_code(&e),
                "Could not save request history; the console may show a gap"
            );
        }
    }
}

/// Periodically reclaim terminal replication-outbox rows (completed/failed) older than the retention
/// horizon, so the durable work queue stays bounded instead of growing one row per replicated object
/// forever (ARCH 20.3). Pending/claimed entries are never pruned. Runs on a calm cadence — the table
/// only needs to stay bounded, not be trimmed instantly — and pruning is idempotent, so a tick missed
/// on shutdown is harmless.
async fn replication_prune_loop(
    stack: Arc<AppStack>,
    retention_secs: u64,
    mut shutdown: watch::Receiver<bool>,
) {
    let clock = SystemClock::new();
    let interval = Duration::from_secs(retention_secs.clamp(60, 3600));
    let retention_ms = retention_ms_from_secs(retention_secs);
    while wait_for_interval_or_shutdown(interval, &mut shutdown).await {
        let before_ms = clock.now().as_millis().saturating_sub(retention_ms);
        if let Err(e) = stack
            .meta
            .submit(Mutation::PruneReplicationOutbox { before_ms })
            .await
        {
            tracing::warn!(
                error = metadata_error_code(&e),
                "Could not prune the replication outbox"
            );
        }
    }
}

/// Convert a configured retention in seconds to milliseconds without `as` wrap (RUN-08). Values
/// above `i64::MAX` seconds clamp to `i64::MAX` milliseconds, which keeps every real row.
fn retention_ms_from_secs(retention_secs: u64) -> i64 {
    i64::try_from(retention_secs)
        .unwrap_or(i64::MAX)
        .saturating_mul(1000)
}

/// Periodically reclaim terminally-failed webhook-outbox (`events_outbox`) rows older than the
/// retention horizon, so a misconfigured or decommissioned webhook sink cannot grow the metadata DB
/// one permanent failed-event row at a time (audit 2026-07; ARCH 20.3). Delivered rows are removed on
/// delivery and pending/claimed work is never pruned; the same calm-cadence, idempotent design as
/// [`replication_prune_loop`].
async fn events_outbox_prune_loop(
    stack: Arc<AppStack>,
    retention_secs: u64,
    mut shutdown: watch::Receiver<bool>,
) {
    let clock = SystemClock::new();
    let interval = Duration::from_secs(retention_secs.clamp(60, 3600));
    let retention_ms = retention_ms_from_secs(retention_secs);
    while wait_for_interval_or_shutdown(interval, &mut shutdown).await {
        let before_ms = clock.now().as_millis().saturating_sub(retention_ms);
        if let Err(e) = stack
            .meta
            .submit(Mutation::PruneEventsOutbox { before_ms })
            .await
        {
            tracing::warn!(
                error = metadata_error_code(&e),
                "Could not prune the webhook outbox"
            );
        }
    }
}

/// Build the single-target sink configuration from the `CAIRN_REPLICATION_*` keys, or `None` when
/// the endpoint/credentials triple is not fully configured. The `dest_bucket` is OPTIONAL because
/// the per-source destination is normally resolved from each bucket's replication rule each drain.
fn single_target_sink_cfg(cfg: &Config) -> Option<cairn_replication::S3SinkConfig> {
    match (
        cfg.replication_endpoint.clone(),
        cfg.replication_access_key.clone(),
        cfg.replication_secret.clone(),
    ) {
        (Some(endpoint), Some(access), Some(secret)) => Some(cairn_replication::S3SinkConfig {
            endpoint,
            dest_bucket: cfg.replication_dest_bucket.clone().unwrap_or_default(),
            // Populated per drain from each source bucket's replication rule.
            dest_buckets: HashMap::new(),
            region: cfg
                .replication_region
                .clone()
                .unwrap_or_else(|| cfg.region.clone()),
            access_key_id: access,
            secret_access_key: secret,
            ca_cert_path: None,
            ca_cert_pem: None,
            insecure_skip_verify: false,
            allow_internal_endpoints: cfg.allow_internal_endpoints,
            allow_plaintext_sse_over_http: cfg.replication_allow_plaintext_sse_over_http,
            reject_ttl_objects: false,
        }),
        _ => None,
    }
}

/// Drain the replication outbox to the configured remote sink on an interval (ARCH 20).
///
/// `base_cfg` carries the endpoint, credentials, region, and the *default* destination bucket.
/// Before each drain the per-source-bucket destination map is rebuilt from every bucket's stored
/// replication rule (`ConfigAspect::Replication` → [`parse_replication`] → the rule's
/// `<Destination><Bucket>` with the `arn:aws:s3:::` prefix stripped), so each source bucket's
/// objects ship to the destination its own rule names; a bucket with no explicit destination
/// falls back to `replication_dest_bucket`. The sink is rebuilt per drain with the fresh map
/// (its connector is cheap to construct), keeping the node→node single-destination path working
/// when no per-bucket rule is present.
/// Block until the next replication drain pass is due: a write-path pulse (`notify`), the heartbeat
/// `interval`, or the shutdown signal. Returns `true` to drain, `false` to stop the worker.
async fn wait_for_drain_trigger(
    interval: Duration,
    notify: &tokio::sync::Notify,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    if *shutdown.borrow() {
        return false;
    }
    tokio::select! {
        biased;
        changed = shutdown.changed() => {
            let _ = changed;
            false
        }
        () = notify.notified() => true,
        () = tokio::time::sleep(interval) => true,
    }
}

/// Per-worker controls plus clones of the two process-wide resources (notification pulse and sink
/// runtime). Grouping them keeps every worker shape on exactly the same admission/deadline policy.
struct ReplicationWorkerRuntime {
    interval: Duration,
    notify: Arc<tokio::sync::Notify>,
    shutdown: watch::Receiver<bool>,
    opts: cairn_replication::ReplicationOpts,
    sink_runtime: cairn_replication::ReplicationSinkRuntime,
}

async fn replication_loop(
    stack: Arc<AppStack>,
    base_cfg: cairn_replication::S3SinkConfig,
    worker: ReplicationWorkerRuntime,
) {
    let ReplicationWorkerRuntime {
        interval,
        notify,
        mut shutdown,
        opts,
        sink_runtime,
    } = worker;
    // The engine unseals each encrypted version's DEK through the shared master ring before
    // reading its body, so the replica receives plaintext rather than raw ciphertext.
    let engine = cairn_replication::ReplicationEngine::new(opts, stack.crypto.clone());
    let clock = SystemClock::new();
    // Cache the built default sink + strict rule->destination map keyed by the resolved map, and the
    // stored per-bucket target sinks keyed by their raw config documents (PERF-09). A write pulse
    // triggers a drain but no longer rebuilds TLS connectors or re-reads CA bundles unless config
    // actually changed.
    let mut cached_default_sink: Option<(RuleDestinations, Arc<HttpS3Sink>)> = None;
    let mut stored_cache = StoredSinkCache::default();
    while wait_for_drain_trigger(interval, &notify, &mut shutdown).await {
        // Resolve `(source bucket, rule id) -> destination bucket` from every enabled rule. Read or
        // parse failures omit that bucket's rules so its outbox entries fail closed (retry) rather
        // than shipping to a default destination.
        let rule_destinations = match resolve_rule_destinations(&stack).await {
            Ok(map) => map,
            Err(_) => {
                tracing::warn!(
                    error = "replication_bucket_list_failed",
                    "Could not list buckets to resolve replication rule destinations; skipping this pass"
                );
                continue;
            }
        };
        let default_sink = match &cached_default_sink {
            Some((cached_map, sink)) if cached_map == &rule_destinations => Some(Arc::clone(sink)),
            _ => {
                let mut sink_cfg = base_cfg.clone();
                sink_cfg.dest_buckets = HashMap::new();
                match cairn_replication::HttpS3Sink::new(sink_cfg, sink_runtime.clone()) {
                    Ok(sink) => {
                        let sink = Arc::new(sink.with_rule_destinations(rule_destinations.clone()));
                        cached_default_sink = Some((rule_destinations, Arc::clone(&sink)));
                        Some(sink)
                    }
                    Err(_) => {
                        tracing::error!(
                            error = "default_replication_target_setup",
                            "Could not configure the default replication target; check the endpoint and TLS settings"
                        );
                        continue;
                    }
                }
            }
        };

        // Build the router for this drain: stored per-bucket remote targets take precedence; any
        // bucket without one falls back to this env-configured default sink (the unchanged
        // node->node path).
        let stored = resolve_stored_target_sinks(&stack, &sink_runtime, &mut stored_cache).await;
        let router = build_router(default_sink, &stored);
        drain_with_router(&engine, &stack, &router, &clock, &shutdown).await;
    }
}

/// `(source bucket name, rule id) -> destination bucket name` for strict env rule routing.
type RuleDestinations = HashMap<(String, String), String>;

/// Build the `(source bucket name, rule id) -> destination bucket name` map from every bucket's
/// stored replication configuration, one entry per enabled rule that names a destination bucket.
/// A config read or parse failure is logged and that bucket's rules are omitted: strict rule
/// routing then fails closed for its queued entries instead of falling back to a default bucket.
async fn resolve_rule_destinations(stack: &Arc<AppStack>) -> Result<RuleDestinations, String> {
    let buckets = stack
        .meta
        .list_buckets(None)
        .await
        .map_err(|e| format!("listing buckets for dest resolution: {e}"))?;
    let mut map = HashMap::new();
    for b in buckets {
        let doc = match stack
            .meta
            .get_bucket_config(&b.name, ConfigAspect::Replication)
            .await
        {
            Ok(Some(doc)) => doc,
            Ok(None) => continue,
            Err(error) => {
                tracing::warn!(
                    error = metadata_error_code(&error),
                    "Could not read replication rules; routes for this bucket are unavailable"
                );
                continue;
            }
        };
        let cfg = match cairn_replication::parse_replication(doc.0.as_bytes()) {
            Ok(cfg) => cfg,
            Err(_) => {
                tracing::warn!(
                    error = "replication_rules_invalid",
                    "Stored replication rules are invalid; routes for this bucket are unavailable"
                );
                continue;
            }
        };
        for rule in cfg.rules.iter().filter(|rule| rule.enabled) {
            let Some(dest) = rule.destination.bucket() else {
                tracing::warn!(
                    error = "replication_destination_missing",
                    "An enabled replication rule has no destination bucket; its route is unavailable"
                );
                continue;
            };
            map.insert(
                (b.name.as_str().to_owned(), rule.id.clone()),
                dest.to_owned(),
            );
        }
    }
    Ok(map)
}

/// Drain the replication outbox across many named targets on an interval (ARCH 20). Each source
/// bucket is routed to the target whose `dest_bucket` (or, failing that, `name`) matches the
/// bucket's stored replication rule; objects ship through that target's own sink (its endpoint,
/// credentials, and TLS trust). A source bucket matching no named target falls back to the
/// single-target `default_cfg` sink when one is configured.
///
/// Per-target sinks are built once up front (the connector is the only non-trivial cost and is
/// stable for a target's lifetime); only the cheap `source bucket -> target` routing map is
/// rebuilt each drain from the current bucket rules.
async fn multi_target_replication_loop(
    stack: Arc<AppStack>,
    targets: Vec<ReplicationTarget>,
    default_cfg: Option<cairn_replication::S3SinkConfig>,
    worker: ReplicationWorkerRuntime,
) {
    let ReplicationWorkerRuntime {
        interval,
        notify,
        mut shutdown,
        opts,
        sink_runtime,
    } = worker;
    // The engine unseals each encrypted version's DEK through the shared master ring before
    // reading its body, so the replica receives plaintext rather than raw ciphertext.
    let engine = cairn_replication::ReplicationEngine::new(opts, stack.crypto.clone());
    let clock = SystemClock::new();

    // Build a sink per named target once. A target whose sink fails to construct (a bad endpoint,
    // an unreadable CA bundle, conflicting trust knobs) is logged and dropped; the rest still run.
    let mut target_sinks: Vec<(ReplicationTarget, Arc<HttpS3Sink>)> = Vec::new();
    for (target_index, target) in targets.into_iter().enumerate() {
        match HttpS3Sink::new(
            target_sink_cfg(
                &target,
                stack.allow_internal_endpoints,
                stack.replication_allow_plaintext_sse_over_http,
            ),
            sink_runtime.clone(),
        ) {
            Ok(sink) => target_sinks.push((target, Arc::new(sink))),
            Err(_) => {
                tracing::error!(
                    target_index,
                    error = "named_replication_target_setup",
                    "Could not configure a named replication target; check its endpoint and TLS settings"
                );
            }
        }
    }
    let default_sink = match default_cfg {
        Some(cfg) => match HttpS3Sink::new(cfg, sink_runtime.clone()) {
            Ok(s) => Some(Arc::new(s)),
            Err(_) => {
                tracing::error!(
                    error = "default_replication_target_setup",
                    "Could not configure the default replication target; check the endpoint and TLS settings"
                );
                None
            }
        },
        None => None,
    };

    if target_sinks.is_empty() && default_sink.is_none() {
        // No env sinks — this is the stored-targets-only shape. Do NOT bail: per-bucket stored
        // remote targets are resolved from bucket config on every drain below (ARCH 20).
        tracing::debug!("no env replication sinks; serving per-bucket stored targets only");
    }

    let mut stored_cache = StoredSinkCache::default();
    while wait_for_drain_trigger(interval, &notify, &mut shutdown).await {
        // Resolve `(source bucket, rule id) -> target sink` from the current bucket rules each
        // drain. Stored per-bucket remote targets are layered on top and win over env-named ones.
        let (routes, blocked_buckets) = match resolve_target_routes(
            &stack,
            &target_sinks,
            default_sink.as_ref(),
        )
        .await
        {
            Ok(routes) => routes,
            Err(_) => {
                tracing::warn!(
                    error = "replication_bucket_list_failed",
                    "Could not list buckets to resolve replication target routes; skipping this pass"
                );
                continue;
            }
        };
        let stored = resolve_stored_target_sinks(&stack, &sink_runtime, &mut stored_cache).await;
        // `routes` are the env-named per-rule routes; fold them in over the stored ones.
        let router = build_router(default_sink.clone(), &stored)
            .with_env_routes(routes)
            .with_blocked_buckets(blocked_buckets);
        drain_with_router(&engine, &stack, &router, &clock, &shutdown).await;
    }
}

/// Run one drain pass through the engine with the assembled router, publishing the replication
/// progress + bytes metrics. Centralises the run/report handling shared by both worker shapes.
async fn drain_with_router(
    engine: &cairn_replication::ReplicationEngine,
    stack: &Arc<AppStack>,
    router: &StoredTargetRouter,
    clock: &SystemClock,
    shutdown: &watch::Receiver<bool>,
) {
    for _ in 0..MAX_DRAIN_PASSES {
        // A completed batch may have made more work immediately claimable. Re-check the signal
        // before every subsequent claim so shutdown never starts another batch.
        if *shutdown.borrow() {
            return;
        }
        let result = engine
            .run_once(&*stack.meta, router, &stack.blob, clock)
            .await;
        let (orphaned, cleanup_failed) = engine.take_upload_failures();
        metrics::counter!("cairn_replication_multipart_orphan_initiation_total")
            .increment(orphaned);
        metrics::counter!("cairn_replication_multipart_cleanup_failed_total")
            .increment(cleanup_failed);
        let (stale, renewal_failed) = engine.take_claim_failures();
        metrics::counter!("cairn_replication_stale_claim_total").increment(stale);
        metrics::counter!("cairn_replication_claim_renew_failed_total").increment(renewal_failed);
        match result {
            Ok(report) if report.is_idle() => return,
            Ok(report) => {
                metrics::counter!("cairn_replication_completed_total")
                    .increment(report.completed as u64);
                metrics::counter!("cairn_replication_failed_total").increment(report.failed as u64);
                metrics::counter!("cairn_replication_bytes_total").increment(report.bytes);
                // Source-DEK resolve failures (ARCH 20/26/27). These are rescheduled as
                // *unavailable*, which never consumes the attempt budget — so an object whose key
                // id was permanently removed from the master ring retries forever and NEVER
                // appears in `failed`. This process-lifetime counter distinguishes that stall
                // from a destination failure.
                metrics::counter!("cairn_replication_dek_resolve_failed_total")
                    .increment(report.dek_resolve_failures as u64);
                tracing::info!(
                    completed = report.completed,
                    failed = report.failed,
                    bytes = report.bytes,
                    "replication progressed"
                );
            }
            Err(e) => {
                tracing::warn!(
                    error = metadata_error_code(&e),
                    "Replication could not complete the outbox pass"
                );
                return;
            }
        }
    }
}

/// Resolve the `target-ARN -> built sink` map from every bucket's stored remote replication targets
/// (`ConfigAspect::ReplicationTargets`, ARCH 20.5). Each stored [`RemoteTarget`] is unsealed under
/// the master key and built into an [`HttpS3Sink`] keyed by its ARN, so a drained outbox entry —
/// which carries the ARN its matching rule named at enqueue — routes to exactly its destination.
/// Keying by ARN (rather than by source bucket) is what lets one bucket fan out to several distinct
/// targets by rule/priority/filter.
///
/// Sinks are keyed and rebuilt per drain. Building a sink is cheap (the connector is the only real
/// cost) and the target set is small, so this keeps a fresh view of operator edits each pass without
/// a long-lived cache to invalidate. An entry whose ARN resolves to no sink here is terminated by
/// the engine (target removed), rather than silently misrouted.
#[derive(Default)]
struct StoredSinkCache {
    /// Raw `(bucket, document)` pairs observed when `sinks` was built.
    signature: Option<Vec<(String, String)>>,
    sinks: Option<HashMap<String, Arc<HttpS3Sink>>>,
}

async fn resolve_stored_target_sinks(
    stack: &Arc<AppStack>,
    sink_runtime: &cairn_replication::ReplicationSinkRuntime,
    cache: &mut StoredSinkCache,
) -> HashMap<String, Arc<HttpS3Sink>> {
    let buckets = match stack.meta.list_buckets(None).await {
        Ok(b) => b,
        Err(e) => {
            tracing::warn!(
                error = metadata_error_code(&e),
                "Could not list buckets to resolve stored replication targets"
            );
            return cache.sinks.clone().unwrap_or_default();
        }
    };
    let mut signature: Vec<(String, String)> = Vec::with_capacity(buckets.len());
    let mut parsed: Vec<Vec<cairn_replication::RemoteTarget>> = Vec::new();
    let mut unstable = false;
    for b in buckets {
        let doc = match stack
            .meta
            .get_bucket_config(&b.name, ConfigAspect::ReplicationTargets)
            .await
        {
            Ok(Some(doc)) => doc,
            Ok(None) => continue,
            Err(e) => {
                tracing::warn!(
                    error = metadata_error_code(&e),
                    "Could not read stored replication targets"
                );
                unstable = true;
                continue;
            }
        };
        let targets = match cairn_replication::parse_targets(doc.0.as_bytes()) {
            Ok(t) => t,
            Err(_) => {
                tracing::warn!(
                    error = "stored_replication_targets_invalid",
                    "Stored replication target configuration is invalid"
                );
                unstable = true;
                continue;
            }
        };
        signature.push((b.name.as_str().to_owned(), doc.0.clone()));
        parsed.push(targets);
    }
    if !unstable
        && cache.signature.as_deref() == Some(signature.as_slice())
        && let Some(cached) = &cache.sinks
    {
        return cached.clone();
    }
    let mut by_arn: HashMap<String, Arc<HttpS3Sink>> = HashMap::new();
    let mut all_built = true;
    for targets in &parsed {
        // Build a sink for every distinct target ARN (a bucket may name several).
        for target in targets {
            if by_arn.contains_key(&target.arn) {
                continue;
            }
            let open = match cairn_replication::open_target(&stack.crypto, target) {
                Ok(o) => o,
                Err(_) => {
                    tracing::warn!(
                        error = "replication_target_credentials_unavailable",
                        "Could not open stored replication credentials; check the configured master-key ring"
                    );
                    all_built = false;
                    continue;
                }
            };
            match cairn_replication::sink_for_target(
                &open,
                stack.allow_internal_endpoints,
                stack.replication_allow_plaintext_sse_over_http,
                sink_runtime.clone(),
            ) {
                Ok(sink) => {
                    by_arn.insert(target.arn.clone(), Arc::new(sink));
                }
                Err(_) => {
                    tracing::warn!(
                        error = "stored_replication_target_setup",
                        "Could not configure a stored replication target; check its endpoint and TLS settings"
                    );
                    all_built = false;
                }
            }
        }
    }
    if !unstable && all_built {
        cache.signature = Some(signature);
        cache.sinks = Some(by_arn.clone());
    }
    by_arn
}

/// Read a single bucket's first enabled replication rule's remote-target ARN, or `None` when the
/// bucket has no replication config, an unparseable document, or no enabled rule naming a target.
/// Build the [`StoredTargetRouter`] for a drain from the stored per-ARN sinks plus the env default.
/// The multi-target worker shape folds its env-named per-source routes in afterwards via
/// [`StoredTargetRouter::with_env_routes`]; the single-target shape passes none.
fn build_router(
    default: Option<Arc<HttpS3Sink>>,
    by_arn: &HashMap<String, Arc<HttpS3Sink>>,
) -> StoredTargetRouter {
    StoredTargetRouter {
        by_arn: by_arn.clone(),
        env_routes: HashMap::new(),
        default,
        blocked_buckets: std::collections::HashSet::new(),
    }
}

/// Convert a configured [`ReplicationTarget`] into the sink configuration for its dedicated
/// [`HttpS3Sink`]. The target is a single fixed destination, so `dest_buckets` stays empty and the
/// target's `dest_bucket` is the one destination; its TLS trust knobs are carried through.
fn target_sink_cfg(
    target: &ReplicationTarget,
    allow_internal_endpoints: bool,
    allow_plaintext_sse_over_http: bool,
) -> cairn_replication::S3SinkConfig {
    cairn_replication::S3SinkConfig {
        endpoint: target.endpoint.clone(),
        dest_bucket: target.dest_bucket.clone(),
        dest_buckets: HashMap::new(),
        region: target.region.clone(),
        access_key_id: target.access_key.clone(),
        secret_access_key: target.secret.clone(),
        ca_cert_path: target.ca_path.clone(),
        ca_cert_pem: None,
        insecure_skip_verify: target.insecure_skip_verify,
        reject_ttl_objects: false,
        allow_internal_endpoints,
        allow_plaintext_sse_over_http,
    }
}

/// Resolve `(source bucket, rule id) -> target sink` for this drain. Each enabled rule's named
/// destination bucket is matched against each target's `dest_bucket` first, then its `name`; when
/// no named target matches, the explicit single-target default sink is used if configured.
/// Buckets whose config cannot be read/parsed are returned in `blocked` so the router fails closed
/// for their entries instead of shipping them to the default endpoint/bucket.
async fn resolve_target_routes(
    stack: &Arc<AppStack>,
    target_sinks: &[(ReplicationTarget, Arc<HttpS3Sink>)],
    default_sink: Option<&Arc<HttpS3Sink>>,
) -> Result<
    (
        HashMap<(String, String), Arc<HttpS3Sink>>,
        std::collections::HashSet<String>,
    ),
    String,
> {
    let mut routes = HashMap::new();
    let mut blocked = std::collections::HashSet::new();
    let buckets = stack
        .meta
        .list_buckets(None)
        .await
        .map_err(|e| format!("listing buckets for target routing: {e}"))?;
    for b in buckets {
        let doc = match stack
            .meta
            .get_bucket_config(&b.name, ConfigAspect::Replication)
            .await
        {
            Ok(Some(doc)) => doc,
            Ok(None) => {
                blocked.insert(b.name.as_str().to_owned());
                continue;
            }
            Err(error) => {
                tracing::warn!(
                    error = metadata_error_code(&error),
                    "Could not read replication rules; routes for this bucket are unavailable"
                );
                blocked.insert(b.name.as_str().to_owned());
                continue;
            }
        };
        let cfg = match cairn_replication::parse_replication(doc.0.as_bytes()) {
            Ok(cfg) => cfg,
            Err(_) => {
                tracing::warn!(
                    error = "replication_rules_invalid",
                    "Stored replication rules are invalid; routes for this bucket are unavailable"
                );
                blocked.insert(b.name.as_str().to_owned());
                continue;
            }
        };
        for rule in cfg.rules.iter().filter(|rule| rule.enabled) {
            let Some(dest) = rule.destination.bucket() else {
                tracing::warn!(
                    error = "replication_destination_missing",
                    "An enabled replication rule has no destination bucket; its route is unavailable"
                );
                blocked.insert(b.name.as_str().to_owned());
                continue;
            };
            let sink = match_target(target_sinks, dest).or_else(|| {
                default_sink.cloned().inspect(|_| {
                    tracing::warn!(
                        outcome = "default_target_fallback",
                        "No named replication target matches an enabled rule; using the default target"
                    );
                })
            });
            if let Some(sink) = sink {
                routes.insert((b.name.as_str().to_owned(), rule.id.clone()), sink);
            } else {
                tracing::warn!(
                    error = "replication_target_missing",
                    "No matching or default replication target is configured for an enabled rule"
                );
                blocked.insert(b.name.as_str().to_owned());
            }
        }
    }
    Ok((routes, blocked))
}

/// Pick the target sink for a destination named by a bucket's replication rule: match the target's
/// `dest_bucket` first, then its `name`. Returns a clone of the matched sink handle, or `None`.
fn match_target(
    target_sinks: &[(ReplicationTarget, Arc<HttpS3Sink>)],
    dest: &str,
) -> Option<Arc<HttpS3Sink>> {
    target_sinks
        .iter()
        .find(|(t, _)| t.dest_bucket == dest || t.name == dest)
        .map(|(_, sink)| Arc::clone(sink))
}

/// The [`SinkRouter`] the engine drives, plus the [`BucketRoutedSink`] it routes every entry to.
///
/// The engine resolves an entry's rule->target binding through `sink_for(target_arn)`; the current
/// outbox entry does not carry an explicit target ARN (`cairn_replication`'s `entry_target_arn`
/// returns `None`), so this router returns **itself** for any ARN and performs the real routing per
/// **source bucket** inside [`BucketRoutedSink`]. Each call dispatches on the source bucket in
/// precedence order:
///
///  1. **stored** — a sink built from the bucket's stored per-bucket remote target
///     (`ConfigAspect::ReplicationTargets`, unsealed under the master key). This is the MinIO-model
///     per-bucket destination and takes precedence.
///  2. **env_routes** — the legacy `CAIRN_REPLICATION_TARGETS` named-target route for the bucket.
///  3. **default** — the single-target `CAIRN_REPLICATION_*` env sink.
///
/// Routing precedence: an entry carrying a stored-target ARN routes directly to that target's sink
/// (per-entry, so one bucket fans out to several distinct targets correctly). An entry with no ARN
/// (the legacy env path) routes by source bucket through the env named route, then the env default.
/// An entry whose ARN resolves to no sink, or a no-ARN entry with no env route/default, terminates
/// for operator attention rather than silently dropping (ARCH 20).
struct StoredTargetRouter {
    /// `target ARN -> sink` for the per-bucket stored remote targets — the primary path.
    by_arn: HashMap<String, Arc<HttpS3Sink>>,
    /// `(source bucket, rule id) -> sink` for env-routed ARN-less entries. Exact rule matching
    /// ensures multiple plain-destination rules for one bucket never ship to each other's target.
    env_routes: HashMap<(String, String), Arc<HttpS3Sink>>,
    /// The env single-target default sink (legacy fallback for ARN-less entries).
    default: Option<Arc<HttpS3Sink>>,
    /// Buckets whose routing config could not be resolved this drain; their entries fail closed
    /// instead of falling back to `default`.
    blocked_buckets: std::collections::HashSet<String>,
}

impl StoredTargetRouter {
    /// Fold the env-named per-rule routes in (used by the multi-target worker shape).
    fn with_env_routes(mut self, routes: HashMap<(String, String), Arc<HttpS3Sink>>) -> Self {
        self.env_routes = routes;
        self
    }

    /// Fail closed for buckets whose routing configuration could not be resolved.
    fn with_blocked_buckets(mut self, blocked: std::collections::HashSet<String>) -> Self {
        self.blocked_buckets = blocked;
        self
    }

    /// Resolve the sink for an ARN-less (legacy/env) entry by exact `(source bucket, rule id)`:
    /// env rule route, then the env default. A blocked bucket fails closed with `Unavailable` so
    /// its work stays owed/retries rather than shipping to a default destination.
    fn sink_for_bucket(
        &self,
        source_bucket: &str,
        rule_id: &str,
    ) -> Result<&Arc<HttpS3Sink>, ReplicationError> {
        if self.blocked_buckets.contains(source_bucket) {
            return Err(ReplicationError::Unavailable(format!(
                "replication route for source bucket {source_bucket:?} could not be resolved"
            )));
        }
        self.env_routes
            .get(&(source_bucket.to_owned(), rule_id.to_owned()))
            .or(self.default.as_ref())
            .ok_or_else(|| {
                ReplicationError::Terminal(format!(
                    "no replication target for source bucket {source_bucket:?} rule {rule_id:?}"
                ))
            })
    }
}

impl SinkRouter for StoredTargetRouter {
    fn sink_for<'a>(&'a self, target_arn: Option<&str>) -> Option<&'a dyn BucketRoutedSink> {
        match target_arn {
            // The entry names a stored target: route straight to that target's sink. An ARN with no
            // sink (target removed since enqueue) yields None → the engine terminates the entry.
            Some(arn) => self
                .by_arn
                .get(arn)
                .map(|s| s.as_ref() as &dyn BucketRoutedSink),
            // No ARN (legacy/env entry): route by source bucket inside `BucketRoutedSink`.
            None => Some(self),
        }
    }
}

#[async_trait::async_trait]
impl BucketRoutedSink for StoredTargetRouter {
    async fn abort_multipart(
        &self,
        upload: &cairn_types::replication_upload::RemoteMultipartUpload,
    ) -> Result<(), ReplicationError> {
        let destination = &upload.destination;
        let source_bucket = destination.bucket.as_str();
        if self.blocked_buckets.contains(source_bucket) {
            return Err(ReplicationError::Unavailable(format!(
                "replication route for source bucket {source_bucket:?} could not be resolved"
            )));
        }
        // The remote upload journal has no rule id, so find any candidate sink that still matches
        // the exact endpoint + destination bucket; each `abort_multipart` re-checks it.
        let candidate = self
            .default
            .iter()
            .chain(self.env_routes.values())
            .find(|sink| sink.matches_remote_cleanup_destination(destination))
            .ok_or_else(|| {
                ReplicationError::Unavailable(
                    "saved replication target removed; remote cleanup retained".to_owned(),
                )
            })?;
        candidate.abort_multipart(upload).await
    }

    async fn put_object(
        &self,
        source_bucket: &BucketName,
        rule_id: &str,
        object: ReplicatedObject<'_>,
    ) -> Result<(), ReplicationError> {
        self.sink_for_bucket(source_bucket.as_str(), rule_id)?
            .put_object(source_bucket, rule_id, object)
            .await
    }

    async fn delete_marker(
        &self,
        source_bucket: &BucketName,
        rule_id: &str,
        key: &ObjectKey,
        version: &VersionId,
    ) -> Result<(), ReplicationError> {
        self.sink_for_bucket(source_bucket.as_str(), rule_id)?
            .delete_marker(source_bucket, rule_id, key, version)
            .await
    }
}

/// RAII backpressure gate for the WAL checkpointer (NV-03): aborting or panicking the checkpoint
/// task while writes are paused still resumes admission, so in-flight requests can drain and the
/// writer never remains permanently closed.
struct WalWritePause {
    stores: Vec<Arc<cairn_meta::SqliteMetadataStore>>,
    paused: Vec<bool>,
}

impl WalWritePause {
    fn new(stores: &[Arc<cairn_meta::SqliteMetadataStore>]) -> Self {
        Self {
            stores: stores.to_vec(),
            paused: vec![false; stores.len()],
        }
    }

    fn is_paused(&self) -> bool {
        self.paused.iter().any(|paused| *paused)
    }

    fn any_paused(&self) -> bool {
        self.is_paused()
    }

    #[cfg(test)]
    fn pause(&mut self) {
        for (idx, paused) in self.paused.iter_mut().enumerate() {
            if !*paused {
                self.stores[idx].set_writes_paused(true);
                *paused = true;
            }
        }
        metrics::gauge!("cairn_wal_write_paused").set(1.0);
    }

    fn resume(&mut self) {
        for (idx, paused) in self.paused.iter_mut().enumerate() {
            if *paused {
                self.stores[idx].set_writes_paused(false);
                *paused = false;
            }
        }
        metrics::gauge!("cairn_wal_write_paused").set(0.0);
    }
}

impl Drop for WalWritePause {
    fn drop(&mut self) {
        self.resume();
    }
}

/// Periodically run a truncating WAL checkpoint on the metadata store and publish the WAL size
/// and checkpoint stats as metrics (ARCH 8.4/11.2, F-3). Without this the `-wal` file can grow
/// unbounded under sustained writes with a long-lived reader, inflating disk use and read
/// latency. `checkpoint()` runs on the writer thread (serialized with mutations, never
/// contending), and a `busy` result means a reader pinned the log so the truncation was
/// deferred — that is observable via `cairn_wal_checkpoints_busy_total`.
async fn checkpoint_loop(
    stack: Arc<AppStack>,
    interval: Duration,
    size_threshold_bytes: u64,
    backpressure_bytes: u64,
    mut shutdown: watch::Receiver<bool>,
) {
    // Only spawned when there is at least one sqlite shard handle; bind them once. Under sharding
    // (Phase 3.2) there is one handle per shard, each with its own WAL to checkpoint.
    let stores = stack.store.clone();
    if stores.is_empty() {
        return;
    }
    // Probe each shard's WAL size independently for the combined gauge/size trigger and for the
    // per-shard backpressure gate.
    let probe_wal_bytes = |stores: &[Arc<cairn_meta::SqliteMetadataStore>]| {
        let stores = stores.to_vec();
        async move {
            let mut sizes = Vec::with_capacity(stores.len());
            for (shard, s) in stores.iter().enumerate() {
                match s.wal_size_bytes().await {
                    Ok(bytes) => sizes.push(Some(bytes)),
                    Err(e) => {
                        tracing::warn!(
                            error = metadata_error_code(&e),
                            shard,
                            "Could not read the SQLite WAL size"
                        );
                        sizes.push(None);
                    }
                }
            }
            sizes
        }
    };
    // A ten-second size probe allowed a busy single-node WAL to overshoot the 64-MiB trigger by
    // hundreds of MiB between observations. Keep the size trigger responsive without adding a
    // new worker: one off-writer sidecar stat per shard per second, capped by the interval.
    let poll = checkpoint_poll_interval(interval, size_threshold_bytes.max(backpressure_bytes));
    // Resume below a quarter of the high-water mark. The hysteresis keeps the gate from opening
    // and closing on the same checkpoint boundary.
    let resume_bytes = backpressure_bytes / 4;
    let mut writes_paused = WalWritePause::new(&stores);
    let mut elapsed = Duration::ZERO;
    while wait_for_interval_or_shutdown(poll, &mut shutdown).await {
        elapsed += poll;

        // Probe every shard's WAL size so the gauge stays live, the size trigger can fire, and one
        // shard's growth never pauses an unrelated shard's writer.
        let wal_sizes = probe_wal_bytes(&stores).await;
        let wal_bytes: u64 = wal_sizes.iter().flatten().sum();
        metrics::gauge!("cairn_wal_bytes").set(wal_bytes as f64);

        // The size trigger asks the checkpointer to act; this per-shard gate is the hard bound
        // when it cannot. Pausing admission is the only safe response to a reader that pins one
        // shard's log for longer than a checkpoint can wait: the WAL cannot be allowed to grow
        // without limit, and dropping the write would be worse than delaying it. In-flight
        // mutations still finish, and healthy shards keep accepting writes.
        if backpressure_bytes > 0 {
            for (shard, pause) in apply_shard_backpressure(
                &wal_sizes,
                &mut writes_paused.paused,
                backpressure_bytes,
                resume_bytes,
            ) {
                stores[shard].set_writes_paused(pause);
                if pause {
                    tracing::warn!(
                        shard,
                        wal_bytes = wal_sizes[shard].unwrap_or(0),
                        threshold = backpressure_bytes,
                        "WAL backpressure high-water mark reached; pausing new metadata writes on shard"
                    );
                } else {
                    tracing::info!(
                        shard,
                        wal_bytes = wal_sizes[shard].unwrap_or(0),
                        resume_at = resume_bytes,
                        "WAL backpressure drained; resuming metadata writes on shard"
                    );
                }
            }
        }
        let any_paused = writes_paused.any_paused();
        metrics::gauge!("cairn_wal_write_paused").set(f64::from(u8::from(any_paused)));

        // Checkpoint when the interval has elapsed, the combined WAL has grown past the configured
        // size threshold (ARCH 8.4), or any shard is under backpressure. The last case retries
        // every tick so a reader gap is taken as soon as it appears.
        let interval_due = elapsed >= interval;
        let size_due = size_threshold_bytes > 0 && wal_bytes >= size_threshold_bytes;
        if !interval_due && !size_due && !any_paused {
            continue;
        }
        if size_due && !interval_due {
            tracing::debug!(
                wal_bytes,
                threshold = size_threshold_bytes,
                "wal size threshold exceeded; checkpointing early"
            );
        }
        elapsed = Duration::ZERO;

        // Checkpoint every shard's WAL.
        for (shard, store) in stores.iter().enumerate() {
            match store.checkpoint().await {
                Ok(stats) => {
                    metrics::counter!("cairn_wal_checkpoints_total").increment(1);
                    if stats.busy {
                        metrics::counter!("cairn_wal_checkpoints_busy_total").increment(1);
                    }
                    metrics::counter!("cairn_wal_checkpointed_frames_total")
                        .increment(stats.checkpointed_frames);
                    tracing::debug!(
                        busy = stats.busy,
                        log_frames = stats.log_frames,
                        checkpointed_frames = stats.checkpointed_frames,
                        "wal checkpoint complete"
                    );
                }
                Err(e) => tracing::warn!(
                    error = metadata_error_code(&e),
                    shard,
                    "Could not checkpoint the SQLite WAL"
                ),
            }
        }
        // Refresh the gauge post-checkpoint so a truncating checkpoint's effect is visible, and
        // resume only the shards whose own WAL has drained below the low-water mark.
        let after_sizes = probe_wal_bytes(&stores).await;
        let after: u64 = after_sizes.iter().flatten().sum();
        metrics::gauge!("cairn_wal_bytes").set(after as f64);
        if backpressure_bytes > 0 {
            // A shard below `resume_bytes` cannot satisfy the high-water check, so a single
            // transition call applies only resume actions for paused shards.
            for (shard, resume) in apply_shard_backpressure(
                &after_sizes,
                &mut writes_paused.paused,
                u64::MAX,
                resume_bytes,
            ) {
                if !resume {
                    stores[shard].set_writes_paused(false);
                    tracing::info!(
                        shard,
                        wal_bytes = after_sizes[shard].unwrap_or(0),
                        resume_at = resume_bytes,
                        "WAL backpressure drained; resuming metadata writes on shard"
                    );
                }
            }
        }
        let any_paused = writes_paused.any_paused();
        metrics::gauge!("cairn_wal_write_paused").set(f64::from(u8::from(any_paused)));
    }
    // `WalWritePause::drop` also releases admission on normal exit, cooperative shutdown, task
    // abort, or panic; this explicit call keeps normal shutdown immediate.
    writes_paused.resume();
}

/// Apply per-shard backpressure hysteresis to `paused`, returning `(shard index, now_paused)`
/// transitions. Each shard is evaluated solely against its own WAL size; an unrelated shard's
/// growth never pauses it.
fn apply_shard_backpressure(
    sizes: &[Option<u64>],
    paused: &mut [bool],
    high_water: u64,
    resume_bytes: u64,
) -> Vec<(usize, bool)> {
    let mut transitions = Vec::new();
    for (idx, size) in sizes.iter().enumerate() {
        let Some(size) = *size else {
            continue;
        };
        if !paused[idx] && size >= high_water {
            paused[idx] = true;
            transitions.push((idx, true));
        } else if paused[idx] && size <= resume_bytes {
            paused[idx] = false;
            transitions.push((idx, false));
        }
    }
    transitions
}

/// Probe once a second whenever either WAL bound is enabled: the size trigger needs a recent
/// reading, and the backpressure gate must see the high-water mark promptly even when the size
/// trigger is disabled.
fn checkpoint_poll_interval(interval: Duration, bounded_bytes: u64) -> Duration {
    if bounded_bytes > 0 {
        interval.min(Duration::from_secs(1))
    } else {
        interval
    }
}

/// Refresh the store gauges (object/bucket/byte counts and compression ratio) from the metadata
/// aggregate on a short interval, so `/metrics` reflects live state.
async fn metrics_loop(stack: Arc<AppStack>, mut shutdown: watch::Receiver<bool>) {
    let clock = SystemClock::new();
    // The per-target label set emitted last tick. A target that drains to zero falls out of the
    // aggregate's `by_target`, so we must explicitly zero its gauges this tick — otherwise the
    // registry keeps its last (non-zero) value forever and a caught-up destination reads as
    // permanently lagging/failing (audit: stale per-target gauges).
    let mut prev_targets: std::collections::HashSet<String> = std::collections::HashSet::new();
    while wait_for_interval_or_shutdown(Duration::from_secs(15), &mut shutdown).await {
        // Drain bounded in-memory timing rings before waiting on metadata. The separate
        // recorder upkeep drains only samples already handed to Prometheus.

        // Writer inbound queue depth (ARCH 26.2): the headline write-backpressure signal. Only the
        // concrete sqlite store exposes the writer handle; libSQL/Turso self-manage and have no
        // such gauge.
        if !stack.store.is_empty() {
            let depth: usize = stack.store.iter().map(|s| s.writer_queue_depth()).sum();
            metrics::gauge!("cairn_writer_queue_depth").set(depth as f64);

            // The separate commit/batch-size ring contains successful batches only and can
            // evict old samples. The drop counter is for the completed-stage rings only.
            for s in &stack.store {
                for sample in s.drain_writer_stage_samples() {
                    metrics::histogram!("cairn_writer_stage_seconds", "stage" => sample.stage,
                        "result" => if sample.success { "ok" } else { "error" })
                    .record(sample.seconds);
                }
                for sample in s.drain_writer_commit_samples() {
                    metrics::histogram!("cairn_writer_commit_seconds")
                        .record(sample.commit_seconds);
                    metrics::histogram!("cairn_writer_batch_size").record(sample.batch_size as f64);
                }
            }
            let dropped = stack.store.iter().fold(0_u64, |total, store| {
                total.saturating_add(store.dropped_writer_stage_samples())
            });
            metrics::counter!("cairn_writer_stage_samples_dropped_total").absolute(dropped);
        }

        // Metadata config-cache effectiveness (ARCH 11.5). The cache is not a `metrics` dependency,
        // so it exposes cumulative counters we mirror into the registry here.
        // Cumulative monotonic totals: set the counters to their absolute values each tick.
        let (hits, misses) = stack.meta_cache.stats();
        metrics::counter!("cairn_meta_cache_hits_total").absolute(hits);
        metrics::counter!("cairn_meta_cache_misses_total").absolute(misses);

        // Bounded multipart timings include interrupted stages and exclude metadata commit.
        for sample in stack.blob_local.drain_multipart_timings() {
            metrics::histogram!(
                "cairn_blob_multipart_stage_seconds",
                "stage" => sample.stage.as_str()
            )
            .record(sample.elapsed.as_secs_f64());
        }
        metrics::counter!("cairn_blob_multipart_timing_dropped_total")
            .absolute(stack.blob_local.multipart_timings_dropped_total());
        // Sampled ordinary-object writes expose blob stage waits without putting a
        // clock or ring lock on every request. An interrupted await still records its stage.
        for sample in stack.blob_local.drain_object_write_timings() {
            metrics::histogram!(
                "cairn_blob_object_write_stage_seconds",
                "stage" => sample.stage.as_str(),
                "result" => if sample.completed { "ok" } else { "interrupted" }
            )
            .record(sample.elapsed.as_secs_f64());
        }
        metrics::counter!("cairn_blob_object_write_timing_dropped_total")
            .absolute(stack.blob_local.object_write_timings_dropped_total());
        // Sampled ordinary PUT response-path waits share a selection decision within
        // each request, independently of blob/Writer samples. Stages may be bypassed or
        // evicted, so even stages from a common sampler need not have equal counts.
        for sample in stack.s3.drain_put_timings() {
            metrics::histogram!(
                "cairn_put_stage_seconds",
                "stage" => sample.stage.as_str(),
                "result" => if sample.completed { "ok" } else { "interrupted" }
            )
            .record(sample.elapsed.as_secs_f64());
        }
        metrics::counter!("cairn_put_timing_dropped_total")
            .absolute(stack.s3.put_timings_dropped_total());
        // Refused reads with inconsistent trusted plaintext lengths.
        metrics::counter!("cairn_blob_plaintext_length_mismatch_total")
            .absolute(stack.blob_local.plaintext_length_mismatch_total());

        if let Ok(c) = stack.meta.aggregate_counts().await {
            metrics::gauge!("cairn_buckets").set(c.buckets as f64);
            metrics::gauge!("cairn_objects").set(c.objects as f64);
            metrics::gauge!("cairn_versions").set(c.versions as f64);
            metrics::gauge!("cairn_logical_bytes").set(c.logical_bytes as f64);
            metrics::gauge!("cairn_physical_bytes").set(c.physical_bytes as f64);
            let ratio = if c.physical_bytes > 0 {
                c.logical_bytes as f64 / c.physical_bytes as f64
            } else {
                1.0
            };
            metrics::gauge!("cairn_compression_ratio").set(ratio);
        }

        // Replication health (ARCH 20/26) from the uncapped aggregate (no 10k probe cap). Lag is
        // the age of the oldest still-pending *enqueue* (not its backed-off next_attempt_at, which
        // a retry pushes into the future), so a fresh backlog raises lag immediately. Per-target
        // gauges let an operator see which destination is lagging/failing. The existing target
        // label follows configured destinations; source bucket and key labels stay off the scrape.
        match stack.meta.replication_counts(None).await {
            Ok(c) => {
                metrics::gauge!("cairn_replication_queue_depth").set(c.pending as f64);
                metrics::gauge!("cairn_replication_claimed").set(c.claimed as f64);
                metrics::gauge!("cairn_replication_failed").set(c.failed as f64);
                // Include terminal failures while their rows are retained. This is an outbox
                // entry count, not a durable census of versions that lack replicas.
                metrics::gauge!("cairn_replication_unreplicated")
                    .set((c.pending + c.claimed + c.failed) as f64);
                let lag_secs = if c.oldest_pending_at_ms == 0 {
                    0.0
                } else {
                    let now = clock.now();
                    ((now.as_millis() - c.oldest_pending_at_ms).max(0) as f64) / 1000.0
                };
                metrics::gauge!("cairn_replication_lag_seconds").set(lag_secs);
                let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
                for t in &c.by_target {
                    let target = t.target_arn.as_deref().unwrap_or("env-default").to_owned();
                    seen.insert(target.clone());
                    metrics::gauge!("cairn_replication_pending", "target" => target.clone())
                        .set(t.pending as f64);
                    metrics::gauge!("cairn_replication_failed_by_target", "target" => target)
                        .set(t.failed as f64);
                }
                // Zero any target that was present last tick but has now fully drained out of the
                // aggregate, so its gauges do not stick at their last non-zero value.
                for stale in prev_targets.difference(&seen) {
                    metrics::gauge!("cairn_replication_pending", "target" => stale.clone())
                        .set(0.0);
                    metrics::gauge!("cairn_replication_failed_by_target", "target" => stale.clone())
                        .set(0.0);
                }
                prev_targets = seen;
            }
            Err(e) => tracing::debug!(
                error = metadata_error_code(&e),
                "Could not read replication counts"
            ),
        }
    }
}

/// Exact cleanup shares this existing task with the configured stale-session/credential sweep.
/// Full successful cleanup pages continue promptly; every page yields and checks both deadlines.
async fn sweeper_loop(
    stack: Arc<AppStack>,
    interval: Duration,
    lifetime_secs: i64,
    mut shutdown: watch::Receiver<bool>,
) {
    let clock = SystemClock::new();
    let mut next_sessions = tokio::time::Instant::now() + interval;
    let mut next_cleanup = tokio::time::Instant::now() + STORAGE_CLEANUP_IDLE_INTERVAL;
    loop {
        let wake = next_sessions.min(next_cleanup);
        if !wait_for_interval_or_shutdown(
            wake.saturating_duration_since(tokio::time::Instant::now()),
            &mut shutdown,
        )
        .await
        {
            return;
        }
        if tokio::time::Instant::now() >= next_sessions {
            let pass_shutdown = shutdown.clone();
            let result = tokio::select! {
                biased;
                _ = shutdown.changed() => return,
                result = tokio::time::timeout(MULTIPART_SWEEP_MAX_DURATION, async {
                    // Run this constant-shape deletion before the paged session walk, so a
                    // session backlog exhausting the pass budget cannot starve credentials.
                    let _ = stack.meta.submit(Mutation::DeleteExpiredSessionCredentials {
                        before: clock.now(),
                    }).await;
                    sweep_multipart_once(&stack, clock.now(), lifetime_secs, &pass_shutdown).await
                }) => result,
            };
            match result {
                Ok(report) if report.aborted > 0 => tracing::info!(
                    aborted = report.aborted,
                    attempted = report.attempted,
                    "multipart sweeper aborted stale sessions"
                ),
                Ok(_) => {}
                Err(_) => tracing::warn!(
                    max_seconds = MULTIPART_SWEEP_MAX_DURATION.as_secs(),
                    "multipart sweep reached its fixed time budget"
                ),
            }
            next_sessions = tokio::time::Instant::now() + interval;
        }
        if *shutdown.borrow() {
            return;
        }
        if tokio::time::Instant::now() >= next_cleanup {
            // Dropping this future on timeout/shutdown cannot release an executing blob job's
            // lease. Unacknowledged claims and quota remain durable for retry or startup recovery.
            let result = tokio::select! {
                biased;
                _ = shutdown.changed() => return,
                result = tokio::time::timeout(
                    MULTIPART_SWEEP_MAX_DURATION,
                    crate::multipart_claim_recovery::drain_storage_cleanup(
                        &*stack.meta, &*stack.blob, &stack.storage_generation,
                        stack.storage_lifetime.clone(), MULTIPART_SWEEP_PAGE,
                    ),
                ) => result,
            };
            let full_success = match result {
                Ok(Ok(batch)) => {
                    batch.claimed == MULTIPART_SWEEP_PAGE as usize && batch.retired == batch.claimed
                }
                Ok(Err(_)) => {
                    tracing::warn!(
                        error = "cleanup_batch_failed",
                        "Storage cleanup could not complete the batch"
                    );
                    false
                }
                Err(_) => {
                    tracing::warn!("storage cleanup batch reached its fixed time budget");
                    false
                }
            };
            next_cleanup = tokio::time::Instant::now()
                + if full_success {
                    Duration::ZERO
                } else {
                    STORAGE_CLEANUP_IDLE_INTERVAL
                };
        }
        // A sustained backlog must not monopolize this task or hide a due session/credential pass.
        tokio::task::yield_now().await;
    }
}

#[derive(Default)]
struct MultipartSweepReport {
    attempted: usize,
    aborted: usize,
}

async fn sweep_multipart_once(
    stack: &AppStack,
    now: cairn_types::Timestamp,
    lifetime_secs: i64,
    shutdown: &watch::Receiver<bool>,
) -> MultipartSweepReport {
    let mut report = MultipartSweepReport::default();

    let session_cutoff = now.plus_secs(-lifetime_secs);
    let mut seen_sessions = std::collections::HashSet::new();
    loop {
        if *shutdown.borrow() || report.attempted >= MULTIPART_SWEEP_MAX_ITEMS {
            return report;
        }
        let sessions = match stack
            .meta
            .enumerate_stale_sessions(session_cutoff, MULTIPART_SWEEP_PAGE)
            .await
        {
            Ok(sessions) => sessions,
            Err(error) => {
                tracing::warn!(
                    error = metadata_error_code(&error),
                    "Multipart sweeper could not list stale sessions"
                );
                break;
            }
        };
        let page_full = sessions.len() == MULTIPART_SWEEP_PAGE as usize;
        let mut discovered = 0usize;
        for session in sessions {
            if *shutdown.borrow() || report.attempted >= MULTIPART_SWEEP_MAX_ITEMS {
                return report;
            }
            if !seen_sessions.insert(session.upload_id.as_str().to_owned()) {
                continue;
            }
            discovered += 1;
            report.attempted += 1;
            match stack
                .meta
                .submit(Mutation::AbortMultipart(session.upload_id.clone()))
                .await
            {
                Ok(MutationOutcome::MultipartTerminal(MultipartTerminalOutcome::Aborted)) => {
                    // Terminal removal records exact debt; an active admitted writer keeps
                    // that debt unclaimable until the retained recovery worker proves quiescence.
                    report.aborted += 1;
                }
                Ok(MutationOutcome::MultipartTerminal(MultipartTerminalOutcome::NotOwner)) => {}
                Ok(_) => tracing::warn!(
                    error = "unexpected_multipart_abort_outcome",
                    "Multipart sweeper received an unexpected abort outcome"
                ),
                Err(error) => tracing::warn!(
                    error = metadata_error_code(&error),
                    "Multipart sweeper could not abort a stale upload"
                ),
            }
        }
        if !page_full || discovered == 0 {
            break;
        }
    }
    report
}

/// Why the scrub could not fully verify a version it walked. Every skip is COUNTED and emitted —
/// a silent `continue` is the defect this enum exists to make impossible (ARCH 26.4).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SkipReason {
    /// The version's DEK is sealed under a key that is not on this node's ring right now (a
    /// rotation window, a not-yet-loaded ring entry). NOT corruption — reporting a rotation as bit
    /// rot is a false alarm on a healthy store — so it is skipped and re-tried next pass.
    KeyUnavailable,
    /// A multipart ETag (`{md5}-{n}`) is a hash OF HASHES, not a whole-object digest, so the
    /// re-read bytes cannot be compared to it. The blob is still read end-to-end (readability +
    /// AEAD/CRNB authentication), but no internal digest or full-object supplementary checksum
    /// exists for this legacy row. New multipart rows have an internal ingest digest.
    CompositeEtag,
    /// The row carries no `storage_path` (nothing on this node's disk to re-read).
    NoBlob,
    /// A delete marker: a tombstone with no content.
    DeleteMarker,
    /// The listed version could not be re-read from the metadata store (concurrently deleted, or a
    /// transient store error). Nothing to verify, but it is not a verified version either.
    MetadataUnavailable,
    /// A transient filesystem failure (`BlobError::Io`, `OutOfSpace`) — an fd exhaustion spike, a
    /// full disk, an EIO blip. NOT corruption, for the same reason [`Self::KeyUnavailable`] is not:
    /// the bytes are very likely fine and the condition clears, so paging an operator for bit rot
    /// here is a false alarm on a healthy store. Re-tried next pass. A blob that is *missing*
    /// (`BlobError::NotFound`) is a different thing and IS reported corrupt.
    IoError,
    /// The listed version was superseded or deleted before its blob could be opened (STO-10): a
    /// concurrent delete/overwrite removed the row or replaced its storage path, so the vanished
    /// file is normal lifecycle rather than corruption.
    Superseded,
    /// The local stub was validated; no remote payload was fetched or hashed.
    Archived,
}

impl SkipReason {
    /// The stable metric-label / log-field slug.
    const fn label(self) -> &'static str {
        match self {
            Self::KeyUnavailable => "key_unavailable",
            Self::CompositeEtag => "composite_etag",
            Self::NoBlob => "no_blob",
            Self::DeleteMarker => "delete_marker",
            Self::MetadataUnavailable => "metadata_unavailable",
            Self::IoError => "io_error",
            Self::Superseded => "superseded",
            Self::Archived => "archived",
        }
    }
    /// Every variant, in tally order.
    const ALL: [Self; 8] = [
        Self::KeyUnavailable,
        Self::CompositeEtag,
        Self::NoBlob,
        Self::DeleteMarker,
        Self::MetadataUnavailable,
        Self::IoError,
        Self::Superseded,
        Self::Archived,
    ];
    const fn index(self) -> usize {
        match self {
            Self::KeyUnavailable => 0,
            Self::CompositeEtag => 1,
            Self::NoBlob => 2,
            Self::DeleteMarker => 3,
            Self::MetadataUnavailable => 4,
            Self::IoError => 5,
            Self::Superseded => 6,
            Self::Archived => 7,
        }
    }
}

/// The verdict for one walked version.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ScrubOutcome {
    /// Re-read and the recomputed plaintext MD5 matched the stored ETag.
    Verified,
    /// Read or hash verification FAILED — bit rot, a broken container, a failed AEAD tag, or a
    /// tampered/unopenable key envelope. Carries a stable corruption-kind label.
    Corrupt(&'static str),
    /// Not verifiable this pass; see [`SkipReason`].
    Skipped(SkipReason),
}

/// The per-pass accounting. **INVARIANT: `scanned + skipped()` equals every version the pass
/// walked.** `scanned` counts versions with a conclusive verified or corrupt result; a missing
/// file can count as corrupt without a complete read. `skipped` counts everything else by reason. A
/// pass that verifies nothing must be visibly distinguishable from a pass that verified everything
/// and found nothing wrong — `scanned=0 skipped=N` says the first, `scanned=N skipped=0 corrupt=0`
/// the second. Do not add an un-counted `continue`.
#[derive(Default, Clone, Copy, Debug)]
struct ScrubTally {
    scanned: u64,
    corrupt: u64,
    skipped: [u64; SkipReason::ALL.len()],
}

impl ScrubTally {
    fn record(&mut self, outcome: ScrubOutcome) {
        match outcome {
            ScrubOutcome::Verified => self.scanned += 1,
            ScrubOutcome::Corrupt(_) => {
                self.scanned += 1;
                self.corrupt += 1;
            }
            ScrubOutcome::Skipped(r) => self.skipped[r.index()] += 1,
        }
    }
    fn skipped_total(&self) -> u64 {
        self.skipped.iter().sum()
    }
    fn skipped_for(&self, r: SkipReason) -> u64 {
        self.skipped[r.index()]
    }
    /// Total versions walked — the invariant's left-hand side.
    fn walked(&self) -> u64 {
        self.scanned + self.skipped_total()
    }
}

/// Periodically re-read every committed blob and verify it against the recorded ETag, turning silent
/// on-disk bit-rot into an observable event (ARCH 8.6/26.4). ENCRYPTED versions are verified too:
/// the pass unseals the version's DEK (`cairn_types::sse`) and re-reads through it, so an at-rest /
/// SSE-S3 / SSE-KMS node is covered exactly like a plaintext one. (The pass previously skipped
/// every version carrying an `sse_descriptor` on the theory that a real GET authenticates them —
/// true only for objects someone GETs, which is precisely the population a background scrub is NOT
/// for; on a `CAIRN_ENCRYPT_AT_REST` node that skipped 100% of the store, silently.)
///
/// Whatever cannot be verified is COUNTED with a reason and emitted, never dropped — see
/// [`ScrubTally`]. Enumeration is paged so memory stays flat regardless of store size.
/// Periodically refresh the release-update status (ARCH 28). `tokio::time::interval` ticks
/// immediately, so the first check runs on startup; thereafter every `interval`. Best-effort:
/// `run_once` swallows every error, so an air-gapped node simply never populates the status and the
/// console shows no update hint. A short per-attempt timeout keeps a hung feed from wedging the loop.
async fn update_check_loop(
    stack: Arc<AppStack>,
    url: String,
    interval: Duration,
    allow_internal: bool,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut ticker = tokio::time::interval(interval);
    let attempt_timeout = Duration::from_secs(10);
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                let _ = changed;
                return;
            }
            _ = ticker.tick() => {}
        }
        if *shutdown.borrow() {
            return;
        }
        crate::update_check::run_once(
            &url,
            crate::CAIRN_VERSION,
            allow_internal,
            attempt_timeout,
            &stack.update_status,
        )
        .await;
    }
}

async fn scrub_loop(
    stack: Arc<AppStack>,
    interval: Duration,
    bytes_per_sec: u64,
    mut shutdown: watch::Receiver<bool>,
) {
    use cairn_types::meta::ListQuery;
    while wait_for_interval_or_shutdown(interval, &mut shutdown).await {
        let started = std::time::Instant::now();
        let mut tally = ScrubTally::default();
        // Enumeration failures are coverage lost, not versions verified — count them so a partial
        // pass is never mistaken for a clean one. A bucket-list failure yields an empty walk and
        // STILL emits the pass line below (rather than `continue`-ing silently), so an operator
        // alerting on `scanned == 0` always has a line to see.
        let mut enum_errors: u64 = 0;
        let buckets = match stack.meta.list_buckets(None).await {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(
                    error = metadata_error_code(&e),
                    "Integrity scrub could not list buckets"
                );
                metrics::counter!("cairn_scrub_enumeration_errors_total", "stage" => "buckets")
                    .increment(1);
                enum_errors += 1;
                Vec::new()
            }
        };
        for bucket in &buckets {
            if *shutdown.borrow() {
                return;
            }
            let mut cursor: Option<String> = None;
            let mut vmarker: Option<String> = None;
            loop {
                if *shutdown.borrow() {
                    return;
                }
                let query = ListQuery {
                    prefix: None,
                    delimiter: None,
                    cursor: cursor.clone(),
                    version_id_marker: vmarker.clone(),
                    start_after: None,
                    limit: 500,
                    visible_at: None,
                };
                let page = match stack.meta.list_versions(&bucket.name, &query).await {
                    Ok(p) => p,
                    Err(e) => {
                        tracing::warn!(
                            error = metadata_error_code(&e),
                            "Integrity scrub could not list object versions"
                        );
                        metrics::counter!("cairn_scrub_enumeration_errors_total", "stage" => "versions")
                            .increment(1);
                        enum_errors += 1;
                        break;
                    }
                };
                for s in &page.items {
                    if *shutdown.borrow() {
                        return;
                    }
                    let mut row_id = None;
                    let outcome = if s.is_delete_marker {
                        ScrubOutcome::Skipped(SkipReason::DeleteMarker)
                    } else {
                        match stack
                            .meta
                            .get_version(&bucket.name, &s.key, &s.version_id)
                            .await
                        {
                            Ok(Some(row)) => {
                                let outcome = tokio::select! {
                                    outcome = scrub_local_version(&stack, bucket, &row, bytes_per_sec) => outcome,
                                    _ = shutdown.changed() => return,
                                };
                                if matches!(
                                    outcome,
                                    ScrubOutcome::Corrupt(_)
                                        | ScrubOutcome::Skipped(SkipReason::KeyUnavailable)
                                ) {
                                    // The node-generated row ID identifies the blob without exposing
                                    // a bucket, object key, or client-supplied version identifier.
                                    row_id = uuid::Uuid::parse_str(&row.id).ok();
                                }
                                outcome
                            }
                            Ok(None) => ScrubOutcome::Skipped(SkipReason::MetadataUnavailable),
                            Err(e) => {
                                tracing::warn!(
                                    error = metadata_error_code(&e),
                                    "Integrity scrub could not read metadata for a listed object version"
                                );
                                ScrubOutcome::Skipped(SkipReason::MetadataUnavailable)
                            }
                        }
                    };
                    tally.record(outcome);
                    match outcome {
                        ScrubOutcome::Corrupt(kind) => {
                            metrics::counter!("cairn_scrub_corruption_total", "kind" => kind)
                                .increment(1);
                            tracing::error!(
                                ?row_id,
                                kind,
                                "Integrity scrub found a blob that failed verification"
                            );
                        }
                        ScrubOutcome::Skipped(SkipReason::KeyUnavailable) => {
                            // Loud but not an error: the operator needs to know a rotation window
                            // is shrinking coverage, without a corruption page.
                            tracing::warn!(
                                ?row_id,
                                reason = SkipReason::KeyUnavailable.label(),
                                "Integrity scrub skipped a blob because its data key is unavailable"
                            );
                        }
                        _ => {}
                    }
                }
                match page.next_cursor {
                    Some(c) => {
                        cursor = Some(c);
                        vmarker = page.next_version_id_marker;
                    }
                    None => break,
                }
            }
        }
        metrics::counter!("cairn_scrub_objects_total").increment(tally.scanned);
        // Emitted for EVERY reason, including zeros, so the series exists before the first skip and
        // an alert on it never has to distinguish "no skips" from "no scrub".
        for r in SkipReason::ALL {
            metrics::counter!("cairn_scrub_skipped_total", "reason" => r.label())
                .increment(tally.skipped_for(r));
        }
        // Register both enumeration-stage series each pass (increment(0) is a no-op on the count)
        // so an alert on them exists before the first failure, exactly like the skip series above.
        for stage in ["buckets", "versions"] {
            metrics::counter!("cairn_scrub_enumeration_errors_total", "stage" => stage)
                .increment(0);
        }
        metrics::histogram!("cairn_scrub_pass_seconds").record(started.elapsed().as_secs_f64());
        tracing::info!(
            scanned = tally.scanned,
            corrupt = tally.corrupt,
            skipped = tally.skipped_total(),
            walked = tally.walked(),
            skipped_key_unavailable = tally.skipped_for(SkipReason::KeyUnavailable),
            skipped_composite_etag = tally.skipped_for(SkipReason::CompositeEtag),
            skipped_no_blob = tally.skipped_for(SkipReason::NoBlob),
            skipped_delete_marker = tally.skipped_for(SkipReason::DeleteMarker),
            skipped_metadata_unavailable = tally.skipped_for(SkipReason::MetadataUnavailable),
            skipped_io_error = tally.skipped_for(SkipReason::IoError),
            skipped_superseded = tally.skipped_for(SkipReason::Superseded),
            skipped_archived = tally.skipped_for(SkipReason::Archived),
            enumeration_errors = enum_errors,
            "scrub pass complete"
        );
    }
}

/// Re-read one object version and verify it, decrypting through its own DEK when it is encrypted.
///
/// The read decompresses a CRNB-compressed blob and authenticates an encrypted one (so a corrupt
/// container or a flipped ciphertext byte fails the AEAD tag here). Content verification prefers
/// internal ingest SHA-256, then legacy full-object supplementary checksums, then single-part MD5.
/// Every baseline is over plaintext before compression/encryption.
///
/// Error classification (deliberate — see [`SkipReason::KeyUnavailable`]):
///   * DEK sealed under an off-ring key (`UnknownKeyId`/`Key`/`KeyRotationRequired`) → **skipped**,
///     counted, warned. A rotation window is not bit rot.
///   * A malformed descriptor or a tampered/undersized envelope (`Decrypt` and friends) → **corrupt**:
///     it can never succeed, and it means the row's key material has been damaged.
///   * Open/read/hash failure → **corrupt**. Fails closed: no path returns "verified" on an error.
#[cfg(test)]
async fn scrub_version(
    blobs: &dyn cairn_types::traits::BlobStore,
    crypto: &dyn cairn_types::traits::Crypto,
    row: &cairn_types::object::ObjectVersionRow,
) -> ScrubOutcome {
    scrub_version_paced(blobs, crypto, None, row, 0).await
}

/// Pace logical bytes between chunks without accumulating credit while another object is opened.
/// The caller selects shutdown against the complete future, including blocked reads and sleeps.
async fn scrub_local_version(
    stack: &AppStack,
    bucket: &cairn_types::Bucket,
    row: &cairn_types::ObjectVersionRow,
    bytes_per_sec: u64,
) -> ScrubOutcome {
    if row.storage_class == cairn_types::StorageClass::ColdTier && row.size_logical > 0 {
        let lease = crate::stack::maintenance_lease(
            &stack.storage_generation,
            stack.storage_lifetime.clone(),
        );
        match stack.blob_local.archive_is_stub(bucket, row, lease).await {
            Ok(true) => return ScrubOutcome::Skipped(SkipReason::Archived),
            Err(cairn_types::BlobError::Corruption(_)) => {
                return ScrubOutcome::Corrupt("archive_record");
            }
            Err(cairn_types::BlobError::NotFound) | Ok(false) => {}
            Err(_) => return ScrubOutcome::Skipped(SkipReason::IoError),
        }
    }
    scrub_version_paced(
        &*stack.blob,
        &*stack.crypto,
        Some(&*stack.meta),
        row,
        bytes_per_sec,
    )
    .await
}

async fn scrub_version_paced(
    blobs: &dyn cairn_types::traits::BlobStore,
    crypto: &dyn cairn_types::traits::Crypto,
    meta: Option<&dyn cairn_types::traits::MetadataStore>,
    row: &cairn_types::object::ObjectVersionRow,
    bytes_per_sec: u64,
) -> ScrubOutcome {
    use base64::Engine;
    use cairn_types::error::{BlobError, CryptoError};
    use cairn_types::object::{ChecksumAlgorithm, ChecksumSet};
    use futures_util::StreamExt;

    let Some(path) = row.storage_path.as_ref() else {
        return ScrubOutcome::Skipped(SkipReason::NoBlob);
    };
    // Resolve the DEK BEFORE reading a byte: reading an encrypted blob with `None` yields raw
    // ciphertext at exactly the plaintext length, which would hash to a mismatch and be reported as
    // corruption on a perfectly healthy store. Reuses the one shared descriptor module.
    let cipher = match row.sse_descriptor.as_deref() {
        None => cairn_types::blob::BlobCipher::KnownPlaintext,
        Some(json) => {
            let opened = cairn_types::sse::parse_descriptor(json)
                .and_then(|d| cairn_types::sse::open_blob_cipher(crypto, &d));
            match opened {
                Ok(cipher) => cipher,
                Err(
                    CryptoError::UnknownKeyId | CryptoError::Key | CryptoError::KeyRotationRequired,
                ) => {
                    return ScrubOutcome::Skipped(SkipReason::KeyUnavailable);
                }
                Err(_) => return ScrubOutcome::Corrupt("dek_unopenable"),
            }
        }
    };

    let handle = match blobs
        .open_raw(path, None, cipher, &row.compression, row.size_logical)
        .await
    {
        Ok(h) => h,
        // A blob missing from under its row can be real damage — or the listed version was
        // concurrently deleted/overwritten and its superseded blob reclaimed before this open
        // (STO-10). Re-read the exact version row; only a row still pointing at this same path is
        // genuine missing-blob corruption. A transient FS failure — fd exhaustion, a full or flaky
        // disk — is not bit rot; skip-and-count so it does not page an operator, and re-try.
        Err(BlobError::NotFound) => {
            let Some(meta) = meta else {
                return ScrubOutcome::Corrupt("missing_blob");
            };
            return match meta
                .get_version(&row.bucket, &row.key, &row.version_id)
                .await
            {
                Ok(Some(current)) if current.storage_path.as_ref() == Some(path) => {
                    ScrubOutcome::Corrupt("missing_blob")
                }
                Ok(_) => ScrubOutcome::Skipped(SkipReason::Superseded),
                Err(_) => ScrubOutcome::Skipped(SkipReason::MetadataUnavailable),
            };
        }
        Err(BlobError::Io(_) | BlobError::OutOfSpace) => {
            return ScrubOutcome::Skipped(SkipReason::IoError);
        }
        Err(_) => return ScrubOutcome::Corrupt("open_failed"),
    };
    // Internal ingest digests take precedence. A malformed baseline is damage, never absence.
    // BLAKE3 is authoritative when both columns are populated (the v42 migration never writes
    // both; this explicit precedence only resolves a hand-edited row). New objects carry BLAKE3;
    // legacy rows keep SHA-256.
    let invalid_digest =
        |digest: &String| digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit());
    if row.internal_blake3.as_ref().is_some_and(invalid_digest)
        || row.internal_sha256.as_ref().is_some_and(invalid_digest)
    {
        return ScrubOutcome::Corrupt("invalid_digest");
    }
    let has_baseline = row.internal_blake3.is_some() || row.internal_sha256.is_some();
    let mut full_checksums = Vec::new();
    if !has_baseline {
        for checksum in &row.checksums {
            let expected_len = match checksum.algorithm {
                ChecksumAlgorithm::Crc32 | ChecksumAlgorithm::Crc32c => 4,
                ChecksumAlgorithm::Crc64Nvme => 8,
                ChecksumAlgorithm::Sha1 => 20,
                ChecksumAlgorithm::Sha256 => 32,
            };
            let (encoded, composite) = match checksum.value.rsplit_once('-') {
                Some((digest, count)) => {
                    if count.parse::<u32>().ok().filter(|n| *n > 0).is_none()
                        || checksum.algorithm == ChecksumAlgorithm::Crc64Nvme
                    {
                        return ScrubOutcome::Corrupt("invalid_digest");
                    }
                    (digest, true)
                }
                None => (checksum.value.as_str(), false),
            };
            if !base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .is_ok_and(|digest| digest.len() == expected_len)
            {
                return ScrubOutcome::Corrupt("invalid_digest");
            }
            if !composite {
                full_checksums.push(checksum);
            }
        }
    }
    let set = ChecksumSet(full_checksums.iter().map(|c| c.algorithm).collect());
    let legacy_sha256 = row.internal_blake3.is_none() && row.internal_sha256.is_some();
    let mut hasher = cairn_blob::hash::Hashers::new_for_scrub(&set, legacy_sha256);
    let mut logical_bytes = 0u64;
    let mut body = handle.body;
    while let Some(chunk) = body.next().await {
        match chunk {
            Ok(bytes) => {
                logical_bytes = match logical_bytes.checked_add(bytes.len() as u64) {
                    Some(total) if total <= row.size_logical => total,
                    _ => return ScrubOutcome::Corrupt("length_mismatch"),
                };
                hasher.update(&bytes);
                if bytes_per_sec > 0 && !bytes.is_empty() {
                    tokio::time::sleep(Duration::from_secs_f64(
                        bytes.len() as f64 / bytes_per_sec as f64,
                    ))
                    .await;
                }
            }
            // A decrypt/CRNB failure mid-stream is corruption; a bare I/O read error is transient.
            Err(BlobError::Io(_) | BlobError::OutOfSpace) => {
                return ScrubOutcome::Skipped(SkipReason::IoError);
            }
            Err(_) => return ScrubOutcome::Corrupt("read_failed"),
        }
    }
    if logical_bytes != row.size_logical {
        return ScrubOutcome::Corrupt("length_mismatch");
    }
    let finalized = hasher.finalize();
    let md5 = finalized
        .md5_hex
        .expect("the scrub hasher always computes the MD5");
    if let Some(expected) = &row.internal_blake3 {
        let actual = finalized
            .internal_blake3
            .expect("a BLAKE3 baseline always computes BLAKE3");
        return if actual.eq_ignore_ascii_case(expected) {
            ScrubOutcome::Verified
        } else {
            ScrubOutcome::Corrupt("hash_mismatch")
        };
    }
    if let Some(expected) = &row.internal_sha256 {
        let actual = finalized
            .internal_sha256
            .expect("a legacy SHA-256 baseline always computes SHA-256");
        return if actual.eq_ignore_ascii_case(expected) {
            ScrubOutcome::Verified
        } else {
            ScrubOutcome::Corrupt("hash_mismatch")
        };
    }
    if !full_checksums.is_empty() {
        return if full_checksums
            .iter()
            .all(|expected| finalized.checksums.contains(expected))
        {
            ScrubOutcome::Verified
        } else {
            ScrubOutcome::Corrupt("hash_mismatch")
        };
    }
    // Legacy multipart rows without an ingest baseline remain explicitly unverified. Never hash
    // existing bytes into a new baseline: they may already be damaged.
    if row.etag.is_multipart() {
        return ScrubOutcome::Skipped(SkipReason::CompositeEtag);
    }
    if md5.eq_ignore_ascii_case(row.etag.as_str().trim_matches('"')) {
        ScrubOutcome::Verified
    } else {
        ScrubOutcome::Corrupt("hash_mismatch")
    }
}

/// Periodically apply each bucket's lifecycle rules.
async fn lifecycle_loop(
    stack: Arc<AppStack>,
    interval: Duration,
    mut shutdown: watch::Receiver<bool>,
) {
    let scanner = LifecycleScanner::new();
    let clock = SystemClock::new();
    while wait_for_interval_or_shutdown(interval, &mut shutdown).await {
        if *shutdown.borrow() {
            return;
        }
        let buckets = match stack.meta.list_buckets(None).await {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(
                    error = metadata_error_code(&e),
                    "Lifecycle could not list buckets"
                );
                continue;
            }
        };
        let mut configs = Vec::new();
        for b in &buckets {
            if *shutdown.borrow() {
                return;
            }
            if let Ok(Some(doc)) = stack
                .meta
                .get_bucket_config(&b.name, ConfigAspect::Lifecycle)
                .await
                && let Ok(rules) = cairn_lifecycle::parse_lifecycle(doc.0.as_bytes())
                && !rules.is_empty()
            {
                configs.push(BucketLifecycle::new(b.name.clone(), rules));
            }
        }
        if configs.is_empty() && stack.archive.is_none() {
            continue;
        }
        if *shutdown.borrow() {
            return;
        }
        match scanner
            .run_once(&*stack.meta, &*stack.blob, &clock, &configs)
            .await
        {
            Ok(report) => tracing::info!(?report, "lifecycle scan complete"),
            Err(e) => tracing::warn!(error = metadata_error_code(&e), "Lifecycle scan failed"),
        }
        // Expiration wins over transition. A pending restore must still run if the
        // lifecycle rule has since been removed.
        if let Some(archive) = &stack.archive {
            // Stop between items rather than detaching a blocking exchange mid-barrier.
            archive.run(&stack, &buckets, &clock, &shutdown).await;
        }
    }
}

/// Periodically apply due per-object TTLs.
///
/// This is separate from lifecycle because a bucket can opt into TTL without any lifecycle rules.
/// The read path hides an expired version immediately; this loop reclaims the bytes and inserts
/// versioned-bucket delete markers.
async fn ttl_loop(stack: Arc<AppStack>, interval: Duration, mut shutdown: watch::Receiver<bool>) {
    let scanner = LifecycleScanner::new();
    let clock = SystemClock::new();
    while wait_for_interval_or_shutdown(interval, &mut shutdown).await {
        if *shutdown.borrow() {
            return;
        }
        let buckets = match stack.meta.list_buckets(None).await {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(
                    error = metadata_error_code(&e),
                    "Object TTL sweeper could not list buckets"
                );
                continue;
            }
        };
        let mut ttl_buckets = Vec::new();
        for bucket in buckets {
            if *shutdown.borrow() {
                return;
            }
            if let Ok(Some(doc)) = stack
                .meta
                .get_bucket_config(&bucket.name, ConfigAspect::ObjectTtl)
                .await
                && serde_json::from_str::<ObjectTtlConfig>(&doc.0)
                    .is_ok_and(|config| config.enabled)
            {
                ttl_buckets.push(bucket.name);
            }
        }
        if ttl_buckets.is_empty() {
            continue;
        }
        if *shutdown.borrow() {
            return;
        }
        match scanner
            .run_ttl_once(&*stack.meta, &*stack.blob, &clock, &ttl_buckets)
            .await
        {
            Ok(report) => {
                metrics::counter!("cairn_object_ttl_expired_objects_total")
                    .increment(report.objects_expired);
                metrics::counter!("cairn_object_ttl_expired_versions_total")
                    .increment(report.versions_expired);
                metrics::counter!("cairn_object_ttl_sweep_errors_total").increment(report.errors);
                tracing::info!(?report, "object TTL sweep complete");
            }
            Err(e) => tracing::warn!(error = metadata_error_code(&e), "Object TTL sweep failed"),
        }
    }
}

/// The webhook event-notification delivery worker: drains the `events_outbox` to the configured
/// per-bucket endpoints on a fixed interval (ARCH 20-style). The claim is a cheap indexed query, so
/// the loop is harmless when no bucket has notifications configured (it claims nothing and sleeps).
///
/// Single-worker precondition (NV-02): one sequential loop per metadata store under the single-node
/// node lock. `ClaimWebhookBatch` records no owner token/fencing generation, so a second loop,
/// process, or concurrent claimer could duplicate deliveries or overwrite settlement; claim-token
/// fencing is required first. A claimed row cancelled by shutdown keeps its 300 s lease and is
/// redelivered after expiry (at-least-once, NV-04).
async fn webhook_loop(
    stack: Arc<AppStack>,
    interval: Duration,
    mut shutdown: watch::Receiver<bool>,
) {
    let engine = cairn_webhook::WebhookEngine::new(cairn_webhook::WebhookOpts::default());
    let sink = cairn_webhook::HttpWebhookSink::new(cairn_net::GuardConfig::new(
        stack.allow_internal_endpoints,
    ));
    let clock = SystemClock::new();
    while wait_for_interval_or_shutdown(interval, &mut shutdown).await {
        let mut delivered = 0u64;
        let mut failed = 0u64;
        let mut dropped = 0u64;
        for _ in 0..MAX_DRAIN_PASSES {
            if *shutdown.borrow() {
                break;
            }
            match engine
                .run_until_idle(&*stack.meta, &sink, &*stack.crypto, &clock, 1)
                .await
            {
                Ok(report) if report.is_idle() => break,
                Ok(report) => {
                    delivered += report.delivered;
                    failed += report.failed;
                    dropped += report.dropped;
                }
                Err(e) => {
                    tracing::warn!(
                        error = metadata_error_code(&e),
                        "Webhook delivery could not complete the outbox pass"
                    );
                    break;
                }
            }
        }
        if delivered + failed + dropped > 0 {
            metrics::counter!("cairn_webhook_delivered_total").increment(delivered);
            metrics::counter!("cairn_webhook_failed_total").increment(failed);
            metrics::counter!("cairn_webhook_dropped_total").increment(dropped);
            tracing::info!(delivered, failed, dropped, "webhook delivery progressed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[tokio::test(start_paused = true)]
    async fn histograms_drain_without_scrapes_and_stop_on_shutdown() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let histogram =
            metrics::with_local_recorder(&recorder, || metrics::histogram!("test_latency"));
        let (stop, shutdown) = watch::channel(false);
        let worker = handle.clone();
        let request_thread = std::thread::current().id();
        let (tx, rx) = std::sync::mpsc::channel();
        let mut drains = 0;
        let start = tokio::time::Instant::now();
        histogram.record(1.0);
        histogram_upkeep(shutdown, move || {
            worker.run_upkeep();
            tx.send(std::thread::current().id()).unwrap();
            drains += 1;
            if drains == 2 {
                stop.send(true).unwrap();
            } else {
                histogram.record(2.0);
            }
        })
        .await;
        let threads: Vec<_> = rx.try_iter().collect();
        assert_eq!(threads.len(), 2);
        assert!(threads.iter().all(|id| *id != request_thread));
        assert!(start.elapsed() >= Duration::from_secs(10));
        let scrape = handle.render();
        assert!(scrape.lines().any(|line| line == "test_latency_count 2"));
        assert!(scrape.lines().any(|line| line == "test_latency_sum 3"));
    }

    /// Structural guard for NV-02: the webhook outbox has no claim fencing, so the server must
    /// keep exactly one delivery loop spawn site and keep the single-worker invariant documented.
    #[test]
    fn webhook_delivery_has_a_single_spawn_site() {
        let source = include_str!("background.rs");
        let loop_name = concat!("webhook", "_loop(");
        assert_eq!(
            source.matches(loop_name).count(),
            2,
            "expected one webhook_loop definition and one spawn call; a second worker requires claim fencing (NV-02)"
        );
        let delivery_label = concat!("\"webhook", " delivery\"");
        assert_eq!(
            source.matches(delivery_label).count(),
            1,
            "only one webhook delivery task may be spawned (NV-02)"
        );
        assert!(source.contains(concat!("Single-worker", " invariant (NV-02)")));
    }

    #[test]
    fn wal_size_trigger_probes_each_second_without_changing_interval_only_mode() {
        let interval = Duration::from_secs(300);
        assert_eq!(
            checkpoint_poll_interval(interval, 64 * 1024 * 1024),
            Duration::from_secs(1)
        );
        assert_eq!(checkpoint_poll_interval(interval, 0), interval);
        assert_eq!(
            checkpoint_poll_interval(Duration::from_millis(250), 1),
            Duration::from_millis(250)
        );
    }

    #[test]

    fn wal_backpressure_gate_is_per_shard_not_combined() {
        let mut paused = vec![false, false, false];
        // Only shard 0 is over the high-water mark: only shard 0 pauses; the combined sum being
        // above the threshold must not stall unrelated healthy shards.
        let actions = apply_shard_backpressure(&[Some(300), Some(10), None], &mut paused, 256, 64);
        assert_eq!(actions, vec![(0, true)]);
        assert_eq!(paused, vec![true, false, false]);

        // Shard 0 resumes at its low-water mark; shard 1 crossing high pauses only shard 1.
        let actions =
            apply_shard_backpressure(&[Some(64), Some(256), Some(500)], &mut paused, 256, 64);
        assert_eq!(actions, vec![(0, false), (1, true), (2, true)]);
        assert_eq!(paused, vec![false, true, true]);
    }

    #[test]
    fn retention_seconds_convert_without_wraparound() {
        assert_eq!(retention_ms_from_secs(0), 0);
        assert_eq!(retention_ms_from_secs(1), 1_000);
        assert_eq!(retention_ms_from_secs(u64::MAX), i64::MAX);
        assert_eq!(
            retention_ms_from_secs(i64::MAX as u64 / 1000),
            9_223_372_036_854_775_000
        );
        assert_eq!(
            retention_ms_from_secs(9_223_372_036_854_775),
            9_223_372_036_854_775_000
        );
    }

    #[tokio::test]
    async fn wal_write_pause_guard_releases_writer_on_drop() {
        use cairn_types::traits::MetadataStore;
        let store = Arc::new(cairn_meta::open_in_memory().unwrap());
        let stores = [store.clone()];
        let mut pause = WalWritePause::new(&stores);
        pause.pause();
        assert!(pause.is_paused());
        let mut submit = tokio::spawn({
            let store = store.clone();
            async move {
                store
                    .submit(Mutation::SetAccountPublicAccessBlock(Default::default()))
                    .await
            }
        });
        tokio::task::yield_now().await;
        assert!(
            !submit.is_finished(),
            "paused writer must hold new mutations until admission resumes"
        );
        drop(pause);
        let outcome = tokio::time::timeout(Duration::from_secs(2), &mut submit)
            .await
            .expect("drop must resume admission")
            .expect("submit task")
            .expect("submit succeeds");
        assert!(matches!(outcome, MutationOutcome::Ack));
    }

    #[tokio::test]
    async fn aborting_a_task_holding_wal_write_pause_resumes_writer() {
        use cairn_types::traits::MetadataStore;
        let store = Arc::new(cairn_meta::open_in_memory().unwrap());
        let stores = [store.clone()];
        let mut pause = WalWritePause::new(&stores);
        pause.pause();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let _pause = pause;
            let _ = started_tx.send(());
            std::future::pending::<()>().await;
        });
        started_rx.await.unwrap();
        let mut submit = tokio::spawn({
            let store = store.clone();
            async move {
                store
                    .submit(Mutation::SetAccountPublicAccessBlock(Default::default()))
                    .await
            }
        });
        tokio::task::yield_now().await;
        assert!(!submit.is_finished(), "paused task blocks admission");
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        let outcome = tokio::time::timeout(Duration::from_secs(2), &mut submit)
            .await
            .expect("aborting the paused task must drop the guard and resume writes")
            .expect("submit task")
            .expect("submit succeeds");
        assert!(matches!(outcome, MutationOutcome::Ack));
    }

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn test_sink_runtime() -> cairn_replication::ReplicationSinkRuntime {
        Config::default().replication_sink_runtime()
    }

    #[tokio::test]
    async fn task_set_joins_cooperative_workers_then_aborts_and_awaits_overruns() {
        let cooperative_finished = Arc::new(AtomicBool::new(false));
        let overrun_dropped = Arc::new(AtomicBool::new(false));
        let (overrun_started_tx, overrun_started_rx) = tokio::sync::oneshot::channel();
        let mut tasks = TaskSet::default();

        let cooperative_finished_task = Arc::clone(&cooperative_finished);
        tasks.spawn("cooperative", async move {
            cooperative_finished_task.store(true, Ordering::SeqCst);
        });
        let overrun_dropped_task = Arc::clone(&overrun_dropped);
        tasks.spawn("overrun", async move {
            let _drop_flag = DropFlag(overrun_dropped_task);
            let _ = overrun_started_tx.send(());
            std::future::pending::<()>().await;
        });

        overrun_started_rx.await.expect("overrun task started");
        tokio::task::yield_now().await;
        assert!(cooperative_finished.load(Ordering::SeqCst));

        // Both tasks have reached deterministic states before the short shared deadline begins.
        // The overrun's drop flag proves `abort()` was followed by awaiting the cancelled handle.
        let report = tasks.join_or_abort(Duration::from_millis(10)).await;
        assert_eq!(
            report,
            TaskShutdownReport {
                completed: 1,
                cancelled: 1,
                failed: 0,
            }
        );
        assert!(overrun_dropped.load(Ordering::SeqCst));
        assert!(tasks.tasks.is_empty(), "no background handle may detach");
    }

    #[tokio::test]
    async fn dropping_task_set_aborts_workers_instead_of_detaching_them() {
        let dropped = Arc::new(AtomicBool::new(false));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let dropped_task = Arc::clone(&dropped);
        let mut tasks = TaskSet::default();
        tasks.spawn("orphan guard", async move {
            let _drop_flag = DropFlag(dropped_task);
            let _ = started_tx.send(());
            std::future::pending::<()>().await;
        });
        started_rx.await.expect("worker started");

        drop(tasks);
        tokio::task::yield_now().await;
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn interval_wait_never_starts_a_pass_after_shutdown_is_visible() {
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        shutdown_tx.send(true).unwrap();

        assert!(!wait_for_interval_or_shutdown(Duration::from_secs(3_600), &mut shutdown_rx).await);
    }

    mod storage_sweep {
        use super::*;
        use cairn_types::meta::{InitialObjectState, Precondition};
        use cairn_types::storage::io::{StorageIoLease, StorageIoWatch};
        use cairn_types::storage::{
            PlannedStorageWrite, StorageAdmission, StorageMutation, StorageToken,
            StorageWriteTarget,
        };
        use cairn_types::{Timestamp, UserId};

        async fn fixture() -> (tempfile::TempDir, Config, Arc<AppStack>) {
            let dir = tempfile::tempdir().unwrap();
            let cfg = Config {
                data_dir: dir.path().join("data"),
                db_path: dir.path().join("data/cairn.db"),
                master_key: Some("41".repeat(32).into()),
                ..Config::default()
            };
            let node =
                Arc::new(crate::node_lock::NodeLock::acquire(&cfg.data_dir, &cfg.db_path).unwrap());
            let stack = Arc::new(crate::stack::build(&cfg, node).await.unwrap());
            stack
                .meta
                .submit(Mutation::CreateBucket(Box::new(cairn_types::Bucket {
                    name: BucketName::parse("sweep").unwrap(),
                    owner_id: UserId("owner".into()),
                    created_at: Timestamp(1),
                    incarnation_id: cairn_types::BucketIncarnationId::generate(),
                    versioning: cairn_types::VersioningState::Unversioned,
                    ownership_mode: cairn_types::OwnershipMode::BucketOwnerEnforced,
                    region: "us-east-1".into(),
                    compression: None,
                })))
                .await
                .unwrap();
            (dir, cfg, stack)
        }

        /// PERF-09: unchanged stored target documents reuse the already-built TLS sinks; a
        /// changed document invalidates the signature and rebuilds from the new target.
        #[tokio::test]
        async fn stored_target_sink_cache_reuses_sinks_until_target_config_changes() {
            use cairn_types::bucket::ConfigDoc;
            let (_dir, cfg, stack) = fixture().await;
            let bucket = BucketName::parse("sweep").unwrap();
            let runtime = cfg.replication_sink_runtime();
            let make_target = |endpoint: &str, dest_bucket: &str| {
                cairn_replication::seal_target(
                    &stack.crypto,
                    cairn_replication::RemoteTargetInput {
                        endpoint: endpoint.to_owned(),
                        region: "us-east-1".to_owned(),
                        dest_bucket: dest_bucket.to_owned(),
                        access_key_id: "AKIACACHE".to_owned(),
                        secret: cairn_types::SecretString::from("secret-key"),
                        ca_cert_pem: None,
                        insecure_skip_verify: false,
                        reject_ttl_objects: false,
                    },
                )
                .unwrap()
            };
            let target = make_target("https://one.example.com:9000", "dest-one");
            stack
                .meta
                .submit(Mutation::SetBucketConfig {
                    bucket: bucket.clone(),
                    aspect: ConfigAspect::ReplicationTargets,
                    doc: Some(ConfigDoc(cairn_replication::serialize_targets(
                        std::slice::from_ref(&target),
                    ))),
                })
                .await
                .unwrap();
            let mut cache = StoredSinkCache::default();
            let first = resolve_stored_target_sinks(&stack, &runtime, &mut cache).await;
            let first_sink = first.get(&target.arn).expect("target sink built");
            let second = resolve_stored_target_sinks(&stack, &runtime, &mut cache).await;
            let second_sink = second.get(&target.arn).expect("cached target sink");
            assert!(
                Arc::ptr_eq(first_sink, second_sink),
                "unchanged target config must reuse the built sink"
            );
            assert_eq!(first_sink.dest_for("sweep"), "dest-one");

            let changed = make_target("https://two.example.com:9000", "dest-two");
            stack
                .meta
                .submit(Mutation::SetBucketConfig {
                    bucket: bucket.clone(),
                    aspect: ConfigAspect::ReplicationTargets,
                    doc: Some(ConfigDoc(cairn_replication::serialize_targets(
                        std::slice::from_ref(&changed),
                    ))),
                })
                .await
                .unwrap();
            let third = resolve_stored_target_sinks(&stack, &runtime, &mut cache).await;
            let third_sink = third.get(&changed.arn).expect("rebuilt changed target");
            assert_eq!(third_sink.dest_for("sweep"), "dest-two");
            assert!(
                !Arc::ptr_eq(first_sink, third_sink),
                "changed target config must invalidate the cached sink"
            );
        }

        fn cleanup_counts(cfg: &Config) -> (u64, u64) {
            let db = rusqlite::Connection::open_with_flags(
                &cfg.db_path,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            db.query_row(
                "SELECT COUNT(*),COUNT(claim_token) FROM storage_cleanups",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap()
        }

        async fn admit(
            stack: &AppStack,
            key: &str,
        ) -> (
            PlannedStorageWrite,
            StorageAdmission,
            StorageIoWatch,
            StorageIoLease,
        ) {
            let planned = stack
                .blob
                .plan_write(
                    BucketName::parse("sweep").unwrap(),
                    stack.storage_generation.clone(),
                    StorageWriteTarget::Object {
                        key: ObjectKey::parse(key).unwrap(),
                        version_id: VersionId::null(),
                        row_id: StorageToken::generate().as_str().to_owned(),
                    },
                )
                .unwrap();
            let plan = planned.plan();
            let MutationOutcome::StorageAdmission(receipt @ StorageAdmission::Granted(_)) = stack
                .meta
                .submit(Mutation::Storage {
                    bucket: plan.bucket.clone(),
                    operation: StorageMutation::Reserve {
                        plan: Box::new(plan.clone()),
                        now: Timestamp(1),
                    },
                })
                .await
                .unwrap()
            else {
                panic!("fixture admission failed");
            };
            let (watch, lease) = StorageIoWatch::new(
                plan.attempt.clone(),
                plan.generation.clone(),
                stack.storage_lifetime.clone(),
            );
            (planned, receipt, watch, lease)
        }

        async fn abandon_before_creation(stack: &AppStack, key: &str) {
            let (planned, _receipt, mut watch, lease) = admit(stack, key).await;
            drop(lease);
            assert_eq!(
                stack
                    .meta
                    .submit(Mutation::Storage {
                        bucket: planned.plan().bucket.clone(),
                        operation: StorageMutation::Resolve {
                            quiescence: watch.quiescent().await
                        },
                    })
                    .await
                    .unwrap(),
                MutationOutcome::StorageUpdated { applied: true }
            );
        }

        async fn publish_and_delete(
            stack: &AppStack,
            root: &std::path::Path,
        ) -> std::path::PathBuf {
            let (planned, receipt, _watch, lease) = admit(stack, "deleted").await;
            let plan = planned.plan().clone();
            let staged = stack
                .blob
                .stage(
                    planned.admit(receipt, lease).unwrap().into(),
                    Box::pin(futures_util::stream::once(async {
                        Ok(bytes::Bytes::from_static(b"durable"))
                    })),
                    cairn_types::StageOptions::default(),
                )
                .await
                .unwrap();
            let StorageWriteTarget::Object {
                key,
                version_id,
                row_id,
            } = &plan.target
            else {
                unreachable!()
            };
            let row = cairn_types::ObjectVersionRow {
                id: row_id.clone(),
                bucket: plan.bucket.clone(),
                key: key.clone(),
                version_id: version_id.clone(),
                is_latest: true,
                is_delete_marker: false,
                size_logical: staged.size_logical,
                size_physical: staged.size_physical,
                etag: staged.etag,
                content_type: "application/octet-stream".into(),
                content_encoding: None,
                cache_control: None,
                content_disposition: None,
                content_language: None,
                expires: None,
                expire_at: None,
                storage_path: Some(staged.storage_path.clone()),
                compression: staged.compression,
                storage_class: cairn_types::StorageClass::Standard,
                cold_locator: None,
                owner_id: UserId("owner".into()),
                user_metadata: Vec::new(),
                acl: None,
                checksums: Vec::new(),
                sse_descriptor: None,
                replication_status: None,
                internal_blake3: Some(staged.internal_blake3),
                internal_sha256: None,
                replicated_at: None,
                created_at: Timestamp(1),
                updated_at: Timestamp(1),
                multipart_parts: None,
            };
            assert!(matches!(
                stack
                    .meta
                    .submit(Mutation::PublishStorageWrite {
                        plan: Box::new(plan.clone()),
                        operation: Box::new(Mutation::PutObjectVersion {
                            row: Box::new(row),
                            precondition: Precondition::default(),
                            initial_state: InitialObjectState::default(),
                            replication: Vec::new(),
                        }),
                        index_spool: cairn_types::blob::IndexSpoolState::Materialized,
                        activity: None,
                        webhooks: Vec::new(),
                    })
                    .await
                    .unwrap(),
                MutationOutcome::Put { .. }
            ));
            assert!(matches!(
                stack
                    .meta
                    .submit(Mutation::DeleteVersion {
                        bucket: plan.bucket,
                        key: key.clone(),
                        version_id: version_id.clone(),
                        expected_row_id: Some(row_id.clone()),
                        expected_updated_at: None,
                        require_sole_key_version: false,
                        now: Timestamp(2),
                        bypass: cairn_types::GovernanceBypass::Denied,
                    })
                    .await
                    .unwrap(),
                MutationOutcome::Deleted { .. }
            ));
            let path = root.join(staged.storage_path.as_str());
            assert!(
                path.exists(),
                "metadata deletion must leave physical debt for the sweeper"
            );
            path
        }

        async fn wait_empty(cfg: &Config) {
            tokio::time::timeout(Duration::from_secs(15), async {
                while cleanup_counts(cfg).0 != 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("cleanup backlog must not wait for the hourly session interval");
        }

        #[tokio::test]
        async fn default_hourly_session_interval_cleans_real_deleted_blob_and_multiple_pages() {
            let (_dir, cfg, stack) = fixture().await;
            assert_eq!(cfg.multipart_sweep_interval_secs, 3_600);
            let path = publish_and_delete(&stack, &cfg.data_dir).await;
            // Each admitted, abandoned-before-create attempt contributes three exact aliases.
            // The setup is operation-capped and creates no payload files for the backlog.
            for index in 0..(MULTIPART_SWEEP_PAGE / 3 + 2) {
                abandon_before_creation(&stack, &format!("pending-{index}")).await;
            }
            assert!(cleanup_counts(&cfg).0 > u64::from(MULTIPART_SWEEP_PAGE));
            let (stop, rx) = watch::channel(false);
            let worker = tokio::spawn(sweeper_loop(
                stack,
                Duration::from_secs(cfg.multipart_sweep_interval_secs),
                86_400,
                rx,
            ));
            wait_empty(&cfg).await;
            assert!(!path.exists());
            stop.send(true).unwrap();
            tokio::time::timeout(Duration::from_secs(2), worker)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(cleanup_counts(&cfg), (0, 0));
        }

        #[tokio::test]
        async fn locked_cleanup_keeps_debt_until_physical_exclusion_is_available() {
            let (_dir, cfg, stack) = fixture().await;
            let path = publish_and_delete(&stack, &cfg.data_dir).await;
            let file = cairn_blob::open_readonly_nofollow(&path).unwrap();
            cairn_blob::try_lock_exclusive(&file).unwrap();
            let batch = crate::multipart_claim_recovery::drain_storage_cleanup(
                &*stack.meta,
                &*stack.blob,
                &stack.storage_generation,
                stack.storage_lifetime.clone(),
                MULTIPART_SWEEP_PAGE,
            )
            .await
            .unwrap();
            // A plaintext object is one inline file, so its plan owns three exact journal names
            // (staging alias, final data, index spool) rather than the five of the two-file layout
            // (staging tmp, sidecar tmp, final data, final sidecar, index spool). The locked data
            // file is the one that cannot retire.
            assert_eq!((batch.claimed, batch.retired), (3, 2));
            assert_eq!(cleanup_counts(&cfg), (1, 1));
            assert!(path.exists());
            drop(file);
            // An exclusive new generation invalidates the failed claim without forgiving debt.
            let generation = crate::stack::begin_storage_generation(&*stack.meta)
                .await
                .unwrap();
            assert_eq!(cleanup_counts(&cfg), (1, 0));
            let batch = crate::multipart_claim_recovery::drain_storage_cleanup(
                &*stack.meta,
                &*stack.blob,
                &generation,
                stack.storage_lifetime.clone(),
                MULTIPART_SWEEP_PAGE,
            )
            .await
            .unwrap();
            assert_eq!((batch.claimed, batch.retired), (1, 1));
            assert_eq!(cleanup_counts(&cfg), (0, 0));
            assert!(!path.exists());
        }

        #[tokio::test]
        async fn already_visible_stop_prevents_cleanup_claims() {
            let (_dir, cfg, stack) = fixture().await;
            let path = publish_and_delete(&stack, &cfg.data_dir).await;
            let before = cleanup_counts(&cfg);
            // Three journal names for an inline plaintext object: staging alias, final data, spool.
            assert_eq!(before, (3, 0));
            let (stop, rx) = watch::channel(false);
            stop.send(true).unwrap();
            sweeper_loop(stack, Duration::from_secs(3_600), 86_400, rx).await;
            assert_eq!(cleanup_counts(&cfg), before);
            assert!(path.exists());
        }
    }

    #[test]
    fn finalization_report_cannot_claim_success_after_any_incomplete_tail() {
        assert!(FinalizeReport::default().is_complete());
        assert!(
            !FinalizeReport {
                request_metric_failures: 1,
                ..FinalizeReport::default()
            }
            .is_complete()
        );
        assert!(
            !FinalizeReport {
                checkpoint_busy: 1,
                ..FinalizeReport::default()
            }
            .is_complete()
        );
        assert!(
            !FinalizeReport {
                timed_out: true,
                ..FinalizeReport::default()
            }
            .is_complete()
        );
        assert!(
            !BackgroundShutdownReport {
                worker_report: TaskShutdownReport {
                    cancelled: 1,
                    ..TaskShutdownReport::default()
                },
                finalization: FinalizeReport::default(),
            }
            .is_complete(),
            "a cancelled worker must reach the process-level shutdown result"
        );
    }

    fn target(name: &str, dest_bucket: &str, endpoint: &str) -> ReplicationTarget {
        ReplicationTarget {
            name: name.to_owned(),
            endpoint: endpoint.to_owned(),
            region: "us-east-1".to_owned(),
            dest_bucket: dest_bucket.to_owned(),
            access_key: "AKID".to_owned(),
            secret: "secret".into(),
            ca_path: None,
            insecure_skip_verify: false,
        }
    }

    fn sinks(targets: &[ReplicationTarget]) -> Vec<(ReplicationTarget, Arc<HttpS3Sink>)> {
        let runtime = test_sink_runtime();
        targets
            .iter()
            .map(|t| {
                let sink = HttpS3Sink::new(target_sink_cfg(t, false, false), runtime.clone())
                    .expect("target sink builds");
                (t.clone(), Arc::new(sink))
            })
            .collect()
    }

    /// A bucket's destination is matched to a target by its `dest_bucket`, then by `name`.
    #[test]
    fn match_target_by_dest_bucket_then_name() {
        let targets = [
            target("west", "mirror-west", "https://s3.west.example"),
            target("east", "mirror-east", "http://s3.east.example:9000"),
        ];
        let built = sinks(&targets);

        // Match by destination bucket name.
        let m = match_target(&built, "mirror-west").expect("dest-bucket match");
        assert_eq!(m.dest_for("any"), "mirror-west");

        // Match by target name (a rule that names the target rather than the bucket).
        let m = match_target(&built, "east").expect("name match");
        assert_eq!(m.dest_for("any"), "mirror-east");

        // No match for an unknown destination.
        assert!(match_target(&built, "nowhere").is_none());
    }

    /// `target_sink_cfg` carries the target's endpoint, credentials, and TLS trust knobs through to
    /// the sink config, with an empty per-source map (a target is one fixed destination).
    #[test]
    fn target_sink_cfg_carries_trust_knobs() {
        let mut t = target("secure", "mirror", "https://s3.secure.example");
        t.insecure_skip_verify = true;
        let cfg = target_sink_cfg(&t, false, false);
        assert_eq!(cfg.endpoint, "https://s3.secure.example");
        assert_eq!(cfg.dest_bucket, "mirror");
        assert!(cfg.dest_buckets.is_empty());
        assert!(cfg.insecure_skip_verify);
        assert!(cfg.ca_cert_path.is_none());

        let mut t = target("ca", "mirror", "https://s3.ca.example");
        t.ca_path = Some(std::path::PathBuf::from("/etc/ca.pem"));
        let cfg = target_sink_cfg(&t, false, false);
        assert_eq!(
            cfg.ca_cert_path,
            Some(std::path::PathBuf::from("/etc/ca.pem"))
        );
        assert!(!cfg.insecure_skip_verify);
    }

    /// The multi-target sink routes a known source bucket to its target sink and an unknown one to
    /// the default; with neither, resolution is a terminal error (never a silent drop).
    #[test]
    fn multi_target_sink_routes_and_falls_back() {
        let targets = [target("west", "mirror-west", "https://s3.west.example")];
        let built = sinks(&targets);
        let west = Arc::clone(&built[0].1);
        let default = Arc::new(
            HttpS3Sink::new(
                cairn_replication::S3SinkConfig {
                    endpoint: "http://default.example:9000".to_owned(),
                    dest_bucket: "fallback".to_owned(),
                    dest_buckets: HashMap::new(),
                    region: "us-east-1".to_owned(),
                    access_key_id: "AKID".to_owned(),
                    secret_access_key: "secret".into(),
                    ca_cert_path: None,
                    ca_cert_pem: None,
                    insecure_skip_verify: false,
                    reject_ttl_objects: false,
                    allow_internal_endpoints: false,
                    allow_plaintext_sse_over_http: false,
                },
                test_sink_runtime(),
            )
            .unwrap(),
        );

        let mut routes = HashMap::new();
        routes.insert(("logs".to_owned(), "rule-1".to_owned()), Arc::clone(&west));
        let sink = StoredTargetRouter {
            by_arn: HashMap::new(),
            env_routes: routes,
            default: Some(default),
            blocked_buckets: std::collections::HashSet::new(),
        };

        // Routed (bucket, rule) -> its target sink; unrouted -> the default sink.
        assert_eq!(
            sink.sink_for_bucket("logs", "rule-1")
                .unwrap()
                .dest_for("x"),
            "mirror-west"
        );
        assert_eq!(
            sink.sink_for_bucket("other", "rule-1")
                .unwrap()
                .dest_for("x"),
            "fallback"
        );

        // A blocked bucket fails closed as retryable `Unavailable` even when a default exists,
        // instead of shipping to the wrong default destination.
        let blocked = StoredTargetRouter {
            by_arn: HashMap::new(),
            env_routes: HashMap::new(),
            default: sink.default.clone(),
            blocked_buckets: std::collections::HashSet::from(["broken".to_owned()]),
        };
        assert!(matches!(
            blocked.sink_for_bucket("broken", "rule-1").unwrap_err(),
            ReplicationError::Unavailable(_)
        ));

        // With no default, an unrouted bucket is a terminal failure.
        let sink = StoredTargetRouter {
            by_arn: HashMap::new(),
            env_routes: HashMap::new(),
            default: None,
            blocked_buckets: std::collections::HashSet::new(),
        };
        let err = sink.sink_for_bucket("orphan", "rule-1").unwrap_err();
        assert!(matches!(err, ReplicationError::Terminal(_)));
    }

    /// Two plain-destination rules for the same source bucket route their own entries to their own
    /// destinations instead of the first enabled rule swallowing both.
    #[test]
    fn router_routes_by_exact_rule_id_not_first_bucket_rule() {
        let sink_a = test_sink("https://a.example:9000", "dest-a");
        let sink_b = test_sink("https://b.example:9000", "dest-b");
        let mut env_routes = HashMap::new();
        env_routes.insert(
            ("logs".to_owned(), "rule-a".to_owned()),
            Arc::clone(&sink_a),
        );
        env_routes.insert(
            ("logs".to_owned(), "rule-b".to_owned()),
            Arc::clone(&sink_b),
        );
        let router = StoredTargetRouter {
            by_arn: HashMap::new(),
            env_routes,
            default: Some(test_sink("https://default.example:9000", "fallback")),
            blocked_buckets: std::collections::HashSet::new(),
        };
        assert_eq!(
            router
                .sink_for_bucket("logs", "rule-a")
                .unwrap()
                .dest_for("logs"),
            "dest-a"
        );
        assert_eq!(
            router
                .sink_for_bucket("logs", "rule-b")
                .unwrap()
                .dest_for("logs"),
            "dest-b"
        );
    }

    #[tokio::test]
    async fn legacy_router_forwards_exact_remote_upload_cleanup() {
        use cairn_types::replication_upload::{RemoteMultipartDestination, RemoteMultipartUpload};
        use http_body_util::Full;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let peer = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let service = hyper::service::service_fn(
                |request: http::Request<hyper::body::Incoming>| async move {
                    let (status, body) = if request.method() == http::Method::DELETE {
                        assert_eq!(
                            request.uri().path_and_query().unwrap().as_str(),
                            "/dest/key?uploadId=receipt"
                        );
                        (204, "")
                    } else {
                        assert_eq!(request.method(), http::Method::GET);
                        assert_eq!(
                            request.uri().path_and_query().unwrap().as_str(),
                            "/dest/key?max-parts=1&uploadId=receipt"
                        );
                        (
                            200,
                            "<ListPartsResult><IsTruncated>false</IsTruncated></ListPartsResult>",
                        )
                    };
                    Ok::<_, std::convert::Infallible>(
                        http::Response::builder()
                            .status(status)
                            .body(Full::new(bytes::Bytes::from_static(body.as_bytes())))
                            .unwrap(),
                    )
                },
            );
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(hyper_util::rt::TokioIo::new(socket), service)
                .await;
        });
        let configured = target("legacy", "dest", &endpoint);
        let sink = Arc::new(
            HttpS3Sink::new(
                target_sink_cfg(&configured, true, false),
                test_sink_runtime(),
            )
            .unwrap(),
        );
        let router = StoredTargetRouter {
            by_arn: HashMap::new(),
            env_routes: HashMap::new(),
            default: Some(sink),
            blocked_buckets: std::collections::HashSet::new(),
        };
        let mut upload = RemoteMultipartUpload {
            id: "attempt".to_owned(),
            outbox_id: "outbox".to_owned(),
            origin_token: cairn_types::id::ReplicationClaimToken::generate(),
            destination: RemoteMultipartDestination {
                bucket: BucketName::parse("source").unwrap(),
                key: cairn_types::ObjectKey::parse("key").unwrap(),
                target_arn: None,
                endpoint,
                destination_bucket: "dest".to_owned(),
            },
            upload_id: Some("receipt".to_owned()),
            cleanup_token: None,
            lease_until: None,
            next_attempt_at: cairn_types::Timestamp(0),
            orphan_reported: false,
            last_error: None,
        };
        router
            .sink_for(None)
            .unwrap()
            .abort_multipart(&upload)
            .await
            .unwrap();
        // A changed route must be retained as cleanup debt instead of using credentials elsewhere.
        upload.destination.destination_bucket = "changed".to_owned();
        assert!(
            router
                .sink_for(None)
                .unwrap()
                .abort_multipart(&upload)
                .await
                .is_err()
        );
        peer.abort();
    }

    fn test_sink(endpoint: &str, dest: &str) -> Arc<HttpS3Sink> {
        Arc::new(
            HttpS3Sink::new(
                cairn_replication::S3SinkConfig {
                    endpoint: endpoint.to_owned(),
                    dest_bucket: dest.to_owned(),
                    dest_buckets: HashMap::new(),
                    region: "us-east-1".to_owned(),
                    access_key_id: "AKID".to_owned(),
                    secret_access_key: "secret".into(),
                    ca_cert_path: None,
                    ca_cert_pem: None,
                    insecure_skip_verify: false,
                    reject_ttl_objects: false,
                    allow_internal_endpoints: false,
                    allow_plaintext_sse_over_http: false,
                },
                test_sink_runtime(),
            )
            .unwrap(),
        )
    }

    /// An entry routes to the sink for ITS target ARN (per-entry), so one source can fan out to
    /// several distinct targets; an ARN with no sink terminates; an ARN-less (env) entry falls back
    /// to the source-bucket route, then the env default (ARCH 20.4/20.5).
    #[test]
    fn router_routes_per_entry_arn_then_falls_back_to_env() {
        let target_a = test_sink("https://a.example:9000", "dest-a");
        let target_b = test_sink("https://b.example:9000", "dest-b");
        let env_sink = test_sink("https://env.example:9000", "env-dest");
        let default_sink = test_sink("https://default.example:9000", "default-dest");

        let mut by_arn = HashMap::new();
        by_arn.insert(
            "arn:cairn:replication:us-east-1:aaaa:dest-a".to_owned(),
            Arc::clone(&target_a),
        );
        by_arn.insert(
            "arn:cairn:replication:us-east-1:bbbb:dest-b".to_owned(),
            Arc::clone(&target_b),
        );
        let mut env_routes = HashMap::new();
        env_routes.insert(
            ("metrics".to_owned(), "rule-1".to_owned()),
            Arc::clone(&env_sink),
        );
        let router = StoredTargetRouter {
            by_arn,
            env_routes,
            default: Some(Arc::clone(&default_sink)),
            blocked_buckets: std::collections::HashSet::new(),
        };

        // Two different ARNs resolve (so one source fans out to several distinct targets), each to
        // its own correct destination. `sink_for` yields a trait object, so the destination is
        // asserted on the concrete `by_arn` sinks; resolution itself is asserted via `sink_for`.
        assert!(
            router
                .sink_for(Some("arn:cairn:replication:us-east-1:aaaa:dest-a"))
                .is_some()
        );
        assert!(
            router
                .sink_for(Some("arn:cairn:replication:us-east-1:bbbb:dest-b"))
                .is_some()
        );
        assert_eq!(
            router.by_arn["arn:cairn:replication:us-east-1:aaaa:dest-a"].dest_for("x"),
            "dest-a"
        );
        assert_eq!(
            router.by_arn["arn:cairn:replication:us-east-1:bbbb:dest-b"].dest_for("x"),
            "dest-b"
        );

        // An ARN with no built sink (target removed) does not resolve -> the engine terminates it.
        assert!(
            router
                .sink_for(Some("arn:cairn:replication:us-east-1:zzzz:gone"))
                .is_none()
        );

        // An ARN-less (legacy/env) entry routes by exact (bucket, rule): env route, then default.
        assert!(router.sink_for(None).is_some());
        assert_eq!(
            router
                .sink_for_bucket("metrics", "rule-1")
                .unwrap()
                .dest_for("x"),
            "env-dest"
        );
        assert_eq!(
            router
                .sink_for_bucket("other", "rule-1")
                .unwrap()
                .dest_for("x"),
            "default-dest"
        );
    }

    /// `single_target_sink_cfg` yields `None` until the endpoint/credentials triple is complete,
    /// keeping the worker idle (outbox accumulating) rather than half-configured.
    #[test]
    fn single_target_cfg_requires_full_triple() {
        let mut cfg = Config::default();
        assert!(single_target_sink_cfg(&cfg).is_none());
        cfg.replication_endpoint = Some("http://backup:9000".to_owned());
        assert!(single_target_sink_cfg(&cfg).is_none());
        cfg.replication_access_key = Some("AKID".to_owned());
        assert!(single_target_sink_cfg(&cfg).is_none());
        cfg.replication_secret = Some("secret".into());
        let built = single_target_sink_cfg(&cfg).expect("full triple yields a config");
        assert_eq!(built.endpoint, "http://backup:9000");
        // The TLS trust defaults are the safe webpki path for the single-target node->node case.
        assert!(built.ca_cert_path.is_none());
        assert!(!built.insecure_skip_verify);
    }

    // ---------------------------------------------------------------------------------------
    // The integrity scrub (ARCH 8.6 / 26.4).
    //
    // These exercise `scrub_version` against a REAL local blob store and a REAL master-key ring,
    // because the whole defect class here is "the pass claims success without reading anything":
    // an in-memory double that ignores the DEK could not tell a verified encrypted object from a
    // skipped one. Every test below fails on the pre-fix code, which skipped any version carrying
    // an `sse_descriptor` outright.
    // ---------------------------------------------------------------------------------------
    mod scrub {
        use super::super::{ScrubOutcome, ScrubTally, SkipReason, scrub_version};
        use cairn_blob::LocalBlobStore;
        use cairn_crypto::SystemCrypto;
        use cairn_types::ChecksumSet;
        use cairn_types::blob::StageOptions;
        use cairn_types::id::{BucketName, ObjectKey, StoragePath, VersionId};
        use cairn_types::object::{ETag, ObjectVersionRow, StorageClass};
        use cairn_types::testing::FixtureBlobStore;
        use cairn_types::traits::{BlobStore, Crypto};
        use cairn_types::{CompressionDescriptor, Timestamp, UserId};

        fn crypto_with_key_id(id: u16, byte: u8) -> SystemCrypto {
            SystemCrypto::from_ring(vec![(id, [byte; 32].into())], id, id, 0).expect("ring builds")
        }

        /// Seal a DEK into the persisted descriptor exactly as the S3 write path does.
        fn descriptor_for(crypto: &dyn Crypto, dek: &[u8; 32]) -> String {
            use base64::Engine;
            let sealed = crypto.seal(dek).expect("seal dek");
            serde_json::to_string(&cairn_types::sse::SseDescriptor {
                alg: "AES256-GCM".to_owned(),
                wrapped_dek_b64: base64::engine::general_purpose::STANDARD
                    .encode(&sealed.ciphertext),
                blob_format_version: Some(cairn_types::sse::AUTHENTICATED_BLOB_FORMAT_VERSION),
                ..cairn_types::sse::SseDescriptor::default()
            })
            .expect("descriptor serializes")
        }

        fn row_for(
            path: StoragePath,
            etag: ETag,
            size: u64,
            compression: CompressionDescriptor,
            sse_descriptor: Option<String>,
        ) -> ObjectVersionRow {
            ObjectVersionRow {
                id: "row-1".to_owned(),
                bucket: BucketName::parse("scrub-bucket").unwrap(),
                key: ObjectKey::parse("k").unwrap(),
                version_id: VersionId::null(),
                is_latest: true,
                is_delete_marker: false,
                size_logical: size,
                size_physical: size,
                etag,
                content_type: "application/octet-stream".to_owned(),
                content_encoding: None,
                cache_control: None,
                content_disposition: None,
                content_language: None,
                expires: None,
                expire_at: None,
                storage_path: Some(path),
                compression,
                storage_class: StorageClass::Standard,
                cold_locator: None,
                owner_id: UserId("owner".to_owned()),
                user_metadata: Vec::new(),
                acl: None,
                checksums: Vec::new(),
                sse_descriptor,
                replication_status: None,
                internal_blake3: None,
                internal_sha256: None,
                replicated_at: None,
                created_at: Timestamp(0),
                updated_at: Timestamp(0),
                multipart_parts: None,
            }
        }

        /// Stage a body (optionally encrypted / compressed) and return the row describing it.
        async fn staged_row(
            blobs: &LocalBlobStore,
            body: &[u8],
            dek: Option<cairn_types::SecretKey32>,
            descriptor: Option<String>,
            compression: Option<cairn_types::bucket::CompressionPolicy>,
        ) -> ObjectVersionRow {
            let bucket = BucketName::parse("scrub-bucket").unwrap();
            let bytes = bytes::Bytes::copy_from_slice(body);
            let stream: cairn_types::BodyStream =
                Box::pin(futures_util::stream::once(async move {
                    Ok::<_, cairn_types::error::BodyError>(bytes)
                }));
            let staged = blobs
                .stage_fixture(
                    &bucket,
                    stream,
                    StageOptions {
                        compression,
                        extra_checksums: ChecksumSet::none(),
                        size_ceiling: 1 << 30,
                        content_type: "application/octet-stream".to_owned(),
                        encryption: dek,
                        content_length: None,
                        metadata_seed: None,
                    },
                )
                .await
                .expect("stage");
            let mut row = row_for(
                staged.storage_path,
                staged.etag,
                staged.size_logical,
                staged.compression,
                descriptor,
            );
            row.internal_blake3 = Some(staged.internal_blake3);
            row
        }

        /// Flip one byte of the blob's on-disk representation — simulated bit rot.
        fn flip_a_byte(root: &std::path::Path, row: &ObjectVersionRow) {
            let p = root.join(row.storage_path.as_ref().unwrap().as_str());
            let mut data = std::fs::read(&p).expect("read blob");
            let last = data.len() - 1;
            data[last] ^= 0xff;
            std::fs::write(&p, &data).expect("write blob");
        }

        /// The core of the fix: an ENCRYPTED version is actually re-read (through its DEK) and
        /// hash-verified. Pre-fix this version was skipped entirely and never counted.
        #[tokio::test]
        async fn an_encrypted_version_is_verified() {
            let dir = tempfile::tempdir().unwrap();
            let blobs =
                LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                    .await
                    .unwrap();
            let crypto = crypto_with_key_id(1, 0xa1);
            let dek = [7u8; 32];
            let row = staged_row(
                &blobs,
                b"encrypted payload that the scrub must actually read",
                Some(dek.into()),
                Some(descriptor_for(&crypto, &dek)),
                None,
            )
            .await;
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Verified
            );
        }

        /// Bit rot in an encrypted blob must be REPORTED, not skipped: the AEAD tag fails on the
        /// re-read, which is exactly the signal a cold-data scrub exists to surface.
        #[tokio::test]
        async fn a_corrupted_encrypted_blob_is_reported_corrupt() {
            let dir = tempfile::tempdir().unwrap();
            let blobs =
                LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                    .await
                    .unwrap();
            let crypto = crypto_with_key_id(1, 0xa1);
            let dek = [9u8; 32];
            let row = staged_row(
                &blobs,
                b"encrypted payload that will be corrupted on disk",
                Some(dek.into()),
                Some(descriptor_for(&crypto, &dek)),
                None,
            )
            .await;
            flip_a_byte(dir.path(), &row);
            assert!(
                matches!(
                    scrub_version(&blobs, &crypto, &row).await,
                    ScrubOutcome::Corrupt(_)
                ),
                "a flipped ciphertext byte must fail closed, never verify"
            );
        }

        /// A COMPRESSED plaintext blob is verified as well (the read decompresses), and rot in it
        /// is reported.
        #[tokio::test]
        async fn a_compressed_version_is_verified_and_its_rot_reported() {
            let dir = tempfile::tempdir().unwrap();
            let blobs =
                LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                    .await
                    .unwrap();
            let crypto = crypto_with_key_id(1, 0xa1);
            let body = "compress me ".repeat(4096);
            let row = staged_row(
                &blobs,
                body.as_bytes(),
                None,
                None,
                Some(cairn_types::bucket::CompressionPolicy::default()),
            )
            .await;
            assert_ne!(
                row.compression,
                CompressionDescriptor::Uncompressed,
                "the fixture must actually be compressed for this to test anything"
            );
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Verified
            );
            flip_a_byte(dir.path(), &row);
            assert!(matches!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Corrupt(_)
            ));
        }

        /// A key that is merely off this node's ring right now (a rotation window) is SKIPPED with
        /// a reason — never reported as corruption. A false bit-rot page on a healthy store is its
        /// own incident.
        #[tokio::test]
        async fn an_unknown_key_id_is_skipped_not_corrupt() {
            let dir = tempfile::tempdir().unwrap();
            let blobs =
                LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                    .await
                    .unwrap();
            let sealing = crypto_with_key_id(1, 0xa1);
            let dek = [3u8; 32];
            let row = staged_row(
                &blobs,
                b"sealed under a key this node no longer holds",
                Some(dek.into()),
                Some(descriptor_for(&sealing, &dek)),
                None,
            )
            .await;
            // A ring holding a DIFFERENT key id: `open` reports UnknownKeyId, not Decrypt.
            let other_ring = crypto_with_key_id(2, 0xb2);
            assert_eq!(
                scrub_version(&blobs, &other_ring, &row).await,
                ScrubOutcome::Skipped(SkipReason::KeyUnavailable)
            );
        }

        /// A tampered/undamaged-but-unparseable descriptor can never succeed: that is damage, not a
        /// rotation, so it is corruption.
        #[tokio::test]
        async fn a_malformed_descriptor_is_corruption() {
            let dir = tempfile::tempdir().unwrap();
            let blobs =
                LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                    .await
                    .unwrap();
            let crypto = crypto_with_key_id(1, 0xa1);
            let dek = [4u8; 32];
            let mut row = staged_row(&blobs, b"body", Some(dek.into()), None, None).await;
            row.sse_descriptor = Some("{not-json".to_owned());
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Corrupt("dek_unopenable")
            );
        }

        /// Plaintext coverage must not regress, and a plaintext bit flip is still a hash mismatch.
        #[tokio::test]
        async fn a_plaintext_version_is_verified_and_its_rot_reported() {
            let dir = tempfile::tempdir().unwrap();
            let blobs =
                LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                    .await
                    .unwrap();
            let crypto = crypto_with_key_id(1, 0xa1);
            let mut row = staged_row(&blobs, b"plain bytes on disk", None, None, None).await;
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Verified
            );
            // The pre-migration single-part MD5 fallback remains covered independently.
            row.internal_blake3 = None;
            row.internal_sha256 = None;
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Verified
            );
            flip_a_byte(dir.path(), &row);
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Corrupt("hash_mismatch")
            );
        }

        /// A composite (multipart) ETag is not a whole-object digest, so the content hash is NOT
        /// checked — that must be visible as a counted skip, not silently pass as "verified".
        #[tokio::test]
        async fn a_composite_etag_is_skipped_with_a_reason() {
            let dir = tempfile::tempdir().unwrap();
            let blobs =
                LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                    .await
                    .unwrap();
            let crypto = crypto_with_key_id(1, 0xa1);
            let mut row = staged_row(&blobs, b"assembled body", None, None, None).await;
            row.etag = ETag::from_md5_hex(format!("{}-2", "0".repeat(32)));
            row.internal_blake3 = None;
            row.internal_sha256 = None;
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Skipped(SkipReason::CompositeEtag)
            );
        }

        /// A multipart ETag does not suppress an independent full-object baseline. Exercise
        /// every supported algorithm with trusted legacy checksums and with the new internal hash.
        #[tokio::test]
        async fn multipart_digests_verify_plain_compressed_and_encrypted_content() {
            use cairn_types::ChecksumAlgorithm;
            let algorithms = [
                ChecksumAlgorithm::Crc32,
                ChecksumAlgorithm::Crc32c,
                ChecksumAlgorithm::Crc64Nvme,
                ChecksumAlgorithm::Sha1,
                ChecksumAlgorithm::Sha256,
            ];
            for mode in 0..3 {
                for algorithm in algorithms {
                    let dir = tempfile::tempdir().unwrap();
                    let blobs = LocalBlobStore::open(
                        dir.path(),
                        cairn_types::testing::fixture_storage_io(),
                    )
                    .await
                    .unwrap();
                    let crypto = crypto_with_key_id(1, 0xa1);
                    let body = b"multipart full content ".repeat(4096);
                    let dek = (mode == 2).then_some([3u8; 32]);
                    let mut row = staged_row(
                        &blobs,
                        &body,
                        dek.map(Into::into),
                        dek.map(|key| descriptor_for(&crypto, &key)),
                        (mode == 1).then(cairn_types::bucket::CompressionPolicy::default),
                    )
                    .await;
                    row.etag = ETag::multipart("0".repeat(32), 2);
                    assert_eq!(
                        scrub_version(&blobs, &crypto, &row).await,
                        ScrubOutcome::Verified
                    );
                    // Legacy rows may carry a FULL_OBJECT checksum but have no internal baseline.
                    row.internal_blake3 = None;
                    row.internal_sha256 = None;
                    let mut hashes = cairn_blob::hash::Hashers::new(&ChecksumSet(vec![algorithm]));
                    hashes.update(&body);
                    row.checksums = hashes.finalize().checksums;
                    assert_eq!(
                        scrub_version(&blobs, &crypto, &row).await,
                        ScrubOutcome::Verified
                    );
                    flip_a_byte(dir.path(), &row);
                    assert!(matches!(
                        scrub_version(&blobs, &crypto, &row).await,
                        ScrubOutcome::Corrupt(_)
                    ));
                }
            }
        }

        #[tokio::test]
        async fn internal_multipart_digest_detects_plaintext_rot_and_bad_metadata() {
            let dir = tempfile::tempdir().unwrap();
            let blobs =
                LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                    .await
                    .unwrap();
            let crypto = crypto_with_key_id(1, 0xa1);
            let mut row = staged_row(&blobs, b"multipart plaintext", None, None, None).await;
            row.etag = ETag::multipart("0".repeat(32), 2);
            let digest = row.internal_blake3.clone();
            row.internal_blake3 = Some("not a digest".to_owned());
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Corrupt("invalid_digest")
            );
            row.internal_blake3 = digest;
            flip_a_byte(dir.path(), &row);
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Corrupt("hash_mismatch")
            );
        }

        /// A legacy SHA-256 row still scrubs with the old algorithm after the BLAKE3 migration.
        #[tokio::test]
        async fn a_legacy_sha256_baseline_still_verifies() {
            let dir = tempfile::tempdir().unwrap();
            let blobs =
                LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                    .await
                    .unwrap();
            let crypto = crypto_with_key_id(1, 0xa1);
            let body = b"legacy sha256 baseline";
            let mut row = staged_row(&blobs, body, None, None, None).await;
            row.internal_blake3 = None;
            row.internal_sha256 = Some(hex::encode(<sha2::Sha256 as sha2::Digest>::digest(body)));
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Verified
            );
            row.internal_sha256 = Some("0".repeat(64));
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Corrupt("hash_mismatch")
            );
        }

        /// A row carrying both columns is handled explicitly: BLAKE3 is the stronger, current
        /// baseline and wins; a stale SHA-256 value cannot turn a healthy object into "corrupt".
        #[tokio::test]
        async fn both_baselines_present_prefers_blake3() {
            let dir = tempfile::tempdir().unwrap();
            let blobs =
                LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                    .await
                    .unwrap();
            let crypto = crypto_with_key_id(1, 0xa1);
            let mut row = staged_row(&blobs, b"both baselines", None, None, None).await;
            assert!(row.internal_blake3.is_some());
            row.internal_sha256 = Some("0".repeat(64));
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Verified
            );
        }

        #[tokio::test]
        async fn composite_checksums_are_not_full_object_baselines() {
            use cairn_types::{ChecksumAlgorithm, ChecksumValue};
            let dir = tempfile::tempdir().unwrap();
            let blobs =
                LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                    .await
                    .unwrap();
            let crypto = crypto_with_key_id(1, 0xa1);
            let mut row = staged_row(&blobs, b"assembled body", None, None, None).await;
            row.internal_blake3 = None;
            row.internal_sha256 = None;
            row.etag = ETag::multipart("0".repeat(32), 2);
            row.checksums = vec![ChecksumValue {
                algorithm: ChecksumAlgorithm::Crc32,
                value: "NSRBwg==-2".to_owned(),
            }];
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Skipped(SkipReason::CompositeEtag)
            );
            row.checksums[0].value = "malformed".to_owned();
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Corrupt("invalid_digest")
            );
        }

        #[tokio::test]
        async fn scrub_pacing_is_cancellable_and_unthrottled_by_default() {
            let dir = tempfile::tempdir().unwrap();
            let blobs =
                LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                    .await
                    .unwrap();
            let crypto = crypto_with_key_id(1, 0xa1);
            let row = staged_row(&blobs, &[42; 100], None, None, None).await;
            // One byte/s cannot verify 100 bytes within 20 ms. Dropping the pending future
            // (the shutdown path) releases its reader immediately, allowing another scrub.
            assert!(
                tokio::time::timeout(
                    std::time::Duration::from_millis(20),
                    super::super::scrub_version_paced(&blobs, &crypto, None, &row, 1)
                )
                .await
                .is_err()
            );
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Verified
            );
        }

        /// An opt-in local measurement, not a timing-sensitive CI assertion. The files are warm
        /// in the page cache; report the host/workload when interpreting these read latencies.
        #[tokio::test]
        #[ignore = "manual scrub/foreground I/O measurement"]
        async fn scrub_foreground_io_measurement() {
            use cairn_types::{BlobCipher, ByteRange};
            use futures_util::StreamExt;
            let dir = tempfile::tempdir().unwrap();
            let blobs =
                LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                    .await
                    .unwrap();
            let crypto = crypto_with_key_id(1, 0xa1);
            let row = staged_row(&blobs, &vec![42; 32 * 1024 * 1024], None, None, None).await;
            for rate in [None, Some(0), Some(16 * 1024 * 1024)] {
                let background = async {
                    if let Some(rate) = rate {
                        assert_eq!(
                            super::super::scrub_version_paced(&blobs, &crypto, None, &row, rate)
                                .await,
                            ScrubOutcome::Verified
                        );
                    }
                };
                let foreground = async {
                    let mut timings = Vec::new();
                    for i in 0..100 {
                        let started = std::time::Instant::now();
                        let mut body = blobs
                            .open_raw(
                                row.storage_path.as_ref().unwrap(),
                                Some(ByteRange {
                                    offset: (i % 32) * 1024 * 1024,
                                    length: 1024 * 1024,
                                }),
                                BlobCipher::KnownPlaintext,
                                &row.compression,
                                row.size_logical,
                            )
                            .await
                            .unwrap()
                            .body;
                        let mut count = 0usize;
                        while let Some(chunk) = body.next().await {
                            count += chunk.unwrap().len();
                        }
                        assert_eq!(count, 1024 * 1024);
                        timings.push(started.elapsed());
                    }
                    timings.sort_unstable();
                    timings
                };
                let started = std::time::Instant::now();
                let (_, timings) = tokio::join!(background, foreground);
                eprintln!(
                    "warm-cache scrub_rate={rate:?} bytes/s read_1MiB_p50_ms={:.3} p95_ms={:.3} total_secs={:.3}",
                    timings[50].as_secs_f64() * 1000.0,
                    timings[95].as_secs_f64() * 1000.0,
                    started.elapsed().as_secs_f64()
                );
            }
        }

        /// A row with no blob is counted, not dropped.
        #[tokio::test]
        async fn a_row_without_a_blob_is_skipped_with_a_reason() {
            let dir = tempfile::tempdir().unwrap();
            let blobs =
                LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                    .await
                    .unwrap();
            let crypto = crypto_with_key_id(1, 0xa1);
            let mut row = staged_row(&blobs, b"body", None, None, None).await;
            row.storage_path = None;
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Skipped(SkipReason::NoBlob)
            );
        }

        /// A blob MISSING from under its row (present `storage_path`, absent file) is real damage —
        /// reported corrupt with its own kind — NOT the transient-I/O skip. This is the boundary the
        /// review flagged: only `NotFound` is corruption; an `Io`/`OutOfSpace` blip is skipped.
        #[tokio::test]
        async fn a_blob_missing_from_disk_is_reported_corrupt() {
            let dir = tempfile::tempdir().unwrap();
            let blobs =
                LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                    .await
                    .unwrap();
            let crypto = crypto_with_key_id(1, 0xa1);
            let row = staged_row(&blobs, b"body that then vanishes", None, None, None).await;
            let p = dir.path().join(row.storage_path.as_ref().unwrap().as_str());
            std::fs::remove_file(&p).expect("remove blob");
            assert_eq!(
                scrub_version(&blobs, &crypto, &row).await,
                ScrubOutcome::Corrupt("missing_blob")
            );
        }

        /// STO-10: a concurrent delete/overwrite that removed the row or replaced its storage path
        /// before the scrub opened the old blob is normal lifecycle (superseded), not corruption.
        #[tokio::test]
        async fn stale_row_is_superseded_while_same_row_missing_blob_stays_corrupt() {
            use cairn_types::Mutation;
            use cairn_types::meta::{InitialObjectState, Precondition};
            use cairn_types::testing::{FixtureMetadataStore, InMemoryMetadataStore};

            let dir = tempfile::tempdir().unwrap();
            let blobs =
                LocalBlobStore::open(dir.path(), cairn_types::testing::fixture_storage_io())
                    .await
                    .unwrap();
            let crypto = crypto_with_key_id(1, 0xa1);
            let mut row = staged_row(&blobs, b"old body", None, None, None).await;
            row.id = cairn_types::storage::StorageToken::generate()
                .as_str()
                .to_owned();
            let meta = InMemoryMetadataStore::new();
            let fixture = meta.begin_fixture().await.unwrap();
            fixture
                .submit(
                    &meta,
                    Mutation::CreateBucket(Box::new(cairn_types::Bucket {
                        name: BucketName::parse("scrub-bucket").unwrap(),
                        owner_id: cairn_types::UserId("owner".to_owned()),
                        created_at: Timestamp(0),
                        incarnation_id: cairn_types::BucketIncarnationId::generate(),
                        versioning: cairn_types::bucket::VersioningState::Unversioned,
                        ownership_mode: cairn_types::authz::OwnershipMode::BucketOwnerEnforced,
                        region: "us-east-1".to_owned(),
                        compression: None,
                    })),
                )
                .await
                .unwrap();
            fixture
                .submit(
                    &meta,
                    Mutation::PutObjectVersion {
                        row: Box::new(row.clone()),
                        precondition: Precondition::default(),
                        initial_state: InitialObjectState::default(),
                        replication: Vec::new(),
                    },
                )
                .await
                .unwrap();
            let path = dir.path().join(row.storage_path.as_ref().unwrap().as_str());
            std::fs::remove_file(&path).expect("remove blob");

            // The row still points at the vanished path: real corruption.
            assert_eq!(
                super::super::scrub_version_paced(&blobs, &crypto, Some(&meta), &row, 0).await,
                ScrubOutcome::Corrupt("missing_blob")
            );
            // Concurrent delete: no row remains for this exact version.
            let deleted = InMemoryMetadataStore::new();
            assert_eq!(
                super::super::scrub_version_paced(&blobs, &crypto, Some(&deleted), &row, 0).await,
                ScrubOutcome::Skipped(SkipReason::Superseded)
            );
            // Concurrent unversioned overwrite: same version key now carries a different blob path.
            let mut replacement = staged_row(&blobs, b"new body", None, None, None).await;
            replacement.id = cairn_types::storage::StorageToken::generate()
                .as_str()
                .to_owned();
            assert_ne!(replacement.storage_path, row.storage_path);
            let replacement_fixture = meta.begin_fixture().await.unwrap();
            replacement_fixture
                .submit(
                    &meta,
                    Mutation::PutObjectVersion {
                        row: Box::new(replacement),
                        precondition: Precondition::default(),
                        initial_state: InitialObjectState::default(),
                        replication: Vec::new(),
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                super::super::scrub_version_paced(&blobs, &crypto, Some(&meta), &row, 0).await,
                ScrubOutcome::Skipped(SkipReason::Superseded)
            );
        }

        /// THE ACCOUNTING INVARIANT: every walked version lands in exactly one bucket, and a pass
        /// that verified nothing is distinguishable from one that verified everything cleanly.
        #[test]
        fn scanned_plus_skipped_accounts_for_every_walked_version() {
            let mut t = ScrubTally::default();
            let outcomes = [
                ScrubOutcome::Verified,
                ScrubOutcome::Verified,
                ScrubOutcome::Corrupt("hash_mismatch"),
                ScrubOutcome::Skipped(SkipReason::KeyUnavailable),
                ScrubOutcome::Skipped(SkipReason::CompositeEtag),
                ScrubOutcome::Skipped(SkipReason::DeleteMarker),
                ScrubOutcome::Skipped(SkipReason::NoBlob),
                ScrubOutcome::Skipped(SkipReason::MetadataUnavailable),
                ScrubOutcome::Skipped(SkipReason::IoError),
                ScrubOutcome::Skipped(SkipReason::Superseded),
                ScrubOutcome::Skipped(SkipReason::Archived),
            ];
            for o in outcomes {
                t.record(o);
            }
            assert_eq!(t.walked(), outcomes.len() as u64);
            assert_eq!(t.scanned, 3, "corrupt versions were still fully read");
            assert_eq!(t.corrupt, 1);
            assert_eq!(t.skipped_total(), 8);
            for r in SkipReason::ALL {
                assert_eq!(t.skipped_for(r), 1, "reason {} miscounted", r.label());
            }

            // The signal the defect erased: an all-skipped pass reports a non-zero denominator.
            let mut nothing = ScrubTally::default();
            nothing.record(ScrubOutcome::Skipped(SkipReason::KeyUnavailable));
            assert_eq!(nothing.scanned, 0);
            assert_eq!(nothing.walked(), 1);
        }
    }
}
