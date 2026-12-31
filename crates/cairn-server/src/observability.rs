//! Structured tracing and the Prometheus metrics recorder (ARCH 26).

use crate::config::LogFormat;
use metrics::{Unit, describe_counter, describe_gauge, describe_histogram};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use std::io::IsTerminal;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt;

fn filter(level: &str) -> EnvFilter {
    EnvFilter::try_new(level).unwrap_or_else(|_| EnvFilter::new("info"))
}

/// Initialise the global tracing subscriber. Call exactly once, before serving.
///
/// Internal formatter/writer failures are dropped rather than reported with `eprintln!`. The
/// fallback itself writes to stderr, which may be the very stream that failed (a full disk, a
/// closed log pipe). That fallback panics on a failed write — and with `panic = "abort"` it would
/// turn a full log volume into a process abort. Logging must never be able to stop the server.
pub fn init_tracing(level: &str, format: LogFormat) {
    match format {
        LogFormat::Json => fmt()
            .with_env_filter(filter(level))
            .log_internal_errors(false)
            .json()
            .init(),
        LogFormat::Text => fmt()
            .with_env_filter(filter(level))
            .log_internal_errors(false)
            .compact()
            .with_ansi(std::io::stdout().is_terminal())
            .init(),
    }
}

/// Install the global Prometheus recorder and return a handle that renders the exposition
/// text for the `/metrics` endpoint.
///
/// # Panics
/// Panics if a global metrics recorder is already installed.
#[must_use]
pub fn init_metrics() -> PrometheusHandle {
    let handle = PrometheusBuilder::new()
        .install_recorder()
        .expect("installing the Prometheus recorder");
    describe_metrics();
    handle
}

/// Register help and units for emitted metrics (ARCH 26). Descriptions do not create samples for
/// idle or disabled features; metadata is included when the corresponding family is emitted.
fn describe_metrics() {
    // Request-level series describe the response head. Body transfers have separate outcomes.
    describe_counter!(
        "cairn_requests_total",
        "HTTP response heads by method, status, and coarse route class"
    );
    describe_counter!(
        "cairn_request_metrics_flush_failures_total",
        "Nonempty request history batches the metadata store failed to acknowledge"
    );
    describe_histogram!(
        "cairn_request_duration_seconds",
        Unit::Seconds,
        "Time from request admission to response head, by method and route class"
    );

    describe_counter!(
        "cairn_bytes_received_total",
        Unit::Bytes,
        "Sum of declared request Content-Length values recorded at the response head"
    );
    describe_counter!(
        "cairn_bytes_sent_total",
        Unit::Bytes,
        "Sum of declared response Content-Length values, including HEAD metadata"
    );
    describe_counter!(
        "cairn_response_body_completed_total",
        "Measured Hyper response bodies by outcome (complete, error, or dropped), method, and route class"
    );
    describe_counter!(
        "cairn_response_body_bytes_total",
        Unit::Bytes,
        "Bytes produced by measured Hyper bodies, including partial error or dropped bodies"
    );
    describe_histogram!(
        "cairn_response_body_duration_seconds",
        Unit::Seconds,
        "Time from response head to measured Hyper body completion, error, or drop"
    );
    describe_counter!(
        "cairn_connections_rejected_total",
        "Listener connections rejected before HTTP handling because the connection budget was full"
    );
    describe_counter!(
        "cairn_ktls_offload_total",
        "TLS connection outcomes when kernel offload is considered: ok, fallback, or error"
    );
    describe_counter!(
        "cairn_sendfile_get_total",
        "Fast sendfile GET attempts by transport (plain or ktls) and local outcome (ok, error, or shutdown)"
    );
    describe_counter!(
        "cairn_fastio_stream_get_total",
        "Fast portable-stream GET attempts by local outcome (ok, error, or shutdown)"
    );
    describe_counter!(
        "cairn_sendfile_fallback_total",
        "Connections handed from the fast GET loop to Hyper, by reason"
    );

    describe_store_metrics();
    describe_replication_metrics();
    describe_storage_work_metrics();
}

fn describe_store_metrics() {
    describe_gauge!("cairn_buckets", "Buckets recorded in the metadata store");
    describe_gauge!(
        "cairn_objects",
        "Indexed current objects, excluding delete markers"
    );
    describe_gauge!("cairn_versions", "Object versions counted in metadata");
    describe_gauge!(
        "cairn_logical_bytes",
        Unit::Bytes,
        "Logical bytes summed over all indexed object versions"
    );
    describe_gauge!(
        "cairn_physical_bytes",
        Unit::Bytes,
        "Physical bytes recorded for indexed object versions; not filesystem allocated blocks"
    );
    describe_gauge!(
        "cairn_compression_ratio",
        "Indexed logical bytes divided by recorded physical bytes, or 1 when physical bytes are zero"
    );
    describe_counter!(
        "cairn_index_rebuild_rows_total",
        "Startup object index rebuild rows by result"
    );
    describe_gauge!(
        "cairn_index_rebuild_protected_paths",
        "Paths preserved from reconciliation after startup object index rebuild failures"
    );

    // Metadata config-cache effectiveness (ARCH 11.5). Monotonic cumulative counts.
    describe_counter!(
        "cairn_meta_cache_hits_total",
        "Cumulative metadata config-cache hits"
    );
    describe_counter!(
        "cairn_meta_cache_misses_total",
        "Cumulative metadata config-cache misses"
    );

    // Writer backpressure (ARCH 26.2).
    describe_gauge!(
        "cairn_writer_queue_depth",
        "Inbound metadata-writer queue depth (admitted but not yet batched)"
    );
    describe_histogram!(
        "cairn_writer_commit_seconds",
        Unit::Seconds,
        "Retained successful SQLite COMMIT timings, including scheduler and I/O waits"
    );
    describe_counter!(
        "cairn_writer_stage_samples_dropped_total",
        "Completed writer stage samples evicted before collection across SQLite writers"
    );
    describe_histogram!(
        "cairn_writer_stage_seconds",
        Unit::Seconds,
        "Completed metadata writer stages, labelled by fixed stage and ok/error result"
    );
    describe_histogram!(
        "cairn_writer_batch_size",
        "Mutation counts of retained successful SQLite group-commit samples"
    );
    describe_gauge!(
        "cairn_wal_bytes",
        Unit::Bytes,
        "Total observed SQLite write-ahead log bytes across shards"
    );
    describe_gauge!(
        "cairn_wal_write_paused",
        "1 when WAL backpressure pauses writes on any SQLite shard; otherwise 0"
    );
    describe_counter!(
        "cairn_wal_checkpoints_total",
        "Periodic SQLite checkpoints that returned a result, including busy outcomes"
    );
    describe_counter!(
        "cairn_wal_checkpoints_busy_total",
        "Periodic SQLite checkpoints reporting busy"
    );
    describe_counter!(
        "cairn_wal_checkpointed_frames_total",
        "Frames reported checkpointed by periodic SQLite checkpoints"
    );
    describe_gauge!(
        "cairn_overlay_pending",
        "Acknowledged object writes whose index row has not folded yet (unique keys)"
    );
    describe_histogram!(
        "cairn_overlay_fold_seconds",
        "Acknowledgement-to-index latency of an asynchronously folded object row"
    );
    describe_counter!(
        "cairn_overlay_fold_failures_total",
        "Object index folds that exhausted their retries and remain in the overlay"
    );
    describe_gauge!(
        "cairn_overlay_failed",
        "Count of failed overlay rows at the most recent exhausted fold"
    );
}

fn describe_replication_metrics() {
    describe_gauge!(
        "cairn_replication_lag_seconds",
        Unit::Seconds,
        "Age of the oldest pending replication entry with a known enqueue time, or 0 if none"
    );
    describe_gauge!(
        "cairn_replication_queue_depth",
        "Pending replication outbox entries, including those waiting for retry backoff"
    );
    describe_gauge!(
        "cairn_replication_claimed",
        "Replication outbox entries in claimed state"
    );
    describe_gauge!(
        "cairn_replication_failed",
        "Retained terminally failed replication outbox entries"
    );
    describe_gauge!(
        "cairn_replication_unreplicated",
        "Pending, claimed, and retained terminally failed replication outbox entries"
    );
    describe_gauge!(
        "cairn_replication_pending",
        "Pending replication outbox entries by target, including retry backoff"
    );
    describe_gauge!(
        "cairn_replication_failed_by_target",
        "Retained terminally failed replication outbox entries by target"
    );
    describe_counter!(
        "cairn_replication_completed_total",
        "Completions observed in replication pass reports, including already-completed entries drained from the outbox"
    );
    describe_counter!(
        "cairn_replication_failed_total",
        "Terminal replication failures observed in pass reports"
    );
    describe_counter!(
        "cairn_replication_bytes_total",
        Unit::Bytes,
        "Logical bytes shipped by successful object replications in pass reports"
    );
    describe_counter!(
        "cairn_replication_dek_resolve_failed_total",
        "Replication attempts rescheduled because the source object's data key could not be \
         unsealed on this node's master ring (the destination is not implicated). These never \
         consume the attempt budget or make the entry terminally failed."
    );
    describe_counter!(
        "cairn_replication_stale_claim_total",
        "Replication claim updates rejected by the metadata writer"
    );
    describe_counter!(
        "cairn_replication_claim_renew_failed_total",
        "Replication claim heartbeats that lost ownership or failed with a metadata error"
    );
    describe_counter!(
        "cairn_replication_multipart_orphan_initiation_total",
        "Newly discovered remote multipart initiations without receipts after originating claims ended"
    );
    describe_counter!(
        "cairn_replication_multipart_cleanup_failed_total",
        "Remote multipart abort failures and cleanup ownership or heartbeat failures"
    );
    describe_gauge!(
        "cairn_replication_encrypted_suspect_versions",
        "Encrypted versions classified as present but suspect by the last opt-in replication audit"
    );
    describe_gauge!(
        "cairn_replication_encrypted_absent_versions",
        "Encrypted versions classified as absent by the last opt-in replication audit"
    );
    describe_gauge!(
        "cairn_replication_encrypted_non_current_suspect_versions",
        "Noncurrent encrypted versions classified as suspect by the last opt-in replication audit"
    );
    describe_gauge!(
        "cairn_replication_encrypted_repair_pending_versions",
        "Encrypted versions awaiting re-shipment after requeue, as of the last opt-in replication audit"
    );
    describe_gauge!(
        "cairn_replication_audit_pass_seconds",
        Unit::Seconds,
        "Wall time of the most recent successful opt-in replication audit pass"
    );
    describe_counter!(
        "cairn_webhook_delivered_total",
        "Webhook entries reported successfully delivered"
    );
    describe_counter!(
        "cairn_webhook_failed_total",
        "Failed webhook delivery attempts reported, including retryable and terminal failures"
    );
    describe_counter!(
        "cairn_webhook_dropped_total",
        "Webhook entries reported dropped because their subscription no longer exists"
    );
}

fn describe_storage_work_metrics() {
    describe_counter!(
        "cairn_archive_operations_total",
        "Archive item outcomes: verified transition, verified restore, payload eviction, or item error"
    );
    describe_counter!(
        "cairn_archive_verified_bytes_total",
        Unit::Bytes,
        "Logical bytes of verified archive transitions and restores, by action"
    );
    describe_counter!(
        "cairn_archive_payload_bytes_evicted_total",
        Unit::Bytes,
        "Logical bytes of local payloads replaced with archive records; not filesystem space freed"
    );
    describe_counter!(
        "cairn_scrub_objects_total",
        "Local scrub versions classified as verified or corrupt in completed passes"
    );
    describe_counter!(
        "cairn_scrub_corruption_total",
        "Local scrub corruption findings by kind"
    );
    describe_counter!(
        "cairn_scrub_skipped_total",
        "Versions not verified by completed local scrub passes, by reason"
    );
    describe_counter!(
        "cairn_scrub_enumeration_errors_total",
        "Bucket or version enumeration errors during local scrub, by stage"
    );
    describe_histogram!(
        "cairn_scrub_pass_seconds",
        Unit::Seconds,
        "Wall time of completed local scrub passes"
    );
    describe_counter!(
        "cairn_object_ttl_expired_objects_total",
        "Objects expired in completed object TTL sweep reports"
    );
    describe_counter!(
        "cairn_object_ttl_expired_versions_total",
        "Versions expired in completed object TTL sweep reports"
    );
    describe_counter!(
        "cairn_object_ttl_sweep_errors_total",
        "Errors counted in completed object TTL sweep reports"
    );

    describe_histogram!(
        "cairn_blob_multipart_stage_seconds",
        Unit::Seconds,
        "Multipart permit wait, assembly and durability stage durations including interruptions"
    );
    describe_counter!(
        "cairn_blob_multipart_timing_dropped_total",
        "Multipart timing samples evicted because bounded collection fell behind"
    );
    describe_histogram!(
        "cairn_blob_object_write_stage_seconds",
        Unit::Seconds,
        "Sampled object-write blob stage wall durations, including interrupted stages"
    );
    describe_counter!(
        "cairn_blob_object_write_timing_dropped_total",
        "Sampled object-write timing stages evicted before collection"
    );
    describe_histogram!(
        "cairn_put_stage_seconds",
        Unit::Seconds,
        "One-in-32 sampled ordinary PUT response-path stage wall durations"
    );
    describe_counter!(
        "cairn_put_timing_dropped_total",
        "Sampled PUT response-path stages evicted before collection"
    );

    // Fail-closed plaintext framing/metadata mismatches (ARCH 27).
    describe_counter!(
        "cairn_blob_plaintext_length_mismatch_total",
        "Metadata-declared plaintext reads refused because file and logical lengths differ"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn help_describes_emitted_families_without_creating_archive_samples() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            describe_metrics();
            metrics::gauge!("cairn_replication_queue_depth").set(2.0);
            metrics::counter!("cairn_response_body_completed_total", "outcome" => "dropped")
                .increment(1);
        });

        let scrape = handle.render();
        assert!(scrape.contains("# HELP cairn_replication_queue_depth Pending replication outbox entries, including those waiting for retry backoff"));
        assert!(scrape.contains("# TYPE cairn_replication_queue_depth gauge"));
        assert!(scrape.contains(
            "# HELP cairn_response_body_completed_total Measured Hyper response bodies by outcome"
        ));
        assert!(scrape.contains("# TYPE cairn_response_body_completed_total counter"));
        assert!(!scrape.contains("cairn_archive_operations_total"));

        metrics::with_local_recorder(&recorder, || {
            metrics::counter!("cairn_archive_operations_total", "result" => "transition")
                .increment(1);
        });
        let scrape = handle.render();
        assert!(scrape.contains("# HELP cairn_archive_operations_total Archive item outcomes"));
        assert!(scrape.contains("cairn_archive_operations_total{result=\"transition\"} 1"));
    }
}
