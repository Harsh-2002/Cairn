# Observability and audit

> Part of the Cairn reference docs. The section numbers below are stable identifiers used throughout the code and docs; see the index in [`AGENTS.md`](./AGENTS.md) and [`../AGENTS.md`](../AGENTS.md).

## 26. Observability and audit

### 26.1 Tracing and logging

Use `CAIRN_LOG_FORMAT=text` (default) for local reading or `json` for one
structured event per line. `CAIRN_LOG_LEVEL` defaults to `info`. Redirected
text has no terminal colors. A failed log write is dropped rather than
printing the formatter error to a potentially broken stream.

To investigate a client error, search for the response's `x-amz-request-id`
as `request_id` in the server log. The request span carries that identifier,
a bounded method (`OTHER` for unrecognized verbs) and a route class such as
`s3`, `api` or `share`. It omits the raw request target, query, peer address,
bucket, object key and credentials. Keep request IDs out of metric labels.

| Event | Level | Interpretation |
|---|---|---|
| HTTP response ready | INFO | `status` and `elapsed_ms` describe the response head. Check body counters for later failures. |
| HTTP request returned a client error | INFO | A 4xx response includes a standard HTTP `reason`, not a reflected error body. |
| Probe succeeded | DEBUG | Successful `/healthz`, `/readyz` and `/metrics` GETs stay out of routine logs. |
| HTTP request failed | WARN | A handler returned a server error. Correlate related errors by request ID. |
| `request_budget_exhausted` | WARN | A concurrency limit rejected the request before dispatch. |
| `handler_timed_out` | WARN | The handler did not produce a response before its deadline. Verify the result before retrying a write. |

CLI failure diagnostics include the HTTP status and a validated Cairn
request ID when available, rather than echoing a remote error body.
[`--show-headers`](control-plane.md#242-remote-administration-commands)
displays only selected, validated response headers.
The [audit log](#263-audit-log) records attributed actions separately.

### 26.2 Metrics

**Pull only.** Scrape `GET /metrics` on the S3/API listener, normally
`:7373`. A successful scrape returns Prometheus text (`text/plain; version=0.0.4`).
No S3 signature is required; keep this path internal at the ingress. The console
listener is not a scrape target. Cairn does not send OTLP metrics, push to a
gateway or export distributed traces. An external OpenTelemetry Collector can
scrape Cairn and forward the data. See the [collector example](../dashboards/README.md#getting-cairns-metrics-into-openobserve).

The [console request history](#265-request-metrics-and-usage-analytics)
is a separate, persisted rollup. `CAIRN_REQUEST_METRICS_ENABLED` controls
that rollup, not the scrape endpoint. Scraped counters reset on process
restart. Some series first appear when their code path runs. The exporter
exposes duration distributions as summaries: use `_sum` and `_count`
for a combined mean; per-series quantiles cannot be averaged into a
fleet-wide percentile.

The server drains pending Prometheus histogram samples into distributions
every five seconds, independently of the metadata refresh and external
scrapes. The supervisor waits five seconds between drains and runs only
one drain at a time on the blocking pool, off the request workers.
Scrapes still include observations since the latest drain. The cadence
limits accumulation between drains; it is not a fixed byte budget.

| Question | Start with | Interpretation |
|---|---|---|
| Are requests failing? | `cairn_requests_total{method,route,status}` | Compare status counts with total traffic; use `cairn_request_duration_seconds{method,route}` for handler latency. |
| Did a transfer finish? | `cairn_response_body_completed_total`, `cairn_response_body_bytes_total` | Check `error` and `dropped` even after a successful HTTP status. See separate fast-path counters below. |
| What is stored? | `cairn_buckets`, `cairn_objects`, `cairn_versions`, `cairn_logical_bytes`, `cairn_physical_bytes` | Visible objects differ from all retained versions. Byte totals span versions. `cairn_compression_ratio` is logical divided by physical, or 1 when physical is zero. |
| Is the writer falling behind? | `cairn_writer_queue_depth`, `cairn_writer_stage_seconds`, `cairn_wal_bytes`, `cairn_wal_write_paused` | Compare queue delay with commit time. Check busy checkpoints and cache hit/miss rates. |
| Is replication caught up? | `cairn_replication_unreplicated`, `cairn_replication_queue_depth`, `cairn_replication_lag_seconds` | Outstanding entries include pending, claimed and failed. Lag and queue depth alone can be zero when retries are exhausted. |
| Is a read unsafe? | `cairn_blob_plaintext_length_mismatch_total`, `cairn_scrub_corruption_total` | Investigate the failed consistency check; also verify scrub coverage. |

Replication retries caused by a source data-key unseal failure increment
`cairn_replication_dek_resolve_failed_total` without consuming the retry
budget. They may never enter the failed count. For historical encrypted
replicas, setting `CAIRN_REPLICATION_AUDIT_BEFORE` enables a six-hour
background audit. The cutoff applies to creation and replication time;
missing replication timestamps are conservatively suspect. A scrape never
starts this scan. `cairn_replication_audit_pass_seconds` tracks its cost.

`cairn_replication_encrypted_suspect_versions` counts accepted, possibly
incorrect replicas; `cairn_replication_encrypted_absent_versions` counts
refused ones. Re-queuing can lower these counts before a byte ships. Check
`cairn_replication_encrypted_repair_pending_versions` reaches zero and the
suspect count reaches `cairn_replication_encrypted_non_current_suspect_versions`.
The latter is the noncurrent floor that a current-version-only resync
cannot repair.

The per-target replication gauges use the configured destination label.
They reset to zero when the destination drops out of the queue. No source
bucket, object key, user or request ID is used as a Prometheus label.

`cairn_requests_total` and request duration include early HTTP 503
rejections. A rejected request does not enter the handler's body, declared
byte or usage-history accounting. Connection rejections before HTTP are
tracked separately in `cairn_connections_rejected_total`.

Request-level duration and byte series describe the **response head**, because bodies stream to the
socket after the handler returns. `cairn_response_body_completed_total{method,route,outcome}`,
`cairn_response_body_bytes_total{method,route}`, and
`cairn_response_body_duration_seconds{method,route}` record what the transport was actually handed:
the produced byte count is counted from the frames polled, and `outcome` is one of `complete`,
`error`, or `dropped`. A fixed-length body is complete once the transport has
taken exactly the expected bytes, even if it never polls for a final EOF.
HEAD and bodyless statuses expect zero bytes. Unknown-length streams need an
end-of-stream signal. An explicit body error or an EOF inconsistent with the
expected length counts as `error`; cancellation before completion counts as
`dropped`. These metrics do not prove delivery to the peer.
A dropped or errored body still contributes its partial byte count and one outcome sample,
so a short transfer is never indistinguishable from a full one. The wrapper covers S3 and
management responses; infrastructure endpoints keep their separate budget and are not wrapped.
`cairn_bytes_sent_total` and `cairn_bytes_received_total` retain their declared/observed-at-head
meaning for compatibility, so do not compare them with produced bytes after a mid-stream failure.
`cairn_request_metrics` stored analytics continue to use the head values; they are request-level
accounting, not a completion oracle. The optional `fast-io` sendfile path is served before hyper and
is outside this wrapper, so its existing fast-path accounting remains the authority for those
connections; the default build always goes through the wrapper.

`cairn_ktls_offload_total{result}` counts handshake outcomes when a kernel handoff is considered.
The `ok` count is a connection count, not a count of GETs. `cairn_sendfile_get_total{result,transport}`
counts file transfers by `plain` or `ktls`, and `cairn_fastio_stream_get_total{result}` counts
resolved portable bodies written from the same loop. Each uses `ok`, `error`
or `shutdown` for the local outcome. Status, declared bytes and handler
latency are recorded when the fast path commits to a response, before
writing to the socket. A fallback is a connection handoff; one
handoff can precede many requests. For engagement use client-confirmed eligible responses.
The plaintext non-GET handoff preserves the connection and no longer emits forced-close
increments. A local send completion never proves receipt by the remote application:
verify authenticated body length and digest at the client before scoring a transfer.

`cairn_archive_operations_total{result}` distinguishes `transition`, `restore`, `evicted` and `error`.
`cairn_archive_verified_bytes_total{action}` records logical bytes only after a verified
transition or restore commits. It does not measure physical space saved.
`cairn_archive_payload_bytes_evicted_total` counts logical payload bytes exchanged for local
records. Allocated blocks, metadata, temporary files and old readers affect actual free space.
Local scrubbing classifies verified archive records as `skipped{reason="archived"}`: it has
not verified the remote payload and does not incur an implicit retrieval charge.


Replication ownership counters have no per-object labels: `cairn_replication_stale_claim_total`
counts writer-rejected ownership updates, and `cairn_replication_claim_renew_failed_total` counts
heartbeat ownership losses or metadata errors. They are emitted even when cancellation prevents a
normal run report; a sustained increase warrants investigating writer stalls and worker ownership.

Remote multipart cleanup counters carry no object or target labels:
`cairn_replication_multipart_orphan_initiation_total` counts newly discovered missing initiation
receipts after originating ownership ends; `cairn_replication_multipart_cleanup_failed_total`
counts failed aborts and cleanup ownership/heartbeat failures. Workers drain these counters even
when the pass returns an error. Outstanding debt and its latest reason remain in
`replication_uploads`; counters are process-lifetime signals, not durable debt totals.

`cairn_writer_commit_seconds_count` counts retained successful commit
timings. Under pressure the sampling buffer may evict older measurements.
Use it as a diagnostic rate, not an exact transaction ledger.

The SQLite writer additionally exposes `cairn_writer_stage_seconds`, with fixed `stage`
labels `admission`, `queue`, `begin`, `apply`, `commit`, and `checkpoint`, and `result=ok|error`.
Admission measures waiting for channel capacity; queue measures admitted-to-batch-start time
(including group-commit linger); begin/apply/commit isolate transaction stages; checkpoint measures
execution on the writer rather than its queue wait. A busy checkpoint is a successful PRAGMA result,
reported separately by the existing busy counter. Each writer retains six independent buffers of at most 1,024 recent samples each (6,144 total).
A busy stage evicts only its own oldest observations, preserving rarer checkpoint observations
until the existing 15-second metrics tick drains them. The cumulative
`cairn_writer_stage_samples_dropped_total` counter sums evictions across SQLite writers.
Histograms are therefore sampled completed-stage diagnostics, not exact request counts or live
in-progress timers. Completed stages of at least one second also produce timestamped warnings
without object labels, limited to one warning per stage per writer per second. This preserves
slow-queue evidence even if later traffic evicts its sample, without a log flood after a stall. `result=error` includes expected apply rejections such as a failed
precondition or nonempty bucket; it does not always mean a database failure. Cancelled admission contributes neither a completed sample nor phantom queue depth.
Timings include scheduler delay and I/O waiting; they do not establish CPU leakage or isolate fsync
from other COMMIT work. Blob assembly/durability timings are documented with the multipart follow-up.

Storage protocol 3 exports its own signals. The acknowledged-write overlay publishes
`cairn_overlay_pending`, the number of unique keys whose index row has not folded yet;
`cairn_overlay_fold_seconds`, the acknowledgement-to-index latency of a folded row; and
`cairn_overlay_fold_failures_total`, folds that exhausted their retries and remain in the overlay
(a non-zero value means a `drain` reports the index as incomplete rather than pretending it caught
up). Startup logs `metadata schema migration starting`/`complete` with the database size, free bytes, elapsed seconds and WAL size, so a long table rebuild is visible before the node becomes ready. It also logs one info line, `object index rebuilt from metadata files`, carrying `scanned`,
`inserted`, `already_indexed`, `skipped` and `failed`, and emits the same counts as
`cairn_index_rebuild_rows_total{result}`. Failed metadata ownership paths are preserved from
reconciliation, counted by `cairn_index_rebuild_protected_paths`, and accompanied by a startup
warning while startup continues. A rising pending gauge with flat insert throughput is the
signature of a fold that cannot keep up; a slow fold otherwise shows up as PUT latency and in the
`publication` stage samples.

Multipart completion publishes `cairn_blob_multipart_stage_seconds{stage}` with fixed stages
`permit_wait`, `assembly`, and `durability`. Assembly includes staging creation, part reads,
hashing, transforms and trailer writes; durability includes bucket creation, file sync, rename
and directory sync. Metadata commit is excluded. Samples include stages interrupted by errors or
cancellation and are diagnostic stage durations, not counts of successful completions. The blob
store retains only the latest 1,024 samples across clones until the existing metrics tick drains
them; `cairn_blob_multipart_timing_dropped_total` counts older samples evicted when collection falls
behind. No bucket, key, upload ID, or per-chunk labels/samples are retained.

Ordinary-object blob staging also publishes `cairn_blob_object_write_stage_seconds{stage,result}`
for one in every 32 calls to `BlobStore::stage` (including copy and replica writes). Its fixed
stages are `permit_wait`, `namespace`, `namespace_queue`, `namespace_execution`,
`namespace_parent_sync`,
`staging_create`, `body`, `finalize`, `finalize_flush`, `finalize_queue`,
`finalize_sync`, `finalize_advice`, `finalize_rename`, and `directory_sync`;
`result` is `ok` or `interrupted`, the latter covering both errors and
cancellation. The stages exclude metadata admission, publication, and audit work. Durations are
wall time, including scheduler and I/O wait; they are not additive CPU time or complete S3 PUT
latency. The same 1,024-sample bounded collection is drained by the existing metrics tick;
`cairn_blob_object_write_timing_dropped_total` counts evictions. No object identifiers are labels.
`namespace_queue` is submission-to-blocking-worker-start, while `namespace_execution` is
worker execution through anchored path preparation. Their sum may differ from `namespace` due
to the async wake-up after the worker returns. `namespace_parent_sync` measures each mandatory
parent-directory barrier within that execution, including the existing-directory case; its count
is **barrier calls**, not sampled objects. The stage does not include open/lock/revalidation work.
On the default retained-blocking-file backend, `finalize_flush` includes any residual
buffered write, `finalize_queue` is submission-to-worker-start, `finalize_sync`
includes mandatory preallocation trim plus file `sync_data`, `finalize_advice` is emitted
only when page-release advice is attempted, and `finalize_rename` is the exact admitted
rename. On the optional io_uring backend `finalize_flush` covers the outstanding
tail batch, `finalize_queue` the command handoff to the ring worker, `finalize_sync`
the file `sync_data` completion, and `finalize_rename` the anchored rename in the
blocking worker. Close, blocking-worker dispatch and caller wakeup are included in
`finalize` but not in its component labels. An interrupted rename must not be reported
as a failed sync. Older ring builds report only inclusive `finalize`.
For sampled **raw plaintext** writes only, three additional fixed stages subdivide `body`:
`body_input_wait` (awaiting the next chunk or end of stream), `body_hash` (mandatory hash updates
and finalization), and `body_sink` (awaiting the buffered staging sink). Each is aggregated once
per sampled object, not emitted per chunk; an active cancelled phase is `interrupted`.
`body_sink` does not include residual buffer flushing, which remains in `finalize`. Encoded writes
retain only the aggregate `body` stage, so substage counts must not be read as all-write counts.

The object-TTL sweep publishes `cairn_object_ttl_expired_objects_total`,
`cairn_object_ttl_expired_versions_total`, and `cairn_object_ttl_sweep_errors_total` once per pass
for the buckets that opted in. Expired objects are hidden from reads and listings immediately; the
sweep counters describe physical reclamation and versioned-bucket delete-marker creation, not
read-path rejections. The sweep logs a structured report with the same counts.

The protocol service additionally publishes `cairn_put_stage_seconds{stage,result}`
for one in every 32 ordinary PUT handlers. All stages of a selected PUT use the same
sampling decision, independently of the blob sampler. The fixed stages are `total`,
`preflight`, `storage_admission`, `blob_stage`, `publication_prep`, `publication`,
`notification` and `audit`; `result=interrupted` includes an error or cancellation
before that stage completed. `preflight` includes bucket/config reads and request
preparation; `storage_admission` includes plan preparation and the Writer admission
await; `blob_stage` is the inclusive blob-store await; `publication_prep` includes
post-stage validations, row construction and replication intent; `publication` is
the authoritative Writer await; `notification` is the remaining best-effort post-commit
await. A successful PUT's `audit` row is co-committed with publication, so the `audit`
stage no longer records a post-commit sample for that operation; a successful single-object
DELETE similarly co-commits its row, so neither operation submits a second best-effort
activity mutation. The label stays defined for existing series and for operations that still
submit activity separately (for example an inbound replicated delete marker). Co-commit
treats a duplicate activity id as satisfied; any other activity failure fails the
publication or delete, so an acknowledged PUT or DELETE never comes from a transaction with a
failed audit insert.
`notification` marks completion when its await returns, even if its internal
best-effort operation failed. The exclusive stages do not include
every small synchronous instruction between boundaries, so their sum may be less
than `total`; `total` excludes HTTP authentication, authorization and response
serialization outside this handler. A bounded 1,024-stage ring is drained by the
existing metrics task; `cairn_put_timing_dropped_total` reports evictions. These
are wall waits, not CPU attribution, and the histogram has no request identity or
high-cardinality object labels. Protocol and blob one-in-32 samples are not aligned
with each other or with Writer batch samples.

### 26.3 Audit log

Mutating actions across both the S3 and management surfaces are recorded in an audit log with the actor, the action, the resource, and the salient attributes, retained in the metadata store and surfaced through the management API and web console. This serves both the operational need to see recent activity and the security need to have a record of who changed or accessed what, and it is distinct from the operational metrics in that it is per-event and attributable rather than aggregate. OIDC settings saves record `UpdateOIDCConfig`; the OIDC browser flow logs only a fixed stage and `oidc_error` code on failure, and never logs authorization codes, tokens, claims, the transaction cookie, or the client secret. OIDC console logins and session revocations are observable through the same user/activity records and authentication failures through request status metrics.

### 26.4 Health, readiness, and optional scrub

The system exposes a liveness endpoint that succeeds whenever the process is serving and a readiness endpoint that succeeds only once migrations have applied, reconciliation has completed or been deliberately deferred, and the writer and read pool are responsive, so that an orchestrator does not route traffic to a process that is not yet ready. Read-pool responsiveness is a real, uncached `SELECT 1` on each configured metadata read pool, not a bucket listing, so its database and allocation cost is constant with respect to stored metadata. Health, readiness, and metrics remain observable when the application request budget is saturated through a separate fixed four-request infrastructure budget; they fail fast rather than queue when that budget is full, and metrics consumes at most two lanes so scrapes cannot occupy all readiness capacity. As an opt-in integrity facility, a background scrub (`CAIRN_SCRUB_INTERVAL_SECS`, **off by default** — with no interval configured no pass ever runs) re-reads stored blobs on the configured schedule and verifies their internal ingest SHA-256, falling back on legacy rows to stored full-object supplementary checksums or a single-part ETag, reporting a detected mismatch as `cairn_scrub_corruption_total` (with `cairn_scrub_objects_total` and `cairn_scrub_pass_seconds` for progress) rather than serving the corrupted byte. **Encrypted versions are verified like any other**: the pass unseals each version's data key and re-reads through it, so transparent at-rest, SSE-S3 and SSE-KMS objects are covered — the read authenticates every AES-GCM block and the recomputed plaintext digest is compared to the stored baseline.

Because a scrub that quietly verifies nothing is indistinguishable from a clean store, what a pass cannot verify is **counted and emitted, never dropped**: `cairn_scrub_skipped_total{reason}` breaks the residue down by `key_unavailable` (the version's key is not on the ring right now — a rotation window; skipped and retried next pass, deliberately **not** reported as corruption, since a false bit-rot alarm on a healthy store is its own incident), `io_error` (a transient filesystem failure — fd exhaustion, a full disk — skipped for the same reason and retried), `superseded` (the blob was absent and re-reading the exact version showed a concurrent delete or overwrite with a different storage path; a *missing* blob file whose row still points at the same path after that recheck, by contrast, is reported as `cairn_scrub_corruption_total{kind="missing_blob"}`), `composite_etag` (a legacy multipart row has neither an internal digest nor a full-object supplementary checksum; its composite ETag/checksum is a hash of hashes, so the object is read and authenticated but not content-hash verified), `no_blob`, `delete_marker`, and `metadata_unavailable`. A metadata listing that fails is counted as `cairn_scrub_enumeration_errors_total{stage}` (the pass still emits its log line rather than aborting silently, but covers less than the whole store). The invariant, which the pass log line (`scanned`, `skipped`, `corrupt`, `walked` and the per-reason fields) makes checkable, is that **`cairn_scrub_objects_total` + `cairn_scrub_skipped_total` account for every version the pass walked**; an operator alert should therefore look at both, since `scanned=0` with a non-zero `skipped` means coverage was lost, not that the store is clean. Note the scrub now re-reads and *decrypts* every version, so on an encrypted store a pass is CPU- and I/O-heavy in proportion to stored bytes (`CAIRN_SCRUB_BYTES_PER_SEC` optionally paces logical bytes between chunks; zero retains the unthrottled default, and only one blob-read permit is held at a time) — schedule the interval for quiet periods. Malformed stored baselines and mismatched logical lengths are corruption, not missing coverage. Shutdown cancels in-progress reads and pacing sleeps. The scrub complements the redundancy the operator provides at the storage layer by giving early warning of bit rot.

### 26.5 Request metrics and usage analytics

`GET /api/v1/metrics/requests?range=1d` serves the console's stored
request history through the authenticated management API. By default
the server groups requests into 60-second windows, flushes every 15 seconds
and retains 31 days. A nonempty flush prunes expired rows. A rising
`cairn_request_metrics_flush_failures_total` means the metadata writer
did not acknowledge a nonempty batch. History may have gaps even if
Prometheus scrapes continue to succeed. This counts failed batch writes,
not failed S3 requests or an exact number of lost records.

Bucket attribution uses path-style addressing. A saturated aggregation
shard groups new bucket labels under `__other__`. Its byte fields use
declared lengths, not verification by the client. Infrastructure probes,
console assets and public share downloads do not enter these rollups.

After admission, the middleware classifies the borrowed request target.
Only the operation and bucket labels needed for accounting survive dispatch
in the metrics path. A failed delete keeps the bucket's history. A successful
bucket delete forgets pending entries and records itself without a bucket.
At response-head time, the server increments in-memory totals keyed by
window, operation, bucket and HTTP status class. It records latency as a
sum and a fixed-bucket histogram. The hot path does no database I/O for
analytics. The background task drains the shards into one batched Writer
mutation. Disabling [request metrics](configuration.md) stops accumulation
and periodic flushes.

The console queries `1d`, `1w`, `2w` or `1m`, with timeline intervals of
five minutes, one hour, three hours or six hours respectively. It reports
requests, errors, declared bytes, average and estimated p95 latency, busiest
window and active buckets, with breakdowns by operation, bucket and status
class. This is aggregate usage history, not a per-request audit trail.

---

Management requests on either listener use route `api` and operation `Management`; browser-only routes rejected on the API listener remain `rejected`. Persistent downloads on either listener use route `share`, with the token redacted from request logs. They are not bucket mutations or a new high-cardinality metric family. Infrastructure endpoints retain their existing independent concurrency budget on the API listener.
