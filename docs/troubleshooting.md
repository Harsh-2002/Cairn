# Troubleshooting

> Operator guide. Symptoms → likely cause → what to check (`/metrics`, logs) → fix. Cairn fails
> **closed** by design (a missing key, bad signature, or tampered blob errors rather than returning
> wrong data), so most "errors" are the system refusing to do the wrong thing — the table below tells
> you which.

Start with the response's `x-amz-request-id`. Find that `request_id` in
the [server log](observability.md#261-tracing-and-logging) and check
`method`, `route`, `status`, `elapsed_ms` and `outcome`. For interrupted
downloads, also check the body outcome counters: a 200 only describes
the response head. The S3/API listener serves Prometheus metrics at
`/metrics`, liveness at `/healthz` and readiness at `/readyz`.

## Quick reference

| Symptom | Likely cause | Check | Fix |
|---|---|---|---|
| `507 Insufficient Storage` on PUT / CreateMultipartUpload / UploadPart | Disk full, byte quota exhausted, or a multipart session/part ceiling reached | `df` on `CAIRN_DATA_DIR`; bucket/principal quota and `CAIRN_MULTIPART_MAX_*` settings; `cairn_*` disk metrics | Free space / grow the volume, raise the intended quota/ceiling, or abort abandoned uploads. Cairn rejects before staging when admission fails; cleanup debt stays charged until its bytes are actually removed. |
| `503` with `request_budget_exhausted` | No free request permit | `cairn_requests_total{status="503"}` by route and `cairn_writer_queue_depth` | Reduce concurrency and back off. Check [capacity limits](./scaling-limits.md) before tuning. Health and scrape requests use a separate bounded budget. |
| `503` with `handler_timed_out` | No response was ready by the handler deadline | Request ID, writer stages, WAL pressure and storage latency | Check the result of a write before retrying it. |
| Console request history has gaps but scrapes succeed | History disabled, not yet flushed or a failed batch | `CAIRN_REQUEST_METRICS_ENABLED`, flush interval and `cairn_request_metrics_flush_failures_total` | Check writer health and the request-history warning at the affected time. |
| Writes slow, p99 climbing | At the single-writer ceiling | **`cairn_writer_queue_depth`** rising | The metadata write ceiling ([`scaling-limits.md`](./scaling-limits.md) §1). `synchronous=normal` (if storage is safe), group-commit linger, or shard. |
| `403 AccessDenied` on a valid-looking request | Auth/authz refusing (fail-closed) | the request log line; the principal's policy/ACL | Check SigV4 clock skew (presigned expiry), the bucket policy/ACL, Block-Public-Access, and ownership mode. A deactivated/deleted user is denied immediately. |
| `403` deleting an object | Object Lock / legal hold | `GetObjectRetention` / `GetObjectLegalHold` | COMPLIANCE is immutable until expiry (no bypass). GOVERNANCE yields only to `s3:BypassGovernanceRetention` + the bypass header. Release the legal hold first. |
| GET returns `500`/corruption error, not bytes | Bit-rot / blob/metadata mismatch | `cairn_scrub_corruption_total`; logs | The scrub detected an ETag mismatch and refuses to serve wrong bytes. Restore from backup; run `cairn integrity --repair` to drop rows whose blob is gone. |
| Replica is behind / missing objects | Async replication lag, a down/stalled target, or the shared buffer budget limiting body concurrency | **`cairn_replication_unreplicated`**, oldest-pending age, per-target gauges; timeout warnings | Expected lag under load (eventually consistent). Check the target first. Then tune worker concurrency / batch size; if workers wait on large bodies, size `CAIRN_REPLICATION_BUFFER_BUDGET_BYTES` to available RAM rather than worker count. `CAIRN_REPLICATION_DELIVERY_TIMEOUT_SECS` cuts off request/head/body stalls and releases admission; a down target keeps queued work and resumes automatically. |
| `404`/missing object after a crash | Reconciliation in progress, or a genuinely-uncommitted write | startup log; `cairn integrity` output | A *committed* write survives a crash (durability contract). On startup Cairn reconciles (reclaims orphan blobs) before answering `/readyz`. If a row's blob is missing, `cairn integrity --repair` drops the dangling row. Staged/uncommitted metadata is skipped, not resurrected. |
| Startup warning about unreadable/inconsistent metadata; `cairn_index_rebuild_protected_paths` > 0 | A corrupt, mismatched, or truncated sidecar/trailer or data file | startup log; `cairn_index_rebuild_rows_total{result="failed"}` | Startup preserves the affected data/`.meta` pair byte-for-byte and protects it from reconciliation while unrelated orphans are reclaimed. Inspect/copy the reported path for recovery, then repair or remove the bad file; the next startup re-derives the protected set and lets normal rebuild/reclaim resume. |
| Server won't start: master-key error | Wrong/missing `CAIRN_MASTER_KEY[_RING]`, or an incomplete rotation | startup log; `GET /api/v1/system/crypto-status` | Crypto fails closed: the key that sealed the data must be present. If mid-rotation, do not retire the old key until `retire_eligible=true` (see [`operations.md`](./operations.md) §7). |
| WAL file growing without bound | A long-lived reader pinning the checkpoint | the WAL file size next to the DB | Find and close the stuck long-running read connection; the checkpoint resumes ([`scaling-limits.md`](./scaling-limits.md) §6). |
| Console/web console won't load, S3 works | web console listener off or firewalled | `CAIRN_CONSOLE_ADDR`; the second listener bound | The console + management API are on `:7374` by default; `CAIRN_CONSOLE_ADDR=off` runs headless. |
| A phantom bucket name in Metrics | (fixed) console asset miscounted | — | Resolved in current builds; upgrade if you see it. |

## Compressed file length is small, but disk allocation remains large

Compare file length with allocated blocks (`stat` and `du`); the recorded physical blob size is
its file length, not a promise about filesystem block allocation. Some rounding and extent
metadata overhead is normal. Before commit `000eeb0`, default staging could retain `KEEP_SIZE`
preallocation based on the logical input length after compression produced a much smaller file.
Dropping cached pages does not release those reserved disk blocks.

Builds containing the fix release unused allocation beyond actual staged EOF before the existing
file sync. This affects new writes and multipart assembly; upgrading does not rewrite existing
published files. A normal S3 rewrite with the same body creates a correctly allocated new version.
The old version retains its allocation until that exact version is permanently deleted, subject
to retention and Object Lock. Verify the replacement before deciding to discard old history;
normal Writer-owned cleanup then reclaims the old inode. Do not truncate published files directly
or modify their metadata to reclaim space. A rewrite changes version identity; there is no new
in-place, version-preserving repair command.

The [scale validation](./benchmarks.md#bidirectional-replication-and-compressed-allocation-2026-09-09)
records an old-to-new rewrite fixture and the completed replication retest.

## Diagnostics you can always run

- **Integrity / reconciliation:** `cairn integrity` (reclaim orphan blobs) and `cairn integrity --repair`
  (also drop metadata rows whose blob is missing). Safe to run against a stopped node.
- **Config sanity:** `cairn validate-config` checks the `CAIRN_*` environment (and the insecure-public-bind
  guardrail) without starting the server.
- **Schema version:** `cairn migrate` opens the store, runs outstanding migrations, and prints the
  applied schema version.
- **Crypto/rotation status:** `GET /api/v1/system/crypto-status` (admin) reports key-ring state and
  rotation eligibility.
- **Replication health:** `GET /api/v1/replication/summary` (admin) and the `cairn_replication_*`
  metrics.

## When to restore from backup

Restore (per [`backup-restore.md`](./backup-restore.md)) when blobs are lost/corrupt beyond what
`integrity --repair` can reconcile, or when an upgrade went wrong (see
[`upgrade-rollback.md`](./upgrade-rollback.md) §3). Reconciliation reclaims orphans and drops dangling
rows; it cannot recreate bytes that are gone — that's what the snapshot is for.

Endpoint configuration errors identify the setting to change: `ApiPublicUrlRequired` requires the public API origin, `EndpointOriginConflict` requires distinct API/console origins, and `ApiMixedContent` requires HTTPS API access from an HTTPS console. Inspect `/api/v1/system/endpoints` with administrator credentials or the console Node panel. These diagnostics do not probe DNS/TLS or firewall reachability. `ConsoleDisabled` affects console download-link creation; API administration and API shares remain available.
