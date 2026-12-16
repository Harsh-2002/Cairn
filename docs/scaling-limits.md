# Scaling, limits, and capacity planning

> Operator guide. Numbers below are from the harnesses in [`benchmarks.md`](./benchmarks.md) and the
> performance engineering in [`testing-performance.md`](./testing-performance.md) (§30). They are
> shape-and-ceiling figures for sizing decisions, not SLAs — re-measure on your hardware.

Cairn is a **single-node** object store: one process, one filesystem, an embedded SQLite metadata
store fronted by a single group-committing writer and a pool of read connections. That design fixes
where it scales easily and where it has a ceiling. This guide states the limits and the levers.

## 1. The headline ceiling: metadata write rate (single writer)

Every control-plane mutation and every object write that still publishes synchronously — conditional
or quota-governed writes, Object Lock, TTL and replica writes, deletes/tags/multipart metadata — commits
through **one** serialized, group-committing writer thread. Ordinary protocol-3 object publications
acknowledge after the durable data file and fold their index row after the ACK, so the single writer
is not the bulk-PUT ceiling: those writes are bound by the data-file fsync and directory barrier.
The overlay fold keeps one shared `Arc<Mutation>` per acknowledged row and retries without a deep
mutation clone, so fold work adds no per-attempt full-mutation copy to that path (PERF-16).
For the writer-authoritative paths the measured **metadata commit** rate on a 2-vCPU host with the
database on a real disk is:

- **~13k commits/s** with `CAIRN_META_SYNCHRONOUS=full` (per-commit fsync, the default and safest),
  rising to **~37k commits/s** with `=normal` (no per-commit fsync under WAL) at 64 concurrent
  writers — ~2.8×. These figures predate the protocol-3 acknowledgement split and describe writer
  commits, not ordinary object PUT throughput. Reads do not go through the writer and scale with the
  read pool + page cache.
- Concurrency past ~4 writers raises latency far more than throughput (e.g. ~165→275 ops/s from
  concurrency 1→16, while p999 grows roughly 18→198 ms): the writer's fsync rate, not CPU, saturates.

**The signal to watch:** `cairn_writer_queue_depth` (Prometheus). A persistently rising queue depth
under load means the synchronous paths above (or a growing post-ACK fold backlog) are at the write
ceiling. Throughput-of-bytes (large objects) is a different regime — bounded by disk/network and the
data-file commit, not the writer.

### Levers, in order of preference

1. **`CAIRN_META_SYNCHRONOUS=normal`** — ~2.8× the small-write rate. Safe **only** if your filesystem
   is on battery-backed/redundant storage (it relaxes the per-commit fsync; a power loss can lose the
   last few commits). Keep `full` (default) on commodity disks.
2. **Group-commit linger** (`CAIRN_META_GROUP_COMMIT_LINGER_MICROS`, capped at 1 ms) — coalesces
   bursty writers into fewer fsyncs; only helps under `synchronous=full`.
3. **Metadata sharding** (`CAIRN_META_SHARDS=N`) — the only way past the single-writer ceiling.
   Buckets are hash-partitioned across N independent writers, so **disjoint buckets commit in
   parallel**. See §3 — this is a one-time, init-locked decision with a real trade-off.
4. **Replication for read scaling / geo** — see §4.

## 2. Object and bucket limits

- **Max object size:** configurable via `CAIRN_MAX_OBJECT_SIZE` (default 5 TiB). Raw objects stream
  to disk; encoded objects additionally obey the CRNB index ceiling in
  [Section 9.3](storage-durability.md#93-the-blob-file-format), about 455.11 GiB for encryption-only
  blocks and 1.78 TiB at the default compression geometry. Readers use verified index pages with
  less than 192 KiB of index working allocations at that cap; initial index I/O remains linear.
  Writers use bounded index buffering and disk spooling. Multipart uploads assemble parts during
  a single staging pass.
- **Incomplete multipart uploads:** active sessions default to 1,000 per bucket and 1,000 per
  initiating principal; each upload defaults to at most 10,000 distinct part numbers. Tune
  `CAIRN_MULTIPART_MAX_ACTIVE_UPLOADS_PER_BUCKET`,
  `CAIRN_MULTIPART_MAX_ACTIVE_UPLOADS_PER_PRINCIPAL`, and
  `CAIRN_MULTIPART_MAX_PARTS_PER_UPLOAD`. Declared part bytes, replacement cleanup debt, and
  terminal-session cleanup remain charged against normal bucket/principal byte quota until their
  files are removed. Per-bucket admission remains exact on its owning shard; user byte quotas are projected to every
  shard on update and at startup, so a principal spanning buckets on multiple metadata shards is
  enforced per shard (each shard counts its own bucket bytes) rather than globally atomically.
- **Per-bucket object count:** there is no hard cap, but list/copy/tag operations are index-backed
  SQLite queries — latency grows with the number of versions under a bucket/prefix. For very large
  buckets, paginate listings (the API is always paged) and prefer prefix-scoped queries. If a single
  bucket dominates a sharded deployment, all its load lands on one shard (see §3).
- **Blobs per directory:** bounded by the on-disk layout (`storage-durability.md` §9); not an
  operator concern at homelab/small-prod scale.

## 3. When to shard — and the trade-offs

Set `CAIRN_META_SHARDS=N` **at first init** (it cannot be changed later — see
[`upgrade-rollback.md`](./upgrade-rollback.md) §4; the bucket→shard hash is fixed). Choose sharding
when:

- You expect sustained small-object write rates **above the single-writer ceiling** for your
  `synchronous` mode (watch `cairn_writer_queue_depth` on a single-shard pilot), **and**
- Your write load spreads across **many buckets** (sharding partitions by bucket name; a single
  hot bucket still hits one writer — sharding does not help a single-bucket hotspot).

Trade-offs to accept:

- **Per-user quota becomes eventually-consistent.** A user's byte quota can span buckets on different
  shards, so each shard enforces its projected copy against that shard's own bucket bytes rather
  than atomically across shards — fine for rate-limiting, not for strict global accounting.
  Single-shard (the default) keeps quotas exact.
- **Cross-shard reads fan out and merge** (list-buckets, account aggregates, tag browsing) — a small
  constant cost.
- **No re-sharding.** Pick N for your 12–24-month ceiling; to change it, migrate to a new node.

Rule of thumb: homelab and most small-prod deployments run **single-shard** (atomic quotas, simplest
ops). Reach for sharding only when a single-shard pilot demonstrably saturates the writer.

## 4. Replication for redundancy and read scaling

Bucket replication ([`replication.md`](./replication.md)) is **asynchronous, at-least-once** with
observable lag — not synchronous redundancy. Use it for a second-site copy, read offload, or
zero-downtime upgrades (drain to the peer first). Capacity notes:

- Lag is visible as `cairn_replication_unreplicated` (pending + in-flight + terminally-failed) and the
  oldest-pending age. A growing lag under sustained writes means the worker pool or the destination is
  the bottleneck; check the target, then tune `CAIRN_REPLICATION_WORKER_CONCURRENCY` / batch size.
  More workers improve body throughput only when the process-wide
  `CAIRN_REPLICATION_BUFFER_BUDGET_BYTES` can admit their combined declared sizes; raise that budget
  only with matching resident-memory headroom. It is shared across every destination, so worker or
  target count never multiplies it.
- A target that is down does not consume the retry budget — work stays pending and ships when it
  returns. A request/header/body stall is cut off by
  `CAIRN_REPLICATION_DELIVERY_TIMEOUT_SECS` and releases its payload admission before backoff. Watch
  `cairn_replication_unreplicated` so a dashboard never reads "healthy" while objects are owed.
- **ACLs are replicated** via a `ReplicateObject`-authorized header; bucket policy /
  public-access-block / ownership are **not** replicated — set those on each destination.

## 5. The replica-ACL wire header (size note)

Replicated object ACLs travel as a base64-encoded, `ReplicateObject`-authorized
`x-amz-meta-cairn-replica-acl` header. ACLs are tiny in practice; a pathological object with a very
large grant list could produce a header that an intermediary proxy rejects. If you front
replication with a proxy, keep its header-size limit generous, or keep ACLs small (prefer bucket
policy for broad rules).

## 6. WAL growth under long-lived readers

On the default sqlite backend a background loop checkpoints each shard's WAL and pauses admission
per shard when that shard's own WAL reaches `CAIRN_WAL_BACKPRESSURE_BYTES` (an unrelated shard's
growth does not pause healthy shards). libSQL has no external loop and relies on SQLite's built-in
autocheckpoint plus the configured size/interval guardrail; Turso self-manages its WAL. On any
backend a reader that holds a snapshot open for a long time (e.g. a very long-running list against a
high-write bucket) pins checkpoint progress, so that WAL grows until the reader releases and can
eventually pause writes to its shard. If a WAL file grows without bound, look for a stuck long-lived
read connection; `journal_size_limit` and a truncating checkpoint reclaim it once the reader releases.

## 7. A sizing cheat-sheet

| Workload | Default single-shard, `synchronous=full` | When to change |
|---|---|---|
| Homelab backups / media (rclone, restic) | Comfortable | — |
| Small-team app assets / CI artifacts | Comfortable | Watch `cairn_writer_queue_depth` under CI bursts |
| Write-heavy, many buckets, > writer ceiling | At the ceiling | `synchronous=normal` (if storage is safe) → then shard |
| Need a second-site copy / read offload | — | Add bucket replication |
| Strict per-user quotas | Use single-shard | Sharding relaxes quota to eventual |
