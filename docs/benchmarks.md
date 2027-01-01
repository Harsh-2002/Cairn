# Benchmarks and macro load profiles

This document covers Cairn's layers of performance verification:

1. a **criterion micro-benchmark** of the SigV4 streaming chunked decoder (the hottest pure-CPU
   stage on the ingest path) — 1;
2. a **boto3 macro load harness** (`conformance/load_profile.py`) that drives a real `cairn`
   binary with concurrent clients to characterize large-object bandwidth, small-object rate, and
   — the point of ARCH 30.2 — the **single-writer ceiling** — 2;
3. the **real MinIO `warp` macro benchmark** (`conformance/warp.sh`), the industry-standard S3
   load tool, run against a fresh Cairn — 3; and
4. a **multi-host replication soak** (`conformance/soak.sh`): two Cairn nodes, a sustained PUT
   workload, byte-for-byte replication verification, and a source-RSS leak check — 4.

The boto3 harness (2) and `warp` (3) overlap deliberately: 2 is the always-available,
dependency-free generator that the single-writer-ceiling analysis is built on; 3 is the external
ground-truth tool. Where `warp` can run, it corroborates 2; see 3 for an important caveat.

The results below are specific to the hardware and workload described in each section.
Re-run on the target hardware for absolute figures. The most recent paired comparison is
[Cairn vs RustFS 1.1.0](#25-cairn-cd5fb13-vs-rustfs-110).

---

## 1. Chunked-decoder micro-benchmark (criterion)

The streaming chunked decoder de-frames `aws-chunked` upload bodies. ARCH 30.1 wants the byte
path bound by hardware, not by framing CPU, so the de-framer must run well above device bandwidth.

`crates/cairn-protocol/benches/decode.rs` decodes an 8 MiB unsigned body in 64 KiB chunks:

```sh
cargo bench -p cairn-protocol --bench decode
```

**Observed** (this host):

```
chunked_decode/8MiB_64KiB_chunks
    time:   [7.7463 ms  8.0061 ms  8.3208 ms]
    thrpt:  [961.44 MiB/s  999.23 MiB/s  1.0085 GiB/s]
```

So **~1 GiB/s** through the de-framer. That is comfortably above the large-object PUT bandwidth a
single durable-commit write path sustains (see below), confirming the de-framer is not the ingest
bottleneck — exactly the 30.1/29.6 expectation.

---

## 2. Macro load profiles (boto3 concurrent harness)

### How to run

`conformance/load_profile.sh` bootstraps a fresh temp store, starts `cairn serve`, runs the
profiles, prints the report, and tears everything down. It exits non-zero on any error.

```sh
# default profile (~1-2 min): 512 MiB large-object phase + 5000 small-object PUTs
BIN=target/debug/cairn PY=/tmp/cairnvenv/bin/python conformance/load_profile.sh

# smoke run (smaller sizes/counts)
QUICK=1 BIN=target/debug/cairn PY=/tmp/cairnvenv/bin/python conformance/load_profile.sh
```

`PY` must point at a Python with `boto3` importable (here `/tmp/cairnvenv/bin/python`). To drive
an already-running server directly:

```sh
/tmp/cairnvenv/bin/python conformance/load_profile.py ACCESS_KEY SECRET_KEY http://127.0.0.1:9081
```

### What it measures

**Profile (a) — large-object bandwidth.** N concurrent workers each PUT then GET a large object
(default 32 MiB, 16 objects, 8 workers). Reports aggregate up/down MiB/s. Per ARCH 30.1 this is
bound by disk and network bandwidth plus the two durable-commit fsyncs (fsync file, fsync dir),
**not** by the writer — every worker stages and fsyncs its own blob in parallel before the short
metadata commit.

**Profile (b) — small-object rate.** N concurrent workers PUT many 4 KiB objects. Reports ops/s
and p50/p99/p999 PUT latency, swept across concurrency **1, 4, 16**. Per ARCH 30.1 the binding
constraint here is the staging fsync and the directory barrier; the writer bounds conditional and
control-plane writes. The sweep makes the ceiling visible.

Between phases the harness GETs `/metrics` and extracts the `cairn_*` gauges and the
`cairn_request_duration_seconds` summary, so the server's own view sits alongside the client-side
numbers.

### Observed results (default profile, this host)

> Historical: recorded before storage protocol 3, kept as the shape of the harness output. §8 has
> the current numbers.

**Profile (a) — large-object bandwidth** (16 × 32 MiB = 512 MiB, 8 concurrent workers):

| direction | throughput | wall |
|-----------|-----------:|-----:|
| PUT (up)  | **59.6 MiB/s** | 8.60 s |
| GET (down)| **1152.5 MiB/s** | 0.44 s |

GET is served from page cache at memory speed (the objects were just written), so it reflects the
zero-copy-ish read path rather than cold disk; PUT carries the full durable-commit cost (stage,
fsync file, rename, fsync dir, metadata commit) and lands near the host's synchronous sequential
write rate. Download integrity (every byte read back equals every byte written) was verified `OK`.

**Profile (b) — small-object rate (4 KiB PUTs), concurrency sweep:**

| concurrency | objects | ops/s | p50 | p99 | p999 |
|------------:|--------:|------:|----:|----:|-----:|
| 1  |  500 | **165.6** |  5.31 ms |  13.76 ms |  18.31 ms |
| 4  | 1500 | **279.1** | 13.67 ms |  27.15 ms |  50.38 ms |
| 16 | 3000 | **275.4** | 53.49 ms | 136.22 ms | 198.24 ms |

`cairn_*` gauges after the sweep: `cairn_objects` 4784, `cairn_versions` 4784,
`cairn_logical_bytes` ≈ 556 MB, `cairn_physical_bytes` ≈ 556 MB (compression ratio 1.0 — the
incompressible-ish payload is stored raw, as expected). The server-side
`cairn_request_duration_seconds` PUT summary tracked the client view (p50 ≈ 20 ms cumulative,
with multi-second p999 outliers from the cold-start window — see below).

### Interpreting the single-writer ceiling (ARCH 8.3 / 30.2)

> Historical: these figures describe the writer-bound regime that storage protocol 3 replaced. The
> current figures are in §8.

The defining number: **concurrency 1 → 16 (16×) moved ops/s only 165.6 → 275.4 (1.66×) while p999
latency grew 18.3 ms → 198.2 ms (10.8×).** That is the single-writer ceiling, made visible.

Why it happens, per the spec:

- A **single group-committing writer** owns the one write connection (ARCH 7.2/11.6). Every
  conditional, quota-governed or Object-Locked PUT must pass through it; an unconditional PUT does
  not.
- **Group commit** (ARCH 8.3) coalesces the mutations that arrive during one durability barrier
  into a single COMMIT and a single fsync, then acks every member of the batch after that barrier.
  This is why ops/s *rises at all* as concurrency goes 1 → 4: more concurrent arrivals mean a
  larger batch factor, so the effective rate climbs above the bare synchronous-commit rate while
  per-write durability is preserved.
- But the writer + fsync rate is a hard ceiling. Once concurrency saturates the batch (here by
  ~4 workers), adding more concurrency (16) does **not** raise ops/s further — it just deepens the
  queue of PUTs waiting behind the in-flight batch, which is exactly why p50/p99/p999 climb
  steeply (5 → 53 ms p50; 18 → 198 ms p999) while throughput plateaus.

This is the 30.1 prediction stated plainly in 30.2: **ops/s scaling well below the concurrency
multiple, together with growing tail latency, is the operator-visible signature that the single
writer and the fsync rate are the binding constraint** for small-object writes. The operator
levers 30.2 lists follow directly from this curve: enlarge the group-commit linger (bigger
batches, a little more latency), relax the `synchronous`/blob-fsync durability setting if the
workload tolerates it (cheaper barrier), or accept the ceiling as the honest limit of one node and
scale out with replication.

#### A note on the multi-second p999 at concurrency 1

The concurrency-1 run shows a PUT p999 of several seconds in the server-side summary even though
its client-side p999 is 18 ms. That tail is the **cold-start window**: the first writes pay
one-time costs (initial WAL growth, the first checkpoint, page-cache warming) that a freshly
bootstrapped store incurs before steady state. It is a startup artifact, not the steady-state
small-write latency; the steady-state picture is the monotonic p50/p99 growth across the sweep.

#### The write-queue-depth gauge

ARCH 26/30.2 names the **write-queue-depth** metric as *the* server-side window onto this
ceiling — a depth that grows under load is the early-warning signal for write saturation before it
becomes latency. It is published as the `cairn_writer_queue_depth` gauge (alongside
`cairn_requests_total`, `cairn_request_duration_seconds`, the store/byte gauges, and the
WAL/replication series). This harness reads the ceiling from three windows: that gauge, the
server-side `cairn_request_duration_seconds` summary, and the client-side
tail-latency-versus-concurrency curve above. All show the same thing — the writer saturating —
which is what 30.2 asks an operator to be able to see.

### Caveats

- Numbers are host- and load-shape-dependent; the harness fixes the *method*, not the figures.
- Large-object GET reads back just-written objects, so it measures the page-cache-warm read path.
- The payload is a cheap LCG fill chosen to be not-trivially-compressible, so throughput reflects
  real bytes moved rather than the compressor's view of a run of zeros (hence compression ratio
  1.0 in the gauges).
- `--quick` / `QUICK=1` shrinks the profile for a fast smoke check; use the default profile for a
  representative ceiling curve.

---

## 3. Real MinIO `warp` macro benchmark

`conformance/warp.sh` downloads the upstream MinIO **`warp`** binary (the canonical S3 macro
benchmark) from `github.com/minio/warp/releases`, bootstraps a throwaway Cairn the same env-only
way `conformance/run.sh` does, creates a bucket, and runs `warp put`, `warp get`, and `warp mixed`
against it with path-style addressing, then tears everything down. It finishes in ~2-3 minutes at
the default (modest) size/duration.

### How to run

```sh
# default: 1 MiB objects, concurrency 4, 20s per phase
BIN=target/debug/cairn conformance/warp.sh

# tune the load; reuse an installed warp instead of downloading
WARP=/usr/local/bin/warp DURATION=30s OBJ_SIZE=512KiB CONCURRENT=8 conformance/warp.sh
```

The script pins **warp v1.0.0** — the GitHub releases assets use un-versioned names
(`warp_Linux_x86_64.tar.gz`), and v1.5.0+ ship only on `dl.min.io`, so v1.0.0 is the newest
tarball actually hosted on the GitHub releases page and gives a stable, scriptable URL. warp
v1.0.0 auto-detects path-style addressing for an `IP:port` `--host`, so no `--path-style`/`--lookup`
flag is needed (and v1.0.0 does not accept one; newer warp would take `--lookup path`).

### How `warp` surfaced (and we fixed) a real SigV4 bug

Running `warp` **uncovered a real server bug** and then verified its fix. `warp`'s object-name
generator deliberately puts `(` and `)` in keys (alphabet `…1234567890()`) to stress URL-encoding.
Cairn's SigV4 canonical request was **double-encoding** an already-percent-encoded request path: the
server canonicalized `req.uri().path()` (already `…/with%28paren%29`) by running `uri_encode` over it
again, turning `%28` into `%2528`, so **every key with a reserved sub-delim** (`(`, `)`, space, …)
failed `SignatureDoesNotMatch` — reproducible with plain boto3 (`Key="a(1).rnd"` → fail). **Fixed**
in `cairn-auth` (`sigv4.rs`): the canonical URI now decodes the wire path and encodes exactly once,
`uri_encode(percent_decode(path))` (regression test in `crypto_util.rs`; verified via boto3 across
`()`, spaces, `+`, and unicode keys). `warp.sh` now runs get/put/mixed **strict** — any operation
error fails the run.

### Observed results (this host, all phases error-free)

1 MiB objects, concurrency 4, 8s (CI uses 20s):

| phase | average throughput |
|-------|------:|
| `warp put` | **~38 MiB/s** (38 obj/s) |
| `warp get` | **~450 MiB/s** (read path, cached) |
| `warp mixed` | **~98 MiB/s** total (163 obj/s) |
| errors | **0** |

These `warp put` figures sit in the same band as the boto3 2(a) large-object PUT path once you
account for object size and concurrency — both are bounded by the durable-commit write cost, not
by client framing — so `warp` corroborates the boto3 harness where it can run.

---

## 4. Multi-host replication soak

`conformance/soak.sh` stands up **two** Cairn nodes and exercises asynchronous bucket replication
(ARCH 20) under sustained load while watching for two failure modes the spec cares about:
replication *correctness* (every replicated object is byte-identical) and a *memory leak* on the
busy source.

Topology (the single-target node→node shape from `docs/operations.md` 2):

- **node-1 = replication TARGET** — a plain Cairn mirror.
- **node-2 = SOURCE** — started with `CAIRN_REPLICATION_ENDPOINT` pointed at node-1, so its
  replication worker ships the source bucket's versions to node-1. (Each node's `bootstrap` and
  `serve` share one master key, or the sealed SigV4 secret cannot be unsealed at serve time.)

The boto3 driver (`conformance/soak.py`, run with the `/tmp/cairnvenv` python) enables versioning
+ an enabled replication rule on the source bucket (replication requires both, ARCH 20), then for
`DURATION` seconds:

- runs a continuous multi-worker PUT workload against the **source** (the soak focuses on
  replication and durability under sustained load);
- every few seconds reads a random sample of already-PUT objects back from the **target** and
  compares them **byte-for-byte** against what was written — any mismatch (or non-arrival past a
  grace window) is counted;
- samples the **source** `VmRSS`, `RssAnon` and `RssFile` throughout. With `IDLE>0`, the leak gate
  uses the post-write **anonymous** RSS delta and reports total/file-backed growth separately;
  without an idle phase, the steady-state total-RSS check applies (default 50%).

It exits non-zero unless replication mismatches are **0** and the gated leak metric stayed flat.

### How to run

```sh
# default DURATION=120 (the CI value)
BIN=target/debug/cairn PY=/tmp/cairnvenv/bin/python conformance/soak.sh

# shorter local run
DURATION=60 BIN=target/debug/cairn PY=/tmp/cairnvenv/bin/python conformance/soak.sh
```

### Observed results (this host, `DURATION=60`)

| metric | value |
|--------|------:|
| source PUTs (60s) | **5023** (0 errors) |
| objects verified byte-identical on the target | **93** |
| replication mismatches | **0** |
| source RSS (steady state, total VmRSS) | **23.8 MiB → 26.3 MiB (+10.6%)**, under the 50% leak threshold |

Verdict: **PASS** — replication landed every sampled object byte-for-byte (0 mismatches), and the
source's resident set stayed essentially flat across ~5k PUTs (the small rise is pool/cache warm-up,
not a monotonic climb). At the CI default `DURATION=120` the PUT and verified counts roughly double
while the RSS picture is unchanged. The 1.0 gate used a 2-hour run with a 15-minute idle and the
anonymous-RSS check; see the stability record.

## 5. Metadata sharding (the write-throughput escape valve)

A single Cairn store commits through **one** group-committing writer (ARCH 8.3 / 30.2) — the binding
ceiling for small-object, write-heavy load. `CAIRN_META_SHARDS=N` partitions the metadata across N
databases by bucket name (`shard.rs`), so writes to **disjoint buckets** commit through N parallel
single-writers. It is an init-locked, one-time decision with a real trade-off (user quota becomes
eventually-consistent; a single hot bucket still lands on one shard). The decision guide is
[`scaling-limits.md`](./scaling-limits.md) §3; this is the supporting measurement.

### How to run

```sh
# from the repo root (an ext4 working dir, NOT a tmpfs) — release mode
BENCH_SECS=4 BENCH_SHARDS="1,2,4,8" cargo run --release --example bench_sharded -p cairn-meta
```

The example spreads concurrent `PutObjectVersion`s across many buckets through the
`ShardedMetadataStore` and exercises the full write path (routing → quota check → upsert → roll-up
counters), reporting puts/s and the speedup vs the single-shard baseline.

### Observed results (this host — **2 cores**, indicative only)

| shards | puts/s | speedup |
|-------:|-------:|--------:|
| 1 | 7488 | 1.00× |
| 2 | 9853 | 1.32× |
| 4 | 10474 | 1.40× |
| 8 | 8170 | 1.09× |

Read the **shape**, not the absolute multiplier: sharding lifts write throughput because disjoint
buckets no longer serialize on one writer, but the parallelism is bounded by **CPU cores** — on this
2-core box it saturates near 2× and then *regresses at 8 shards* (more writer threads than cores =
contention). On a real multi-core host the curve scales much further (toward near-linear up to the
core count for disjoint-bucket load); the operational lesson that travels is **do not configure more
shards than you have cores**, and shard only when load actually spreads across many buckets. Re-measure
on your hardware before committing — sharding is init-locked and cannot be changed without a rebuild
([`upgrade-rollback.md`](./upgrade-rollback.md) §4).

## 6. Stress + stability harness (`conformance/stress.sh`)

The single **"is it still fast AND stable?"** check to run after a change. It drives `warp` against a
throwaway Cairn and, in one pass, reports peak write/read/mixed throughput, ramps concurrency to prove
the server bends-not-breaks past the single-writer ceiling, and samples the **server process** for a
leak/stability verdict. Unlike `warp.sh` (which only gates on the error count) it parses warp's
throughput numbers and watches RSS + the writer queue, so the output is a benchmark *and* an assertion.

### How to run

```sh
cargo build --release --bin cairn
BIN=target/release/cairn conformance/stress.sh                 # default profile (~4 min)
CONCURRENT=16 OBJ_SIZE=4MiB DURATION=15s conformance/stress.sh  # tune the load
STRESS_OUT=/tmp/base.json conformance/stress.sh                 # write a results JSON
BASELINE=/tmp/base.json   conformance/stress.sh                 # compare vs a prior run (regression warn)
```

### What it asserts (the PASS/FAIL verdict)

- **Zero operation errors** across every warp phase (put/get/mixed) and every escalation level.
- **Liveness** — the server answers `/healthz` after the full concurrency ramp.
- **No runaway memory** — peak RSS stays under `RSS_CEILING_KIB` (default 1 GiB), the hard gate: a
  real leak grows with request count and blows unbounded past it, while Cairn's byte-budgeted caches
  plateau well under. Steady-state RSS growth (last third vs middle third, cold-start excluded) is
  reported and warned above `LEAK_PCT`, but is **advisory, not fatal** — on fast hardware the cache
  fills faster than a short run can plateau, so a high % is usually warm-up, not a leak (e.g. a 4-core
  runner showed 60% growth while RSS peaked at 168 MiB then *fell* to 119 MiB — clearly not leaking).
  Sensitive leak detection is the job of the long-running `soak.sh`.

### Observed results (this host — **2 cores**, indicative only)

| phase | obj/s | MiB/s |
|-------|------:|------:|
| WRITE (PUT, 1 MiB, conc 8) | ~55 | ~55 |
| READ (GET, 1 MiB, conc 8) | ~50 | ~50 |
| MIXED (get/put/stat/delete, 1 MiB, conc 8) | ~211 | ~126 |

On a **4-core CI runner** (closer to dedicated hardware) the same harness measured ~97 WRITE, **~1760
READ**, ~580 MIXED obj/s, and **~1100 obj/s** under the 64 KiB write ramp to concurrency 256 — 45k
requests, **zero errors**, writer-queue peak **1**, RSS peaking ~168 MiB then settling. Throughput
scales with cores once `warp` is not starved, and the writer is not the bottleneck at this scale.

Escalation (64 KiB writes, concurrency 4→64): alive with **zero errors at every level**; throughput
stays in the ~240–700 obj/s band (noisy, not a clean monotonic plateau, because `warp` and `cairn`
contend for the same 2 cores). RSS peaked at **~63 MiB** and settled lower (no leak); the writer queue
depth peaked in the single-to-low-double digits — i.e. on this box the bottleneck is **CPU contention
with the load generator, not Cairn's single writer**. Read the **shape and the zero-error/RSS-stability
signals**, not the absolute obj/s: warp eats a core here, so these are a floor. Re-measure on real,
dedicated hardware (e.g. the arm64 testbed) for representative throughput.

> **On the `BASELINE` regression check:** run-to-run variance on a shared/contended box is large
> (≈±30% observed here — e.g. READ swung 50→38 obj/s between back-to-back runs with no code change), so
> the default 20% regression threshold (`REGRESS_PCT`) will false-positive on this hardware. The check
> is only trustworthy on a **dedicated** machine, or when averaging several runs; on a noisy box raise
> `REGRESS_PCT` or treat single-run swings as noise. The error-count / liveness / RSS-leak assertions
> are robust regardless and are what the PASS/FAIL verdict hinges on.

## 7. Head-to-head vs MinIO (`conformance/bench_compare.sh`, manual)

Answers one question on demand: *for each S3 operation, how does Cairn compare to MinIO on the same
machine?* The harness boots **both** servers on one host — Cairn from the built binary, MinIO from a
**pinned** release binary (`RELEASE.2025-09-07T16-13-09Z`, `dl.min.io`) — single-node/single-drive,
plaintext HTTP, and drives an identical `warp` v1.0.0 matrix against each **sequentially** (only one
server under load at a time; `warp` itself burns ~1 core). Default matrix (~15-20 min): `PUT`/`GET` at
4 KiB + 8 MiB, and `STAT`/`DELETE`/`LIST`/`MIXED` at one representative size. Env-tunable (`DURATION`,
`CONCURRENT`, `REPEATS`, and `CELLS_ENV` to replace the whole matrix); a longer run uses `REPEATS=3`
for a median. The encrypted 2 GiB/5 GiB replication regression remains in full PR validation.

Output: a **job-summary markdown table** plus `bench.csv` / `bench.json` for over-time tracking. The
parser reads the **measured** operation, not warp's prepare-PUT (a subtle trap: `get`/`stat`/`delete`
upload first, so the first `* Average:` line is the prepare, not the result).

**Report, not gate.** The meaningful signal is the **Cairn/MinIO ratio per op**, not the absolute
obj/s — the run-to-run variance documented in §6 means a throughput gate would false-positive
constantly. The script therefore **fails only on warp operation errors** (a correctness/liveness
signal robust to noise), emits a non-fatal ⚠️ if Cairn is >2.5× slower on an op, and never fails on
who is faster. Compare ratios across runs, not obj/s.

> **Baseline (local 2-core VM, 2026-07):** reproducible signals were MinIO faster at reads/STAT,
> DELETE (~3×), and LIST; Cairn faster at small PUT; mixed/medium within noise. The LIST result was
> initially a warp interop failure (empty `delimiter=` handled as a real delimiter) — since fixed;
> `bench_compare.sh` now measures LIST on both.

## io_uring blob path (`--features io-uring`, experimental, Linux-only)

The staging write path can run through a dedicated `tokio-uring` reactor (off by default). Measured
in release on this NVMe sandbox (`CAIRN_URING_THREADS=4`), staging 1 MiB / 256 KiB objects:

| workload | io_uring | tokio::fs (epoll) | delta |
|---|---:|---:|---:|
| **concurrent** (32 workers × 16 × 256 KiB) | **398 MiB/s** | 382 MiB/s | **+4.2%** |
| serial (200 × 1 MiB, fsync-bound loop) | 162 MiB/s | 282 MiB/s | **−42.5%** |

**Interpretation (honest):** io_uring wins under concurrency (overlapped submission/fsync), which is
the realistic server workload — but the current implementation bridges each file op to the reactor
over a channel, and that per-op hop dominates a serial fsync-bound loop (the worst case), making it
*slower* there. So the feature is appropriately experimental and off by default; a clear across-the-
board win would require batching submissions and removing the per-chunk bridge hop. Both probes are
`#[ignore]` tests in `crates/cairn-blob/tests/blob.rs` (`uring_vs_epoll_*`).

## sendfile fast path (`--features fast-io`, experimental, Linux-only)

The plaintext HTTP/1.1 object-GET fast path (`crates/cairn-server/src/fast_get.rs`) serves a
committed, **uncompressed, unencrypted** object — the full object or a single byte-range — directly
from the page cache to the socket with `sendfile(2)`, bypassing hyper's userspace body copy.
Any ineligible request (compressed/encrypted at rest, HTTP/2, TLS, conditional, multi-range, or a
body below `CAIRN_FASTIO_MIN_BYTES`) falls back to the unchanged streamed path byte-for-byte. The win
is **server CPU per GiB sent**, not latency, so the measurement is an A/B of CPU-seconds/GiB at equal
throughput.

The fast path is a small Cairn-owned **HTTP/1.1 keep-alive loop** on the plaintext data-plane
listener. It sends eligible large GETs from the file and streams already-resolved small,
transformed and below-floor bodies without a second dispatch. Other requests hand the connection
to hyper; non-GETs request closure after the response, whereas an ineligible GET can leave the
socket with hyper. Measure connection churn as well as read CPU before enabling this path.

### Pooled client history

The original design **peeked only the first request** of a fresh TCP connection, then force-closed or
handed the socket to hyper. Measured on x86_64 and a real aarch64 Pi (kernel 7.0) under
`warp get --concurrent 4`:

| run | GETs served | served via `sendfile` | engage |
|---|---:|---:|---:|
| x86_64, fast-io (peek-first, old) | 1703 | 0 | **0%** |
| aarch64, fast-io (peek-first, old) | 800 | 0 | **0%** |
| x86_64, fast-io (keep-alive loop, 2026-07) | 8 MiB × 20 s | 0 | **0%** |
| x86_64, fast-io (keep-alive loop) — `curl`, one connection, first request a GET | 20 | 20 | **100%** |

The keep-alive rewrite (`8265689`) lets the loop serve **every** eligible GET on a connection it still
owns — the 100% row, which `conformance/sendfile_keepalive.sh` gates deterministically. **It did not
change the pooled-client outcome.** Re-measured 2026-07 with the keep-alive loop and
`CAIRN_FASTIO_MIN_BYTES=0`, `warp get` still engaged **0%**: the counters showed only
`cairn_sendfile_fallback_total{reason="not_object"}=3` and `{reason="ineligible"}=3` — six connections,
each handed to hyper on its *first* request (bucket-create, prepare PUT), then reused for the whole
GET phase. `cairn_sendfile_get_total` never appears at all.

[PR #140](https://github.com/Harsh-2002/Cairn/pull/140) subsequently closed ceded non-GET
connections after the response and recorded 7,630 sendfile GETs in a local Warp check. In that
1 MiB experiment CPU/op fell from 6.4 to 4.8 ms. There is no eligible-GET denominator for the
7,630 count. Neither that result nor the GET-first 20/20 check measures current mixed-workload
coverage, reconnect cost behind a proxy or HTTPS offload.

> **Build note:** the July run used the former `ktls` dependency. Use GNU Linux for comparison
> with that run. The shipped static release does not enable `fast-io`. See
> [ARCH 7.6](data-plane.md#76-the-read-data-path-and-zero-copy) for current TLS eligibility.

### How to run

`conformance/sendfile_bench.sh` drives signed, pooled HTTP/1.1 reads, verifies each response,
samples the server process's CPU time (utime+stime from `/proc/<pid>/stat`) and reconciles
`/metrics` with the client's successful GETs. The workload contains only eligible file spans.
Build both arms and run the A/B:

```sh
cargo build --release --features fast-io --bin cairn && cp target/release/cairn /tmp/cairn-fastio
cargo build --release                    --bin cairn && cp target/release/cairn /tmp/cairn-base
BIN=/tmp/cairn-fastio BASELINE_BIN=/tmp/cairn-base OBJ_SIZE=64MiB DURATION=30s \
  conformance/sendfile_bench.sh
```

### What it measures / caveats

- **`cairn_sendfile_get_total{result,transport}`** — file transfers (`ok`, `error`, `shutdown`).
- **`cairn_fastio_stream_get_total{result}`** — portable streams served inside the GET loop.
- **`cairn_sendfile_fallback_total{reason}`** — connection handoffs, not the engage-rate
  denominator. A ceded connection can carry many more requests.
- The objects must be **uncompressed at rest** to engage; the harness uses incompressible random
  bodies, but if the bucket has compression enabled the engage rate is ~0 and the report says so.
- A trustworthy absolute number needs real hardware; on a small/shared box the **A/B ratio** and the
  engage rate are the durable signals. The CPU window brackets only the GET phase (objects are
  pre-staged outside it), so PUT/compression cost does not contaminate the read measurement.
- This A/B is **plaintext only**. `REQUIRE_KTLS=1 BIN=target/debug/cairn bash conformance/sendfile_keepalive.sh`
  separately checks direct HTTPS engagement on a capable Linux kernel; a fallback is not a pass
  for that positive case.

## Maintained visible counts: bounded query comparison (2026-09-08)

An in-memory SQLite 3.46.1 comparison used 100,000 current object rows across 1,000 buckets
(24,805,376 database bytes), with eleven warm repetitions per query. Scan and maintained-counter
results matched exactly. These are query costs, excluding API authorization, connection-pool waits,
writer contention, network, and browser rendering.

| Query | Old scan median ms | Maintained counter median ms |
| --- | ---: | ---: |
| Global visible objects | 6.5381 | 0.0620 |
| Per-bucket visible objects | 11.5506 | 0.5523 |

Query plans changed from scanning the current-object covering index to reading `bucket_stats`.
This supports the removal of per-refresh object-cardinality work; it does not establish production
request throughput. The one-time migration still scans current metadata, and writes now maintain
visibility deltas transactionally. No object payloads or persistent test database were created.

## Multipart buffer reuse: bounded comparison (2026-09-08)

A focused A/B/A check compared the per-part 64-KiB allocation against the reused buffer in
`8a5d2ad`. Only buffer placement changed between arms; both retained the new timing instrumentation.
This used Rust 1.97.1's unoptimized test profile on the shared development host and its `/SSD`
ext4 filesystem, not `/tmp` (which is tmpfs). A preliminary tmpfs check was excluded.

Each arm staged 256 plaintext parts of 4 KiB, with part `n` containing byte `n % 251`, then ran
one warm-up and eight sequential durable 1-MiB assemblies. Fixtures and outputs were uncompressed
and unencrypted. Every measured output's logical length, MD5, internal SHA-256 and CRC64NVME
matched a single-object ingest of the concatenated bytes. Output deletion followed each timed
assembly; no server, network, or metadata database participated.

| Arm | Mean assembly ms | Median ms | Min–max ms | Process CPU seconds, eight iterations | Process write bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| A1: per-part buffer | 109.37 | 107.31 | 102.32–121.98 | 0.73 | 8,388,608 |
| B: reused buffer | 128.61 | 130.55 | 104.94–143.75 | 0.74 | 8,388,608 |
| A2: per-part buffer | 118.10 | 116.09 | 101.91–155.06 | 0.77 | 8,388,608 |

The bounded check **does not demonstrate a latency or CPU improvement**: B was slower in wall
time, controls varied, and ranges overlap. CPU came from `/proc/self/stat` at 100 ticks/second;
CPU and `/proc/self/io` windows include verification and output deletion, while per-assembly wall
times exclude them. Process write accounting excludes previously staged parts and is not a
measurement of total device traffic or complete multipart write amplification.

The code change reduces this fixture's explicit plaintext buffer allocations from 256 to one
per assembly (16 MiB to 64 KiB of requested zero-initialization); allocator calls, peak RSS and
production throughput were not profiled. No reduced disk-write claim follows. The three measured
arms took under five seconds including fixture setup, with a 1-MiB input per arm. Temporary test
code and data were removed after the comparison; this table retains the results without adding a
permanent benchmark or repeating the large load campaign.


## Bidirectional replication and compressed allocation (2026-09-09)

A one-off scale exercise tested release build `000eeb0da612d12ab59dd45bb307b68e68cddcc5`
(binary SHA-256 `1eaaa17cb4091e8701a239ffe6648069d2b6d127d353b731a37de891da704b9d`).
Two processes shared the development host's CPU and ext4 SSD, using separate data/control ports,
independent databases and master keys, SQLite FULL durability, four replication workers per node,
a one-second replication interval and 16 client workers. This is not an isolated-host, WAN or
MinIO comparison, and the console's responsiveness was not tested.

The workload wrote **50,000,000,000 unique logical bytes**, targeting **100,000,000,000 mirrored
logical bytes**: 120,000 small originals (4/16/64 KiB) and 466 large originals, principally
1/32/256 MiB. Compression-off, Zstd and LZ4 buckets used 256-KiB blocks and bidirectional rules.
Initial keys had disjoint origin prefixes. Synthetic content repeated deterministic random or
half-zero blocks, with per-object/per-MiB identity tags; it was not independent random entropy
for every byte. Simultaneous conflicting writes to the same key were not tested.

The fixed run completed within a 60-minute runtime and 100-GB allocated-space budget, with
12 GiB reserved for in-flight work and shutdown. A preliminary port preflight stopped before any
server or object write; the workload then ran once on a fresh port pair. Both nodes shut down
cleanly after verification.

| Result | Measurement |
|---|---:|
| Original data objects / unique bytes | 120,466 / 50,000,000,000 |
| Full HTTP version reads, both nodes | 241,124 |
| Full-body SHA-256 verified bytes, including extra versions | 100,007,768,056 |
| Content mismatches / terminal replication failures | 0 / 0 |
| Final pending / claimed / failed, each node | 0 / 0 / 0 |
| Original population time | 819.785 s |
| Additional baseline convergence time | 735.765 s |
| Full readback and client SHA-256 verification | 850.682 s |
| Entire exercise, including shutdown | 2,542.389 s (42.37 min) |
| Highest sampled whole-run allocation | 59,091,075,072 B |
| Whole-run allocation after shutdown | 57,033,072,640 B |

After baseline convergence, 60 opposite-origin overwrites and 30 delete markers propagated.
One populated peer was stopped while the survivor accepted 18 new objects; catch-up after restart
took 34.813 seconds including the convergence observation window. Another 18 writes propagated
in the reverse direction. Exact current listings, complete version/marker sets, latest-version
flags, marker 404 identities and full bodies matched on both nodes. The final outboxes contained
only the expected 60,298 / 60,294 originating operations, with no replica-origin cascade.
Both metadata databases passed `quick_check`.

### Allocation fix and existing data

Default staging previously retained unwritten preallocation beyond compressed EOF. The fix trims
only to actual descriptor EOF after buffered writes drain and before the existing durability sync;
errors prevent publication and queued jobs retain their I/O ownership (ARCH 7.5, 8.2).
An old-binary fixture stored an 8-MiB logical payload in a 1,052,330-byte file occupying 8,388,608
allocated bytes. An ordinary S3 replacement with the fixed binary had the same file length but
occupied 1,052,672 bytes. Four full readbacks matched; deleting the exact old version reclaimed
its inode through normal cleanup. Upgrading alone does not reclaim old versions' excess allocation;
see [troubleshooting](./troubleshooting.md#compressed-file-length-is-small-but-disk-allocation-remains-large).

Across all 241,124 retained data-version files, EOF lengths summed to 55,931,733,730 bytes and
allocated blocks to 56,572,760,064 bytes. Every file matched its metadata length, and the maximum
allocation above any file's EOF was 7,904 bytes. The earlier incomplete run had about 34 GB of
allocation above EOF. Its different replica population prevents a like-for-like whole-run speed
comparison; no throughput improvement from this fix is claimed.

### Throughput, latency and observation limits

Full readback plus hashing averaged **117.6 MB/s** across the mixed workload. During small-object
readback, ten non-overlapping one-minute windows measured **370–386 requests/s**. The sampled
large-read interval moved about 93.1 GB in 217.2 seconds, approximately **429 MB/s**. These are
client-observed throughput figures with 16 workers, not individual request latency.

The driver did **not** retain per-GET elapsed times or time to first byte, so GET p50/p95/p99 and
consistent tail latency are unproven. Small-upload SDK timings, while replication was active,
were approximately 43 ms median, 95 ms p95 and 150–152 ms p99 across the three compression
settings; these include SDK overhead and exclude separately timed input-hash preparation.

Sampled process RSS peaked at 1,166.6 / 1,069.0 MiB; WAL file lengths at 985,578,192 / 730,743,832
bytes. Pending lag peaked at 359 / 443 seconds. Pending age excludes claimed work, so zero pending
lag alone does not establish convergence. These observations do not establish leak freedom or
attribute a CPU/SQLite bottleneck. No hardware-specific throughput or latency SLO follows.

There were 1,973 resource samples. Four `du` samples encountered the driver's transient SQLite
journal after it disappeared; the final quiescent disk measurement succeeded. An auxiliary raw
`compressed_files` counter counted non-null descriptors, including `Uncompressed`; analysis
corrected it to 80,374 per node from parsed descriptors. It was not used by any pass/fail check.
Raw run artifacts and the one-off driver are retained with the operator's test data, outside Git;
this record does not add that driver to the supported CI harnesses.

The fix also passed the full local gate: 1,470 workspace tests (5 skipped), doctests, both Clippy
variants, formatting, Rust/npm audits, console lint/build and installer checks. Regression coverage
includes trim failure, cancellation ownership and plaintext/encrypted single-object/multipart
containers across the three compression settings.

## 8. Protocol 3 head-to-head vs RustFS

Measured 2026-10-30 on fr38 with strict durability, interleaved same-session pairs through
`warp` (`conformance/warp.sh`) in 23-second arms: Cairn and RustFS take turns on the same host so
that a load swing hits both. The host is shared and swings ±25% run to run, so the ratio is the
number to trust, not the absolute throughput.

| Workload | main before | now | RustFS | Ratio |
|---|---:|---:|---:|---:|
| PUT 4 KiB, c32, host defaults | 1,700 obj/s | 5,062–5,153 (median 5,112) | 4,335–5,564 (median 4,646) | **1.10×** |
| PUT 4 KiB, c32, 8 pinned cores | — | 4,202 | 1,764 | **2.38×** |
| PUT 1 MiB, c16, host defaults | 366–417 obj/s | 418–480 | 423–637 | ~0.95× |
| PUT 1 MiB, c16, 8 pinned cores | — | 466 | 358 | **1.30×** |
| GET 1 MiB | — | — | — | **2.13×** |
| LIST 1,000 keys | — | — | — | **3.76×** |

CPU per 1 MiB object is now ≈40M cycles, parity with RustFS. It was 1.7× before streaming chunk
hashing moved from the pure-Rust `sha2` to `aws-lc-rs`, which is the change that closed it.

The unpinned 1 MiB number is dominated by whatever else runs on the host; the pinned ratio is the
deployment-relevant one, because it holds the core budget fixed the way a dedicated node does.

## 9. Local bare-metal scoreboard (2026-11-03)

Measured on the local 6-core i5-9400T / NVMe host with strict durability, Warp v1.8.2, and
interleaved Cairn/RustFS pairs. The host also runs the homelab services, so absolute numbers move
run to run; the ratio is the stable signal. These are single-node diagnostic runs, not a
durability-equivalence proof.

| Workload | Cairn | RustFS | Ratio |
|---|---:|---:|---:|
| PUT 1 MiB, c16 (5 pairs) | 236.7 obj/s | 196.7 obj/s | **1.20×** |
| Mixed 1 MiB, c16 (3 pairs) | 931.8 obj/s | 592.1 obj/s | **1.57×** |
| GET 4 KiB, c16 (3 pairs) | 14,781 obj/s | 13,299 obj/s | **1.11×** |
| HEAD 4 KiB, c16 (3 pairs) | 20,573 obj/s | 17,511 obj/s | **1.18×** |
| Multipart part GET, 10×5 MiB (3 pairs) | 1,059 obj/s | 388 obj/s | **2.73×** |
| Multipart upload, 10×5 MiB (3 pairs, after §14) | 25.5 obj/s | 23.7 obj/s | **1.08×** |
| DELETE 4 KiB, c16, batch 100† (3 pairs, 100k prefill) | 3,444 obj/s | 2,415 obj/s | **1.43×** |

Notes:

- † **The DELETE rows are not equal-durability comparisons.** RustFS 1.0.0 (commit `d47f54bf`) `strict` mode covers
  PUT/part/container/rename commit points, but its unversioned DELETE path
  (`crates/ecstore/src/disk/local.rs`: `delete_version_inner` →
  `delete_file_with_namespace_owner`/`move_to_trash_with_namespace_owner`) does not consult
  `effective_durability` and performs unsynced unlinks/renames. Cairn ACKs after a durable tombstone
  plus its co-committed audit row. Both the bulk 1.43× and the single-key ratio are therefore
  **as-configured throughput**, not a capacity comparison at equal durability. The versioned
  DELETE-marker arm below is the equal-durability measurement (RustFS strict syncs the marker
  `xl.meta`): **3.55×** over three interleaved pairs.
- DELETE now uses an exact pool: 100,000 × 4 KiB objects created by signed S3 PUTs at 32-way
  concurrency, then `warp delete --list-existing --objects 100000 --batch 100 --concurrent 16
  --duration 12s --noclear`. Both engines started from the same pool; the scored delete excluded
  the prefill, and every arm analyzed at least 9 seconds. Prefill took 85–95 s for Cairn and
  148–155 s for RustFS. Cairn stayed near 3.4k obj/s while RustFS fell across pairs (3,077 →
  2,320 → 1,849 obj/s), so the mean ratio is 1.43× and the per-pair ratios are 1.15, 1.47 and
  1.84; the spread is host-state sensitive. The method lives in `conformance/rustfs_compare.py`.
- Multipart upload was 0.59× over three pairs before #158; the part-hash fix raised the
  single-pair result to 0.69×. The assembly MD5 elision in #168 then measured 0.77× over three
  pairs (49.7 vs 64.4 obj/s; per-pair ratios 0.74, 0.81 and 0.76). The host is noisy, so treat the
  direction as the signal, not the third digit. The measured split and remaining I/O/durability
  work are in
  [`multipart-upload-performance-plan-2026-11.md`](multipart-upload-performance-plan-2026-11.md).
  A 2026-11-04 follow-up, measured before the section 11 completion pipeline, found the part
  handler itself already faster than RustFS's (p50 171 vs 180 ms) and attributed the remaining
  ratio to the per-upload `CompleteMultipartUpload` tail; see that plan's "Where the scored
  multipart-put ratio actually goes".
- **The multipart `obj/s` figures above are Warp `PUTPART` operation rates, not completed
  objects.** Each `PUTPART` is one 5 MiB part, so 49.7 parts/s = 248 MiB/s = **4.97 completed
  objects/s** (RustFS 64.4 parts/s = 6.44 objects/s). The ratio is unchanged while every object
  has ten parts, but the absolute object rate is one tenth of the displayed figure and the summary
  gives the completion tail no line of its own. Section 12 measures that tail directly with an
  exact completed-object count; see also
  [`multipart-followup-decisions-2026-11.md`](multipart-followup-decisions-2026-11.md). The
  current section 14 row is 25.48 vs 23.65 `PUTPART` ops/s = **2.55 vs 2.37 completed objects/s**,
  consistent with section 14.2's completed-object rates.
- GET 1 MiB (2.13×) and LIST 1,000 (3.76×) in Section 8 are the fr38 measurements and were not
  re-run on this host.

### Single-key DELETE — separate measurement, not the bulk ratio

The `DELETE 4 KiB` row above is a Warp multi-object delete (`--batch 100`); it does not describe a
client that sends one DELETE per key. `conformance/delete_single_key.py` measures that shape
separately. For each arm it starts a fresh single-node store, creates exactly 12,000 distinct
4 KiB keys through signed S3 PUTs, then issues exactly one signed `DELETE /bucket/key` per key at
16-way client concurrency. The scored interval is the full pool depletion; prefill is timed but
excluded. An arm passes only when all 12,000 DELETEs return 200/204, the driver records no error,
HEAD of the first/middle/last key returns 404, a bounded `list-type=2` request proves the bucket is
empty, and (for RustFS) the bucket-durability readback is `strict`. The driver records client CPU
and the exact pool count. Cairn pins `CAIRN_META_SYNCHRONOUS=full`, `CAIRN_META_SHARDS=1` and
`CAIRN_META_GROUP_COMMIT_LINGER_MICROS=0`; RustFS uses `RUSTFS_DURABILITY_MODE=strict`,
`RUSTFS_NEW_BUCKET_DURABILITY_MODE=strict` and `RUSTFS_DRIVE_SYNC_ENABLE=true`, the same settings
as `rustfs_compare.py`. As the note above explains, RustFS 1.0.0/1.0.1 strict does **not** fsync
the unversioned delete path (1.0.2+ journals it; see §15.5); the single-key ratio is as-configured,
not equal-durability.

Two independent five-pair batches were run with the pair order reversed on every other pair; the
second used the same command with `--root /var/tmp/cairn-performance-delete-single-key-12k-b`:

```sh
python3 conformance/delete_single_key.py \
  --root /var/tmp/cairn-performance-delete-single-key-12k \
  --cairn target/release/cairn \
  --rustfs /var/tmp/cairn-perf-tools/rustfs \
  --pairs 5 --objects 12000 --concurrency 16
```

The client is Python 3 standard library only (minimal SigV4, one reused connection per worker).

**Before #179/#180 (10 pairs, 20 arms, 120,000 deletes per engine):**

| Metric (10 pairs, 20 arms, 120,000 deletes per engine) | Cairn | RustFS |
|---|---:|---:|
| Throughput, mean of arm rates | 813.4 obj/s | 1,680.3 obj/s |
| Arm range | 715.9–1,059.4 obj/s | 1,549.9–1,739.1 obj/s |
| Wall time per arm, mean | 15.0 s | 7.2 s |
| p50 / p90 / p99 latency, median arm | 15.6 / 35.9 / 92.3 ms | 8.7 / 13.5 / 21.9 ms |
| Prefill (excluded from score), mean | 9.3 s | 17.2 s |
| Server peak RSS, mean | 40.3 MiB | 299.5 MiB |

The ten per-pair Cairn/RustFS ratios were 0.646, 0.504, 0.440, 0.415, 0.439, 0.630, 0.434, 0.462,
0.462 and 0.429: mean **0.49×**, median 0.45×, ratio of arm means 0.48×. RustFS was faster in all
ten pairs. Every arm deleted 12,000/12,000 keys with zero driver errors, all sampled keys returned
404, and RustFS's strict readback held after each arm.

**After #179/#180 (3 hardened pairs, 2026-11-04):** #179 co-commits the audit row with the delete
savepoint (one `synchronous=FULL` commit instead of delete-then-audit); #180 batches cleanup-debt
retirement after the physical unlink/namespace phase. The hardened driver adds the exact
bucket-empty LIST check and records client CPU.

```sh
python3 conformance/delete_single_key.py --root /var/tmp/cairn-performance-delete-single-key-post2   --cairn target/release/cairn --rustfs /tmp/cairn-delete-post/rustfs   --pairs 3 --objects 12000 --concurrency 16
```

| Metric (3 pairs, 6 arms) | Cairn | RustFS |
|---|---:|---:|
| Throughput, mean of arm rates | 1,370.2 obj/s | 1,655.9 obj/s |
| Per-pair rates | 1,612.5 / 1,339.4 / 1,158.8 | 1,627.4 / 1,704.9 / 1,635.3 |
| p50 / p90 / p99 latency, median arm | 9.35 / 23.07 / 47.54 ms | 8.90 / 13.94 / 23.41 ms |
| Client CPU per object, mean | 0.322 ms | 0.371 ms |
| Bucket empty after every arm | yes | yes |

The three per-pair ratios were 0.991, 0.786 and 0.709; mean **0.83×**. This is not a controlled
capacity comparison: the host was loaded (load average ~12), Cairn fell across the three pairs while
RustFS stayed near 1.65k obj/s, and the pre-change 0.49× came from a quieter, larger 10-pair run.
The paired before/after diagnostic for #179 is the controlled evidence: 5,000 × 4 KiB, c16,
13.5 → 7.4 ms p50 and 1,154 → 2,003 obj/s (+74%). #180's cleanup diagnostic removed 24,000 retire
mutations and ~4,300 commits from a 12k-delete arm, but that work was already outside the scored
critical path; the scored gain is the delete+audit co-commit. Raw evidence:
[`performance-evidence/2026-11/delete-single-key-post-co-commit-2026-11-04.json`](performance-evidence/2026-11/delete-single-key-post-co-commit-2026-11-04.json).

Caveats:

- This is a **single-key** measurement and is **not** a replacement for, or an input to, the
  `delete_4k` **1.43×** bulk ratio. The two shapes measure different server work — one request per
  key here, one request carrying up to 100 keys there — and must not be pooled. The single-key
  shape favors RustFS while the bulk shape favors Cairn; that disagreement is the reason to report
  both, not evidence of a regression in either. Neither ratio is equal-durability: RustFS
  1.0.0/1.0.1 strict does not fsync the unversioned delete path (1.0.2+ journals it; see §15.5). The
  versioned arm below is
  the equal-durability measurement, and there Cairn is faster (3.55×).
- The 12,000-key pool was chosen after a 3,000-key screening (943 Cairn / 656 RustFS obj/s): it puts
  the slower Cairn arm at ~15 s and the faster RustFS arm near 7 s; a larger pool only lengthens the
  Cairn arm. Two earlier 10,000-key batches measured 0.65× and 0.70× while RustFS ranged
  699–1,776 obj/s, and a 3-pair pilot measured 1.25×; those host-load-affected pilots are not
  pooled. The two 12,000-key batches agreed at 0.489× and 0.484×, with RustFS inside
  1,550–1,739 obj/s across all ten arms.
- Binaries: the pre-change Cairn build was `7175e2ba…`; the post-change build in the hardened run
  was `f1896419f6c58aeded63a7832917b8ca05c3411d26cde981158ff7f4a5810292`. RustFS 1.0.0 executable
  SHA-256 `a2dedb783bdf1ff6c97a25a0a07230e6488b3b63cef4eb80a2ab4c94006002bd` (publisher ZIP
  `2d5059501745682664c3d345b22274b66079c952fbec7e1ce66980ef4515cd42`). Warp is not involved in
  this measurement. Method and offline checks live in `conformance/delete_single_key.py` and
  `conformance/test_delete_single_key.py`; the writer attribution below uses
  `conformance/delete_single_key_cairn.py` and `conformance/test_delete_single_key_cairn.py`.

#### Writer attribution for the single-key shape (2026-11-04)

`conformance/delete_single_key_cairn.py` is the diagnostic companion to that harness. It imports
`delete_single_key.py`'s client unchanged — the same exact 12,000-key 4 KiB pool and the same one
signed `DELETE` per key at bounded concurrency — and additionally scrapes `/metrics` one full
15-second store-metrics tick apart on both sides of the scored delete window. The writer's
per-stage sample rings (admission, queue, begin, apply, commit, checkpoint), its per-commit ring
(commit seconds and batch size), the per-process I/O counters and the host load average therefore
describe that window and not the prefill. It measures Cairn only and is not an engine ratio. Arms
were run exclusively — no other benchmark ran while a batch was in flight — and the host was
otherwise shared with unrelated builds, so only within-batch comparisons are drawn.

Control binary `c81ff690…` (commit `433438f`), one arm per row. Across the session the same c16 arm
of that binary ranged 1,176–1,613 obj/s as host load moved, while the commit share stayed 77–84%,
so the absolute rate is not comparable across batches but the split is:

| Concurrency | obj/s | Batch | Commits | COMMIT mean | COMMIT share of arm wall | apply mean/batch | Process write bytes per object |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 949 | 3.98 | 3,126 | 3.400 ms | 84% | 0.583 ms | 70 KiB |
| 16 | 1,548 | 7.03 | 1,768 | 3.536 ms | 81% | 0.951 ms | 63 KiB |
| 32 | 2,257 | 10.78 | 1,154 | 3.545 ms | 77% | 1.417 ms | 58 KiB |

Three properties explain the shape:

- **The durability barrier dominates.** The single `COMMIT` that covers a whole group-commit batch
  is 77–84% of the arm's wall time; the per-batch `apply` of the savepointed mutations accounts for
  most of what is left. At c16 the writer spends 6.25 s of a 7.75 s arm inside `COMMIT` and 0.95 ms
  per ~7-mutation batch applying them.
- **It is barrier latency, not bytes written.** From c8 to c32 the mean batch grew 2.7× while
  `COMMIT` mean moved 3.400 → 3.545 ms (+4%). A `synchronous=FULL` commit on this host costs a
  ~3.5 ms fixed barrier, so writing fewer pages per delete would not make the barrier shorter.
- **Throughput follows the batch, and the batch follows the client.** The batch is roughly the
  requests that arrive while the previous commit is in flight (≈ 1 + rate × commit), so the same
  server delivers 949 / 1,548 / 2,257 obj/s at c8 / c16 / c32. At the harness's fixed c16 that is
  ~7 deletes per commit, i.e. ≈ 3.5/7 + 0.14 ≈ 0.64 ms of writer time per object. The handler's own
  duration says the same thing from the request side: 12,000 DELETEs at 9.301 ms mean in the
  quiet-host arm, of which 8.2 ms is the measured assembly queue plus apply plus commit barrier,
  against 0.44 ms of process CPU per object.

**Rejected: fewer statements per delete.** A candidate derived the `bucket_stats.objects` delta from
the row a delete already reads (its `is_latest`/`is_delete_marker` flags and the successor it
promotes) instead of two `current_visibility` probes, folded that delta into the existing roll-up
upsert, and inserted each storage-cleanup debt row before reading it back. That removes five of
roughly sixteen statements from an unversioned delete, and both SQL backends were mirrored. A
three-pair alternating A/B on the same c16 shape measured 1,513 / 1,571 / 1,613 obj/s for the
control and 1,290 / 1,559 / 1,507 obj/s for the candidate (mean **0.93×**), with `apply` per
object 0.148 ms for the control and 0.144 ms for the candidate — no change beyond noise — so the
change is not merged. The reason is visible in the stage split: `apply` time tracks the statements
that modify a page, not the index probes that read one, and the merged upsert writes the same page
the separate update wrote. Removing read probes changed neither `apply` nor `COMMIT`.

**Rejected: a group-commit linger.** The candidate experiment set
`CAIRN_META_GROUP_COMMIT_LINGER_MICROS=1000` for two diagnostic arms (the official comparison pins
it at 0). The mean batch rose 7.06 → 8.5, but the two pairs measured 1,163 → 1,037 and 1,105 →
1,325 obj/s — no repeatable gain — while p50 rose in one pair (10.7 → 12.4 ms). A wait before the
commit pays back exactly what it amortizes at this arrival rate, so the batcher should not add one
implicitly.

The remaining levers are therefore the host's barrier latency, the number of deletes a commit
covers (client concurrency or a multi-key request — the bulk `delete_4k` row above amortizes one
barrier over up to 100 keys), and the ~0.14 ms/object `apply`. Within `apply`, the two
`storage_cleanups` rows a delete enqueues are a third of the page-modifying statements but about
half of the pages it dirties; the `.meta` absence-barrier row (`P2` in the DELETE review) is still
gated on proving no legacy or partial sidecar can exist, and this attribution shows skipping it
would cut WAL bytes and `apply` time but not the barrier latency, so it is not a throughput win on
this host. None of this contradicts the versioned arm below, which is the durability-equivalent
comparison and measures Cairn ahead there: this section only explains why the *unversioned*
as-configured number is what it is. Raw arms, host load and the rejected candidate's binary are
recorded in
[`performance-evidence/2026-11/delete-single-key-attribution-2026-11-04.json`](performance-evidence/2026-11/delete-single-key-attribution-2026-11-04.json).

### Versioned single-key DELETE — the durability-equivalent arm

The two unversioned DELETE ratios above are as-configured throughput, not equal-durability:
RustFS 1.0.0/1.0.1 strict never fsyncs that path (1.0.2+ journals the delete; see §15.5). `conformance/delete_versioned_single_key.py` is the fair
companion. It starts a fresh single-node store per arm, enables S3 versioning (`PUT
/bucket?versioning` with `<Status>Enabled</Status>`, read back as `Enabled` on both engines),
creates the same exact 12,000 × 4 KiB pool through signed S3 PUTs outside the scored window,
then issues exactly one signed `DELETE /bucket/key` per key at 16-way concurrency. Every DELETE
must return 200/204 with `x-amz-delete-marker: true`; an arm passes only when all 12,000
markers are acknowledged, HEAD of the first/middle/last key returns 404 with that marker
header, a bounded `list-type=2` request shows no current objects, and a fully paged `?versions`
audit finds exactly 12,000 `<Version>` and 12,000 `<DeleteMarker>` entries covering exactly the
prefilled key set. The RustFS bucket-durability readback must stay `strict` after every arm.

Versioning changes what the DELETE does: the marker is metadata, so neither engine unlinks the
prefilled 4 KiB bodies during the scored interval. The absolute rates are therefore **not**
comparable with the unversioned rates above; only the Cairn/RustFS ratio within this arm is.
RustFS 1.0.0 (commit `d47f54bf`) does apply strict to marker commits: the marker is written by
`crates/ecstore/src/disk/local.rs::write_metadata_with_namespace_owner` (whose comment names
delete markers) through `write_all_meta_with_namespace_owner(..., sync=true)`, which gates its
file and directory fsyncs on `effective_durability(volume).syncs_commit_metadata()` — true only
for `Strict`. `delete_version_inner` likewise commits a rewritten `xl.meta` through the same
gated helper. Cairn ACKs the marker after one `synchronous=FULL` metadata transaction that
co-commits the audit row (`Mutation::DeleteWithActivity`), with no physical data removal and no
cleanup debt for the retained version.

Method:

```sh
python3 conformance/delete_versioned_single_key.py \
  --root /var/tmp/cairn-performance-delete-versioned-12k \
  --cairn target/release/cairn \
  --rustfs /var/tmp/cairn-perf-tools/rustfs \
  --pairs 3 --objects 12000 --concurrency 16
```

**Result (3 interleaved pairs, 6 arms, 36,000 markers per engine):**

| Metric | Cairn | RustFS |
|---|---:|---:|
| Throughput, mean of arm rates | 2,457.3 obj/s | 691.7 obj/s |
| Per-arm rates | 2,453.4 / 2,469.9 / 2,448.7 | 685.1 / 692.2 / 697.6 |
| Wall time per arm, mean | 4.88 s | 17.35 s |
| p50 / p90 / p99 latency, median arm | 5.84 / 8.85 / 13.79 ms | 20.77 / 33.13 / 55.29 ms |
| Client CPU per object, mean | 0.32 ms | 0.66 ms |
| Prefill (excluded from score), mean | 8.03 s | 14.68 s |
| Server peak RSS, mean | 66.1 MiB | 342.0 MiB |
| Delete markers acknowledged | 12,000/12,000 per arm | 12,000/12,000 per arm |
| Version history after the arm | 12,000 versions + 12,000 markers | 12,000 versions + 12,000 markers |

The three per-pair Cairn/RustFS ratios were **3.581, 3.568 and 3.510; mean 3.55×**. Every arm
passed: all 12,000 DELETEs returned 200/204 with `x-amz-delete-marker: true`, the three sampled
HEADs returned 404 with the marker header, `list-type=2` showed no current objects, the paged
`?versions` audit covered the exact key set in 24 pages with zero duplicates, and RustFS's
bucket-durability readback stayed `strict` after every arm. Raw evidence:
[`performance-evidence/2026-11/delete-versioned-single-key-2026-11-04.json`](performance-evidence/2026-11/delete-versioned-single-key-2026-11-04.json).

This is the first equal-durability DELETE number, and it reverses the unversioned ranking. The
unversioned **0.49×** (pre-#179/#180) and **0.83×** (hardened, host load ~12) are as-configured:
RustFS's unsynced unversioned arm ran at ~1,656 obj/s, but when strict covers every marker commit the
versioned arm runs at **691.7 obj/s** (p50 20.8 ms), while Cairn's marker is a single group-committed
metadata transaction and 16 concurrent DELETEs share FULL commits, so it holds **2,457 obj/s** (p50
5.8 ms). Cairn's versioned rate is also higher than its own unversioned 1,370 obj/s because a delete
marker removes no object body and owes no cleanup debt. The comparison isolates the durability
contract, not the data-unlink path.

Caveats:

- Single host, single node, one NVMe, and the host also runs the homelab services; the ratio is the
  stable signal, not the third digit. The campaign ran under the exclusive host-wide benchmark lock
  (`flock /tmp/cairn-deep-perf.lock`); the 1-minute load average was 3.53 immediately before and
  15.31 immediately after (the latter is the campaign's own 6-vCPU saturation, not another
  workload). Other agents' low-parallelism release builds may have overlapped.
- Absolute rates are not comparable across the versioned and unversioned arms: versioning moves the
  scored work from data unlink/cleanup to a metadata marker on both engines.
- "Durable marker" here means the engine's declared strict commit path is engaged and readable
  after the arm; it is not a crash-injection proof at every marker. The RustFS source audit above
  and the strict readback are the evidence that the sync gate is on.
- Binaries: Cairn release `c81ff6903212551143bd74da3db7537b5e94e6589534df4d4e0286fda3d3d620`
  (commit `433438f`); RustFS 1.0.0 executable
  `a2dedb783bdf1ff6c97a25a0a07230e6488b3b63cef4eb80a2ab4c94006002bd` (publisher ZIP
  `2d5059501745682664c3d345b22274b66079c952fbec7e1ce66980ef4515cd42`). Method and offline checks
  live in `conformance/delete_versioned_single_key.py` and
  `conformance/test_delete_versioned_single_key.py`.

## 10. Multipart assembly MD5 elision (2026-11-03)

A focused A/B measured the full-object MD5 pass that assembly used to run even though a completed
multipart object's ETag is the composite of its part MD5s. Both arms staged ten 5 MiB plaintext
parts once, then assembled the same 50 MiB eight times each, alternating arms after one warm-up
assembly per arm. Both arms wrote the v2 metadata sidecar and computed the internal SHA-256; the
only difference was whether the hasher updated an MD5. Release profile, Rust 1.97.1, local 6-core
i5-9400T, data directory on the XFS NVMe root filesystem, `LocalBlobStore` directly — no server,
network, or metadata database.

| Arm | Mean ms | Median ms | Min–max ms |
| --- | ---: | ---: | ---: |
| MD5 computed | 326.1 | 326.0 | 321.5–330.5 |
| MD5 elided (composite ETag supplied) | 225.2 | 224.9 | 219.9–234.8 |

Elision removed 30.9% of mean assembly time (31.0% of the median); a repeat of the skip arm
measured 221.5 ms mean and 223.0 ms median. The saving is assembly only: it excludes the part
upload, metadata commits and the rest of the S3 request path. A permanent test
(`assembly_with_an_explicit_etag_skips_the_unused_full_object_md5`) checks that the elided arm
still returns the exact bytes, the composite ETag, the internal SHA-256 and a v2 sidecar carrying
the same layout.

On the scored 10×5 MiB multipart case, a three-pair run of the same strict harness measured
Cairn at 49.7 obj/s and RustFS at 64.4 obj/s — **0.77×**, versus the earlier single-pair 0.69×
after #158. That run used Cairn release binary SHA-256
`8cc7c84cd344bbe5c705be3ce780091a4c7b0678f41e26817a05e1d183b36e05`, RustFS 1.0.0 executable
SHA-256 `a2dedb783bdf1ff6c97a25a0a07230e6488b3b63cef4eb80a2ab4c94006002bd`, and Warp v1.8.2
SHA-256 `fc7661a6b952800fbc8422cf0f72ae82726f82aa80065d15f50125f8bf5ca5fa`; per-pair ratios were
0.74, 0.81 and 0.76. The pair count and host load differ from the earlier row, so the ratio moved
for more than one reason; the direction is consistent with the isolated A/B. Section 14 supersedes
this row: the same scored case now measures 25.48 vs 23.65 obj/s (**1.078×**) after the BLAKE3
baseline and the reflink completion fast path.

## 11. Multipart assembly hash/I/O pipeline and CRC64 slicing (2026-11-04)

Profiling the completion assembly showed that the mandatory internal SHA-256 was not only the
largest cost, it was serialized with every part read and every sink write: one 256-KiB blocking
read hop, the hash, then one 256-KiB blocking write hop, 200 times for 50 MiB. A micro-probe on
this host measured SHA-256 (aws-lc-rs, no SHA-NI on the i5-9400T) at **333 MiB/s = 150 ms per
50 MiB**, MD5 at 455 MiB/s, 50 MiB of 256-KiB page-cache reads through `spawn_blocking` at 14 ms,
a 256-KiB copy pass at 5 ms, and the exact read+hash+write shape at 184–190 ms wall / 160–180 ms
CPU. The hash dominates and the I/O has nothing to overlap with.

Assembly now runs one leased blocking job that reads and hashes every part in order and hands each
chunk to the staging sink through a bounded channel (depth 2, recycled 256-KiB buffers), while the
reactor applies the block encoder/encrypter and writes the previous chunk. Order is preserved by
the single producer, so the internal SHA-256 still covers exactly the assembled plaintext. The
bytes, composite ETag, requested checksums, encryption/compression framing and the v2 sidecar are
unchanged; only the scheduling of the same work changed. The encrypted-part branch decrypts in the
same reader job instead of in a separate channel-fed job.

CRC-64/NVME now updates eight bytes per iteration (slice-by-8) instead of one. The byte-at-a-time
table cost 135 ms of CPU per 50 MiB, which is significant next to the SHA-256 a completion already
computes over the same bytes; the eight slice tables are derived from the same polynomial, so the
digest is identical. A permanent test compares every input length and streaming split against the
byte recurrence.

Measured with `crates/cairn-blob/examples/bench_assembly.rs`: ten 5 MiB parts staged once, eight
timed assemblies per arm after one warm-up, interleaved arms, release profile, Rust 1.97.1, data
directory on the XFS NVMe root filesystem, `LocalBlobStore` directly (no server, network or
metadata database), under a host-wide benchmark lock. Each arm reports the whole `assemble()` call,
the `Assembly` stage and the `Durability` stage separately. Host load varied (3–17) because other
workstreams were building on the same host, so pairs are read only against each other.

Plaintext parts, two interleaved pairs:

| Arm | Mean ms | Median ms | Min–max ms | Assembly mean | Durability mean | CPU mean |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Before | 237.8 / 231.7 | 236.4 / 231.6 | 225.6–252.2 | 189.4 / 188.5 | 48.4 / 43.2 | 175.0 / 177.5 |
| Pipeline | 206.3 / 207.7 | 206.3 / 207.9 | 200.2–216.9 | 161.9 / 162.6 | 44.3 / 45.0 | 180.0 / 181.3 |

The pipeline removes 26–31 ms of the ~232–238 ms completion (11–13 %): the assembly stage drops
27.5 ms while the durability stage is unchanged. Total CPU is unchanged within tick granularity —
the win is overlap, not less work. A second pair on a quieter host measured 223.1/230.9 ms before
and 202.0/204.6 ms after.

Other shapes, one interleaved pair each (total mean ms / assembly mean ms):

| Shape | Before | Pipeline | Pipeline + CRC64 slice |
| --- | --- | --- | --- |
| Encrypted parts (AES-256-GCM containers) | 291.8 / 247.0 | 279.8 / 233.1 | — |
| zstd-compressed object | 264.5 / 217.7 | 198.4 / 154.4 | — |
| `CRC64NVME` requested | 359.0 / 311.7 | 334.8 / 290.6 | **229.8 / 185.7** |

Every shape improves; none regresses. With CRC64NVME requested, the slice-by-8 update removes
another ~103 ms: the requested checksum now adds ~24 ms to the 207 ms plain pipeline, where it
added ~130 ms before.

Two candidates were measured and rejected:

- **Chunk size.** 256 KiB, 512 KiB and 1 MiB chunks measured 212.5/213.7, 225.9/212.4 and
  217.3/226.4 ms across interleaved runs — indistinguishable. 256 KiB stays: it is the smallest
  retained footprint (depth 2, under 1 MiB per in-flight assembly including the sink buffer).
- **io_uring sink.** With the same pipeline binary and `--features io-uring`, the default and io_uring
  staging backends measured 206.0/203.8 and 203.3/213.8 ms. Once the sink write runs concurrently
  with the hash it is no longer on the critical path, so the write backend does not matter.

End-to-end, through a strict server (`CAIRN_META_SYNCHRONOUS=full`, one shard, no linger), twelve
sequential `CompleteMultipartUpload` calls of ten 5 MiB parts each, interleaved pairs:

| Arm | Median ms | Mean ms | Min–max ms |
| --- | ---: | ---: | ---: |
| Before | 246.8 / 245.9 | 246.2 / 259.4 | 236.7–374.8 |
| Pipeline + CRC64 slice | 210.2 / 210.9 | 210.4 / 222.7 | 198.3–344.7 |

That is ~36 ms (14.6 %) off a real completion. The scored `warp multipart-put` case reports
`PUTPART` throughput and is dominated by the part-upload path (one completion per ten parts), so
it is not a usable signal for this change; its arms moved within host-load noise (41.8–54.4 obj/s).

Tests: `assembly_pipeline_preserves_hash_and_byte_order_across_unaligned_parts` checks the exact
bytes, the composite ETag and the internal plaintext baseline against the same bytes staged in one pass
for parts straddling the 256-KiB read chunk; `assembly_mid_stream_reader_failure_aborts_without_publishing`
checks that a reader failure after earlier chunks reached the sink fails closed;
`crc64nvme::tests::slice_by_eight_matches_the_byte_recurrence` covers every length and split
against the byte-at-a-time recurrence. The existing mixed plaintext/encrypted, wrong-DEK,
checksum-over-plaintext and preallocation assembly tests all run through the new pipeline.

## 12. Completion-inclusive multipart comparison (2026-11-04)

Section 11 measured the completion in isolation. This section measures the whole object under the
same four-worker shape the scored `multipart_put_5m` case uses, so the completion is on the
critical path: every object is `CreateMultipartUpload` → ten 5 MiB `UploadPart`s at 4-way
concurrency → one synchronous `CompleteMultipartUpload` → the next object, with four object
workers and nothing else pipelined. The output is **completed objects per second**, not Warp's
`PUTPART` operation rate.

**Why the existing row is not an object rate.** Warp's `multipart-put` report block is `PUTPART`,
and its `obj/s` field counts those part operations: 49.7 parts/s × 5 MiB = 248 MiB/s (and RustFS
64.4 × 5 MiB = 318 MiB/s), which is the bandwidth the plan recorded. The completed-object rate in
that run was therefore 4.97 Cairn / 6.44 RustFS objects per second, and the summary gives the
per-upload completion no line of its own.

**Method.** `conformance/multipart_complete.py` starts a fresh strict single-node store per arm
through `rustfs_compare.py`'s helpers, creates one unscored warm-up object, then scores exactly 40
objects (10 × 5 MiB = 50 MiB per object). Each part position has its own deterministic 5 MiB buffer,
generated once, so a reordered or duplicated part fails the byte checks rather than passing on
identical payloads. After the scored window the driver fetches **every** completed object in full
and one rotating `?partNumber` (each part number is checked four times over 40 objects), asserts
the exact SHA-256 and length of both responses, asserts the completion ETag equals the composite
`MD5(concat(part MD5s))-10`, and asserts a bounded `list-type=2` page contains exactly the 40
keys. An arm passes only on 40/40 completions, 40/40 of each verification, an exact listing, zero
driver errors, and (RustFS) a strict bucket-durability readback. Both engines wait the same 16 s
settle window before and after the scored interval; the wait exists because Cairn's multipart stage
histograms are drained by a 15 s background tick, and waiting only on Cairn's arm would give it a
quieter start.

```sh
flock -x /tmp/cairn-deep-perf.lock python3 conformance/multipart_complete.py \
  --root /var/tmp/cairn-performance-mpu-complete \
  --cairn target/release/cairn \
  --rustfs /var/tmp/cairn-perf-tools/rustfs \
  --pairs 3 --objects 40
```

Three interleaved pairs, pair order reversed on even pairs, on the local 6-core i5-9400T / NVMe
host under `flock /tmp/cairn-deep-perf.lock`; the 1-minute load average was 1.22 before and 7.72
after the campaign (the latter is the campaign's own server plus client). Cairn release SHA-256
`c4957da821f948193bc0f1f963ebf2b55eb9bffc39bd1065ef67598ac50efd1e` (0.1.0-dev+g53513027, main
`5351302`), RustFS 1.0.0 `a2dedb783bdf1ff6c97a25a0a07230e6488b3b63cef4eb80a2ab4c94006002bd`.

| Metric (3 pairs, 6 arms, 120 completed objects per engine) | Cairn | RustFS |
|---|---:|---:|
| Completed objects/s, mean of arm rates | 1.88 | 2.89 |
| Arm range | 1.59–2.31 | 2.52–3.16 |
| Parts/s, mean | 18.9 | 28.8 |
| Completed-object MiB/s, mean | 94.2 | 144.3 |
| Wall time per arm, mean | 21.7 s | 14.0 s |
| Object-cycle p50, median arm | 2,277 ms | 1,275 ms |
| Completion p50 / p90 / p99, median arm | **1,026 / 1,478 / 1,634 ms** | **32 / 132 / 204 ms** |
| Part p50, median arm | 345 ms | 397 ms |
| Completion share of object time, mean | **43.2 %** | **4.8 %** |
| Client CPU per object, mean | 19.5 ms | 17.6 ms |
| Server CPU, mean | 22.7 s (≈1.0 core) | 34.6 s (≈2.5 cores) |
| Server peak RSS, mean | 61.7 MiB | 318.2 MiB |
| Verified full object / part / ETag / listing | 40/40 each, every arm | 40/40 each, every arm |

Per-pair Cairn/RustFS completed-object ratios were **0.557, 0.534 and 0.914** (mean **0.668×**;
ratio of arm means 0.653×). The third pair is the outlier: Cairn improved to 2.31 obj/s while
RustFS fell to 2.52, and the pair-3 RustFS completion p50 rose to 75 ms.

The loop arithmetic checks out exactly. Cairn's per-object p50 cycle was 2,277 ms and four workers
give `4 / 2.277 = 1.76` obj/s against 1.76 measured; RustFS `4 / 1.275 = 3.14` against 3.16. The
rate is the worker count divided by the object cycle, so the completion tail is not a rounding
error — at 43 % of Cairn's cycle it is the second-largest component after the three part waves.

### Where the completion tail goes under load

A separate diagnostic (`multipart-complete-tail-control-2026-11-04.json`) ran eight complete
objects per shape on one fresh Cairn store with the same payloads and the same `upload_object`
path: sequentially (one object at a time, four part slots) and then under the scored 4×4 pipeline.
It reports the server-side `cairn_blob_multipart_stage_seconds` stages for each window:

| Shape | Completion p50 | Assembly mean | Durability mean | Part p50 |
|---|---:|---:|---:|---:|
| Sequential, one object at a time | 321 ms | 164 ms | 211 ms | 117 ms |
| Four object workers × four part slots | 704 ms | 179 ms | 744 ms | 697 ms |

The scored arms agree with the pipelined control on the stage means: assembly stayed at 173–197 ms
in all three arms, while durability measured 527–859 ms and permit wait was under 0.001 ms.
**The load-dependent tail is the completed object's durability, not assembly.** The completion
writes a new 50 MiB object file and must fsync it (plus the rename and directory sync) while up to
sixteen part streams are staging and fsyncing their own 5 MiB files, so the completion's fsync
waits behind the part pipeline's dirty data. RustFS completes in 25–76 ms; with strict durability its
parts are already durable, and the measured tail is consistent with a metadata-only completion that
does not rewrite the 50 MiB object. That is a real architectural difference, not a mode mismatch,
since both engines ran strict; this comparison did not instrument RustFS's internal stages, so the
mechanism is inferred from the measured tail, not measured directly.

Section 11's isolated probe measured a 246 → 210 ms completion (assembly 189 → 162 ms, durability
~44 ms) with sequential completions on an otherwise idle host. Those numbers reproduce here for
the sequential shape (321 ms p50, assembly 164 ms, durability 211 ms — the faster assembly now
absorbs the writeback in the fsync, as section 11 notes). Under the four-worker pipeline the tail
is **0.70–1.09 s p50 and 39–47 % of the object cycle**, so the 14.6 % isolated improvement does not
translate into a 14.6 % object-rate improvement; the durable rewrite dominates instead.

### Reading and limits

- **The completed-object ratio is 0.67×**, not the Warp row's 0.77×. With ten parts per object,
  `PUTPART` throughput and completed-object throughput are proportional when every object completes
  inside the window, so the ratio difference is not a unit trick: it comes from conditions. Here
  Cairn's tail share is 43 % (Warp's loop implied ~40 %) while RustFS's is 5 % (Warp's implied
  ~10 %), and the part p50s are 345/397 ms versus Warp's 171/180 ms on the same host. This campaign
  did not isolate why the part wave is slower under this driver; client CPU was only ~19 ms/object,
  so the Python client's own CPU is not the explanation, and the host load plus device writeback
  state were not held equal to the Warp runs.
- The absolute rates are **method-specific** and must not be pooled with the Warp scoreboard. The
  stable signals are the tail share, the stage split, and the completed-object count/verification.
- Every completion is verified before the arm passes, so a throughput number is never reported for
  an object whose bytes, part layout or composite ETag were not checked. `?partNumber` coverage is
  part of the gate, not a sample.
- The Python driver is standard-library only and reuses `delete_single_key.py`'s SigV4 client and
  `rustfs_compare.py`'s strict environment, health, bucket and durability helpers. Offline checks:
  `conformance/test_multipart_complete.py`.

Raw evidence:
[`multipart-complete-2026-11-04.json`](performance-evidence/2026-11/multipart-complete-2026-11-04.json)
and
[`multipart-complete-tail-control-2026-11-04.json`](performance-evidence/2026-11/multipart-complete-tail-control-2026-11-04.json).

## 13. BLAKE3 internal baseline (2026-11-04)

The completion tail hashed every 50 MiB of assembled plaintext with SHA-256 at this host's
AVX-class ceiling. Schema v42 changes that baseline for new objects to BLAKE3; legacy rows keep
SHA-256. Isolated hash throughput on the same host and payload:

| Algorithm | Median | Min | Throughput |
| --- | ---: | ---: | ---: |
| BLAKE3 | 16.8 ms | 16.4 ms | ~3.0 GiB/s |
| SHA-256 (aws-lc-rs, no SHA-NI) | 147.1 ms | 144.0 ms | ~340 MiB/s |

`bench_assembly` (ten 5 MiB parts, eight timed assemblies, release, same XFS data directory,
host-wide benchmark lock) isolates the completion assembly stage:

| Arm | Assembly mean | Assembly range | Total mean (fsync-noisy) |
| --- | ---: | ---: | ---: |
| SHA-256 baseline | 158.1 ms | 151.4–174.9 ms | 313.8 ms |
| BLAKE3 baseline | 24.6 ms | 23.1–27.5 ms | 300.9 ms |

The assembly stage drops by ~133 ms (84 %) and process CPU falls from ~174 ms to ~39 ms per
completion. The total includes this host's durability barrier, which was heavily contended during
the run (25–822 ms per arm); under the 44 ms durability measured in §11 the same saving would put
an otherwise-idle completion at ~77 ms. The final verification pass re-read the assembled bytes and
checked the BLAKE3 baseline and v3 sidecar in both arms.

The completion-inclusive harness from §12 measures the whole object, and its durability tail
dominates under four-worker load. The merged §12 control and a fresh same-host paired run against
the pre-BLAKE3 binary:

| Arm | Completed obj/s | Completion p50 | Assembly mean | Durability mean |
| --- | ---: | ---: | ---: | ---: |
| §12 control (merged, different host load) | 1.88 | 1,026 ms | 173–197 ms | 527–859 ms |
| Paired control, pre-BLAKE3 (this run) | 2.63 | 692 ms | 170.0 ms | 480.9 ms |
| BLAKE3 (this branch, this run) | 2.45 | 593 ms | 35.0 ms | 492.4 ms |

The paired completion p50 falls by 99 ms and the assembly stage by 135 ms; the object rate moves
within the run-to-run noise because the 480–492 ms durability barrier still dominates the cycle.
The stage split is the controlled signal: assembly shrinks by 79 %, while durability and the part
wave are unchanged. Every completion in both arms passed the full-object, `?partNumber`, composite
ETag and exact-listing verification. Raw summary:
[`blake3-baseline-2026-11-04.json`](performance-evidence/2026-11/blake3-baseline-2026-11-04.json).

## 14. Reflink multipart completion (2026-11-04)

A multipart completion whose parts are all known-plaintext, with no compression or encryption, is
exactly the concatenation of the part files. On a reflink-capable filesystem, `cairn-blob` now
shares each aligned part's extents into the assembled file and hashes each source part once,
instead of rewriting the assembled bytes. A 4 KiB `FICLONERANGE` probe runs before any placement;
if the filesystem refuses it, the staging file is untouched and the original streaming pipeline
runs, so ext4/tmpfs stores keep the previous path. Once the probe succeeds, an unaligned range or a
refused clone is copied. No storage format, metadata, or configuration changes; the data fsync,
data rename, sidecar rename and directory barrier are unchanged.

### 14.1 Isolated completion

`crates/cairn-blob/examples/bench_assembly.rs` (10 x 5 MiB, 8 timed assemblies, XFS, host-wide
benchmark lock):

| Arm | Assembly mean | Durability mean | Total median |
| --- | ---: | ---: | ---: |
| BLAKE3 baseline (section 13) | 24.6 ms | ~276 ms | 300.9 ms |
| BLAKE3 + reflink (load ~1.6) | 21.2 ms | 11.8 ms | 33.1 ms |
| BLAKE3 + reflink + overlapping sidecar barrier (final) | 23.6 ms | 8.9 ms | 30.8 ms |

The final run verified the exact 50 MiB bytes, the BLAKE3 baseline and the v3 sidecar. The assembly
stage is the mandatory BLAKE3 read of the parts; the durability stage is now metadata-only clone
commit plus the sidecar/data barriers. A second final run under load 3.4 measured 42.1 ms median
(25.6 ms assembly / 17.4 ms durability), so the idle 30.8 ms is the clean floor.

### 14.2 Completion-inclusive

`conformance/multipart_complete.py`, 5 interleaved strict pairs, 40 x 10 x 5 MiB, 4 object workers
x 4-way part concurrency, host-wide lock. Final binary
`784b5d0f8b002de20249a50dcf8897840d9185133f887e8d1298457861d086a2`; RustFS 1.0.0
`a2dedb783bdf1ff6c97a25a0a07230e6488b3b63cef4eb80a2ab4c94006002bd`:

| Metric | Cairn | RustFS |
| --- | ---: | ---: |
| Completed objects/s, per pair | 2.50 / 2.74 / 2.74 / 2.58 / 2.94 | 2.26 / 2.62 / 2.66 / 2.85 / 3.27 |
| Completion p50, per pair | 137.4 / 81.6 / 147.8 / 78.6 / 76.1 ms | 31.1 / 36.8 / 35.9 / 31.9 / 28.3 ms |
| Completion share of object cycle | 13.0 / 5.8 / 16.1 / 8.7 / 6.2 % | 3.5 / 3.8 / 5.8 / 3.5 / 3.1 % |
| Assembly stage mean | 28.0 / 26.0 / 26.1 / 25.8 / 25.3 ms | n/a |
| Durability stage mean | 89.6 / 23.2 / 92.2 / 49.9 / 26.6 ms | n/a |

Per-pair completed-object ratios: 1.108, 1.045, 1.031, 0.904 and 0.900 (mean **0.998x**). An
earlier 5-pair run of the same code before the sidecar-barrier overlap (binary
`ecf28fbdb5fa8a4a9dcdf265c93337dbc3510d6de1e8067abe773d26084ecfab`) measured 1.073, 0.925, 0.799,
1.265 and 1.180 (mean **1.048x**); across the ten pairs the mean is **~1.02x**. The pre-change
section 12 control was **0.668x**. The remaining spread is the shared XFS log and the part wave,
not a fixed completion tail: the completion share of the object cycle fell from 43.2 % to 4-16 %.
Every arm passed 40/40 completions, full-object GET, one rotating `?partNumber`, the locally
derived composite ETag and an exact bounded listing.

### 14.3 Warp scoreboard

`conformance/rustfs_compare.py --case multipart_put_5m --pairs 3 --duration 12` with the same final
binary and Warp 1.8.2 (`fc7661a6b952800fbc8422cf0f72ae82726f82aa80065d15f50125f8bf5ca5fa`):

| Arm | Cairn | RustFS | Ratio |
| --- | ---: | ---: | ---: |
| pair 1 | 24.35 obj/s | 22.60 obj/s | 1.077x |
| pair 2 | 26.51 obj/s | 23.58 obj/s | 1.124x |
| pair 3 | 25.58 obj/s | 24.77 obj/s | 1.033x |
| mean | **25.48 obj/s** | **23.65 obj/s** | **1.078x** |

This is the scored `multipart_put_5m` row that previously read 0.77x. Raw evidence:
[`reflink-warp-multipart-2026-11-04.json`](performance-evidence/2026-11/reflink-warp-multipart-2026-11-04.json),
[`reflink-completion-2026-11-04.json`](performance-evidence/2026-11/reflink-completion-2026-11-04.json)
and
[`reflink-completion-pre-overlap-2026-11-04.json`](performance-evidence/2026-11/reflink-completion-pre-overlap-2026-11-04.json).

## 15. Full scoreboard after BLAKE3 and reflink (2026-11-05)

The complete `conformance/rustfs_compare.py --case all` sweep on the post-#192 main binary
`08738d1cbf1e468a4d0cdd410a79dcb0e2eddb8d4c21b8daae7c0d2f02927177`, three interleaved strict
pairs of 12-second arms, RustFS 1.0.0 `a2dedb78…` and Warp 1.8.2 `fc7661a6…`. The shared host's
load average rose from about 0.5 to 15 during the 56-minute run (the 100k-object DELETE prefill,
unrelated homelab services, and three unrelated Node processes), so the **absolute** rates are far
below the quieter runs in sections 8-9. The interleaved ratio is the stable signal; do not pool
these absolute numbers with the earlier tables. **This is the RustFS 1.0.0 record. The current
comparison is [§15.6](#156-rustfs-104-paired-scoreboard-2026-11-08) against RustFS 1.0.4; do not
pool the two versions.**

| Workload | Cairn | RustFS | Ratio |
|---|---:|---:|---:|
| PUT 4 KiB, c32 | 564 / 479 / 578 obj/s | 276 / 244 / 213 | **2.24×** |
| PUT 1 MiB, c16 | 97.6 / 80.3 / 90.1 | 83.4 / 81.4 / 71.5 | **1.14×** |
| GET 4 KiB, c16 | 13,742 / 13,637 / 13,451 | 12,513 / 12,303 / 12,311 | **1.10×** |
| GET 1 MiB, c16 | 3,765 / 3,765 / 3,752 | 1,985 / 1,977 / 1,928 | **1.92×** |
| HEAD 4 KiB, c16 | 18,477 / 18,467 / 18,619 | 16,530 / 16,621 / 16,500 | **1.12×** |
| LIST 1,000 keys | 154,254 / 153,805 / 159,862 | 29,179 / 29,751 / 28,936 | **5.33×** |
| DELETE 4 KiB, c16, batch 100† | 1,301 / 1,344 / 1,120 | 2,624 / 2,523 / 2,254 | **0.51×** |
| Mixed 1 MiB, c16 | 546 / 465 / 451 | 505 / 453 / 361 | **1.12×** |
| Multipart part GET, 10×5 MiB | 1,056 / 1,049 / 989 | 391 / 391 / 390 | **2.64×** |
| Multipart upload, 10×5 MiB | 25.13 / 22.10 / 25.17 | 22.06 / 24.26 / 21.48 | **1.07×** |

† **The unversioned DELETE row is as-configured, not equal durability, and it is disk-sensitive.**
RustFS 1.0.0 strict does not fsync the unversioned delete path (1.0.2+ journals it; see §15.5),
so a slower disk depresses Cairn's rate and leaves RustFS roughly unchanged. The same row measured 1.43× on a faster disk on 2026-11-03
(section 9); the 0.51× here is not a code regression — the 100k prefill took 222-291 s for Cairn
versus 418-467 s for RustFS, confirming a slower host/disk during this sweep. The equal-durability
arm is the versioned delete-marker comparison: a fresh 3-pair run on the same code and host state
measured **5.17×** (Cairn 1,147.7 / 910.7 / 908.8 vs RustFS 197.0 / 190.9 / 185.0 obj/s, 12,000
markers each, exact version/marker audits and strict readback). The earlier 3.55× result remains a
conservative reference.

All ten workloads are at parity or better except the intentionally non-durable unversioned DELETE.
Raw evidence:
[`full-sweep-2026-11-05.json`](performance-evidence/2026-11/full-sweep-2026-11-05.json) and
[`delete-versioned-single-key-2026-11-05.json`](performance-evidence/2026-11/delete-versioned-single-key-2026-11-05.json).
### 15.1 Unversioned DELETE after writer batching (2026-11-07)

The 2026-11-05 unversioned DELETE row was measured on a loaded host. A clean-host reproduction with
the 1.0 binary (`f3d1c4…`) measured Cairn at **655.4 / 708.3 / 684.0 obj/s** against RustFS
**1,787.5 / 3,094.9 / 1,933.1** (pair ratios 0.37 / 0.23 / 0.35×). The cost was in the
cleanup/commit path, not CPU: 622 directory fsyncs (10.9 s) plus 181 metadata fsyncs (12.2 s) for
7,459 deletes, with only ~2 s of server CPU.

#217 raises cleanup I/O from 8 to 32 concurrent unlinks and the bulk-delete fan-out from 32 to 128
distinct keys. The exact claims, identity checks, absence barriers, authorization, audit and
tombstone semantics are unchanged.

| 3 interleaved pairs, clean host, 12 s | Cairn | RustFS | Pair ratios |
|---|---:|---:|---:|
| Baseline `f3d1c4…` | 655.4 / 708.3 / 684.0 | 1,787.5 / 3,094.9 / 1,933.1 | 0.37 / 0.23 / 0.35× |
| After #217 `f854a8…` | **783.3 / 737.2 / 720.4** | 1,741.7 / 1,906.6 / 2,934.2 | **0.45 / 0.39 / 0.25×** |

Cairn's mean absolute rate rose **682.5 → 747.0 obj/s (+9.4%)**; the mean of the three pair ratios
moved **0.32 → 0.36×**. The Cairn-only sync-probe arm measured **621.6 → 723.4 obj/s (+16.4%)**,
with directory fsyncs **622 → 172** and metadata fsyncs 181 → 168. The paired and single-arm rates
differ because the RustFS interleave and the sync probe affect the run; the direction is consistent.

This row remains **as-configured, not equal durability**: RustFS 1.0.0 strict does not fsync the
unversioned delete path (1.0.2 changed this; see §15.5). The equal-durability number is the versioned
**5.17×** row. The remaining
cost is device write amplification, not the metadata commit; the bulk-delete mutation candidate was
measured and rejected in section 15.2.

The 2026-11-05 sweep used Warp 1.8.2 `fc7661…`; this run used the available 1.8.2 RDMA build
`118c…`. Do not pool absolutes across the two clients or the loaded and clean hosts.

Evidence: [`delete-batching-baseline-2026-11-07.json`](performance-evidence/2026-11/delete-batching-baseline-2026-11-07.json),
[`delete-batching-paired-2026-11-07.json`](performance-evidence/2026-11/delete-batching-paired-2026-11-07.json),
[`delete-sync-baseline-2026-11-07.json`](performance-evidence/2026-11/delete-sync-baseline-2026-11-07.json),
[`delete-sync-cleanup32-2026-11-07.json`](performance-evidence/2026-11/delete-sync-cleanup32-2026-11-07.json) and
[`delete-sync-fanout128-2026-11-07.json`](performance-evidence/2026-11/delete-sync-fanout128-2026-11-07.json).

### 15.2 Cleanup concurrency 128 and the device-write wall (2026-11-07)

#217 left the cleanup drain at 32 concurrent unlinks. #219 raises it to 128 and measures the same
Cairn-only arm and sync probe: **723.4 → 839.8 obj/s (+16.1%)**, directory fsyncs **172 → 117**,
metadata fsyncs 168 → 164, zero errors. A same-session pair measured Cairn **808.5 obj/s** against
RustFS **1,783.5** (**0.45×**), with prefill 340.8 s vs 525.7 s.

A bulk unversioned-delete mutation was implemented and measured, then reverted. It applied one
`DeleteObjects` request as one writer mutation and co-committed the aggregate audit row, so the
request paid one commit instead of one per key plus a separate audit commit. It measured
**577.4 obj/s at cleanup 32** and **641.3 at cleanup 128** — both below the per-key path. The commit
count fell as designed (135 and 149 metadata fsyncs), but bytes per delete rose from 66 KiB to
~89 KiB and the device, not the barrier, was already the limit.

The row is device-write bound. A random-key unversioned delete writes the `object_versions` row
plus five indexes (`bkv`, `latest`, covering-latest, `storage_path`, `expire`), exact cleanup debt
(table and index), and the stats roll-ups: **66 KiB of device writes per delete** on the current
schema. The benchmark device is a consumer QLC NVMe (Samsung MZVLQ512HALU, write-back cache, no
power-loss protection) sustaining about **57 MB/s** at the observed queue depth (33.5 ms average
write service, 100% busy). Every arm now records `host_volume_identity` (model, rotational flag,
write-cache mode, filesystem and mount options), so a row is reproducible against the same
storage class instead of an asserted host state. A 12 s window therefore carries about 684 MB / 66 KiB ≈ 10.3k deletes,
i.e. ≈860/s; the arm measured 840. Commit count is not the limiter, and neither co-committing the
audit nor batching 100 deletes into one mutation moved it.

Matching RustFS's 1,783 obj/s while durable would need at most ~32 KiB per delete on this device — a
2× write-amplification cut through the schema and index set, not a tuning change. On storage with
power-loss protection (fsync near 0.1–1 ms and sustained GB/s) the same durable path is not
byte-capped. The row remains **as-configured, not equal durability**: RustFS 1.0.0 strict does not
fsync its unversioned delete path. The equal-durability DELETE number remains the versioned
**5.17×** arm.

Evidence: [`delete-sync-cleanup128-2026-11-07.json`](performance-evidence/2026-11/delete-sync-cleanup128-2026-11-07.json),
[`delete-paired-cleanup128-2026-11-07.json`](performance-evidence/2026-11/delete-paired-cleanup128-2026-11-07.json),
[`delete-bulk-mutation-2026-11-07.json`](performance-evidence/2026-11/delete-bulk-mutation-2026-11-07.json) and
[`delete-bulk-mutation-cleanup128-2026-11-07.json`](performance-evidence/2026-11/delete-bulk-mutation-cleanup128-2026-11-07.json).

### 15.3 No-flush code ceiling (diagnostic, 2026-11-07)

The same binary, harness and 100k-object pool with the store on a 4 GiB tmpfs deleted
**5,680.3 obj/s** (p50 279.6 ms per 100-key request). The scored window still wrote 4.5 GB for
68,160 deletes — **66 KiB per delete**, identical to the NVMe arm — but the 819 metadata fsyncs
cost **0.95 ms total** instead of 12.0 s. The server was CPU-bound (17.0 CPU-s over 17.2 s).

This is a **code-path ceiling, not a durable benchmark**: tmpfs has no power-loss durability and is
never a scoreboard row. It establishes the attribution: with the device's durable-write cost
removed, the same delete path is **3.2× RustFS's 1,783.5 obj/s**. The 0.45× NVMe row is therefore
the cost of a write-back consumer QLC drive without power-loss protection (Samsung
MZVLQ512HALU), not the delete architecture. Matching 1,783.5 durably on that device needs at most
~32 KiB per delete; the code path itself needs no change.

Evidence: [`delete-tmpfs-code-ceiling-2026-11-07.json`](performance-evidence/2026-11/delete-tmpfs-code-ceiling-2026-11-07.json).

### 15.4 Index and storage-token write-path cuts (2026-11-08)

The page accounting attributed the ~66 KiB device write per random-key unversioned delete to the
`object_versions` row plus its indexes and the exact cleanup-debt row. Two measured cuts, both
durability-neutral:

- **Schema v43** drops `idx_object_versions_bkv`. Migration v1 had created both
  `UNIQUE(bucket_name, key, version_id)` and an explicit index with the same columns, so every
  version write and delete maintained the key twice. The UNIQUE auto-index serves the same exact
  lookup and version-ordered range seek (asserted by a query-plan test). Cairn-only arm:
  **839.8 → 910.9 obj/s (+8.5%)**, prefill 326 s, zero errors.
- **UUIDv7 `StorageToken`** makes the cleanup table's primary key and its `(lease_until, id)` and
  `(bucket_name, id)` claim indexes append in insertion order instead of scattering across random
  leaves. The token stays an internal 32-hex identity; its random tail still makes collisions
  negligible. Combined arm: **1,147.0 obj/s** (+36.6% over 839.8, +26.0% over v43 alone), prefill
  313 s, zero errors.

A 100k-row SQLite replica with the real DDL measures the WAL cost per delete as 32.5 KiB full,
28.5 KiB without `bkv`, and 23.3 KiB with both cuts — a **28% reduction**, which matches the
observed direction. The device still writes ~52 KiB per delete and is saturated at ~60 MB/s, so
the remaining gap is still bytes, not commits.

Evidence: [`delete-v43-index-drop-2026-11-08.json`](performance-evidence/2026-11/delete-v43-index-drop-2026-11-08.json)
and [`delete-v43-v7-token-2026-11-08.json`](performance-evidence/2026-11/delete-v43-v7-token-2026-11-08.json).

**Schema v44** rebuilds `object_versions` `WITHOUT ROWID` with
`PRIMARY KEY (bucket_name, key, version_id)`: the rowid table and the separate unique key collapse
into one B-tree, `id` stays a uniquely indexed plain column, and the partial `latest_cover` index is
dropped in favour of the clustered key order. Lock side rows are preserved across the parent drop.
Cairn-only delete arm: **1,447.3 obj/s** (+72.3% over 839.8, +26.2% over v43+UUIDv7), prefill 315 s,
zero errors, ~33 KiB of device writes per delete. The device is no longer saturated. Current
listing is **171,764 obj/s** against the 154,254 / 153,805 / 159,862 §15 arms (+10% over their
mean), so the covering-index removal did not regress listings. Against RustFS's 1,783.5 this is
**0.81×** — still as-configured, not equal durability. The libSQL backend keeps the rowid layout
because its engine rejects `WITHOUT ROWID` as experimental; its schema stays at v42.

A bulk `DeleteUnversionedKeys` mutation with a co-committed aggregate audit was implemented on top
of v44 and measured, then reverted: **1,477.3 obj/s** against 1,447.3 (+2.1%, within device noise),
with ~39 KiB against ~33 KiB of device writes per delete and 248 against 240 metadata fsyncs. The
per-key writer already coalesced 260+ keys per commit, so the per-request audit rows were not the
limiter; the extra per-request transaction raised bytes instead.

The remaining page is the indexed `id` column. Removing it needs the storage-authority cursor and
key re-wrap to use the natural key; the plan and acceptance threshold are in
[`delete-write-amplification-plan-2026-11.md`](delete-write-amplification-plan-2026-11.md).

Evidence: [`delete-v44-clustered-2026-11-08.json`](performance-evidence/2026-11/delete-v44-clustered-2026-11-08.json)
and [`list-v44-clustered-2026-11-08.json`](performance-evidence/2026-11/list-v44-clustered-2026-11-08.json).

**Schema v45 (2026-11-15)** restores O(1) current-version access on versioned buckets. v44 dropped
the partial `latest_cover` index, so a key with deep history made every current-version lookup scan
all of its versions in the clustered table. A SQLite 3.46 reproduction of the v44 shape (one key
with 20,000 versions plus 2,000 keys with 50 versions each) measured the current-version lookup at
5.6 ms without a partial index and 0.011 ms with one, and a 1,000-key current listing at 12.6 ms
versus 3.5 ms. v45 adds a slim partial index on `(bucket_name, key) WHERE is_latest = 1` (each entry
is only the primary key on a `WITHOUT ROWID` table), pins the point lookups and the PUT demote to it
with `INDEXED BY`, and uses it for current listings only on buckets that are or were versioned. The
published unversioned rows are not on that path; the A/B below shows no measurable change to them.
This is a same-host, same-harness comparison of the v44 (`9e7a95f`) and v45 (`9f2509f`) release
binaries, Cairn only, on a shared host whose load average was 10-21:

| Arm | v44 | v45 | v45 / v44 |
|---|---:|---:|---:|
| `delete_4k`, mean of 2 alternating arms (obj/s) | 2,057 | 1,993 | 0.97 |
| `list_4k`, mean of 8 alternating arms (obj/s) | 119,650 | 113,881 | 0.95 |
| `list_4k`, the six-pair subset only (obj/s) | 117,053 | 114,613 | 0.98 |

Run-to-run spread inside one version was 1,729-2,257 obj/s for delete and 95,755-142,929 obj/s for
LIST, so differences of this size are inside the noise; neither arm shows a regression, but a 2-5% effect on unversioned LIST cannot be excluded at this sample size (the only added work there is one cached `versioning_state` lookup per list call). The absolute rates are not
comparable to the 1,447 / 171,764 published above, which were measured on a quieter host.

Evidence: [`v45-current-index-ab-2026-11-15.txt`](performance-evidence/2026-11/v45-current-index-ab-2026-11-15.txt).

### 15.5 RustFS delete durability changed after 1.0.1 (2026-11-08)

Every row above measures **RustFS 1.0.0**, the pinned comparator. A source review of the later
releases (tags read from the repository; no binary was run) changes how the unversioned row must be
worded:

| RustFS | Unversioned user-bucket delete under `strict` |
|---|---|
| 1.0.0, 1.0.1 | no fsync on the `xl.meta` unlink or trash rename |
| 1.0.2–1.0.4 (the `crates/ecstore/src/disk` layer is byte-identical) | a recoverable-delete journal and quorum-commit receipt are fsynced under strict; the `xl.meta` unlink itself is still not directory-synced |

The change is `delete_version_recoverable_with_namespace_owner` in
`crates/ecstore/src/set_disk/ops/object.rs`, with `activate_delete_preparation` /
`finish_delete_transaction_with_namespace_owner` in `crates/ecstore/src/disk/local/delete_recovery.rs`
(PR #8468). 1.0.3 is a console-only update; 1.0.4 is certificates/trust roots. RustFS also changed the
new-bucket durability default from `relaxed` (1.0.0) to `inherit` (1.0.4); the harness already forces
`RUSTFS_NEW_BUCKET_DURABILITY_MODE=strict`.

Consequence: the unversioned DELETE rows are **as-configured for 1.0.0 only**. The 1.0.4 rerun
(x86_64-gnu asset SHA-256
`4a25e48f5b5ae610a679b5324206962c6fb0eb20a9fa7ab6cb20e178cf6c534b`) measures Cairn at **19.95×**
on the bulk arm, **16.53×** on the single-key arm and **32.49×** on the versioned marker arm; the
journal makes RustFS's deletes 16-32x slower than Cairn. See §15.6. Do not pool 1.0.0 and 1.0.4
absolutes.

### 15.6 RustFS 1.0.4 paired scoreboard (2026-11-08)

RustFS 1.0.2 changed strict unversioned deletes to a recoverable journal plus quorum receipt
(§15.5), so the 1.0.0 delete rows are historical. **Owner-accepted as the published comparator on
2026-11-08; 1.0.4 remains the latest RustFS release.** This is the current comparison on the same
host, harness and strict settings: three interleaved pairs per case, 12-second arms. RustFS 1.0.4
x86_64-gnu binary SHA-256 `2a843ec9a0a6139a8203a2c67265fedfdd003bd3390bf03811ae37ae5b9e2cdf`
(publisher asset `4a25e48f…c534b`), Warp 1.8.2 `118c…`.

| Workload | Cairn (3 pairs) | RustFS 1.0.4 (3 pairs) | Pair ratios | Mean |
|---|---:|---:|---|---:|
| PUT 4 KiB, c32 | 1,688 / 1,116 / 1,245 obj/s | 1,020 / 698 / 642 | 1.66 / 1.60 / 1.94 | **1.73×** |
| PUT 1 MiB, c16 | 103.9 / 67.1 / 89.1 obj/s | 96.1 / 69.9 / 75.6 | 1.08 / 0.96 / 1.18 | **1.07×** |
| GET 4 KiB, c16 | 12,864 / 14,765 / 14,293 obj/s | 12,569 / 12,559 / 11,329 | 1.02 / 1.18 / 1.26 | **1.15×** |
| GET 1 MiB, c16 | 3,347 / 2,785 / 3,364 obj/s | 1,941 / 1,939 / 1,911 | 1.72 / 1.44 / 1.76 | **1.64×** |
| HEAD 4 KiB, c16 | 16,337 / 19,756 / 19,287 obj/s | 13,057 / 16,987 / 16,905 | 1.25 / 1.16 / 1.14 | **1.18×** |
| LIST 1,000 keys | 125,464 / 168,182 / 169,174 obj/s | 32,230 / 28,407 / 30,356 | 3.89 / 5.92 / 5.57 | **5.13×** |
| Mixed 1 MiB, c16 | 387 / 390 / 406 obj/s | 192 / 188 / 200 | 2.02 / 2.08 / 2.03 | **2.04×** |
| Multipart part GET, 10×5 MiB | 1,069 / 1,074 / 1,037 obj/s | 387 / 394 / 393 | 2.76 / 2.73 / 2.64 | **2.71×** |
| Multipart upload, 10×5 MiB | 22.15 / 23.59 / 22.64 obj/s | 21.20 / 21.20 / 21.14 | 1.05 / 1.11 / 1.07 | **1.08×** |
| **Bulk unversioned DELETE**, 100k | 2,494 / 2,398 / 2,408 obj/s | 124.2 / 117.9 / 123.9 | 20.07 / 20.34 / 19.44 | **19.95×** |
| **Single-key unversioned DELETE**, 12k | 615 / 713 / 592 obj/s | 37.8 / 39.1 / 39.4 | 16.28 / 18.26 / 15.05 | **16.53×** |
| **Versioned DELETE** (equal durability), 12k | 1,030 / 723 / 794 obj/s | 26.9 / 25.9 / 25.4 | 38.34 / 27.88 / 31.26 | **32.49×** |

Every row is at or above parity. The two within ~8% — PUT 1 MiB and the scored multipart upload —
should be quoted as **parity**, not a clear win; one PUT 1 MiB pair came out at 0.96×. The three
DELETE rows are **16.5–32.5×** because RustFS 1.0.4 fsyncs a journal and quorum receipt per delete
while Cairn commits one tombstone and batches the cleanup. The versioned marker arm is the strictest
equal-durability DELETE number: each arm deletes the exact 12,000-key pool, verifies 12,000 marker
versions, and checks the marker headers.

Method and limits:

- The ten non-delete rows are three interleaved pairs per case. The 100k-object DELETE prefill made
  a single `--case all` 3-pair sweep exceed its 3,600-second budget at arm 41, so the delete rows and
  the shorter put-1M/mixed/multipart cases were re-run as separate 3-pair sessions with the same
  harness and settings. Do not pool absolutes across sessions; each row's ratio is paired within
  its own session.
- The host is shared (6-core i5-9400T, consumer QLC NVMe, homelab services). Absolute rates move
  run to run: Cairn's bulk delete measured 1,447 obj/s in an earlier session and 2,400 here; the
  paired ratio is the stable signal.
- The delete rows were measured at cleanup fan-out 128. The R-6 reliability bound lowers it to 64;
  a Cairn-only arm at 64 measured **2,456 obj/s**, inside the 2,398-2,494 range above, so the
  ratios are unchanged (see `delete-cleanup64-2026-11-08.json`).
- The 1.0.4 unversioned delete journals and quorum-fsyncs before success but still does not
  directory-sync the `xl.meta` unlink itself. The versioned marker arm is the strictest
  equal-durability comparison.
- Do not pool 1.0.0 and 1.0.4 rows. The 1.0.0 table in §15 remains the record of that release.

Evidence: [`rustfs-1.0.4-sweep-partial-2026-11-08.json`](performance-evidence/2026-11/rustfs-1.0.4-sweep-partial-2026-11-08.json),
[`rustfs-1.0.4-put-1m-2026-11-08.json`](performance-evidence/2026-11/rustfs-1.0.4-put-1m-2026-11-08.json),
[`rustfs-1.0.4-mixed-1m-2026-11-08.json`](performance-evidence/2026-11/rustfs-1.0.4-mixed-1m-2026-11-08.json),
[`rustfs-1.0.4-multipart-get-2026-11-08.json`](performance-evidence/2026-11/rustfs-1.0.4-multipart-get-2026-11-08.json),
[`rustfs-1.0.4-multipart-put-2026-11-08.json`](performance-evidence/2026-11/rustfs-1.0.4-multipart-put-2026-11-08.json),
[`rustfs-1.0.4-delete-bulk-2026-11-08.json`](performance-evidence/2026-11/rustfs-1.0.4-delete-bulk-2026-11-08.json),
[`rustfs-1.0.4-delete-single-2026-11-08.json`](performance-evidence/2026-11/rustfs-1.0.4-delete-single-2026-11-08.json) and
[`rustfs-1.0.4-delete-versioned-2026-11-08.json`](performance-evidence/2026-11/rustfs-1.0.4-delete-versioned-2026-11-08.json).

## 16. Replication throughput and sender cost (2026-11-05)

The 2026-09-09 replication scale run proved correctness (zero mismatches) but ended with 359-443 s
peak lag; it was not a controlled benchmark. Section 4's soak checks correctness and memory, not
rate. This section adds the first controlled throughput/lag measurement of the asynchronous
outbox worker (ARCH 20) and separates the cost the source pays from the rate the worker sustains.

### 16.1 Method

`conformance/replication_perf.sh` starts two release `cairn` nodes on one host: a target on
`127.0.0.1:9101` and a source on `127.0.0.1:9102`, each with its own `/var/tmp` store, console
off, FULL metadata durability, one shard and zero group-commit linger. On the source, `replbench`
has an enabled replication rule pointing at the target; the second versioned bucket `ctrlbench`
has no rule. Both buckets are versioned, so the only difference between the arms is the durable
outbox enqueue and the worker.

Warp drives `put` against the source in interleaved pairs: `1m` (1 MiB, concurrency 16) and `64m`
(64 MiB, concurrency 4), each shape scored separately and never pooled. `64m` sits exactly at the
replication single-PUT boundary (`SINGLE_PUT_MAX_BYTES`), so both shapes exercise the single-PUT
sender path rather than multipart replay. Pairs alternate which arm runs first, and each shape has
a 5 s unscored warm-up per bucket.

Rates use the raw load window (`Ran + 4 s`; Warp v1.8 trims two 1 s segments at each boundary), so
bucket preparation and report printing do not dilute the metric deltas. `source PUT` is the exact
source version/logical-byte delta. `shipped` is the `cairn_replication_completed_total` and
`cairn_replication_bytes_total` delta over the same window. `drain` is the post-load time until
the outbox, the source index overlay and a stable version count are all idle; the drain-active
rate subtracts the 2 s quiet settle, and `sustained` includes the whole drain. Lag, pending and
unreplicated are live `GET /api/v1/replication/summary` samples every 0.5 s, because the
`/metrics` gauges only refresh on the 15 s store-metrics tick. Source and target CPU are
`/proc/<pid>/stat` deltas.

Every arm must finish drained with zero failed entries, completed equal to source writes, shipped
bytes equal to written bytes and to target logical bytes, target versions equal to source writes,
and a sampled byte-for-byte plus version-id check of drained versions. All arms in the reported
runs passed every check. `--workers` (default 4) sets
`CAIRN_REPLICATION_WORKER_CONCURRENCY`; the baseline runs below use the default and 16.4 overrides
it for the sweep.

### 16.2 Results

Two interleaved baseline runs are shown, plus a third 64 MiB-only verification run; the host load
at the start differed (5.05 and 1.63 on six CPUs for runs 1-2), and the per-arm load averages are
in the raw reports. Pair ratios are listed in arm order.

| Shape | Run | Control PUT obj/s | Replicated PUT obj/s | Repl/control per pair (mean) | Shipped during load obj/s | Drain obj/s | Lag max / p95 s | Unreplicated max | Drain s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 MiB | 1 | 77.45 | 50.85 | 0.636, 0.634, 0.705 (**0.658**) | 2.69 | 31.66 | 26.0 / 24.0 | 1,366 | 49.2 |
| 1 MiB | 2 | 81.35 | 56.28 | 0.649, 0.705, 0.732 (**0.695**) | 3.46 | 34.64 | 26.0 / 24.0 | 1,562 | 49.5 |
| 64 MiB | 1 | 1.73 (111 MiB/s) | 1.10 (70 MiB/s) | 0.644, 0.669, 0.590 (**0.635**) | 0.27 | 1.34 (86 MiB/s) | 15.0 / 9.7 | 26 | 23.6 |
| 64 MiB | 2 | 1.99 (127 MiB/s) | 1.25 (80 MiB/s) | 0.678, 0.581, 0.631 (**0.630**) | 0.24 | 1.56 (100 MiB/s) | 9.0 / 7.3 | 26 | 23.7 |
| 64 MiB | 3 (verify) | 2.09 (134 MiB/s) | 1.17 (75 MiB/s) | 0.494, 0.576, 0.620 (**0.563**) | 0.37 | 2.25 (144 MiB/s) | 9.0 / 5.0 | 19 | 15.0 |

| Shape | Run | Source p50 control -> replicated (ms) | Source CPU s per shipped MiB | Target CPU s per shipped MiB | Extra source CPU s/put vs control |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 MiB | 1 | 155.9 -> 275.7 | 0.0186 | 0.0080 | 0.0103 |
| 1 MiB | 2 | 158.0 -> 274.5 | 0.0185 | 0.0080 | 0.0102 |
| 64 MiB | 1 | 2,382.6 -> 3,735.8 | 0.0142 | 0.0067 | 0.4659 |
| 64 MiB | 2 | 1,979.8 -> 3,588.4 | 0.0141 | 0.0067 | 0.4604 |
| 64 MiB | 3 (verify) | 2,209.7 -> 3,884.8 | 0.0141 | 0.0069 | 0.4605 |

Raw reports:
[`replication-perf-2026-11-05.json`](performance-evidence/2026-11/replication-perf-2026-11-05.json)
(run 1),
[`replication-perf-2026-11-05-run2.json`](performance-evidence/2026-11/replication-perf-2026-11-05-run2.json)
(run 2) and
[`replication-perf-2026-11-05-run3-64m.json`](performance-evidence/2026-11/replication-perf-2026-11-05-run3-64m.json)
(run 3, 64 MiB verification).

The 64 MiB arms in the first two runs verified their sample from the first version-listing page,
which was still all 1 MiB versions from the preceding shape. The exact completed/bytes/target
counters already covered every 64 MiB object; a third, 64 MiB-only run repeated the pairs with a
size-filtered sampler and compared two 64 MiB versions byte-for-byte with matching version ids
(134,217,728 bytes per arm). Run 3 ran on a quieter host: its control client reached 134 MiB/s
against 111-127 MiB/s in runs 1-2, its worker drained 144 MiB/s, and its foreground ratio was
0.494-0.620 (mean 0.563). That is the same worker path under a faster client, and it reinforces
that the foreground ratio is a shared-host contention measurement rather than a fixed property
(`replication-perf-2026-11-05-run3-64m.json`).

### 16.3 What the numbers show

**The worker, not hashing, caps the 1 MiB shape.** The replicated source accepted 50.9-56.3
obj/s, but the worker drained only 31.7-34.6 obj/s. The backlog reached 1,366-1,562 entries,
lag reached 26 s, and the post-load drain took 49 s. During the load itself only 2.7-3.5 obj/s
were delivered, so almost all of the arm's shipping happened after the client stopped.

**At 64 MiB the worker is bandwidth-balanced.** In the two baseline runs it drained 1.34-1.56
obj/s, i.e. 86-100 MiB/s, against a replicated source rate of 70-80 MiB/s. The backlog stayed at
26 entries or fewer, lag never exceeded 15 s, and the drain took 24 s. Run 3 drained 2.25 obj/s
(144 MiB/s) against 75 MiB/s, still above the client. The object-count lag is visible, but the
worker moves more bytes per second than the replicated client offered.

**The client-visible cost is consistent but is a same-host upper bound.** In the two baseline
runs, replicated source PUT throughput was 0.58-0.73x the control per pair (0.63-0.70 mean per
run); run 3's quieter host reached 0.49-0.62 because its control client was faster while the
worker path stayed the same. The source PUT p50 roughly doubled at 1 MiB and rose about 1.6-1.8x
at 64 MiB. The worker's reads, the target's durable writes, the outbox transactions and the
client's writes all share this host's six CPUs and one NVMe. On a separate destination host the
source would still pay the enqueue and the read/hash CPU, but not the target's write path, so this
ratio is a worst-case foreground-contention measurement, not a remote-target claim.

**CPU is not the ceiling.** The whole source process spent 0.0185-0.0186 s per shipped MiB at
1 MiB and 0.0141-0.0142 s/MiB at 64 MiB; the target spent 0.0080 and 0.0067 s/MiB. Combined that
is about 38 and 48 MiB per CPU-second, far below what six cores could hash and copy. The extra
source CPU per put over the control (10.3 ms at 1 MiB, 0.46 s at 64 MiB) scales with object size:
it is the outbox enqueue and claim/complete transactions plus the first-pass read/hash, not a
fixed per-object tax.

**The mechanism is the four in-flight transfers.** Each of the four worker loops processes one
outbox entry at a time, so the pool holds four transfers in flight. The measured drain rates imply
about 121-126 ms of wall time per 1 MiB replica (4 / 33.2-31.7) and about 2.8-3.0 s per
64 MiB replica (4 / 1.45-1.34). Those are the same order as the control client's durable-write
p50 (156-158 ms at 1 MiB, 2.0-2.4 s at 64 MiB), so the per-transfer cost is consistent with a
durable write of that size on this host.
At 1 MiB, four transfers at that latency cannot reach the 50-56 obj/s the client offers; at
64 MiB, four large transfers already exceed the offered byte rate.

### 16.4 Worker-count sweep (1 MiB)

`--workers` was run at 2 and 8 on the same release binary and 1 MiB shape, two pairs each, under
the host lock; the 4-worker row is the baseline from 16.2. The host load differed between the arms
(2 workers started at 9.41, 8 workers at 0.47, the baseline runs at 1.63 and 5.05 on six CPUs), so
absolute rates are not comparable across rows; the replicated/control ratio and the worker-side
drain/lag are the paired signals.

| Workers | Foreground ratio (per pair) | Shipped during load obj/s | Drain obj/s | Lag max / p95 s | Unreplicated max | Drain s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 0.794 (0.794/0.794) | 4.3 | 25.4 | 27.0 / 25.5 | 1,779 | 71.5 |
| 4 (baseline) | 0.66-0.70 mean (0.636-0.732) | 2.7-3.5 | 31.7-34.6 | 26.0 / 24.0 | 1,366-1,562 | 49.2-49.5 |
| 8 | 0.613 (0.587/0.640) | 9.9 | 49.1 | 20.0 / 19.0 | 1,320 | 32.4 |

Source CPU per shipped MiB stayed 0.0182-0.0191 s and the extra source CPU per PUT 9.7-10.6 ms
across the three settings, so the sweep moves latency and queueing rather than the per-byte CPU
cost. Raw reports:
[`replication-perf-workers-2-2026-11-05.json`](performance-evidence/2026-11/replication-perf-workers-2-2026-11-05.json)
and
[`replication-perf-workers-8-2026-11-05.json`](performance-evidence/2026-11/replication-perf-workers-8-2026-11-05.json).

**Recommendation:** keep the 4-worker default as the balance. Use 2 workers when source foreground
throughput matters most (ratio 0.794, but the slowest drain and the largest backlog); use 8 workers
for backlog/drain throughput (drain 49.1 obj/s, lag 20 s) at a 0.613 foreground ratio. This is an
operator choice; do not change the product default.

### 16.5 Candidate: in-flight concurrency before the read path

The worker-count sweep in 16.4 confirms the in-flight mechanism rather than a hashing limit:
2 workers improved the foreground ratio to 0.794 but drained only 25.4 obj/s; 8 workers raised the
drain to 49.1 obj/s and cut lag to 20 s, at a 0.613 foreground ratio; 4 remains the balance. A
16-worker run was not measured. If more ship capacity is needed than 8 provides, the next
experiment is 16 or a stage split, not a read-path rewrite: the harness records the client-visible
source PUT cost, so a further sweep cannot silently trade client throughput for ship rate.

Only then should the per-transfer path change. A stage split must cover both ends: the
destination's durable write and fsync are the other candidate, because the per-transfer wall
matches a durable write of the same size on this host, and a target-side fsync or writer stall
would show up there rather than in source CPU. The suspected double read is real and measurable:
the extra source CPU per put is about 0.010 s per 1 MiB and 0.007 s per MiB at 64 MiB, roughly a
tenth of the per-transfer wall before counting the latency of the second open. Removing it would
need either chunked SigV4 signing while streaming (the destination must validate the chunk chain;
Cairn's receiver and generic S3 support would have to be checked) or a payload SHA-256 persisted at
write time (a cost on every write, including objects that never replicate). Neither is justified
by this data yet: the benchmark bounds the double read's CPU at about 8-16 % of the per-transfer
wall, while the in-flight cap accounts for the 1.6x shortfall. Measure the stage split before
changing the sender.

### 16.6 Limits

- **One host.** Source, target, Warp and the sampler share six logical CPUs and one NVMe device;
  the absolute rates move with host load (the per-arm load averages are in the raw reports). The
  interleaved control/replicated pairs are the stable signal, not the absolute number.
- **Warm and cumulative state.** Objects are written to the same bucket for the whole shape, so
  the source and target stores grow across arms (both arms equally); the page cache is warm and
  the 30 s windows are short. This is a diagnostic measurement, not a capacity or cold-start claim.
- **Single-PUT only.** Both shapes exercise the single-PUT sender path: 1 MiB normally and 64 MiB
  exactly at `SINGLE_PUT_MAX_BYTES`. Objects with a recorded multipart part layout replay their
  parts and are not measured here.
- **Client SHA-256 is on.** Warp computes the payload SHA-256 by default; it shares the host with
  the two nodes.
- **Sampling window.** Warp v1.8 trims two 1 s segments at each boundary of its displayed score,
  so the metric deltas use `Ran + 4 s` (clamped to the measured wall). The scored `obj/s` is
  reported separately; it excludes the ramp edges, while the exact delta includes them.
- **Drain definition.** Drain is measured to a 2 s quiet settle (outbox empty, overlay empty,
  versions stable); the drain-active rate subtracts that settle. A backlog that never clears is
  reported as an unsettled drain rather than hidden in an average.
- **Sampler cost.** The 0.5 s live summary and `/metrics` scrapes add a small constant load to
  the source and target in every arm; it is not part of the product but is part of every number.
- **Verification sample.** Four (1 MiB) or two (64 MiB) drained versions per replicated arm are
  compared byte-for-byte with their version ids; the exact completed/bytes/target counters cover
  every object. The first two runs' 64 MiB samples were size-blind; run 3 is the size-filtered
  confirmation.

---

## 17. Post-remediation targeted hot-path measurements (2026-12-17)

Targeted single-node measurements for the audit close-out decision Q7 on integrated remediation
head `e8664bc`. These are not a broad A/B, throughput, or soak rerun. The measurements used a
temporary, uncommitted integration harness against the real protocol service, real
`LocalBlobStore`, and real `SqliteMetadataStore`; for the STO-01 control a temporary env-gated
early return in `LocalBlobStore::finalize_object_metadata` was added and reverted before commit.
Raw summary and exact commands: [`q7-closeout-2026-12-17.txt`](performance-evidence/2026-12/q7-closeout-2026-12-17.txt).

**Environment and method.** Shared six-core Debian host (`Linux 7.2.11+deb13-amd64`, 31 GiB
RAM), rustc/cargo 1.97.1, `/var/tmp` on XFS over the host NVMe (`/dev/nvme0n1p2`), release
profile, `CARGO_BUILD_JOBS=4`, no CPU pinning or isolation (other close-out agents were active;
1-minute load averaged roughly 0.5–3 during the session). Wall-time microseconds cover the
complete `S3Service::handle` request plus response-body drain. Each arm reports the median and
nearest-rank p95 over 60 measured requests after warmup (10 for PUT, 5 for LIST); temporary
stores under `/var/tmp/cairn-close/bench-data` were deleted after measurement.

### 17.1 STO-01 metadata finalization on ordinary PUT — material regression

Ordinary overlay-fast PUTs against a real 64 MiB-cached SQLite store (`synchronous=FULL`,
four read connections), real `LocalBlobStore` on `/var/tmp`, and `Overlay` (capacity 8192,
drained after each timed PUT outside the timer). Each scenario used unique keys, 10 warmups,
and 60 sampled PUTs. Plaintext objects use the inline `format_version=3` trailer; the sidecar
arm sends `x-amz-server-side-encryption: AES256` on a 4 KiB object. The disabled control is the
same release test binary with only `finalize_object_metadata` skipped; it is a diagnostic control
that leaves staged metadata, not a valid durability mode. The enabled-pre run is the unmodified
tree, and enabled-post re-runs the same binary used for the disabled arm.

| Scenario | Finalize enabled median (p95) µs | Finalize disabled median (p95) µs | Median delta | Enabled pre-patch median (p95) µs |
| --- | ---: | ---: | ---: | ---: |
| Inline plaintext 4 KiB | 14,314 (16,032) | 8,384 (9,635) | **+5,931 µs** | 14,709 (17,068) |
| Inline plaintext 1 MiB | 20,351 (30,898) | 14,037 (16,520) | **+6,314 µs** | 20,378 (22,638) |
| Sidecar SSE-S3 4 KiB | 20,903 (38,869) | 9,398 (11,864) | **+11,505 µs** | 20,738 (33,286) |

**This is a material latency regression on the ordinary PUT path, reported plainly.** STO-01
finalization adds a second durable metadata write/fsync before acknowledgement: plaintext
objects rewrite the inline trailer and `sync_all`; compressed/encrypted sidecars write a staging
sidecar, rename it into place, and fsync the directory. Relative to the disabled control the
median cost is +5.9 ms (+71% over disabled, 41% of enabled PUT time) for 4 KiB inline, +6.3 ms
(+45%, 31% of enabled time) for 1 MiB inline, and +11.5 ms (+122%, 55% of enabled time) for the
4 KiB sidecar. The two enabled runs agree within ~0.4 ms on medians; p95 tails were noisy on the
shared host (outliers up to 135–148 ms in enabled-post). This is the correctness cost of the
STO-03 finalization ordering, not a harness artifact, and should be owned as a known cost (or
revisited only with an explicit durability-ordering decision). No production code remains
altered.

### 17.2 PERF-01 delimiter listing

A temporary SQLite file on `/var/tmp` (`synchronous_full=false`, four read connections) was
seeded directly through the test fixture with 100 and 1,000 distinct one-key prefixes
(`pNNNN/leaf`) plus one `zzz-tail` key per bucket. The real `S3Service` handled ListObjectsV2
requests (`max-keys=1000`, body drained) through a 64 MiB `CachedMetadataStore` and
`LocalBlobStore`; this read-only harness had no overlay, storage runtime, or network. Five
warmups then 60 samples per case:

| Case | Rows | Median µs | p95 µs | Min–max µs |
| --- | ---: | ---: | ---: | ---: |
| `delimiter=/` | 100 prefixes + tail | 394.7 | 433.7 | 355.2–497.8 |
| `delimiter=/` | 1,000 prefixes + tail | 2,744.0 | 3,085.4 | 2,629.6–3,871.5 |
| Flat (no delimiter) | 1,000 keys + tail | 3,576.8 | 4,113.6 | 3,487.0–4,682.2 |

Ten times the prefixes took ~6.95x the wall time, consistent with linear page work plus fixed
handler overhead; the delimiter page returned exactly 1,000 `CommonPrefixes`, no items, and
`truncated=true` (flat returned 1,000 items). The existing release unit test
`thousand_prefix_delimiter_page_is_one_linear_batch` passed and asserts one `fetch_rows` batch
call for 1,000 prefixes plus the lookahead tail, confirming the prior per-prefix re-query pattern
is gone. Limits: warm page cache, single client, no concurrent writers, and the harness omits
the production overlay drain barrier.

### 17.3 PERF-02 quota-presence caching

Metadata-only A/B of `CachedMetadataStore` around a real `SqliteMetadataStore` file
(`synchronous=FULL`, four read connections): 2,000 sequential pairs of `get_bucket_quota` +
`get_user_quota`, with cache budget 0 (disabled) versus 64 MiB (enabled):

| Cache | Pairs | Total µs | µs per pair | Hits | Misses |
| --- | ---: | ---: | ---: | ---: | ---: |
| Disabled (budget 0) | 2,000 | 47,823.8 | 23.91 | 0 | 4,000 |
| Enabled (64 MiB) | 2,000 | 311.4 | 0.16 | 4,000 | 0 |

The cache removes both blocking read-pool quota lookups per pair, cutting metadata-layer cost
from ~24 µs to ~0.16 µs per pair (~150x). A full ordinary 4 KiB PUT A/B on fresh real
SQLite + `LocalBlobStore` + overlay stores (10 warmup + 60 measured, overlay drained between
PUTs) showed cache-off median 15,423 µs (p95 20,260) and cache-on median 15,510 µs (p95 19,302);
the cached wrapper counted 900 hits / 0 misses over 60 PUTs (15 cached reads per PUT) versus
900 misses / 0 hits with caching off. Full-PUT wall time is dominated by the durable blob
stage/finalize fsync, so the ~24 µs quota-metadata saving is below host noise in that A/B; one
cache-on sample reached 322 ms on the shared host (median/p95 unaffected). Limits: single-node
file SQLite, no network, no concurrent writers.

### 17.4 Unmeasured audit candidates

- **M-1 (writer savepoint/PRAGMA/mutex overhead):** unmeasured; requires an isolated writer
  concurrency/ablation harness. No defect claim.
- **M-3 (DeleteObjects per-key amplification):** unmeasured; no bulk-delete workload was run.
- **M-4 (replication 16 MiB XML allocation/budget):** unmeasured; requires a replication
  sender/allocator workload and no network run was attempted.
- **M-5 (CompleteMultipart duplicate work):** unmeasured; no multipart completion workload was
  exercised.
- **M-6 (linear compressed-index open):** unmeasured here; documented accepted linear open cost
  remains an accepted limitation.

No broad benchmark, throughput, or soak coverage is claimed; these measurements cover only the
targeted changed paths above on one shared host.

## 18. Current-head Warp comparison vs RustFS 1.0.7 (2026-12-17)

A diagnostic pass after the audit-remediation close-out compared Cairn `0.1.0-dev+g31416a89`
(release binary from `31416a8`, SHA-256 `481c69fa…bd415`) against the latest RustFS release 1.0.7
(binary SHA-256 `8b131651…a102`, publisher zip `4cd2ee55…a201`) using Warp v1.8.2 RDMA
(`118c359e…b488`) through `conformance/rustfs_compare.py`. Both engines ran the strict harness
settings: Cairn `CAIRN_META_SYNCHRONOUS=full`, `CAIRN_META_SHARDS=1`,
`CAIRN_META_GROUP_COMMIT_LINGER_MICROS=0`; RustFS `RUSTFS_DURABILITY_MODE=strict`,
`RUSTFS_NEW_BUCKET_DURABILITY_MODE=strict`, `RUSTFS_DRIVE_SYNC_ENABLE=true` (the bucket-durability
readback was `strict` after every RustFS arm). Arms ran sequentially under
`flock /tmp/cairn-deep-perf.lock` on the shared 6-core i5-9400T / XFS NVMe host, 12-second requested
duration. Unrelated homelab services kept 1-minute load averages roughly 5–13 during the pass;
absolute rates are far below the 2026-11-08 session for both engines, so do not pool these
absolutes with §15.6. `put_4k` ran three interleaved pairs; the other nine rows are one interleaved
pair each in this spot check and are directional, not a statistical capacity claim. This head also
includes STO-01 post-publication metadata finalization (§17.1), adding one durable metadata step to
PUT before ACK.

| Workload | Cairn | RustFS 1.0.7 | Ratio (Cairn/RustFS) | Pairs |
|---|---:|---:|---|---:|
| PUT 4 KiB, c32 | 291.68 / 273.33 / 266.07 obj/s (median 273.33) | 234.77 / 243.31 / 192.30 obj/s (median 234.77) | 1.24 / 1.12 / 1.38 (mean **1.25×**) | 3 |
| PUT 1 MiB, c16 | 84.79 obj/s (84.79 MiB/s) | 69.00 obj/s (69.00 MiB/s) | **1.23×** | 1 |
| GET 4 KiB, c16 | 14,695.66 obj/s | 12,990.01 obj/s | **1.13×** | 1 |
| GET 1 MiB, c16 | 3,923.74 obj/s (3,923.74 MiB/s) | 1,673.13 obj/s (1,673.13 MiB/s) | **2.35×** | 1 |
| HEAD 4 KiB, c16 | 18,409.42 obj/s | 16,646.44 obj/s | **1.11×** | 1 |
| LIST 1,000 keys, c16 | 159,045.82 obj/s | 92,953.50 obj/s | **1.71×** | 1 |
| Mixed 1 MiB, c16 | 398.83 obj/s (238.91 MiB/s) | 186.56 obj/s (111.59 MiB/s) | **2.14×** | 1 |
| Multipart part GET, 5 MiB, c16 | 979.57 obj/s (4,897.83 MiB/s) | 285.59 obj/s (1,427.97 MiB/s) | **3.43×** | 1 |
| Multipart part upload (`PUTPART`), 5 MiB, 4×4 | 20.49 part-ops/s (102.47 MiB/s) | 18.31 part-ops/s (91.53 MiB/s) | **1.12×** | 1 |
| Bulk unversioned DELETE, 4 KiB, batch 100, c16 | 2,463.97 obj/s | 55.72 obj/s | **44.22×** | 1 |

Cairn was at or above RustFS on every row. The clear wins in this pass are GET 1 MiB, mixed,
multipart part GET, LIST, bulk DELETE and the three-pair PUT 4 KiB result; the 1 MiB PUT, 4 KiB
GET/HEAD and multipart upload rows are single-pair modest leads/noise-level differences and should
not be over-interpreted on a shared host. The bulk DELETE prefill (100,000 objects, excluded from
the scored window) took 410.9 s for Cairn and 599.7 s for RustFS; RustFS's strict batch requests
averaged 28.7 s and completed at 55.72 obj/s. That DELETE row is as-configured under the pinned
strict settings, not a new equal-durability proof; the specialized single-key and versioned DELETE
scripts and `multipart_complete.py` were not rerun in this quick pass. All arms completed with
`PASS`, zero operation errors, strict durability readback, and requested-size/limit checks.

Evidence: [`rustfs-1.0.7-put-4k`](performance-evidence/2026-12/rustfs-1.0.7-put-4k-2026-12-17.json),
[`put-1m`](performance-evidence/2026-12/rustfs-1.0.7-put-1m-2026-12-17.json),
[`get-4k`](performance-evidence/2026-12/rustfs-1.0.7-get-4k-2026-12-17.json),
[`get-1m`](performance-evidence/2026-12/rustfs-1.0.7-get-1m-2026-12-17.json),
[`head-4k`](performance-evidence/2026-12/rustfs-1.0.7-head-4k-2026-12-17.json),
[`list-4k`](performance-evidence/2026-12/rustfs-1.0.7-list-4k-2026-12-17.json),
[`mixed-1m`](performance-evidence/2026-12/rustfs-1.0.7-mixed-1m-2026-12-17.json),
[`multipart-5m`](performance-evidence/2026-12/rustfs-1.0.7-multipart-5m-2026-12-17.json),
[`multipart-put-5m`](performance-evidence/2026-12/rustfs-1.0.7-multipart-put-5m-2026-12-17.json)
and [`delete-4k`](performance-evidence/2026-12/rustfs-1.0.7-delete-4k-2026-12-17.json).

## 19. Paired Warp comparison vs RustFS 1.1.0

On 2026-12-28, Cairn had higher throughput in both pairs on all ten workloads. All 40 scored runs
completed with zero Warp-reported operation errors. The widest gap was batch DELETE
(10.59× and 14.19×); the narrowest was the first 1 MiB GET pair (1.12×).

| Workload | Cairn | RustFS 1.1.0 |
|---|---:|---:|
| PUT 4 KiB (upload) | 42.66 / 36.68 obj/s | 31.50 / 25.08 obj/s |
| PUT 1 MiB (upload) | 4.89 / 4.73 MiB/s | 3.43 / 3.33 MiB/s |
| GET 4 KiB (download) | 237.31 / 182.07 obj/s | 104.71 / 105.62 obj/s |
| GET 1 MiB (download) | 51.62 / 57.50 MiB/s | 46.09 / 26.25 MiB/s |
| HEAD 4 KiB (metadata) | 343.47 / 301.26 obj/s | 90.36 / 96.98 obj/s |
| LIST 1,000 keys | 1,930.23 / 2,047.27 keys/s | 1,058.69 / 1,151.15 keys/s |
| Mixed 1 MiB | 22.52 / 14.68 ops/s | 12.18 / 9.92 ops/s |
| Multipart GET (5 MiB parts) | 71.08 / 93.10 MiB/s | 34.32 / 38.26 MiB/s |
| Multipart PUT (5 MiB parts) | 5.56 / 5.47 MiB/s | 4.42 / 4.09 MiB/s |
| Batch DELETE 4 KiB | 200.18 / 236.58 obj/s | 18.90 / 16.67 obj/s |

Each cell shows pair 1 / pair 2. Per workload, Cairn ran first in pair 1 and RustFS first in pair 2.
Each server ran alone with fresh data and the same fixture and concurrency as its counterpart.
`obj/s` counts objects, `keys/s` counts LIST results, and `ops/s` counts mixed operations.

**Host and settings.** Google Compute Engine shared-core `e2-micro` in `us-west1`, x86-64 Debian
13, Linux `6.12.122+deb13-cloud-amd64`, 964 MiB observed RAM, 30 GiB ext4 Persistent Disk, and
HTTP over isolated loopback. The VM exposes two logical CPUs, with a fractional CPU allocation
and bursting. The benchmark cgroup capped the combined server, driver, and harness at
1.25 vCPU, 320 MiB RAM, and 128 MiB swap; the memory pressure threshold was 270 MiB. CPU throttling
and memory pressure were observed, with no OOM kills.

**Builds and driver.** Cairn `0.1.0-dev+g7566865b` was a Linux GNU release-mode build with
Rust 1.101.0 from the same source tree as merged `d67e7f3`. It used full metadata sync, one
shard, and zero group-commit linger. RustFS used the official
[1.1.0](https://github.com/rustfs/rustfs/releases/tag/1.1.0) Linux GNU x86-64 binary from
`6fcef9a7`, with process and bucket durability set to `strict` and drive sync enabled.
The harness confirmed the strict bucket setting before and after every scored RustFS run.
The driver was [Warp 1.8.2](https://github.com/minio/warp/releases/tag/v1.8.2), RDMA-capable
build over HTTP with a 64 MiB Go runtime memory target.

| Binary | SHA-256 |
|---|---|
| Cairn | `9f13a5ef460f8fbc7ad4a584965e1669e7f2618d36a2811f3b20e311274dc928` |
| RustFS | `591c3fbc2a98debaf71b2a6f23bd3b43cbc923a657549271ec9b1ec5a119a5fc` |
| Warp | `118c359e4bafa292a61712b22141d0283855f38686a96a4aa4b95f7a9e59b488` |

**Workload protocol.** The [paired harness](../conformance/rustfs_compare.py) requested
14-second load windows. It used eight workers for 4 KiB PUT, GET, and HEAD; two for multipart PUT
(two part workers per upload); and four for the remaining workloads. LIST enumerated a
1,000-object pool. Mixed used a 45% GET, 30% HEAD, 15% PUT, 10% DELETE mix. Both scored multipart
fixtures used 10 × 5 MiB parts. The initial 20-part GET fixture timed out on the RustFS arm and
was excluded; both engines reran with 10 parts and a 45-second harness control-request timeout.
For DELETE, prefill of 6,000 objects (batches of 100 during delete) took 123–125 s on Cairn and
135–157 s on RustFS. Prefill was untimed for the throughput calculation. Warp's scored DELETE
windows were 11–12 s for Cairn and 19–21 s for RustFS. The ten accepted cases took 46.9 minutes
including setup and teardown.

| Warp p99 request latency (ms) | Cairn | RustFS 1.1.0 |
|---|---:|---:|
| PUT 4 KiB | 725.3 / 744.7 | 703.7 / 1,993.3 |
| PUT 1 MiB | 1,319.2 / 1,356.4 | 1,944.8 / 2,002.9 |
| GET 4 KiB | 383.4 / 495.2 | 883.6 / 606.2 |
| GET 1 MiB | 483.3 / 428.0 | 643.6 / 1,030.1 |
| HEAD 4 KiB | 391.2 / 383.7 | 648.0 / 826.1 |
| LIST 1,000 keys | 1,080.1 / 1,023.4 | 1,867.5 / 1,423.6 |
| Multipart GET | 939.0 / 638.3 | 1,228.0 / 1,391.8 |
| Multipart PUT | 4,231.2 / 4,804.6 | 5,746.7 / 6,367.9 |
| Batch DELETE 4 KiB | 3,372.6 / 3,646.6 | 21,727.4 / 24,010.7 |

Warp did not report an aggregate p99 for mixed traffic. Peak sampled server RSS was 41.1 MiB
for Cairn and 194.8 MiB for RustFS; these are process samples, excluding filesystem cache.

**Limits.** These are as-configured results under shared-core VM and cgroup constraints. Reads
followed fixture upload, so they include filesystem cache effects. The comparison does not
establish production network or TLS throughput, sustained capacity, or equivalent power-loss
durability. In particular, batch DELETE compares the tested implementations and settings.

## 20. Pooled read screen and TLS qualification (2026-12-30)

This is a short engineering screen, not the ten-workload scoreboard. The control was `59d1fd4`
with default features. The development candidate enabled `fast-io,cairn-blob/io-uring`.
Both were x86-64 GNU release builds using Rust 1.99.1. Only GETs were scored. This is a
combined-path comparison; it cannot isolate the contribution of any single patch.

On the same shared-core `e2-micro` as §19, Linux `6.12.122+deb13-cloud-amd64`, a private
network namespace held the client, server and optional Caddy 2.11.4 proxy. The shared cgroup
limit was 90% of one CPU and 240 MiB memory. The host benchmark lock was held. Each arm
created a fresh bucket and one deterministic 1 MiB payload, warmed it with eight GETs and
then used one signed HTTP/1.1 connection for four seconds. The driver checked every payload
digest and reconciled client completions against S3 counters. Five pairs alternated order,
starting with the control. The recorded one-minute load ranged from 0.18 to 1.52.

| Case | Eligible candidate GETs served by sendfile | Throughput change | CPU seconds/GiB change |
|---|---:|---:|---:|
| Direct HTTP | 2,290 / 2,290 | +13.1% | −53.0% (server) |
| TLS 1.3 to Caddy, HTTP to Cairn | 216 / 216 | +6.8% | −30.6% (server + proxy) |

Changes are medians of the five candidate/control ratios. Direct throughput ratios were
1.071, 1.142, 1.119, 1.446 and 1.131. **The proxy result is inconclusive:** combined CPU
ratios were 0.834, 0.541, 2.047, 0.694 and 0.462. Short windows, CPU tick granularity,
client hashing and shared-core throttling limit attribution. No p99, saturation, cold-disk
or production-network claim is made.

In a separate direct TLS check, `REQUIRE_KTLS=1` verified full and single-range sendfile
bodies on one negotiated TLS 1.2 ChaCha20-Poly1305 connection. Kernel `TlsTxSw` and `TlsRxSw`
each increased by three (including the two probe endpoints); both device counters stayed at
zero. TLS 1.3 used rustls. The mixed plaintext fixture reached 10/10 eligible GETs including
two ranges, with six non-GET closes across two clients. This demonstrates software kTLS and
file-to-socket correctness, not hardware zero-copy or a native HTTPS performance gain.

[Per-arm results](performance-evidence/2026-12/pooled-reads-2026-12-30.jsonl).
SHA-256: control `8b29d4a94ba235926604f3d4e26e46f21ab533a597938401d15fd5b89996cfa6`,
candidate `392cfb69305ebd10266b6077f33389b5f79cffed95c4a7bf1662a2e96250b280`,
results `0384d5c41786b2303379116601de4f5a927f568e1d938c2b3d1a66d21796e1c3`.

### 20.1 Staging writer screen

On the same constrained VM, compare a `fast-io` build with blocking staging to the combined
candidate above. Both use the same connection policy. The control includes later unrelated
integration edits, so this is an exploratory comparison, not an isolated kernel-cost estimate.
The driver confirmed zero versus one open io_uring descriptor in the server after warm-up.
Each arm used a fresh bucket, one warm-up PUT, then unique signed 1 MiB PUTs followed by
untimed byte-verified reads of **every** object. Five alternating pairs per shape, 400 verified
objects in all. One-minute host load ranged from 0.14 to 2.64.

| Shape | Blocking / ring median MiB/s | Ring vs blocking, paired median |
|---|---:|---:|
| Serial, 8 objects per arm | 26.96 / 28.30 | +5.9% |
| 16 workers, 32 objects per arm | 32.82 / 29.63 | −12.0% |

Throughput ratios: serial 1.059, 0.980, 1.085, 1.050, 1.095; concurrent 0.880, 1.163,
0.928, 0.868, 0.781. Client median latency changed by −5.5% and +17.8%, respectively,
using the median of paired ratios. Samples are insufficient for p99. This fails the adoption
threshold; keep blocking staging the default. Do not extrapolate from the earlier NVMe
staging-only probes to end-to-end uploads on a fractional CPU and persistent disk.

[Per-arm results](performance-evidence/2026-12/ring-staging-2026-12-30.jsonl).
SHA-256: blocking `3aa794164881458a1d09679645371cd8d196aebeb9e4dd7c02f920fda127f6dc`,
results `1c4b98ce22511d78a2e5dacf46dc15e03a2180ad5414cef0f445ce43009ea8da`.

## 21. Fixed-rate HTTP and HTTPS reads

The [driver](../conformance/goal_reads.py) compared a default `59d1fd4` build with the
`6f430a3` transport build (`fast-io` only). Both used GNU Linux release optimization and the
same web assets. These builds isolate the I/O work before archive eviction. The driver ran
in a private network namespace on the §19 VM, cgroup limits 1.25 CPU, 280 MiB RAM, 240 MiB
memory high and 96 MiB swap. All seven paths first passed a five-second correctness screen;
six of those short arms had fewer than 20 CPU ticks, so none was used in the speed comparison.

After eight warmups per arm, schedule one verified 1 MiB GET every 125 ms over one TCP
connection for 30 seconds. Reverse arm order every other repetition. The comparison requires
both sides to complete every slot, stay within 2% of the target rate and record at least 20
total CPU ticks. The proxy case charges both Cairn and the separate Caddy 2.11.4 process.
The native TLS comparison pins the test client to TLS 1.2 ChaCha20-Poly1305 for all three
arms. It does not estimate default TLS 1.3 throughput.

| Compared with the corresponding portable arm | Matched repetitions | Median paired change in CPU seconds per verified GiB |
|---|---:|---:|
| Direct HTTP sendfile | 5/5 | −46.0% |
| Native software kTLS, streamed | 5/5 | +13.4% |
| Native software kTLS, sendfile | 5/5 | −14.4% |
| TLS 1.3 through Caddy, upstream sendfile | 4/5 | −17.9% |

All 37 arms together verified 19,512 responses, with no reported transfer errors or scored
reconnects. **The overall rate gate failed.** The fifth proxy repetition missed 71 control and
14 candidate slots. At 100 requests/s the separate 4 KiB guard completed 5,453 and 5,744
requests out of 10,000 scheduled on each side. These were missed deadlines, not wrong bytes.
Do not report p99 or a small-read win. The 1 MiB arms have 240 scheduled observations each,
also insufficient for p99. The four valid proxy ratios are descriptive, not a qualified win.

Keep the optional transport off by default. The native file-transfer result missed the
15% CPU gate; moving record encryption alone cost CPU. The direct result merits further
testing, but is insufficient without the small-request, mixed and tail-latency guards.
This is neither NIC offload nor an RDMA measurement.

[Per-arm evidence](performance-evidence/2026-12/matched-reads-2026-12-30.json), including the
four unmatched arms, executable digests, request counts, CPU, load and transfer counters.
Evidence SHA-256: `8e5d4da71d9bc08fd049b612f6ae9d009faab63b42dfd4d272ceaaf8c2b27066`.

### 21.1 Small GET latency guard on the development host

Use the same control and experimental binaries on the local six-CPU XFS host, one
connection and 10,000 scheduled 4 KiB GETs per arm. The host-wide benchmark lock was
held. This guard measures the streaming small-object path, not sendfile itself.

| Offered rate | Verified GETs, control / experimental | p99, control / experimental |
|---|---:|---:|
| [100/s](performance-evidence/2026-12/dev-small-guard-2026-12-30.json) | 9,998 / 10,000 | Unqualified: two missed control slots |
| [50/s](performance-evidence/2026-12/dev-guard-50rps-2026-12-30.json) | 10,000 / 10,000 | 6.632 / 3.980 ms |

At 50/s, median latency was 0.846 / 0.809 ms. CPU ticks were 394 / 363; sampled
one-minute load rose from 2.94 to 4.23. Both trials used the same preceding 1 MiB
500-GET screen on each arm. All returned bytes were verified. One qualified pair
on this host cannot repair the unmatched cloud result or establish capacity at 100/s.
The evidence file SHA-256 values in table order are
`3475326dca490dbd3a140de68ce06e68a9fd4ebeae94273127169cc893f423be` and
`94f123d3da34889e69f278b0c58a67c97304c99c1ed3997349a3c74dd4f783a6`.

## 22. Archive recovery and space

`python3 -B conformance/archive_restore.py --bin target/debug/cairn` on local XFS
used one synthetic 262,144-byte version, a private HTTPS fixture, a one-second
lifecycle interval and a debug executable with SHA-256
`3f81a53325e540a53598d7b914f304b74d7c83c8f1f78a0fbab9ee1774bf5c30`.
The file shrank from 263,057 to 1,216 bytes. Allocation reported by `st_blocks`
fell from 786,432 to 4,096 bytes. This includes filesystem preallocation and
does not measure free space across the node. Quota stayed at the logical size.
One replacement file coexists with the old inode during the exchange; a retained
reader can delay reclamation. For this restore the two file lengths total
264,273 bytes, excluding SQLite, filesystem overhead, backups and provider storage.

The fixture recreated the state after the file rename but before the Writer's
`Ready` commit. A corrupt retry kept GET denied even with a full local inode.
After validated replay, a shared reader lock prevented the next eviction. The
test observed the `Expired` claim in SQLite, killed the process with SIGKILL and
read the old bytes from the retained descriptor. A changed destination was
rejected. With the original destination and a rotated secret, the node reclaimed
the expired copy and a new restore took 1.13 s from POST to verified GET.
The fixture tests target binding, not provider authentication.

Across the whole fault drill, including deliberate failures, retransfers and
backup, the endpoint retained one version and saw two HEADs and 15 pinned GETs
with 3,670,015 bytes of response bodies. This is not a healthy-path cost estimate.
For planning, price PUT/HEAD/GET requests, retained version byte-months (including
orphans), retrieval and network egress per readback, restore and export, and local
staging and backup space separately. One pending version recovered; fleet backlog,
multi-object peak space and provider bills are still unknown.

The separate `archive_retries_interrupted_barriers_without_replacing_twice`
test interrupted both restore and eviction after file sync, rename, destination
directory sync and staging directory sync. All eight retries preserved exact
contents and avoided a second replacement after rename. With a 128 KiB payload
on XFS, allocation at the file-sync barrier was 135,168 bytes for the source and
4,096 for staging during eviction, reversed during restore. The measured
two-inode peak was 139,264 bytes, excluding directories and database files.

### 22.1 Linux build identities

These are unsigned compatibility builds of the pre-review candidate, not release assets.
Both default-feature `--release` builds and both `fast-io` debug builds were statically
linked with zero `NEEDED` entries. The ARM64 guest booted a Debian 6.1 ARM64 kernel;
user-mode emulation alone could not satisfy the `openat2` storage requirement.

| Linux musl | Features and profile | SHA-256 |
|---|---|---|
| x86-64 | Default, release | `2232b1f95518d309b81483f35bc5c1071b4261193ec72c267a88745cc8fd2ea6` |
| ARM64 | Default, release | `8da316ff9725f4e8693603dc6d40479933b9afeb28c915b8a6f43e2f29a07b17` |
| x86-64 | `fast-io`, debug | `ff3f915b2a943f04b6f133f151802c1b77aab8caba4fae1e8a7960b239ab031d` |
| ARM64 | `fast-io`, debug | `a38604dbc06a72aff6f345745227ca645aa904abe707167397e4a5caad2858f4` |

### 22.2 Retry backlog after process death

`python3 -B conformance/goal_archive_queue.py --bin /work/target/debug/cairn`
ran in the isolated Rust 1.101 guest against the `fast-io` debug build,
SHA-256 `e9c8d1df091c35d62c89e20242424a3c83d8b5c0b12944eeb7f81278dc83c2cf`.
The fixture archived 16 distinct 256 KiB objects with one pinned remote version each.
It verified 16 initial readbacks, deliberately returned 32 corrupt bodies, checked
all 16 local stubs and GET denials, then sent SIGKILL. All 16 requests were still
pending after restart. From clearing the fault to the last byte-verified S3 GET,
drain took 1.134 s with 16 more pinned remote reads. The trial transferred 16 MiB
of remote GET bodies for 4 MiB retained. The provider was loopback HTTPS and the
scan interval was one second. The result does not extrapolate to a remote outage.
The same drill on local XFS drained in 1.379 s with identical version and
readback counts using the executable identified in §22.

## 23. Local write qualification

**Reject default enablement.** `conformance/goal_writes.py --profile qualification
--pairs 5` compared two release-profile builds of `f010730` on XFS. Only the
candidate enabled `cairn-blob/io-uring`; neither enabled `fast-io`. Each arm
used fresh storage, one warm-up object, two runtime workers, one SQLite shard,
FULL metadata sync and zero group-commit linger. Ring descriptors were checked
before and after scoring. All 96 arms passed, with 20,160 scored objects and
4,907,335,680 bytes verified by subsequent GETs. No operation errors occurred.

Each row starts with a baseline/baseline control and then five alternating pairs.
Values are ratios: second/first for A/A, ring/blocking for all A/B columns.
Throughput above 1 is faster; cycle p50 above 1 is slower.

| PUT workload | A/A throughput | A/B throughput, all pairs | Median throughput | Median cycle p50 |
|---|---:|---|---:|---:|
| 4 KiB c1 | 1.143 | 1.005, 0.968, 1.055, 0.974, 0.893 | 0.974 | 0.992 |
| 4 KiB c16 | 0.921 | 0.894, 1.175, 0.873, 1.101, 1.063 | 1.063 | 1.011 |
| 1 MiB c1 | 1.750 | 0.630, 0.296, 0.961, 0.970, 1.008 | 0.961 | 1.031 |
| 1 MiB c16 | 1.122 | 1.623, 0.758, 1.143, 0.636, 1.207 | 1.143 | 1.039 |
| 8 MiB c1 | 1.240 | 1.044, 1.553, 1.078, 1.306, 1.299 | 1.299 | 0.787 |
| 8 MiB c16 | 0.930 | 0.630, 1.218, 0.752, 0.863, 1.122 | 0.863 | 0.827 |
| Multipart c1 | 0.705 | 0.637, 1.046, 1.273, 1.011, 0.823 | 1.011 | 0.987 |
| Multipart c16 | 0.701 | 0.831, 1.434, 0.881, 1.088, 0.990 | 0.990 | 1.010 |

Multipart used a 5 MiB part and a 1 MiB tail. Median paired p50 ratios for part
upload and completion respectively were 1.002 and 1.050 at c1, 0.751 and 1.136
at c16. The 1 MiB medians missed 1.20; 8 MiB concurrent throughput and multipart
completion latency also crossed the 10% regression limit. A/A varied substantially
on this shared six-CPU host (one-minute load at arm start 3.26–11.99, concurrent
builds). These measurements cannot attribute a speedup or slowdown to the ring.
The largest observed server high-water mark was 47,886,336 bytes. Only 36 of 40
pairs met the CPU resolution floor, and no arm had enough samples for p99.

[Per-arm counts, latencies, CPU, RSS, I/O and ratios](performance-evidence/2026-12/writes-full-2026-12-30.json)
SHA-256: `ca850ccbc8829eb72a9ead9e141cea74df4094a6420fbf3673aeb686336e907f`.

### 23.1 Small-write CPU cost

Recomputing CPU/GiB from each arm's process-clock delta and verified bytes
reveals a consistent cost that the variable wall times obscure. All ten
4 KiB comparison pairs used more process CPU on the ring path. Each arm
had at least 83 ticks at 100 Hz. A/A uses the second blocking run divided
by the first; the remaining columns use ring divided by blocking.

| 4 KiB PUT | A/A CPU | A/B CPU, chronological pairs | Paired median |
|---|---:|---|---:|
| c1 | 0.989 | 1.080, 1.056, 1.022, 1.072, 1.096 | 1.072 |
| c16 | 0.993 | 1.090, 1.058, 1.090, 1.067, 1.044 | 1.067 |

Median additional CPU per verified object was 117 µs at c1 and 88 µs
at c16. These are whole-arm estimates, not measured syscall durations.
The same comparison at 1 MiB gave ratios of 0.971 and 0.981. Investigate
fixed per-object staging handoffs before changing the buffer size.

## 24. Page-cache-cold GETs

`conformance/goal_cold.py` on the same development host compared `59d1fd4`
and `6f430a3` at c1. The first two single-inode runs stopped on residual
pages and are excluded. Rotating four 8 MiB objects allowed a bounded wait
outside each timed GET. Every timed request required zero resident bytes from
`fincore` after per-file eviction; 12 retries were needed. No global cache flush
was used. Device caches were uncontrolled.

All 384 timed GETs verified the full digest on a reused connection; all 160
experimental GETs used sendfile. The A/A median latency ratio was 1.125.
Experimental/control median latency ratios were 0.989, 1.002, 1.052, 0.983
and 0.997. The median difference (−0.3%) was smaller than control variation.
No cold-read gain or tail-latency claim. CPU ticks include the eviction waits.

[Samples, retries and excluded arms](performance-evidence/2026-12/cold-8m-2026-12-30.json)
SHA-256: `06485fdf84efe2f6ba652990b3693affcf21179c98f27b5f27a03a80afed4287`.

## 25. Cairn cd5fb13 vs RustFS 1.1.0

On 2026-12-30 (IST), the frozen **default-feature** Cairn candidate led in
both orders on all ten workloads. Warp reported zero errors across 27,234
requests in 40 runs. Every run passed a separate signed 4 KiB PUT/GET
readback. No operation reached 10,000 samples in one arm, so the evidence
includes p50 but no qualified p99. These results apply to this VM and these
builds. They do not measure the later archive fixes or prove a gain from
sendfile, kTLS, io_uring or RDMA.

The README and website use arithmetic means of the two unrounded scores per
engine. Below, each cell is **pair 1 / pair 2**. Pair 1 ran Cairn first;
pair 2 ran RustFS first. The smallest paired lead was 1.246× on multipart PUT.

| Workload | Cairn | RustFS 1.1.0 |
|---|---:|---:|
| PUT 4 KiB (obj/s) | 57.834 / 32.781 | 17.620 / 24.826 |
| PUT 1 MiB (MiB/s) | 4.251 / 4.619 | 3.101 / 3.599 |
| GET 4 KiB (obj/s) | 197.427 / 221.904 | 90.629 / 99.136 |
| GET 1 MiB (MiB/s) | 58.168 / 50.545 | 14.476 / 28.643 |
| HEAD 4 KiB (obj/s) | 273.973 / 249.644 | 127.275 / 106.086 |
| LIST 1,000 keys (keys/s) | 2,134.909 / 2,467.491 | 1,587.094 / 639.791 |
| Mixed 1 MiB (ops/s) | 19.497 / 21.624 | 13.777 / 10.487 |
| Multipart GET, 5 MiB parts (MiB/s) | 65.260 / 78.093 | 33.416 / 36.558 |
| Multipart PUT, 5 MiB parts (MiB/s) | 5.039 / 5.632 | 3.674 / 4.520 |
| Batch DELETE 4 KiB (obj/s) | 269.906 / 215.340 | 16.015 / 16.877 |

**Host.** The [same shared-core e2-micro](#19-paired-warp-comparison-vs-rustfs-110)
exposed two logical CPUs, 987,704 KiB RAM and ext4 with write-back caching.
Linux `6.12.122+deb13-cloud-amd64`. The locked, isolated loopback campaign took
47.86 minutes. The server and driver shared 1.25 CPU, 270 MiB memory high,
320 MiB memory max and 128 MiB swap. One-minute load samples ranged from
0.33 to 8.86. Both engines encountered throttling. Peak sampled server RSS was
41.72 MiB for Cairn and 195.18 MiB for RustFS, with no cgroup OOM kills.
Only 37 arms had two CPU samples wholly within the score window; this is not
an equal-CPU comparison.

**Driver and durability.** [goal_compare.py](../conformance/goal_compare.py)
used fresh per-arm volumes, warm fixtures, path-style SigV4 HTTP and Warp
1.8.2 with a 64 MiB Go memory target. Cairn used a Rust 1.99.1 GNU release
build, one SQLite shard, FULL metadata sync and zero group-commit linger.
RustFS used strict process and new-bucket defaults with drive sync enabled.
The harness confirmed explicit `strict` for the benchmark bucket before and
after each RustFS run. Cairn's settings were verified at launch; its ordinary
object ACK follows the file barrier with asynchronous index folding. Matching
these settings does not establish equivalent power-loss behavior.

Warp requested 14 seconds; trimmed windows were 11–15 seconds. DELETE used
the untrimmed interval from the first request start through the final response
on both engines (14.396–24.977 seconds). All four listings reconciled
6,000 prefilled keys against successful 100-key batches. An earlier campaign
stopped on a RustFS control timeout before scoring that arm. The unpaired
Cairn 4 KiB PUT result (31.485 obj/s) is excluded. The complete campaign used
a fresh root and a 45-second control timeout for both engines, outside scoring.

[Sanitized evidence](performance-evidence/2026-12/slate-comparison-2026-12-30.json)
includes run order, windows, counts, latency, CPU sampling coverage, memory,
throttling, driver and binary hashes. SHA-256:
`0fc1a69473c6f9077bddbb313b25efa26227de40b67cdc7020a9efc1a36a451e`.

## 26. Mixed connection and latency guard

**Reject the plaintext reconnect policy as a default.** The pooled GET-only
CPU result in §21 did not carry over to a client alternating reads and writes.
The baseline reused its warm connection. The experimental client needed 20,000
new connections per 10,000 cycles, matching the 20,000 server-reported closures
after PUT and HEAD. Both GET sizes exceeded the 5% p99 regression limit in
both run orders. The comparison measures the whole build, not an isolated
causal estimate of reconnect cost.

`conformance/goal_mixed.py` used one closed-loop HTTP/1.1 client on the local
development host. Each cycle overwrote a 4 KiB object with alternating bytes,
read it back, sent HEAD for a 1 MiB object and downloaded it. All requests
were signed. The driver checked lengths, digests and server request counts,
and identified 10,000 sendfile completions per experimental arm. Across two
1,000-cycle baseline controls and four 10,000-cycle scored arms, all 84,000
GETs verified. This stresses transitions between methods; it is separate
from the concurrent 45/30/15/10 Warp mix in §25.

| Metric | Pair 1: baseline / fast | Pair 2: baseline / fast |
|---|---:|---:|
| Throughput (ops/s) | 146.46 / 145.17 | 141.86 / 135.75 |
| Server CPU (s) | 33.88 / 30.93 | 33.02 / 31.17 |
| PUT 4 KiB p99 (ms) | 115.531 / 81.280 | 93.653 / 108.459 |
| GET 4 KiB p99 (ms) | 2.501 / 2.679 | 1.425 / 2.019 |
| HEAD p99 (ms) | 2.023 / 1.870 | 1.006 / 1.246 |
| GET 1 MiB p99 (ms) | 7.892 / 8.677 | 5.152 / 5.617 |

Pair 2 ran fast first. Baseline controls varied from 106.30 to 147.88 ops/s,
so do not infer a precise throughput delta. The measured GET p99 regressions
were +7.1% and +41.7% for 4 KiB, +9.9% and +9.0% for 1 MiB. No adoption
without a design that preserves pooling across mixed methods and passes the
latency guard without losing eligible GETs.

[Per-arm latency, CPU, memory and connection evidence](performance-evidence/2026-12/mixed-guard-2026-12-30.jsonl)
SHA-256: `b1f3a7fbebc86be30cc0f20a1fe1df123a37b1b8c001f28f96e8be3b8c98a444`.

## 27. Unchanged Cairn control

The RustFS lead in §25 does **not** establish a general improvement over
unchanged Cairn. On the same constrained host, the default-feature `cd5fb13`
candidate trailed `59d1fd4` in both run orders for 4 KiB PUT, multipart PUT
and batch DELETE. It led in both orders for HEAD and multipart GET. The other
five workloads reversed direction with run order. Do not infer a cause or
claim performance neutrality from these short, noisy runs.

`conformance/goal_control.py` reused §25's Warp binary, fresh volumes,
workloads, limits, durability, loopback transport and scoring. Both Cairn
executables were Rust 1.99.1 GNU release builds. Each row starts with two
unchanged runs (A/A), then unchanged followed by candidate (A/B), then
candidate followed by unchanged (B/A). A/A is second divided by first;
the other columns are always candidate divided by unchanged. The two means
exclude the A/A controls. Higher throughput is better.

| Workload | A/A | A/B | B/A | Unchanged mean | Candidate mean |
|---|---:|---:|---:|---:|---:|
| PUT 4 KiB (obj/s) | 0.458 | 0.667 | 0.811 | 37.793 | 27.786 |
| PUT 1 MiB (MiB/s) | 1.448 | 0.906 | 1.108 | 4.416 | 4.454 |
| GET 4 KiB (obj/s) | 0.943 | 0.930 | 2.274 | 172.102 | 227.308 |
| GET 1 MiB (MiB/s) | 0.942 | 0.874 | 1.116 | 62.341 | 61.788 |
| HEAD 4 KiB (obj/s) | 1.078 | 1.106 | 1.060 | 297.435 | 322.135 |
| LIST 1,000 keys (keys/s) | 1.498 | 0.925 | 1.063 | 2,348.555 | 2,322.687 |
| Mixed 1 MiB (ops/s) | 1.156 | 0.732 | 1.183 | 14.390 | 12.649 |
| Multipart GET (MiB/s) | 0.520 | 1.081 | 1.094 | 74.580 | 81.076 |
| Multipart PUT (MiB/s) | 1.131 | 0.971 | 0.981 | 5.957 | 5.815 |
| Batch DELETE (obj/s) | 1.072 | 0.955 | 0.584 | 286.074 | 216.654 |

All 60 arms passed their canaries and reported zero operation errors across
61,855 requests. Scored windows were 10.0–15.077 seconds. Every arm had
in-window CPU samples, none reached the per-operation p99 floor and there
were no cgroup OOM kills. One-minute load at arm start ranged from 0.54
to 8.19. Even the unchanged 4 KiB PUT controls ranged from 35.21 to 76.84
objects/s. The candidate means here are from **separate** paired runs;
they must not replace one side of the RustFS comparison.

For release qualification, isolate the small-write and delete paths on a
non-burstable host, establish repeatable A/A measurements first, and measure
Writer transactions, sync time and cleanup separately on the review revision.
Neither optional transport nor ring staging was enabled in this comparison.

[All control arms and identities](performance-evidence/2026-12/slate-control-2026-12-30.json)
SHA-256: `ba099a7f4a3d219f14e15d1ebaf140fa2bd46a17410277160c13ce0da7ca83da`.

## 28. Local small-write and delete control

To follow up §27, `conformance/goal_stability.py` used the same frozen default
builds on local XFS: unchanged `59d1fd4` and candidate `cd5fb13`. Archive was
unconfigured. The exclusive benchmark lock covered one unchanged pair and five
alternating comparison pairs. Each arm started a fresh single-shard FULL SQLite
store with two runtime threads and zero group-commit linger. It uploaded 2,000
distinct 4 KiB objects at c8, checked every body, then deleted all keys with 20
100-key requests at c4. All 24,000 PUTs, byte checks and per-key DELETE results
matched. Each final listing was empty. Metrics refresh waits were outside the
timers. No Writer samples were dropped; no arm met the per-operation p99 floor.

| Metric | PUT 4 KiB | Batch DELETE |
|---|---:|---:|
| A/A throughput ratio | 0.970 | 1.379 |
| Candidate / unchanged, chronological pairs | 0.960, 0.890, 0.964, 0.992, 0.969 | 1.319, 0.762, 0.947, 1.126, 0.810 |
| Median paired throughput ratio | 0.964 | 0.947 |
| Median paired request p50 ratio | 1.030 | 1.030 |
| Median paired server CPU ratio | 1.010 | 1.077 |
| Median paired Writer apply-time ratio | 1.053 | 1.039 |
| Median paired Writer commit-time ratio | 0.931 | 1.134 |

One-minute load at phase start ranged from 1.30 to 3.49 on six logical CPUs.
The slower PUT result was consistent in direction but small relative to run
variation. Apply time is for the aggregate Writer window including background
work. It does not explain the whole elapsed difference. Batch DELETE did not
reproduce a consistent loss. This is a diagnostic of the frozen builds,
not the performance of the subsequent archive fences.

The fixture creates fresh keys in an unversioned bucket. In `cd5fb13`,
[`upsert_version_inner`](https://github.com/Harsh-2002/Cairn/blob/cd5fb13f55dc26ac4d9c2c10719bc25fefe16eb9/crates/cairn-meta/src/apply.rs#L2710-L2797)
forgets a receipt only on named-version replacement; `demote_latest` updates
receipts only when an older current row was actually demoted. Neither condition
applies to these PUTs. The [delete savepoint](https://github.com/Harsh-2002/Cairn/blob/cd5fb13f55dc26ac4d9c2c10719bc25fefe16eb9/crates/cairn-meta/src/apply.rs#L2983-L3038)
skips receipt deletion for the null version, with no preceding version to promote.
The [Writer batch classifier](https://github.com/Harsh-2002/Cairn/blob/cd5fb13f55dc26ac4d9c2c10719bc25fefe16eb9/crates/cairn-meta/src/writer.rs#L562-L586)
checks for archive mutations even on ordinary batches. No stage sample isolates
that check. The results do not justify relaxing a durability barrier or attributing
the measured difference to archive SQL.

## 29. Archive backlog under foreground load

`conformance/goal_archive_pressure.py` ran against a local `fast-io` debug build
on XFS with a one-second scanner, one FULL SQLite shard and two runtime workers.
The loopback provider returned HTTP 503 during the outage, including after
accepting eight new PUTs. The server was killed with SIGKILL, restarted with
the fault still active, and then allowed to recover. These are process-crash
and request-count observations, not a provider bill or power-loss test.

- The initial 272 versions crossed the 256-entry scan page. Each pending version
  saw at least two attempts during the outage, including every entry on page two.
  The fixture saw 280 distinct retained versions and **exactly 280 PUTs**. No
  reservation was redirected or uploaded twice after a lost reply.
- Each of the outage and recovery phases completed 16 foreground PUTs, 16
  byte-verified GETs and 16 readiness checks. Eight of each were required
  while a provider request was deliberately held. After recovery, all 272
  restores were visible by 8.337 s and byte-verified by 9.808 s. The final
  312 local versions charged 36,831,512 logical bytes to both bucket and owner.
- Initial object allocation fell by 35,651,584 bytes, then returned to its
  original size after restore. Peak observed archive scratch was 135,168 bytes
  at 50 ms sampling. The largest process RSS high-water mark was 48,427,008
  bytes and the largest sampled open-FD count was 50.
- The provider saw 659 failed-phase GETs and 18 more after restart before
  recovery. These are real retry costs even when response bodies are empty.
  Do not project this fixed, short, local outage onto an unbounded production
  backlog.

[Counts, readbacks, accounting, resource samples and binary identity](performance-evidence/2026-12/archive-pressure-2026-12-30.json)
SHA-256: `c0cb85a0b828a50d05e29f26ebcbad501f3b0a6879c3c8fa29247e0146587bc0`.

## 30. Stalled transfers and kernel TLS

`conformance/kernel_tls_guest.sh` booted an offline Debian Linux 6.12.122 guest,
loaded the software TLS modules there and required positive offloads. In each
wave, four clients held 16 MiB downloads open with small receive windows. The
driver verified that none had completed, that readiness still responded and
that a fifth GET hit the two-second deadline waiting for a blob read slot. It
then reset all four sockets and verified recovery with a 4 KiB streamed range
and a 1 MiB file range on one connection. Setup PUTs ran before the short
deadline was enabled. Request admission and blob-read admission are distinct.

Before the socket check, `d7689bc7…` reported four successful kernel TLS sends
after the first four clients reset. The corrected `fast-io` debug executable
`e1c8a8c9928f86a717c8b7a6fdc21ce56dd61d5a840d4bd43a21e06df24e2bf0`
passed three waves in both modes: 24 reset sends reported as errors, six
expected `503 RequestTimeout` responses and 12 byte-verified recovery ranges.
The same boot passed certificate rotation, handshake interruption and AES
fallback. Kernel counters reported 25 software TX and 25 software RX sessions.
The test measures behavior under pressure, not emulated throughput.

## 31. Extended constant-load soak

`conformance/soak_features.sh` ran for 1,080.8 seconds with 14 workers in an
isolated two-CPU guest using tmpfs, the Rust 1.101 default-feature debug build
and the locked Python 3.13 SDK dependencies. This 18-minute run exceeded the
900-second STS lifetime and the multipart sweep interval. It is not a day-long
leak qualification or a storage durability benchmark.

| Check | Observed |
|---|---|
| Correctness | 103,436 operations, 142,135 HTTP requests, zero 5xx, no reported errors or byte mismatches |
| Availability | 1,045 successful health probes, worst 169 ms |
| Multipart | 2,325 completions with matching composite checksums, 774 aborts, 3,099 verified terminal cleanups, zero pending |
| Object Lock | All 11,169 protected delete attempts refused |
| Sessions | 53 usable sessions, all 53 tampered tokens refused, expired credential returned 403 |
| Lifecycle | 4,200 expirations observed and 1,051 control reads verified |
| Resource peaks | 170,416 KiB RSS, 265 open descriptors, 156 threads, 73,228,912 WAL bytes and 31,720,424 staging bytes |

All configured correctness and resource gates passed. **Keep memory growth
under observation:** mean RSS rose from 146,325 to 162,746 KiB (+11.2%,
+16,421 KiB). The gate requires both 10% growth and a 64 MiB increase.
This pass therefore does not establish a long-term plateau. The server used
1,436.6 CPU seconds for 22.47 GiB in the guest. Other builds and lab work
shared the host; these numbers are not a release throughput or price claim.

Binary SHA-256 `984149263234a7e221dc2c5337c702628a27090efeeeebf2dadb89b46d4b66cf`.
[Driver and resource report](performance-evidence/2026-12/mixed-soak-2026-12-30.json)
SHA-256 `de95a5f1c0bccfbef75eeb0a85d9cf8ab3fb773df7ee6cf7d1539f189ebb5abc`.

## 32. Mixed pooling after removing forced reconnects

The [same closed-loop sequence](#26-mixed-connection-and-latency-guard) now
retains the warmed socket in every arm. All 84,000 GETs across six arms matched
their expected bytes, including alternating overwrites. **The promotion guard
failed.** Hyper served all 20,000 eligible large candidate GETs through portable
streaming after the initial PUT. No scored candidate GET used sendfile. A
separate fresh GET-only pool passed 20/20 file transfers.

| Metric | Pair 1: unchanged / candidate | Pair 2: unchanged / candidate |
|---|---:|---:|
| Throughput (ops/s) | 141.76 / 155.93 | 145.54 / 150.64 |
| Server CPU (s) | 34.92 / 34.96 | 34.14 / 33.82 |
| New sockets after warm-up | 0 / 0 | 0 / 0 |
| PUT 4 KiB p99 (ms) | 121.846 / 56.183 | 86.808 / 75.572 |
| GET 4 KiB p99 (ms) | 3.215 / 2.886 | 1.706 / 1.625 |
| HEAD p99 (ms) | 2.583 / 2.297 | 1.163 / 1.260 |
| GET 1 MiB p99 (ms) | 11.436 / 11.017 | 5.972 / 5.857 |

The two unchanged 1,000-cycle control arms measured 155.75 and 161.34 ops/s.
Each scored arm completed 10,000 cycles and pair 2 reversed the order. Both
GET p99s decreased in both pairs, but pair 2 HEAD p99 increased 8.35% before
rounding. One-minute load at sample boundaries ranged from 1.79 to 6.49;
the initial control overlapped other validation. Do not interpret the throughput
change as a sendfile improvement. The zero handoff count **inside** each scored
arm reflects the permanent handoff **during warm-up**.

The local GNU release-profile executables were the §26 `59d1fd4` control and
the `527d17f` pooling candidate (SHA-256
`755fddda26b94437774095c9ef9f17b0e3df84d23107a9e27caf2ddc113abfc8`).
The latter reported a development version without a commit suffix; use the
executable hash for reproduction. This plaintext comparison does not qualify TLS.
[Retained six arms](performance-evidence/2026-12/mixed-pooling-2026-12-30.jsonl)
SHA-256 `7af4b47d35ab622f323fbb37488e5be7b2404e2df44b53cc0829a257fa63503c`.

## 33. Large HTTPS reads and fresh connections

The 8 MiB follow-up used the same frozen binaries as §32 and the same
Slate cgroup and private loopback protocol as §21. The driver used
`--object-mib 8 --rps 1 --seconds 30 --pairs 5 --suite native --suite proxy`.
Each arm transferred 240 MiB in its scored window, the same scheduled
payload rate as §21. Do not combine the two object sizes or treat the
different client request rates as interchangeable.

All 25 arms matched rate and CPU resolution. All 750 GETs returned the
correct 6,291,456,000 aggregate bytes, with zero request errors or scored
TCP opens. Server plus proxy CPU samples ranged from 59 to 80 ticks. The
initial one-minute load samples ranged from 0.04 to 0.82. Each experimental
arm's transfer counter reconciled with its client completions.

| 8 MiB case | Candidate / control CPU per verified GiB, pairs 1–5 | Median change |
|---|---|---:|
| Native kTLS streaming | 1.101, 1.087, 1.162, 1.111, 1.083 | +10.1% |
| Native kTLS file send | 0.884, 0.870, 0.971, 0.861, 0.861 | −13.0% |
| Caddy TLS termination + plaintext file send | 0.779, 0.779, 0.747, 0.766, 0.766 | −23.4% |

**The proxy cleared the CPU threshold on this shape.** This measures a
GET-first upstream pool, not a mixed connection after a non-GET handoff.
Native file sends still missed the 15% threshold. There were only 30
observations per arm, so this does not establish p99 or production capacity.
The binaries predate the later kTLS socket-error and negotiation changes.

[25 large-read arms](performance-evidence/2026-12/large-8m-2026-12-30.json)
SHA-256 `f44b4886d47903257ca4efe7d4463b0ef76ce6b373f8591fb6c84e1a2328041c`.

### 33.1 Fresh connections without ALPN

The separate client opened 800 new TLS connections for 800 signed 4 KiB
GETs. Two rustls controls preceded three alternating pairs. The 300 candidate
connections produced exactly 300 offloads and 300 streamed GETs. This was a
**no-ALPN diagnostic**: the older listener did not negotiate the offered
HTTP/1.1 protocol, so inspecting the first request can move part of handoff
cost into the first GET. The median of the three per-arm p50s was 2.410 /
2.379 ms for the client TLS handshake, 1.147 / 1.047 ms for the first GET
and 3.645 / 3.531 ms overall (rustls / kTLS). CPU was 22–25 ticks per
100 transactions. No p99 or isolated handshake CPU claim.

[Eight fresh-connection arms](performance-evidence/2026-12/handshakes-diagnostic-2026-12-30.json)
SHA-256 `efdc14e78b8fdcd3db56e2dd11100b53b8413a881ae3ff1e026e2e9cbf8b085c`.

### 33.2 Fresh connections with negotiated HTTP/1.1

Two optimized builds of `044c4ae` repeated the same connection test with
strict ALPN on Slate. Every arm negotiated HTTP/1.1, with a fresh connection
per signed 4 KiB GET. Eight arms completed 800 scored GETs and 64 warm-ups.
The candidate recorded 300 scored kernel handoffs and 300 streamed bodies
(324 of each including warm-ups), without a workload fallback or transfer
error. These objects are below the file-send threshold.

| Median of the three paired p50s, ms | rustls | kTLS |
|---|---:|---:|
| Client TLS handshake | 2.354 | 2.375 |
| First GET | 1.031 | 0.974 |
| TCP, TLS and first GET combined | 3.454 | 3.438 |

The paired arms consumed 67 and 73 server CPU ticks respectively, excluding
the two control arms. The timer covers connection establishment **and** the
request. At 100 requests per arm, this qualifies engagement and correct framing,
not a CPU gain or p99. Keep the earlier no-ALPN diagnostic separate.

[Negotiated connection observations and executable identities](performance-evidence/2026-12/handshakes-negotiated-2026-12-30.json)
SHA-256 `cbe2a53b210dc483ee344c5069bb89014abe0acb117147b74793a49248f07003`.

## 34. Anonymous memory follow-up

The same binary and 14-worker workload as §31 ran for 1,080.2 s in a fresh
guest. This time each workload sample reconciled total RSS with anonymous,
file-backed and shared memory. All 120,337 operations completed without
reported errors or mismatches, 165,280 requests produced zero 5xx, all 1,050
health probes succeeded and all 3,639 terminal multipart cleanups verified.
The session expiry and abandoned-upload checks passed.

| Mean KiB | Middle third | Last third |
|---|---:|---:|
| Total RSS | 156,211 | 177,342 |
| Anonymous | 123,347 | 145,096 |
| File-backed | 31,216 | 31,216 |
| Shared | 1,647 | 1,029 |

The configured gate passed, but total RSS rose 13.5% and anonymous RSS rose
17.6% (+21,749 KiB). File-backed memory was flat. Mean thread count stayed at
138 and open descriptors went from 68 to 67. This rules out growth in the
file-backed component as the explanation for this observation, not allocator
retention, application caches or a leak. The longer run measures six equal-count
workload windows and samples idle memory separately; idle cannot improve load gates.

[RSS component report](performance-evidence/2026-12/soak-rss-components-2026-12-30.json)
SHA-256 `b6a21080e67ebbec19d8f7369d1d7525776aef354471a8327bfbb30d4f160957`.

## 35. Staging cost attribution

`goal_writes.py --profile attribution --pairs 2` ran on XFS with the two
`f010730` binaries from §23, under the exclusive performance lock. The
driver verified 2,688 one-MiB objects, including both baseline controls.
Each arm had one warm-up, then 224 measured PUTs; the exporter waits were
outside the measured interval. Seven one-in-32 stage samples per arm were
reconciled after removing warm-up. No interrupted or dropped samples were
accepted. One-minute load at arm start ranged from 0.94 to 2.39.

| Stage, mean wall ms | c1 blocking / ring | c16 blocking / ring |
|---|---:|---:|
| Create staging file | 0.123 / 0.200 | 2.875 / 1.095 |
| Wait for body input | 0.085 / 0.077 | 0.863 / 1.123 |
| Hash | 5.888 / 5.544 | 5.639 / 5.588 |
| Body sink | 0.923 / 1.109 | 4.797 / 5.841 |
| Finalize | 8.975 / 14.982 | 105.403 / 77.137 |
| Directory sync | 4.295 / 3.903 | 24.201 / 28.946 |

Each cell averages the two A/B arms per backend, excluding A/A. These are
wall times, not additive CPU costs. The largest difference was in finalization
and its direction reversed under concurrency. The ring sink itself took longer
on average in both shapes. A/A throughput ratios were 1.122 and 0.929; ring
versus blocking was 1.018 and 0.986 at c1, 1.058 and 1.325 at c16.
Two pairs cannot replace the five-pair qualification. The frozen ring build
cannot separate its flush, handoff, sync and rename. Use the new
[substage timings](observability.md) before changing the write algorithm.

[Per-arm timing, CPU and memory](performance-evidence/2026-12/put-stages-2026-12-30.json)
SHA-256 `0e3b8752c9a1d20fe384000108587e64e2a5db33a6c9c14a42a497c3343c032a`.

## 36. Pooled native HTTPS after protocol negotiation

Repeat §21's 1 MiB native read load with the two `044c4ae` builds from §33.2,
`--suite native --require-http11-alpn --pairs 5 --rps 8 --seconds 30`.
All 15 arms matched the requested rate and CPU resolution floor on Slate.
One-minute load at arm start was 0.04–0.46. The 3,600 scored transfers had
zero errors and no scored TCP opens. All connections negotiated HTTP/1.1.
Warm-up accounted for 120 additional GETs and all ten kTLS handoffs. Both
candidate paths matched all 1,200 respective client completions to their
server counters.

| 1 MiB native path | CPU/GiB ratio to rustls by pair | Median difference |
|---|---|---:|
| kTLS streaming | 1.167, 1.097, 1.138, 1.117, 1.128 | +12.8% |
| kTLS file send | 0.889, 0.860, 0.883, 0.883, 0.840 | −11.7% |

The default release path remains preferable to kTLS streaming for this
workload. The file-send arm saved CPU in every pair, but missed the 15%
median target. With 240 observations per arm there is no p99 claim. This
is not an equal-CPU throughput test and does not qualify NIC offload.

[Per-arm measurements and negotiated protocol](performance-evidence/2026-12/native-negotiated-2026-12-30.json)
SHA-256 `8db014aa82e09e69683d599154b62f5d46541f4e0a0a055cc12a8bb9cfca5368`.

## 37. Forty-minute load and idle memory

The same Rust 1.101 default-feature debug executable as §31 ran for
2,400.7 s with 14 workers, followed by 120 s idle. The dedicated guest had
two virtual CPUs and 3 GiB RAM, with synthetic data on tmpfs. Load samples
stop before terminal cleanup and idle. This measures application behavior;
it does not test persistent media or the static musl release allocator.

**Correctness passed; memory stability is unresolved.** There were 250,765
operations, 344,172 HTTP requests, zero 5xx or reported byte mismatches,
2,331 successful health probes (worst 123 ms) and 7,523 verified multipart
cleanups with none left pending. All 27,038 protected deletes were refused.
Abandoned-upload cleanup and expired-session refusal passed.

| Six consecutive equal-count load windows | Anonymous KiB | File-backed KiB | Threads | Open FDs |
|---|---:|---:|---:|---:|
| 1 | 92,496 | 31,020 | 115 | 72 |
| 2 | 124,150 | 31,032 | 141 | 69 |
| 3 | 144,281 | 31,032 | 164 | 68 |
| 4 | 152,881 | 31,032 | 164 | 70 |
| 5 | 162,724 | 31,032 | 164 | 68 |
| 6 | 188,042 | 31,032 | 164 | 72 |

Mean anonymous RSS grew from 148,581 to 175,383 KiB between the middle and
last thirds (+18.0%). Total RSS grew by 27,063 KiB, below the existing
64 MiB absolute leak threshold. Anonymous memory kept growing for the last
four windows after the thread count stabilized. It dropped from 198,472 to
192,492 KiB during idle, while threads fell from 164 to 63. Only 5,980 KiB
of anonymous RSS returned in those two minutes. This does not distinguish
live heap growth from retained allocator pages or a bounded cache. Do not
call the existing threshold pass a plateau.

The driver counters also bound several sources of workload growth. At the
end of each of the three runs (§§31, 34 and 37), successful versioned writes
minus version deletions left 96 data versions, marker creation minus removal
left 16 markers, and locked versions minus bypass deletes left 64 versions.
In §37, session rows averaged 44 in both thirds. The driver observed expiry
for 10,206 of 10,212 expiring PUTs. These counts do not measure allocator
usage or prove that all server-side state was reclaimed.

[Six workload windows, idle samples and verification counts](performance-evidence/2026-12/soak-load-idle-2026-12-30.json)
SHA-256 `587c09b5b4f2b7962df13d4d3550bc592dc4ad03e14454812c22db3611a0bd28`.

## 38. SQLite page-cache control

Repeat §37 with the same executable, worker count, guest size, tmpfs and
idle interval, setting only `CAIRN_META_CACHE_BYTES_PER_CONN=4194304`.
The 2,400.8 s run verified 266,271 operations, 365,704 requests, 2,334
health probes and 8,028 terminal cleanups. No 5xx, reported operation errors
or byte mismatches occurred. Host activity varied, including virtual lab work
near the end; these runs do not establish a throughput difference.

| Mean KiB, middle → last third | Default 64 MiB per connection | 4 MiB per connection |
|---|---:|---:|
| Anonymous | 148,581 → 175,383 | 143,207 → 146,333 |
| File-backed | 31,032 → 31,032 | 31,076 → 31,076 |
| Shared | 1,044 → 1,305 | 22,945 → 37,578 |
| Total | 180,657 → 207,720 | 197,228 → 214,987 |
| Anonymous after 120 s idle | 192,492 | 141,912 |

The smaller cache reduced anonymous growth from 18.0% to 2.2%, but final-third
**total** RSS was 7,267 KiB higher. Shared pages accounted for 14,633 KiB
of the 17,759 KiB total increase within that run. A tmpfs-backed mapping may
appear as shared memory. A smaller anonymous component alone is insufficient
evidence to lower the default. Account for database growth and allocator
retention before selecting a cache budget.

[Cache control report](performance-evidence/2026-12/soak-cache-limit-2026-12-30.json)
SHA-256 `deb8fa6c7fec2550cf120f4961bc3f4a9965149932374ae0129943a9199a8da5`.

## 39. Two-node archive interoperability

[`goal_archive_peer.py`](../conformance/goal_archive_peer.py) ran twice with
`044c4ae`, once with the default release-profile binary on both ends and once
with the `fast-io` build on both ends. Each run used two distinct processes,
separate stores and a versioned destination over verified HTTPS. No external
S3 account or fault-emulating provider participated.

Both runs verified 262,144 bytes at transition. Local eviction replaced a
263,057-byte inline file with a 1,230-byte stub. The destination then accepted
a different, same-size generation at the same key. With that peer stopped,
the source restarted, continued serving cold metadata, left restore pending
and refused to publish a backup manifest. When the destination returned,
restore selected the original generation: the whole body and a 5,533-byte
range matched. Both remote versions remained. A cold backup taken while
online restored as `STANDARD` in a fresh store with the peer offline.

This establishes end-to-end compatibility with a real immediately readable
S3 target. The size difference is a logical file length, not a measurement
of physical blocks reclaimed. [Archive semantics](s3-api.md#195-transition-to-a-remote-cold-tier)
and [site-specific deployment checks](operations.md#experimental-archive-qualification)
remain distinct.

[Paired binary identities and per-run checks](performance-evidence/2026-12/archive-peer-2026-12-30.json)
SHA-256 `01249517be54e932bcb54c05a0ca93161b49f6ee0f49a8577154e1ee558deef5`.

## 40. Where the HTTPS CPU cost moved

The §36 binaries ran the same 1 MiB load on Slate with `--suite plain-stages
--suite native --require-http11-alpn --netns-accounting --pairs 5 --rps 8
--seconds 30`. The new plaintext streaming control uses the same experimental
dispatch as plaintext sendfile but raises the file-send floor above the payload.
Each suite reversed its order on even pairs. The first attempt failed to set up
the private namespace before any arm started. The corrected isolated invocation
matched all 30 arms: 7,200 verified GETs and 240 warm-ups, no scored TCP opens
or request errors. One-minute load at arm start ranged from 0.13 to 0.63.

| Path | User ticks | System ticks | Total ticks | Median paired CPU/GiB vs ordinary path |
|---|---:|---:|---:|---:|
| Plain HTTP, ordinary | 113 | 129 | 242 | Reference |
| Plain HTTP, fast stream | 83 | 151 | 234 | −2.1% |
| Plain HTTP, sendfile | 54 | 74 | 128 | −48.0% |
| Native HTTPS, rustls | 287 | 172 | 459 | Reference |
| Native HTTPS, kTLS stream | 96 | 427 | 523 | +14.3% |
| Native HTTPS, kTLS sendfile | 65 | 342 | 407 | −10.0% |

Ticks are process totals across five arms per path at 100 Hz; percentages
are medians of five pairwise ratios, not ratios of sums. At equal volume,
kTLS streaming saved 191 user ticks but added 255 system ticks versus
rustls. Sendfile saved 116 ticks versus kTLS streaming, almost the same as
the 106 ticks saved versus plaintext fast streaming. Relative to the matching
stream, the median savings were 22.1% on kTLS and 45.7% on plaintext. The
native adoption baseline is **rustls**, not the more expensive kTLS stream.

Each experimental path reconciled 1,200 successful responses. No disk-read
bytes were charged to the server. Process I/O counters are not wire-byte
counts; in particular, the streaming socket writes are not all reflected in
`wchar`. User/system accounting localizes the remaining cost to kernel work
but cannot identify a specific kernel function. The 240 requests per arm
do not support a p99 claim. The earlier §36 result remains separate.

**Next discriminator.** Subtracting the corresponding plaintext system ticks
leaves 276 ticks for streaming and 268 ticks for file sends across five arms.
Repeat at the same 240 MiB per arm with 30 × 8 MiB instead of 240 × 1 MiB.
A fixed per-GET cost predicts about 7 extra system ticks per arm, whereas
a cost proportional to bytes or full records predicts about 54. Include
unchanged rustls controls in the repeat; the earlier §33 builds differ.

[Per-arm CPU split, I/O deltas, path counters and rates](performance-evidence/2026-12/transport-attribution-2026-12-30.json)
SHA-256 `01a8efcda654f02bd4841b653ae7fa6f35739fbd52c31e75d5d2a64171176a2d`.

## 41. Database and heap attribution

The §37 binary ran again with the default page-cache budget. A diagnostic
thread in the disposable GNU/Linux guest sampled allocator counters every 30 s.
Five independent read-only observations used SQLite `dbstat` for B-tree
allocation and `/proc` for resident database mappings. All measurements used
synthetic data; only counts and sizes were retained. Concurrent host builds and
functional lab work preclude using this as a throughput comparison.

| Process age (s) | Activity rows | Activity and indexes (KiB) | All B-trees (KiB) | Resident main DB mapping (KiB) |
|---|---:|---:|---:|---:|
| 138.47 | 14,299 | 2,376 | 3,104 | 1,656 |
| 891.78 | 93,057 | 15,688 | 16,440 | 492 |
| 1,114.77 | 117,232 | 19,736 | 20,512 | 684 |
| 1,704.73 | 180,671 | 30,456 | 31,244 | 748 |
| 1,979.29 | 209,481 | 35,316 | 36,160 | 876 |

Keeping object counts bounded did **not** bound database size. The activity
table and its indexes accounted for 32,940 of the 33,056 KiB increase in B-tree
allocation (99.65%). In contrast, the main database mapping was less than
2 MiB resident at each observation. Storage allocated to a B-tree is not a
measurement of its heap-resident page cache.

The 2,400.4 s run completed 257,150 operations, 353,166 requests, 2,329
health probes and 7,770 terminal cleanups without reported errors, mismatches
or 5xx. The middle and final thirds averaged 145,067 and 168,621 KiB of
anonymous RSS (+16.2%) at the same mean thread count (145).

| Observation | Anonymous RSS (KiB) | glibc in-use arena bytes | Main DB file bytes |
|---|---:|---:|---:|
| Last allocator sample under load | 176,348 | 105,184,320 | 44,478,464 |
| After 120 s idle | 170,128 | 89,070,256 | 44,584,960 |
| Two seconds after one diagnostic trim | 126,352 | 89,073,552 | 44,584,960 |

The glibc 2.36 observer recorded `mallinfo2` in-process, then called
`malloc_trim(0)` **only after** the last idle measurement. Anonymous RSS
fell 43,776 KiB (42.75 MiB) while allocated arena bytes changed by only
3,296 bytes. This demonstrates substantial reclaimable allocator retention. It
does not attribute all growth to free pages: allocated arena space also
increased during load. The trim is a diagnostic intervention, not a server
change, and these numbers do not characterize the static musl build. Keep
the endurance hold until a disk-backed release run reaches steady state.

[Heap, database, load and idle observations](performance-evidence/2026-12/soak-heap-2026-12-30.json)
SHA-256 `b5b10e6d0b3640285a233a680d62831911a2c2bcfff23f60f9c1b4d0df6168d3`.

## 42. Fixed bytes versus fixed requests

Repeat §40 on the same `044c4ae` binaries with 30 signed 8 MiB GETs per
arm at 1/s. All 30 arms matched rate, 900 scored GETs verified, and there
were no missed slots, scored reconnects or request errors. One-minute load
at arm start was 0.05–0.85. The only disk-read charge was 128 KiB in the
second plaintext sendfile arm.

| Path | User ticks | System ticks | Median paired CPU/GiB vs ordinary path |
|---|---:|---:|---:|
| Plain HTTP, ordinary | 31 | 117 | Reference |
| Plain HTTP, fast stream | 31 | 104 | −6.9% |
| Plain HTTP, sendfile | 27 | 21 | Not scored: 9–10 ticks per arm |
| Native HTTPS, rustls | 238 | 105 | Reference |
| Native HTTPS, kTLS stream | 26 | 369 | +14.7% |
| Native HTTPS, kTLS sendfile | 16 | 292 | −10.1% |

At the same 240 MiB per arm, the mean extra system ticks for kTLS streaming
over plaintext streaming changed from 55.2 to 53.0 despite eight times fewer
requests. All ten streaming arms cleared the CPU floor. This supports the
bulk or per-record explanation, not a predominantly fixed cost per GET.
The corresponding raw sendfile differences were 53.6 and 54.2 ticks; the
latter is descriptive only because all five plaintext sendfile arms missed
the resolution floor. Both native comparisons cleared the floor in all five
pairs. These measurements do not identify a specific kernel function.

[All 30 arms including the low-resolution controls](performance-evidence/2026-12/transport-attribution-8m-2026-12-30.json)
SHA-256 `4d842a5583e1015893250441d7a7cf6ff4985235aae8be3b8e593172d659db62`.

## 43. Separating file sync from ring handoff

The §35 workload repeated on XFS with two optimized `01d4361` builds
(default and `cairn-blob/io-uring` only), under the exclusive host lock.
All 2,688 one-MiB uploads verified, with seven samples per stage in each
of 12 arms. Both builds now report the individual finalization phases.
One-minute load at arm start was 0.88–2.59. Each cell below is the mean
of the two comparison arms for that build; A/A is excluded.

| Wall ms | c1 blocking / ring | c16 blocking / ring |
|---|---:|---:|
| Inclusive finalization | 8.996 / 19.965 | 74.654 / 61.734 |
| Residual flush | 0.118 / 0.094 | 0.272 / 0.854 |
| Queue handoff | 0.036 / 0.041 | 0.028 / 0.030 |
| File sync | 8.703 / 19.590 | 73.590 / 59.988 |
| Rename | 0.030 / 0.033 | 0.570 / 0.040 |
| Directory sync (outside finalization) | 3.328 / 4.982 | 27.200 / 31.136 |

File sync accounted for 96.7–98.6% of the sampled finalization interval.
This measures wall time waiting for sync completion, including scheduling;
it is not a device latency or CPU measurement. Serial ring sync averaged
8.016 ms in pair one but 31.163 ms in pair two. The full serial throughput
ratios were much closer (0.988 and 0.980), demonstrating why seven timing
observations cannot stand in for an arm's 224 completed PUTs.

At c16 the ring won one pair (1.218) and lost the other (0.909); even
unchanged c16 runs gave an A/A ratio of 0.640 (c1: 1.112). Handoff time
alone is too small to explain this variance. Retain both durability barriers
and the [original rejection](#23-local-write-qualification). A different
batching design needs comparable storage and a repeatable control first.

[Per-arm finalization and transport evidence](performance-evidence/2026-12/put-finalize-2026-12-30.json)
SHA-256 `9a746f57ae75da3b900235c2f1b609b8d8b1fa13ca3bcff92ba995e150c5d8ad`.

## 44. Equal-CPU native read protocol

The alternative throughput criterion needs an independent run. Inverting the
fixed-rate CPU ratios is insufficient. Use the §40 pair with `goal_reads.py
--equal-cpu --suite native --pairs 5 --netns-accounting --require-http11-alpn`
and `--equal-cpu-client-cgroup "$CLIENT_LEAF" --equal-cpu-server-cgroup "$SERVER_LEAF"`.
Use prepared sibling cgroup-v2 leaves with disjoint physical CPUs, an
uncapped CPU hierarchy and memory accounting. The client leaf must already
contain only the driver, the server leaf must be empty, and the server
child must be able to move itself into it. The driver checks membership
and records CPU and memory counters at the start and after each window.
It does not provision the leaves or enforce host-wide CPU reservations.

Two rustls controls precede five triplets of rustls, kTLS stream and kTLS
sendfile, reversing the triplet on even pairs. Use a single warm socket,
1 MiB objects and the same byte and transport checks as §40.

Pace against the high-resolution server process clock at 10% of one CPU
for 60 seconds per arm. Reset pacing feedback at every 10 s boundary
without transferring unused budget to the next window. Score with the
original process ticks. Starting with schema 3, reject a GET crossing a
boundary or a tick bracket that does not lie wholly inside the budget.
The client launches at most 80 GETs/s and receives no timing credit for idle
windows. Require 60–60.6 s elapsed, six nonempty 10 s windows each within
5% of one CPU-second and overall utilization within 1% of target. Reject
any pair differing in utilization by more than 2% of target, an A/A throughput
ratio outside 0.95–1.05, or incomplete pairs. Retain every attempted arm.
Require at least 10% higher median paired verified MiB/s than rustls,
with the other [adoption gates](io-archive-goal.md#1-get-paths) still applicable.
This is process-CPU matching, not a kernel-enforced quota or a p99 test.

### 44.1 Slate result: no eligible comparison pairs

The §40 pair completed 17 arms and verified 10,421 one-MiB GETs with no
scored errors or new TCP connections. Both A/A arms met every CPU window,
delivering 27.15 and 26.42 MiB/s (ratio 0.973). All 15 comparison arms
missed at least one 10-second window. In total 54 of 90 comparison windows
missed and five arms also missed overall utilization. **No throughput ratio
qualifies.** A near-target whole-minute mean cannot repair a missed window.

Both controls reported zero throttling. All comparison arms recorded it
(820 throttled periods in aggregate) under the same shared client/server
unit limit of 125,000 µs per 100,000 µs. None recorded memory high, maximum
or OOM events. Client CPU per verified GET rose from 8.15 ms over the
controls to 27.64 ms over the comparison arms. This change affected more
than Cairn. The counters do not establish which host or guest scheduling
event initiated it, or how much throttling was charged to the server alone.
Repeat on stable capacity with client and server separately accounted before
using this alternative adoption criterion.

[Every attempted arm, six windows and unit deltas](performance-evidence/2026-12/equal-cpu-2026-12-30.json)
SHA-256 `db0ae52297cdeab4a85c331e2d77bd1026b9fdbb8a8d2ef38d23006eb50eebf2`.

### 44.2 Shared-core pacing diagnostic

The requested Slate replay retained the same `044c4ae` binaries, 17-arm
order, 60 s duration, signed 1 MiB bodies, verified HTTP/1.1 ALPN and private
loopback network. It used higher-resolution process time for pacing, reset
feedback at each window and measured CPU on both sides of each window
boundary. A GET crossing the boundary or a tick bracket outside the original
window budget disqualifies the window. Client and server process counters
are separate, but their shared unit is still capped at 1.25 CPUs. The two
guest-visible logical CPUs share one core. This is a shared-host diagnostic,
not an isolated-core qualification.

All 10,437 scored bodies verified: 5,661 rustls, 2,344 kTLS stream and
2,432 kTLS file sends. There were no scored request errors or TCP opens.
Both rustls controls met the budget (1,612 and 1,593 GETs). All 15 comparison
arms missed it: 45 of 90 comparison windows failed, six with a GET crossing
the boundary. The shared unit reported 753 throttled periods across the
comparison arms and none for the controls. As in §44.1 this does not
attribute throttling to either process. No comparison pair qualifies.

[All arms and process CPU boundaries](performance-evidence/2026-12/slate-pacing-2026-12-30.json)
SHA-256 `847e38b4a1094c5de4cfa2c2283af8a5b933f2dbc1e4b2896a92e58b74ae65b0`.

## 45. SQLite Writer classification control

**Rejected and reverted.** `81518c2` avoided a separate archive-receipt scan
in default FULL mode. Only the Writer source changed in the build inputs
relative to `01d4361`. The [§28 workload](#28-local-small-write-and-delete-control)
repeated on local XFS with both optimized default builds under the host lock:
12 arms, 24,000 verified 4 KiB objects and 240 checked 100-key deletes.
One-minute load ranged from 1.06 to 2.39 at PUT start and 1.80 to 3.14 at
DELETE start. The five comparison pairs alternated order after A/A.

| Candidate / control | PUT 4 KiB | Batch DELETE |
|---|---:|---:|
| A/A throughput | 0.993 | 0.937 |
| Throughput ratios, chronological | 0.966, 0.973, 1.026, 0.997, 0.980 | 1.101, 0.947, 0.759, 0.998, 1.011 |
| Median paired throughput | 0.980 | 0.998 |
| Median paired p50 | 1.034 | 0.983 |
| Median paired CPU | 0.997 | 1.053 |

PUT throughput fell in four of five pairs, with no convincing CPU saving.
Median process `write_bytes` per uploaded object was 53,537 vs 53,613 bytes
(13.07× vs 13.09× the payload). These counters include other server writes
and are neither per-file nor physical-device accounting. They show a high
common cost, not evidence that the new classifier caused the earlier §28
regression. Keep the original independent archive check and the new regression
covering mixed batches and the following cleanup-only transaction.

[All arms, CPU, I/O and Writer stages](performance-evidence/2026-12/writer-replay-2026-12-30.jsonl)
SHA-256 `bda485509d9106b6767c96fdc5b8028219547885629099c9e1856888ee939f18`.

## 46. Mixed HTTP/1.1 handback prototype

An isolated Linux `fast-io` prototype let Hyper serve a bodyless HEAD or
a bounded fixed-length PUT and return a confirmed HTTP/1.1 socket to the
file-send loop. Its control was optimized default `81518c2`; the draft used
the same Rust build inputs plus the finite-view changes on `10cd5a9`.
Both had the §45 classifier, subsequently reverted. The prototype patch
SHA-256 was `68456d92c15eafeb10c31fd82ccf4b0e799d9ece3aa796d212f17d22e8ef0fcb`.

The [§32 sequence](#32-mixed-pooling-after-removing-forced-reconnects) ran
under the exclusive lock on XFS. Each of two 10,000-cycle experimental arms
verified exactly 10,000 HEAD handbacks, 10,000 PUT handbacks, 10,000 small
streamed reads and 10,000 large file sends, with no new sockets or forced
closes. All 84,000 GETs across six arms verified. A/A control throughput
was 173.68 and 189.14 ops/s. One-minute load ranged from 1.19 to 2.61 at
arm boundaries.

| Metric | Pair 1 control / draft | Pair 2 control / draft |
|---|---:|---:|
| Throughput (ops/s) | 159.38 / 139.80 | 143.72 / 142.19 |
| Server CPU (s) | 33.46 / 29.43 | 33.75 / 29.44 |
| PUT 4 KiB p50 (ms) | 16.971 / 17.214 | 17.337 / 17.464 |
| PUT 4 KiB p99 (ms) | 61.562 / 100.846 | 94.190 / 87.689 |
| GET 4 KiB p99 (ms) | 1.909 / 1.399 | 1.967 / 1.762 |
| HEAD p99 (ms) | 1.355 / 1.129 | 1.300 / 1.299 |
| GET 1 MiB p99 (ms) | 6.116 / 4.860 | 5.847 / 5.688 |

**Engagement recovered; latency qualification failed.** Both experimental
arms used about 12% less server CPU, but PUT p99 increased 63.8% in the
first pair and decreased 6.9% in the second. The direction reversal does
not cancel the failure. Even the unchanged control varied from 61.562 to
94.190 ms. The two run orders do not isolate a causal contribution from the
HTTP adapter versus durable writes.

[All six arms and direct handback counts](performance-evidence/2026-12/mixed-finite-2026-12-30.jsonl)
SHA-256 `5eb57ef69a954a48cd3f2d92666c51b1d046bd1af81cf058a32a8cb01a77f6ce`.

### 46.1 Storage isolation control

Repeat the same binaries, client, operation counts, run orders and thresholds
with the synthetic data root on tmpfs. This removes persistent media from
the experiment; it cannot qualify storage durability or replace the XFS result.
Another 84,000 GETs verified, with all 20,000 eligible sends, 20,000 HEAD
and 20,000 PUT handbacks in the experimental arms and no reconnects.
One-minute load at arm boundaries ranged from 1.39 to 4.06.

| Metric | Pair 1 control / draft | Pair 2 control / draft |
|---|---:|---:|
| Throughput (ops/s) | 658.61 / 671.08 | 680.55 / 677.89 |
| Server CPU (s) | 26.74 / 22.27 | 26.54 / 22.20 |
| PUT 4 KiB p99 (ms) | 4.264 / 4.192 | 3.108 / 3.522 |
| GET 4 KiB p99 (ms) | 1.577 / 1.428 | 1.093 / 1.228 |
| HEAD p99 (ms) | 1.188 / 1.225 | 0.916 / 1.065 |
| GET 1 MiB p99 (ms) | 5.745 / 5.387 | 4.834 / 4.782 |

PUT p99 was much lower without persistent media, but the second pair still
failed for PUT (+13.3%), small GET (+12.3%) and HEAD (+16.4%). The median
of individual requests followed a more consistent pattern across both
filesystems: HEAD was 2.2–4.2% slower and small GET was 3.0–9.2% faster.
This separates the magnitude of the disk delay from the remaining short
request variability. It does not establish that the adapter caused every
tail change. Keep the finite-view draft out of the server. A follow-up needs
short interleaved blocks and full-sized A/A tails to measure scheduling
variance separately from the per-request dispatcher cost.

[All six memory-backed arms](performance-evidence/2026-12/mixed-tmpfs-2026-12-30.jsonl)
SHA-256 `2a0b8ac54efa9c17baba915057a4165f8c9a36476b9d038af1416d32eb195bf4`.

### 46.2 Short interleaved blocks

To reduce drift between whole arms, two fresh instances stayed up per pair
on tmpfs. The same closed-loop sequence alternated between them in 100
blocks of 100 cycles per instance. Only one instance received client traffic
at a time. The first instance changed every block; the comparison pairs
also reversed which instance ran the draft. Each arm contributed 10,000
observations per operation, including both identical-build controls. The
process CPU observations include peer-idle time and are not single-arm CPU
scores. One-minute load at arm boundaries was 2.36–2.93.

| Request p99 (ms) | A/A first / second | Pair 1 control / draft | Pair 2 control / draft |
|---|---:|---:|---:|
| PUT 4 KiB | 3.448 / 2.951 | 3.679 / 3.471 | 3.419 / 3.660 |
| GET 4 KiB | 1.213 / 1.201 | 1.405 / 1.198 | 1.320 / 1.351 |
| HEAD | 0.944 / 0.946 | 1.061 / 1.030 | 1.052 / 1.047 |
| GET 1 MiB | 5.090 / 4.957 | 5.283 / 4.880 | 5.186 / 4.922 |

All 120,000 reads verified, with 20,000 eligible file sends in the draft,
all expected handbacks and no reconnects. Pair 2 PUT p99 still exceeded
the guard (+7.04%). The same metric moved −14.43% even across identical
controls. This is insufficiently repeatable to attribute the regression
to the implementation, and insufficient to approve it. No control
adjustment or averaging was applied to the 5% limit.

[Full-sized control and comparison arms](performance-evidence/2026-12/mixed-blocks-2026-12-30.jsonl)
SHA-256 `a7c50b6ba153fd2cb61075f6558c9f7c6c31123abdf48ab7effc803d78ebbf18`.

## 47. Disk-backed mixed workload

### 47.1 Fixture verification

The first host-built GNU executable required glibc 2.38 and failed before
bootstrap in the Debian 12 guest. The pilot instead used the same GNU debug
binary as §37, SHA-256 `984149263234a7e221dc2c5337c702628a27090efeeeebf2dadb89b46d4b66cf`.
The workload came from `d3a0419`. The disposable two-vCPU, 3 GiB guest used
a 6 GiB ext4 filesystem on a loop device backed by the guest's virtio disk.
The launcher checked the filesystem type, backing file and matching UUIDs.
Six load observations recorded process writes, both block devices, database
size, activity allocation and mapped RSS. No trim ran in this test.

The 181.0 s pilot completed **5,600 operations and 8,080 HTTP requests**.
There were zero 5xx, reported errors or byte mismatches. All 176 terminal
cleanups verified; the sweeper passed and 180 health probes succeeded
(worst 40 ms). The guest disk reported 5,150,544 sectors written and
22,035 flushes between the outer sync points. Both devices recorded writes
between every pair of samples. These counters include filesystem overhead
and other guest work. They establish guest disk activity, not physical
power-loss safety.

Middle-to-last-third anonymous RSS increased from 64,399 to 76,164 KiB
(+18.3%). It measured 76,904 KiB after 120 s idle. The pilot did not run
long enough for session expiry, a steady-state verdict or a release claim.

[Pilot observations](performance-evidence/2026-12/disk-pilot-2026-12-30.json)
SHA-256 `5dcc3694aaf2ce09949ae2288de2212d440a207c98c3319d2c36c8ab9132359e`.

### 47.2 Mixed PUT sync overlap

A separate disposable guest used the default-feature `d3a0419` x86-64
Linux musl binary (Rust 1.101.0, Zig 0.16.0, cargo-zigbuild 0.23.0, release
profile, no ELF `NEEDED` entries). SHA-256:
`ac9491c2177d1cb87c9170dc070385adc4dbda9dd5ca8350189e57d6a9ef736d`.
After 20 warm-up cycles the §26 client alternated 4 KiB overwrites and
readbacks, HEAD and a 1 MiB GET on a single socket. All 1,024 measured
cycles completed and all 2,048 measured bodies verified. Storage used a
2 GiB ext4 loop filesystem on a virtual disk.

The diagnostic traced only `fsync` and `fdatasync` for this Cairn process
and its threads. For each PUT, clip the syscall wall intervals to the
client interval and take their union. Count overlapping calls once, even
across worker threads. Class-specific times may overlap and are not additive.
The `namespace` category here includes **both** directory and object-file
`fsync` outside the root and SQLite files. In particular, the committed
inline trailer requires its own barrier (see §17.1).

| Population | Mean client PUT | Mean outside observed sync intervals | Covered wall time |
|---|---:|---:|---:|
| All 1,024 | 112.72 ms | 2.97 ms | 97.36% |
| Central 512 by duration | 106.47 ms | 3.00 ms | 97.18% |
| Slowest 52 | 195.36 ms | 3.86 ms | 98.03% |

Every PUT overlapped one data-root `fsync` and one staged-file `fdatasync`.
There were 2,244 additional non-SQLite syncs and 16 SQLite syncs within
the measured PUT intervals. Of the 82.64 ms difference between the slowest
52 and overall means, only 0.88 ms lay outside observed sync intervals.
This is temporal overlap, **not** a claim that every syscall blocked that
request: previous-version cleanup and checkpoint work can run concurrently.
Tracing and the virtual filesystem also affect absolute times. This run
does not qualify p99 or substitute for the XFS comparison.

[Per-request intervals and numeric summary](performance-evidence/2026-12/sync-overlap-2026-12-30.json)
SHA-256 `4e9e0b2d8483a403937c78e5425b28d167dc7b7f2485d624b68a6373a67d14ec`.

### 47.3 Static release profile on ext4

The static `d3a0419` binary from §47.2 ran for 2,400.9 s followed by 120 s
idle, with the default cache budget, 14 workers and the §47.1 guest layout.
There was no syscall tracer or allocator intervention. The harness recorded
2,223 load samples. **Correctness passed; memory acceptance remains open.**

- 70,644 operations and 100,050 requests, zero 5xx, errors or reported byte
  mismatches. All 2,162 terminal cleanups verified, none pending. The sweeper
  and session-expiry checks passed. All 6,869 protected deletes were refused.
- 2,393 successful health probes, worst 25 ms. Guest disk counters advanced
  throughout: 62,154,016 sectors written and 244,009 flushes between the
  outer sync points. These are guest-level counters, not device durability proof.

| Load window | Anonymous KiB | File-backed KiB | Mean threads | Main DB logical KiB at midpoint |
|---|---:|---:|---:|---:|
| 1 | 38,249 | 15,954 | 92 | 1,836 |
| 2 | 52,740 | 15,566 | 97 | 3,696 |
| 3 | 67,089 | 14,814 | 98 | 5,896 |
| 4 | 79,975 | 14,946 | 100 | 7,828 |
| 5 | 84,531 | 14,994 | 100 | 9,436 |
| 6 | 90,343 | 14,764 | 100 | 11,364 |

Anonymous RSS rose from 73,541 to 87,441 KiB between the middle and final
thirds (+18.9%). Total RSS rose by 13,899 KiB, below the harness's 64 MiB
absolute threshold. Over the idle interval anonymous RSS fell only 992 KiB
(90,672 → 89,680) as threads fell from 100 to 64. Activity and its indexes
accounted for 9,432 of the 9,508 KiB increase in B-tree allocation (99.2%).
The measured main database mapping never exceeded 2,764 KiB.

The growth recurs without glibc or tmpfs. Neither one alone explains it.
This run changed build profile, allocator and filesystem relative to §37,
so differences in magnitude cannot be attributed to any one factor. Keep
the disk-backed 24-hour and 72-hour requirements separate.

[Disk counters, load windows, lifecycle and idle evidence](performance-evidence/2026-12/disk-release-2026-12-30.json)
SHA-256 `c58217f650b9ee15de9b08c2746269bea78a9d717a17e9989d884fcbdc138616`.

### 47.4 Separating object and directory syncs

Use the same §47.2 musl binary and ext4 setup but distinguish `fsync` on
the bucket descriptor from `fsync` on the final object. Each four-cycle
block wrote a fresh key, overwrote one hot key twice with different bytes,
then wrote another fresh key. Key lengths were equal. After 20 warm-ups,
1,024 measured PUTs and 2,048 measured GETs verified on one connection.
Each row below is a mean over 512 PUTs, in milliseconds. Syscall times
are clipped to the request window and may overlap across threads.

| Observation | Fresh key | Overwrite |
|---|---:|---:|
| Client PUT | 150.81 | 149.03 |
| Data-root directory sync | 33.54 | 33.30 |
| Staged-file data sync | 36.39 | 35.49 |
| Final object sync | 34.56 | 34.85 |
| All bucket-directory syncs | 45.11 | 41.18 |
| SQLite syncs | 1.04 | 0.67 |
| Outside all observed sync calls | 11.02 | 10.94 |

Every request overlapped exactly one root sync, one staged-file sync, one
final object sync and at least one bucket sync. The final object sync is
consistent with the required committed inline metadata write in §17.1.
There were 1,303 bucket syncs in total. Requests overlapping one, two
or three bucket syncs numbered 825, 119 and 80 respectively, averaging
142.70, 169.16 and 195.74 ms. Extra syncs also occurred during fresh PUTs:
110 of 512 fresh intervals versus 89 of 512 overwrite intervals.

The shared directory prevents assigning these extra calls to individual
requests. Supersession [enqueues cleanup](../crates/cairn-meta/src/storage.rs)
for the old data and possible sidecar; the [background loop](../crates/cairn-server/src/background.rs)
can sync their absence while a later PUT is running. Separate directories
are needed to test that explanation. Do not infer a removable barrier
from these timings. This diagnostic is under the p99 sample floor.

[Ordered per-request sync intervals and counts](performance-evidence/2026-12/sync-split-2026-12-30.json)
SHA-256 `0786dac5b0cbaedffa07ece7ee01a3268daf1a47a5246dff7716e894a4ec4c78`.

### 47.5 Smaller page cache on the static build

The §47.3 binary and ext4 guest layout ran again with only
`CAIRN_META_CACHE_BYTES_PER_CONN=4194304` changed in the server configuration.
Over 2,401.0 seconds, 80,143 operations and 112,825 requests completed with
zero reported errors, mismatches or 5xx. All 2,479 terminal cleanups verified,
both expiry checks passed and 2,397 health probes succeeded (worst 28 ms).
The guest recorded 275,617 flushes. This is a memory control; the two runs
completed different amounts of work and do not establish a throughput gain.

| KiB | Default 64 MiB per connection | 4 MiB per connection |
|---|---:|---:|
| Middle-third anonymous RSS | 73,541 | 53,150 |
| Final-third anonymous RSS | 87,441 | 79,351 |
| Change in anonymous RSS | +13,900 (+18.9%) | +26,201 (+49.3%) |
| Final-third total RSS | 102,320 | 96,939 |
| Peak sampled RSS | 108,296 | 110,868 |
| Anonymous RSS after idle | 89,680 | 80,528 |
| File-backed RSS after idle | 16,404 | 27,528 |
| Total RSS after idle | 106,084 | 108,056 |

The smaller cache began lower, but anonymous RSS rose in every window.
The lower late anonymous RSS did not translate into a lower peak or idle
total. Mean thread count held at 113 from the second window onward.
Between the middle and final pairs of database observations, activity
and index allocation grew by 4,352 KiB versus 26,201 KiB of anonymous RSS.
At the default budget the corresponding deltas were 3,512 and 13,900 KiB.
The database snapshots are near the window midpoints and measure allocation,
not live cache bytes. These results do not establish a leak or justify a
smaller default. Measure live page-cache allocations by connection before
assigning the remaining memory to SQLite.

[Smaller-cache disk observations](performance-evidence/2026-12/disk-limited-2026-12-30.json)
SHA-256 `50815445b3d4e3d99e467e78be77af6245bac5ba1a06b346f049a7c72bd83bd7`.

### 47.6 Separate bucket directories

Repeat §47.4 with the same static executable and sequence, placing fresh
keys in one bucket and the repeatedly replaced key in another. Each bucket
also held its own fixed 1 MiB read target. Both used the same socket and
filesystem. Alongside sync calls, trace successful `unlinkat` calls on
the two bucket directories. Retain only aggregate counts and numeric
per-request observations. The 1,024 measured PUTs and 2,048 GETs verified.

| Foreground PUT | Intervals | Fresh directory syncs | Overwrite directory syncs | Mean PUT ms |
|---|---:|---:|---:|---:|
| Fresh | 512 | 512 | 106 | 124.77 |
| Overwrite | 512 | 0 | 625 | 125.71 |

Every fresh PUT overlapped exactly one sync of its own directory.
**All 219 additional directory syncs belonged to the overwrite bucket.**
The trace observed 521 successful object unlinks, all in that bucket,
including warm-up. Of 79 fresh PUTs overlapping an overwrite-directory
sync, 61 overlapped a successful unlink too. Of the other 433 fresh PUTs,
only one overlapped such an unlink. Mean fresh PUT time was 148.79 ms
with the extra sync versus 120.38 ms without it.

This locates the extra work in the bucket holding superseded versions.
It also shows why an extra sync within a PUT interval need not belong to
that PUT. Longer intervals have more opportunity to overlap cleanup, so
the 28.41 ms difference is **not** a predicted saving. A cleanup batching
experiment must verify exact claim ownership, failed-sync retry and
reclamation before measuring its effect on foreground latency.

[Directory-specific intervals and observed unlink counts](performance-evidence/2026-12/bucket-isolation-2026-12-30.json)
SHA-256 `8db264b2f50c87be16f0ee872deee847ec38aa3ec2e967fae4f2929a147cb2c8`.

## 48. Real peer restore size and eligibility

Four independent two-node fixtures used the §47.2 static musl binary on
local XFS, a versioned HTTPS destination and one-second lifecycle scans.
For each eligible size, a newer decoy became current after the remote
readback. The original pinned generation was restored exactly. There was
one verified archive copy, one eviction and one restore per size. Logical
bucket and owner charges remained at the payload size throughout.

| Payload | Allocated bytes: original → stub → restored | POST to first verified 1 KiB / whole digest |
|---|---:|---:|
| 4 KiB | 8,192 → 4,096 → 8,192 | 1,035.8 / 1,038.0 ms |
| 1 MiB | 3,145,728 → 4,096 → 1,052,672 | 1,037.1 / 1,043.1 ms |
| 16 MiB | 17,305,600 → 4,096 → 16,781,312 | 1,045.4 / 1,110.0 ms |

The boundary fixture left a 16 MiB + 1 byte object byte-exact and local
while a 4 KiB control under the same rule transitioned. Only one version
reached that destination. The measurements use `st_blocks × 512`, including
preallocated space. The 1 MiB case is why an allocation difference must not
be treated as the size of an archived payload. Each time is one end-to-end
loopback observation including queueing, polling and verification; none is
a provider SLA or tail percentile.

[Per-size file, version, quota and timing checks](performance-evidence/2026-12/archive-sizes-2026-12-30.json)
SHA-256 `422d719a313c5f8062fc4c9aa30bb0dae36e25c8de9a6445342a147a3fbff300`.

## 49. Metadata finalization CPU control

**Rejected before the disk trial.** The isolated draft reused a validated
immutable write plan and encoded the committed record once. It preserved
the existing anchored opens, job and lease boundaries, file sync, rename,
directory sync and committed-trailer sync. The canonical-byte regression
passed in both blocking and ring-enabled integration suites. The measured
pair used default blocking staging in **both** builds. Source: `6a42db8`
and experimental patch SHA-256
`74120c049654663c8b08bbaea3f456c626f9d694e24e55c14d8a33f6273bad9c`.

To isolate software overhead, each arm used a fresh tmpfs directory, eight
clients, one warm-up and 10,000 signed 4 KiB PUTs. Subsequent GETs verified
every body outside the PUT timing window. Across 12 arms, 120,000 PUTs and
120,000 GETs reconciled (491,520,000 verified bytes). The host performance
lock was held; one-minute load at arm start was 4.35–6.89. Ratios are second
over first for A/A and draft over control for the five alternating pairs.

| Metric | A/A | Comparison pairs | Paired median |
|---|---:|---|---:|
| Server CPU | 1.007 | 0.946, 0.988, 0.970, 0.984, 0.987 | 0.984 |
| Objects/s | 1.020 | 0.886, 0.850, 1.096, 0.973, 0.984 | 0.973 |
| Peak RSS | 0.980 | 1.006, 1.018, 1.003, 1.094, 0.969 | 1.006 |
| PUT p50 | 1.016 | 1.015, 1.168, 0.922, 1.020, 1.006 | 1.015 |
| PUT p99 | 0.834 | 1.562, 1.098, 0.893, 1.100, 1.041 | 1.098 |

Server CPU fell in every pair, but the median saving was only 1.6% against
a 5% screening target. Median throughput fell 2.7%. Three pairs exceeded
the 5% tail limit, and even identical builds differed by 16.6% on p99.
The evidence does not establish a stable latency effect or justify adopting
the change. The draft is excluded. This is not an io_uring qualification.

[All arms, binary identities, counters and latency](performance-evidence/2026-12/metadata-cpu-2026-12-30.jsonl)
SHA-256 `5f2df1636f1273bc90c43c28de53571624642553f94637d93ecc9288bdb0fe1a`.

## 50. Mixed dispatch header-copy control

**Rejected.** The §46 prototype copied every normalized header before
passing the original HEAD or PUT to Hyper. The experimental change retained
only Host values for that preflight and classified the other names during
validation. GET retained its complete header list. Both builds were based
on `10cd5a9` plus the §46 draft; incremental patch SHA-256
`b3af454d6ef595f4bc62d27c99b508c41fbb92b939eabc631ef579392783ad05`.

The minimal request occupied 431 wire bytes. The wide request added 24
fields for a total of 1,122 bytes. Each arm completed 100 blocks of 100
HEADs, alternating client traffic between instances. All 120,000 HEADs
and handbacks reconciled, no client reconnected, and each arm ended with
a byte-exact 1 MiB sendfile GET on the same socket. One-minute host load
ranged from 4.00 to 5.30. CPU is the sum of server ticks during active
blocks, not an instruction count. Paired columns show control → draft
even when the draft ran first; A/A shows first → second.

| Shape and order | Active CPU ticks | HEAD p99 ms | p99 change |
|---|---:|---:|---:|
| Minimal A/A | 174 → 171 | 0.479 → 0.497 | +3.78% |
| Minimal A/B | 176 → 177 | 0.805 → 0.817 | +1.47% |
| Minimal B/A | 171 → 170 | 0.479 → 0.482 | +0.51% |
| Wide A/A | 204 → 205 | 0.894 → 0.903 | +0.97% |
| Wide A/B | 199 → 191 | 0.665 → 0.590 | −11.26% |
| Wide B/A | 203 → 192 | 0.614 → 0.801 | +30.55% |

Wide-request CPU fell 4.02% and 5.42%. The one-tick changes on minimal
requests were smaller than the A/A variation. The reversed wide comparison
missed the 5% tail guard. Header copying is measurable with more fields,
but removing it did not qualify this path or settle the PUT tail question.

[Wire sizes, per-arm measurements and controls](performance-evidence/2026-12/headers-2026-12-30.jsonl)
SHA-256 `89dfc676011473655b414a3672a9a665c3d23fc63db40193401231fde405405a`.

## 51. Grouped cleanup barriers

**Fewer directory syncs, no repeatable latency win. Draft excluded.**
The §47.6 control already coalesces syncs that reach its shared coordinator
together. The draft grouped up to 64 cleanup claims by held directory
device and inode after completing their unlink or absence checks. It no
longer shared that group with foreground publication. Per-claim admission
remained held across blocking jobs, including after cancellation. The
candidate retained both staged-file and committed-object syncs.

The first comparison stopped in its reducer: the §47.6 helper still
required 1,024 cycles instead of the 512 specified here. After verifying
that the corrected reducer accepted 512 and rejected 511 and 513, the
whole comparison restarted. Both static musl builds used `d3a0419` and
the §47.2 build recipe. Candidate patch SHA-256:
`8b8da47c9b2f7230eb3f709df18a6c87d8adf993a3584dd14f688d59246e7f76`.

Each arm used fresh data, two fixed read targets, 20 warm-up cycles and
512 scored cycles on ext4. Across six arms the client verified 3,072 PUTs
and 6,144 GETs. Each arm recorded 265 successful old-file unlinks and zero
remaining cleanup debt after drain. Counts include setup and drain; PUT
timings exclude them. Every arm recorded 534 staged-file syncs, 534 final
object syncs, 537 root syncs and 267 fresh-bucket syncs.

| Metric | A/A first → second | Pair 1 control → draft | Pair 2 control → draft |
|---|---:|---:|---:|
| Overwrite bucket syncs | 367 → 364 | 345 → 325 | 360 → 327 |
| Total bucket syncs | 634 → 631 | 612 → 592 | 627 → 594 |
| Excess hot-bucket syncs in PUT intervals | 110 → 111 | 89 → 74 | 100 → 71 |
| PUT median ms | 115.81 → 96.56 | 95.89 → 100.82 | 100.00 → 101.40 |
| PUT mean ms | 119.27 → 104.96 | 103.86 → 111.23 | 120.93 → 111.55 |

The draft reduced total bucket syncs 3.27% and 5.26%. But median PUT time
increased 5.13% and 1.39%, and mean PUT time changed +7.10% and −7.76%.
Median latency differed by 16.63% between identical controls. These are
traced intervals, not clean throughput or p99 measurements. The smaller
sync count alone does not justify a separate cleanup path.

[All intervals, per-arm sync counts and build digests](performance-evidence/2026-12/cleanup-batches-2026-12-30.json)
SHA-256 `8fb8498f4ef1bc4c19321b2806189489cc1cf1c89e059af36b067bc8a47ad3a8`.

## 52. Terminal SQLite memory release

**Inconclusive for live cache size.** A non-shipping instrumented musl build
of `d3a0419` repeated the §47.3 workload and default cache budget on ext4.
The diagnostic borrowed all idle SQLite connections after shutdown drains
without checking out, replacing or opening readers. The lab used a private
copy of the locked pool library to observe its inventory. The dependency
check matched all other packages and features. The probe was not included
in the release executable.

The 2,400.7 s workload verified 79,212 operations and 111,579 requests with
no reported errors, mismatches or 5xx. All 2,446 terminal cleanups verified;
2,397 health probes succeeded. Anonymous RSS rose from 67,279 to 91,140 KiB
between the middle and final thirds (+23,861 KiB, +35.5%). Over the next
120 seconds idle it fell from 107,596 to 106,692 KiB.

Only after the last idle measurement, the probe ran `PRAGMA shrink_memory`
once per handle. It measured resident memory around each call. The Writer
returned 88 KiB and each of eight distinct readers returned 88 KiB, for a
total of **792 KiB**. Anonymous RSS went from 106,692 to 105,900 KiB.
Both no-SQL control intervals had zero change, swap stayed at zero,
and the server exited successfully. The full sample took 20.314 ms.

The resident drop was only 3.3% of the earlier growth in magnitude.
That does not assign 3.3% of the growth to SQLite: its allocations can be
freed internally without a corresponding RSS drop. Measure current SQLite
allocations separately from resident pages before changing memory policy.

[Load, idle, per-handle samples and build provenance](performance-evidence/2026-12/sqlite-release-2026-12-30.json)
SHA-256 `113d478546b010116021a8e8fcb248c559c5396f37cc1c88faeb4f96dae91028`.

## 53. PUT tail attribution and observer control

**Inconclusive.** An ordinary default-feature `d3a0419` release-profile
build with a lab-only timing patch ran the §46 mixed sequence on tmpfs.
One warmed socket served 20,000 scored PUTs, 20,000 HEADs and 40,000
byte-verified GETs without reconnecting. Each adjacent pair of 100-cycle
blocks had one traced and one untraced block, balanced by run order.
All 10,000 traced PUTs matched their server records by ordinal.

| Client PUT | Capture off | Capture on |
|---|---:|---:|
| Median | 1.267 ms | 1.272 ms |
| p99 | 3.893 ms | 4.223 ms |

The p99 difference was +8.49%, outside the ±5% observer control. For the
100 slowest captured PUTs, compare each with the middle 50 requests of
its own block. Mean excess was 5.016 ms: 2.802 ms inside blob staging,
1.820 ms inside publication through finalization, 0.010 ms at measured
client edges and 0.384 ms unassigned. The 92.15% combined server-stage
share clears the 70% attribution threshold **only numerically**. Because
the observer control failed, it cannot select an optimization. These are
wall times, including scheduling, not measurements of a specific queue.

Slow requests clustered: the slowest 100 occupied 32 of 100 untraced
blocks and 36 of 100 traced blocks. The last quarter contained 43 and 42
of those requests respectively. As an exploratory sensitivity check, hold
all measured durations fixed, randomly permute the 50 on-first and 50
off-first labels across adjacent pairs (`random.Random(187)`, fresh
`[0, 1] * 50` per shuffle) and recompute both nearest-rank p99s. In
32,390 of 50,000 shuffles the absolute change versus the relabelled
control exceeded 5%. This demonstrates sensitivity to block assignment;
it does not establish the absence of observer cost or waive the failed gate.

[Block assignments, all PUT durations and joined summary](performance-evidence/2026-12/put-wall-2026-12-30.json)
SHA-256 `d05c7b3c1f809ffecc29a78bbe936bc7fd946e8a02e397a164095db25d2ac62a`.

### 53.1 Lower-overhead handler boundary

The second scratch build reused the ordinary request timer, recording one
elapsed duration per captured PUT. It removed the per-stage timers, task-local
instrumentation and recorder mutex from §53. With one warmed connection on
tmpfs, each randomized triplet contained two identical capture-off blocks
and one capture-on block. Each mode ran 100 blocks of 100 cycles. All
30,000 PUTs, 30,000 HEADs and 60,000 byte-verified GETs completed without
reconnecting. All 10,000 captured PUTs joined exactly by request ordinal.

| Mode | p50 ms | p99 ms |
|---|---:|---:|
| Off A | 1.290 | 4.437 |
| Off B | 1.291 | 4.226 |
| Capture | 1.292 | 4.399 |

All three absolute p99 differences passed the 5% guard: B vs A −4.76%,
capture vs A −0.85%, capture vs B +4.10%. The identical controls were
close to the limit, so this does not precisely estimate observer cost.

The slowest 100 captured PUTs spanned 31 blocks. Relative to the middle
50 requests in each corresponding block, they averaged 5.573 ms of excess
wall time. Of this, 5.145 ms (92.32%) was **inside the server handler**,
0.012 ms (0.22%) was at the measured client edges and 0.416 ms (7.46%)
was unassigned. The handler crossed the 70% attribution threshold. It
includes task scheduling and wakeups. This locates the delay within
the request lifetime but does not validate the earlier stage breakdown,
identify a specific queue or qualify any transport change.

[All client durations, joined handler intervals and block order](performance-evidence/2026-12/put-boundary-2026-12-30.json)
SHA-256 `b3be5610ebce5861a7eb810ec209a1a403aabab6fb41eb8a95fbddfe4b286e49`.

### 53.2 Inline trailer job timing

The third scratch build kept the §53.1 schedule and recorded submission,
worker entry and completion of the committed inline-trailer job. It
reconciled 10,000 ordered, nested spans with the captured requests.
All 30,000 PUTs, 30,000 HEADs and 60,000 byte-verified GETs completed on
one socket.

| Mode | p50 ms | p99 ms |
|---|---:|---:|
| Off A | 1.284 | 3.479 |
| Off B | 1.289 | 4.720 |
| Capture | 1.291 | 3.541 |

**Inconclusive.** The identical off arms differed by +35.69% at p99.
Capture vs A was +1.79%, but capture vs B was −24.99%. Both signs matter
for the absolute 5% measurement guard. No timing attribution qualified.

The 100 slowest captured PUTs spanned 41 blocks. Their descriptive mean
excess was 3.886 ms, including 0.268 ms from submission to worker entry,
0.008 ms in the trailer job and 3.364 ms elsewhere in the handler. These
intervals include scheduling. The result neither isolates file-sync latency
nor rules it out on disk. A new experiment needs a demonstrably stable
control or an independent timing source.

[Three arms, client timings and nested job boundaries](performance-evidence/2026-12/put-trailer-2026-12-30.json)
SHA-256 `43606a1b34421e5823dcfd28ef0f017c5bff255244677238561775967b70875c`.

## 54. Live SQLite allocation probe

**Workload passed; allocation trial rejected.** The non-shipping musl build
used a single verified SQLite provider. Its ext4 preflight verified 96 GETs,
one Writer, eight distinct readers and the memory-counter calibration.
The 2,400.6 s disk workload then completed 78,281 operations, 110,317
requests and 2,425 verified terminal cleanups without reported errors or
5xx. The process exited cleanly. Anonymous RSS rose from 69,503 to 97,396
KiB between the middle and final thirds.

The schedule required 18 SQLite-wide load samples, two idle samples and
a terminal release census. Observation 14 began 1.417 ms after its target,
about 1,798.5 s into the workload. The request for a snapshot through the
Writer missed its 250 ms budget (status 3, no sample). This distinguishes
an execution timeout from a missed launch, but not a queue delay from a
delay while running or returning the work. All 21 records are retained,
including the null observation. No interpolation, zero substitution or
partial allocation verdict is permitted.

[Workload, schedule, failure record and build identity](performance-evidence/2026-12/live-pager-timeout-2026-12-30.json)
SHA-256 `182da99a9921e166be78118655c4413113664e9362b133979f648f38fea207d2`.

## 55. Independent scheduling control

**Inconclusive.** The uninstrumented §47.2 static binary served the
mixed loopback fixture on tmpfs. Client CPU affinity was restricted to
CPU 5 and server affinity to CPUs 0–4, retaining six compute workers.
The CPU sets were disjoint but not reserved. Four arms each completed
10,000 PUTs, 10,000 HEADs and 20,000 byte-verified GETs on a single
warmed connection. Adjacent blocks alternated in balanced order.

| Mode | PUT median ms | PUT p99 ms |
|---|---:|---:|
| Null A | 1.167 | 5.208 |
| Null B | 1.174 | 5.516 |
| Observer off | 1.185 | 7.995 |
| Observer on | 1.175 | 6.426 |

Only the last arm sampled per-task runnable wait and context switches
at block boundaries. All 100 observed blocks had complete task coverage.
However, the null p99s differed by +5.91%, observer on vs off differed by
−19.63%, and all four cross-phase comparisons missed the 5% limit.
Boundary snapshots took 6.08% of total observer-phase time against a
1% ceiling. The longest took 91.77 ms against a 5 ms ceiling. These
measurements cannot attribute specific PUT delays to the scheduler.

[Per-block client durations and observer controls](performance-evidence/2026-12/scheduler-control-2026-12-30.json)
SHA-256 `e51362c9c5f8e03ba06d451f805b226b5bbdce634ba025549823bc92e15e7864`.

## 56. Mumbai private network startup

The first two-VM attempt used the §40 pair in a single Mumbai zone.
Both workspaces were staged, but Cairn stopped while opening the blob
store before readiness. **Zero scored requests**, not a zero throughput
measurement. The cloud log classified the failure without retaining a
specific errno. Both guests and their lab resources were removed.

An isolated Debian 13.7 reproduction with systemd `257.13-1~deb13u1`
returned `ENOSYS` (38) for the required `openat2` operation under the
original `DynamicUser` / `RestrictSUIDSGID` unit settings. The revised
unit used a dedicated non-login identity, no capabilities, no privilege
gain and private writable mounts with `nodev,nosuid,noexec`. The same
operation succeeded, a symlink was rejected, and the frozen executable
bootstrapped, served `/readyz` over TLS with HTTP 200 and exited cleanly.
This establishes local startup compatibility only. The storage safeguards
and Cairn binaries were unchanged.

## 57. Connectionless SQLite allocation observations

The non-shipping `d3a0419` musl build sampled the process-wide SQLite
allocation counter without entering the Writer queue during load. The
terminal census still used the Writer and eight distinct readers. The
single-provider link check and ext4 preflight passed. On ext4 the 2,401.7 s
trial verified 66,235 operations, 94,085 requests and 2,032 terminal cleanups
without mismatches, failed requests or HTTP 5xx. Idle observation lasted 120 s.

All 21 observations passed, including the window that timed out in §54.
Maximum launch delay was 3.813 ms (limit 100 ms); the longest scheduled
observation took 15.046 ms (limit 250 ms). The terminal census took 9.333 ms
and confirmed the 16 KiB calibration. Each load third had six probe samples.
From the middle to final third, mean live SQLite bytes rose from 9.69 to
13.34 MiB and mean anonymous RSS at those probes rose from 58.59 to
67.27 MiB. The independent workload sampler measured 59,549 → 68,620 KiB
anonymous RSS (+15.2%). These are distinct sampling schedules.

At idle, releasing all nine handles' reclaimable memory reduced SQLite's
live allocation counter by 13,348,608 bytes (12.73 MiB), while anonymous
RSS fell only 788 KiB. **Live SQLite bytes and resident memory are not
interchangeable.** The release did not return most of that memory to the
OS immediately. This does not identify the remaining allocations or prove
a sustained memory plateau. The endurance gate stays open.

[Workload, timing brackets, native counters and release census](performance-evidence/2026-12/live-pager-v2-2026-12-30.json)
SHA-256 `5f1a371e31e84787c316ec03f20b2ea163254fcf9fab48959451802940275e49`.

## 58. Private two-VM transfer control

The Mumbai `c3-highcpu-4` server and `custom-1-1024` client used their
internal IPv4 addresses in one subnet. After fixing the unit's local
workload identity, the first 30 s attempt stopped at collection: the
receiver did not accept the new TCP measurements. That attempt contributed
no rows. The corrected collector retained the following §40 fixed-rate
controls (8 signed 1 MiB GETs/s, eight warm-ups per arm).

| rustls arm | Server CPU ms | GET median ms |
|---|---:|---:|
| A | 417.59 | 5.947 |
| B | 416.13 | 5.858 |
| Pair 1 | 420.35 | 5.897 |

The server-side process clock includes the start and stop coordination
margin. The control CPU ratio was 0.9965. All 720 scored bodies verified
on one socket per arm, with no request errors, missed slots or TCP
retransmissions. The first kTLS stream warm-up did not report the required
eight fast-stream completions. The count was not captured before rejection;
it must not be treated as zero. **Three of 17 arms recorded, no paired
verdict and no p99 claim.**

[Private-path controls and failed phase](performance-evidence/2026-12/mumbai-warmup-2026-12-30.json)
SHA-256 `fe1ef16a99163ec95742bc906377c055db5e5a7fb9322716478e6b47a5d83c32`.

## 59. Mumbai private network fixed-rate comparison

**File sends passed this CPU screen; kTLS streaming did not.** The §58
guest rules excluded Cairn's server-local TCP capability probe on
`127.0.0.1`. The corrected server unit allowed loopback self-communication.
The client still connected only to the server's internal IPv4 on TCP 31494.
An independent preflight verified eight kTLS stream completions and one
successful offload before starting the matrix. The earlier failed warm-up
did not retain its counters, so the original failure cannot be attributed
to that rule alone.

The `044c4ae` binaries from §40 ran on a `c3-highcpu-4` Spot server with
one thread per core. A `custom-1-1024` Spot client shared its Mumbai zone
and subnet. Each 30 s arm used one warmed TLS 1.2 ChaCha20-Poly1305 socket
with HTTP/1.1 ALPN, eight warm-up GETs, then 240 signed, byte-verified
1 MiB GETs at 8/s. Two rustls controls preceded five alternating triplets.
The controls' CPU ratio was 0.9881. All 4,080 scored GETs (4,080 MiB)
matched the expected transport and request counters. No scored request
errors, missed slots, reconnects or TCP retransmissions were recorded.

| Path | Median server CPU s/GiB | CPU/GiB ratios vs paired rustls | Median paired change | Median arm p50 |
|---|---:|---|---:|---:|
| rustls | 1.842 | Reference | — | 6.033 ms |
| kTLS stream | 1.862 | 1.002, 0.982, 1.011, 1.019, 1.027 | +1.06% | 6.011 ms |
| kTLS sendfile | 1.517 | 0.828, 0.831, 0.816, 0.838, 0.830 | −16.99% | 5.986 ms |

The table excludes A/A. Divide process CPU by verified GiB in each arm,
then take the median of the five paired ratios. The high-resolution server
process clock includes the full coordination interval; the server window
was 6–223 ms longer than the client's. The largest gap occurred in the
first paired rustls arm. All four other file-send pairs independently
cleared 15%. Client CPU remained below 5% of one vCPU. This is not total
host CPU, saturation throughput, a hardware NIC offload claim, or an
equal-CPU test. At 240 requests per arm, p99 is unscored. The protected
workloads and the §40 and §42 loopback rejections still apply.

[Preflight, counters, process clocks and all 17 arms](performance-evidence/2026-12/mumbai-fixed-2026-12-30.json)
SHA-256 `94caf9183299f270644ba2f81025b932f6744cfead169648c09f435eb3cb4fbe`.

## 60. Repeat load on one process

**Memory hold.** The uninstrumented §47.3 static executable ran two
1,200 s phases on the same UUID-checked ext4 filesystem, each followed
by 120 s idle. PID and process start ticks matched throughout. Phase 2
used five fresh buckets alongside the original five. There was no trim,
cache reset or restart. Each phase's request count subtracts its starting
counter; counting the second cumulative total would double-count phase 1.

| Metric | First load | Second load |
|---|---:|---:|
| Operations / requests | 39,591 / 55,855 | 39,370 / 55,509 |
| Terminal cleanups verified | 1,230 / 1,230 | 1,222 / 1,222 |
| Mean RSS per 200 s window, MiB | 49.24, 60.05, 63.40, 65.48, 72.12, 76.90 | 85.87, 94.39, 99.95, 109.04, 113.34, 115.05 |
| First to last window, anonymous RSS | +28.33 MiB | +29.55 MiB |
| Idle RSS, first → last | 81.37 → 80.94 MiB | 116.38 → 117.48 MiB |
| Activity rows, first → last disk sample | 3,425 → 35,374 | 41,949 → 73,657 |

Both phases passed the mixed-workload checks, including byte verification,
expired session refusal, sweeper reclamation and zero HTTP 5xx responses.
The six fixed wall-time windows exclude samples outside `[0, 1200)` and
the idle observations. Their first-to-last RSS changes were +27.66 and
+29.18 MiB. The second phase showed no early plateau. Activity rows and
bucket count also grew; this does not establish an allocator leak or a
specific cause. A fixed-cardinality replay would separate key and bucket
growth from repeated operations. The first phase's idle interval alone
did not predict the second phase's memory use.

[Both workload reports, process identities, storage and RSS samples](performance-evidence/2026-12/reuse-phases-2026-12-30.json)
SHA-256 `2daddc7e084e23dea9a3fafd95a15c072f127384b51348d5fe1b47c6a7300f0d`.

## 61. Fixed-key memory control

The §47.3 static executable served one unversioned bucket on ext4. Fourteen
workers shared 64 seeded 4 KiB keys in disjoint ranges. All seven boundary
checks found the identical set of 64 keys, 64 versions and no delete
markers. Each 300 s stage capped request starts at 40/s, followed by 60 s
idle on the same process. Every response body and all 35,549 workload
requests reconciled. Setup and boundary checks were outside these totals.

| Stage | Verified requests | RSS change | Anonymous change | RSS after idle |
|---|---:|---:|---:|---:|
| Read | 11,911 GET | +1.82 MiB | +1.72 MiB | 26.72 MiB |
| Overwrite and read | 5,863 PUT + 5,863 GET | +10.02 MiB | +11.27 MiB | 40.34 MiB |
| Read again | 11,912 GET | +0.67 MiB | +0.19 MiB | 39.92 MiB |

Changes compare the first and last minute-boundary samples, before the
post-load metrics scrape. During overwrites, activity rows rose from 64
to 5,927 and the logical database grew from 0.52 to 1.53 MiB. Both were
flat in the read stages. This isolates an association with mutation work,
not a specific allocator, activity table or leak. Unlike the frequently
scraped mixed soak, this trial queried `/metrics` at stage boundaries.
Compare recorder maintenance separately before attributing the difference.

[Worker totals, server deltas, 39 samples and seven boundary checks](performance-evidence/2026-12/fixed-memory-2026-12-31.json)
SHA-256 `e2c7a89d1884926af3e08265d4ec60307f9dcd596acc65af4ee0a7d6160dec4f`.

## 62. Private small-read latency guard

**Passed for 4 KiB streamed reads.** A fresh pair in `asia-south1-c`
used the same machine types and `044c4ae` binaries as §59. A separate
eight-GET kTLS preflight passed. Each arm then warmed one verified private
TLS 1.2 ChaCha20-Poly1305 HTTP/1.1 connection with eight GETs and served
10,000 scheduled, signed 4 KiB reads at 100/s. All 60,000 scored bodies
verified with no missed slots, request errors or TCP retransmissions.
The two kTLS arms each had 10,000 fast-stream completions. All six arms
reported zero file sends, as required below the 256 KiB floor.

| Order | First p99 ms | Second p99 ms | Change |
|---|---:|---:|---:|
| rustls → rustls | 1.088207 | 1.077688 | −0.97% |
| rustls → kTLS stream | 1.045768 | 1.077456 | +3.03% |
| kTLS stream → rustls | 1.067068 | 1.130074 | −5.58% |

The control compares second to first. Both comparison rows divide kTLS
by rustls. Each p99 is the 9,900th sorted observation in that arm.
Controls stayed within ±5%; neither comparison exceeded the +5% limit.
The opposite directions do not establish a latency improvement. CPU
varied by −16.5% between identical controls, so this run does not support
a small-read CPU claim. The result does not qualify large file-send tails,
mixed traffic, proxy traffic or fresh handshakes.

[Ordered nanosecond samples, transport counters and all six arms](performance-evidence/2026-12/mumbai-small-2026-12-31.json)
SHA-256 `d53ed42c7be3f1241313aa383376bc0eb7e53ec142d65abe9da12e6a2b96d741`.

## 63. Ring staging handoff control

**Rejected; draft excluded.** The isolated `1a0a123` draft moved the
fallible descriptor clone into the existing leased creation job and
removed the per-file worker-ready acknowledgement. Both builds used
io_uring, Rust 1.99.1 release mode, SQLite FULL and the original §23
4 KiB fixtures on XFS. Patch SHA-256:
`99f5971471dd96b9270189a93bdc13b0fdde3b739820b857b09d09f03689e6f3`.
This was an early screen, not release-toolchain qualification.

All 24 arms showed a live ring before and after scoring. All 18,432 PUTs
and subsequent body checks verified 72 MiB with zero operation errors.
The CPU screen required A/A within ±5% and at least 5% median CPU/GiB
savings at both concurrency levels. Values below are second/first for
A/A, otherwise the median draft/control ratio over five alternating pairs.

| 4 KiB PUT | A/A CPU | CPU/GiB | Objects/s | p50 | Peak RSS |
|---|---:|---:|---:|---:|---:|
| c1 | 0.977 | 0.977 | 0.947 | 1.038 | 1.007 |
| c16 | 0.973 | 1.007 | 0.921 | 1.097 | 0.991 |

Neither CPU median cleared the threshold. Throughput was noisy even
between identical builds (A/A 1.134 and 1.135); the one-minute host load
ranged from 2.16 to 11.13. Do not attribute the wall-time differences
solely to the patch. This does not change the §23 1 MiB rejection.

[Build identities, timings and all attempts](performance-evidence/2026-12/ring-handoff-2026-12-31.json)
SHA-256 `c84dabd8075ac16a34d90ea1a77767de4e57cae4de7c4e1917103707322c5a95`.

## 64. Histogram retention without scrapes

The server uses `install_recorder()` from `metrics-exporter-prometheus`
0.16.2. This leaves periodic histogram maintenance to the caller. Rendering
`/metrics` also drains raw observations, so a frequently scraped soak
cannot characterize an unmonitored server.

An isolated recorder fixture used one fixed-label histogram and a separate
counter. Four fresh processes ran control, upkeep, upkeep, control. Each
recorded 900 samples per 10 ms batch for 21 seconds, with no scrape until
the end. The treatment called `run_upkeep()` at 5, 10, 15 and 20 seconds.
All four final scrapes returned exactly 1,890,000 observations, histogram
sum 885,937.5 and counter 1,890,000, including the final unflushed second.

| Arm | Pre-scrape RSS KiB | Anonymous KiB | CPU s before / after scrape | Render ms |
|---|---:|---:|---:|---:|
| Control 1 | 33,228 | 30,620 | 0.17 / 0.43 | 265.6 |
| Upkeep 1 | 10,364 | 7,592 | 0.25 / 0.25 | 2.4 |
| Upkeep 2 | 10,432 | 7,592 | 0.24 / 0.24 | 2.7 |
| Control 2 | 33,200 | 30,624 | 0.15 / 0.43 | 273.6 |

Upkeep reduced pre-scrape RSS by about 69% in both orders. The first drain
took 66–67 ms and made five batches in each single-threaded treatment more
than 10 ms late. Later drains took 11–12 ms. This motivates moving the
work off request workers. The fixture used Rust 1.99.1 and the locked
exporter dependencies. It did not measure the server's task supervisor,
prove a memory ceiling, or explain §60's growth with frequent scrapes.

[Process samples, cadence, counts and sums](performance-evidence/2026-12/recorder-upkeep-2026-12-31.json)
SHA-256 `397ea937a52f5f5d2638fcf320b0e7934c4f714c88177baeaf03e515a40d6753`.

## 65. Private file-send latency attempt

**No qualified p99.** The same Mumbai machine types, internal IPv4 path
and §59 binaries completed an independent eight-GET file-send preflight.
Each of six arms (rustls A/A, A/B and B/A against kTLS sendfile) then
verified 9,999 of 10,000 scheduled 1 MiB reads at 80/s. Each experimental
arm recorded 9,999 successful kTLS file sends and zero fast streams.
There were no scored request errors or TCP retransmissions. Each arm
missed one dispatch slot. No arm can borrow a warm-up, an observation
from another arm or a replacement sample.

The client enforced both 12.5 ms absolute slots and at most 80 actual
launches per rolling second. Each group of 80 inherited the preceding
group's wake-up delay. With constant 5 ms synthetic service and 100 µs
excess per sleep, the original pacing function also skipped one slot
over 125 s. This reproduces the pattern without server stalls; it does
not establish the cause of each live miss. The original client recorded
maximum dispatch lag (10.889–12.488 ms) but not individual start times.
Any follow-up must retain those times and enforce both limits.

[All six incomplete arms and 59,994 ordered samples](performance-evidence/2026-12/mumbai-file-2026-12-31.json)
SHA-256 `440f9073b63f4a0b19382b82911ed7921fb021bf94b2bad194de90e65fe3ee1a`.

## 66. File-send guard with dispatch timestamps

**Control incomplete; no paired qualification.** The §65 client now slept
until 250 µs before the earliest legal launch and checked the monotonic
clock for the remainder. With the same fixed 100 µs excess per sleep and
5 ms synthetic service it started all 10,000 requests. A 40 ms first GET
still skipped the next two slots. The rate, 125 s duration, single socket,
payload, executable pair and 10,000-sample minimum were unchanged.

On fresh Mumbai guests the separate eight-GET kTLS file preflight passed.
The six arms had zero request errors or retransmissions. Each completed
candidate GET had exactly one kTLS file send and zero fast streams. All
59,999 recorded dispatches were in their slots, never overlapped and
satisfied the rolling 80/s limit.

| Arm | Verified 1 MiB reads | Per-arm p99 ms |
|---|---:|---:|
| rustls control A | 10,000 | 6.915307 |
| rustls control B | 9,999 | Unscored |
| Pair 1 rustls | 10,000 | 5.401574 |
| Pair 1 kTLS sendfile | 10,000 | 5.468754 |
| Pair 2 kTLS sendfile | 10,000 | 5.397411 |
| Pair 2 rustls | 10,000 | 5.482187 |

In control B, zero-based slot 8,953 started 11.441013 ms late. The rolling
limit held it back only about 0.005 ms; the previous GET was already done.
That request took 16.478488 ms through body verification and finished
2.919501 ms after slot 8,954 expired. The client correctly skipped that
slot without a retry. These clocks establish the sequence, not whether
the delay came from scheduling, the network or server execution. Successful
comparison arms cannot replace the missing A/A control. Do not rerun the
same setup until a change addresses the source of variability.

**Dispatch replay.** For each actual launch, subtract the latest of its
scheduled start, the previous GET's completion, and the launch 80 requests
back plus one second. This excludes delay carried forward by the rolling
limit. New delays above 1 ms occurred 17 and 48 times in the two A/A arms
and 0, 0, 2 and 0 times in the paired arms, respectively. All ten GETs
exceeding a full 12.5 ms slot were in A/A (4 and 6). These counts are
diagnostic, not additional acceptance thresholds. The paired arms cannot
stand in for the noisier controls. Before another qualification, isolate
driver scheduling from startup work and record wake, dispatch and thread
CPU clocks separately. Do not drop initial samples from scored windows.

[All launch offsets, slot indices, ordered durations and counters](performance-evidence/2026-12/mumbai-timed-2026-12-31.json)
SHA-256 `474a8d3c6a5123b09baa50121d45c3d65d33f1360a56b3ec1c24495471ec484f`.

## 67. Server recorder trial and body accounting

**Incomplete comparison.** The §64 recorder result did not establish an
RSS saving for the server. Release builds of `29c4074` (A) and `6747131`
(B) ran in A/B, B/A order with Rust 1.101.0 on ext4. Each fresh server
had a fixed two-second fixture preparation gate. The workload scheduled
60,000 signed 4 KiB reads at 1,000/s over one connection. Its sole scrape
followed the final memory sample. Every completed arm had client timing
violations, so no arm-level p99 is reported.

| Arm | Verified reads | Pre-scrape anonymous KiB | Pre-scrape RSS KiB | Server CPU s |
|---|---:|---:|---:|---:|
| A1 | 60,000 | 7,856 | 23,960 | 14.84 |
| B1 | 60,000 | 10,820 | 27,088 | 15.10 |
| B2 | 60,000 | 11,440 | 27,404 | 20.49 |
| A2 | 0 | — | — | — |

A2 passed the byte check but needed 3.162 s to prepare. In the one
complete pair B used **3,128 KiB more RSS**. Neither a reduction nor
a causal regression can be established from the incomplete comparison.

All 180,000 scored bodies verified without retries or 5xx. Each completed
arm reconciled 60,001 GETs including the warm-up and two PUTs, with
matching histogram counts. However, the recorder classified every one of
those bodies as `dropped`. The wrapper relied on a final EOF poll that
the transport need not perform after consuming `Content-Length` or
skipping an empty body. The corrected accounting distinguishes those
cases from an interrupted stream and an explicit body error. It records
production of bytes, not remote acknowledgement.

[All attempts, counter snapshots and build identities](performance-evidence/2026-12/server-upkeep-2026-12-31.json)
SHA-256 `d2472a3274af33e1967d2fb10ba9c915fb3d24427187899f7ffaa659995f58b0`.

## 68. Corrected response accounting on live servers

**Completion counters passed; memory benefit not established.** Both
Rust 1.101.0 release builds used the `ea85b6c` HTTP body wrapper. A omitted
only the histogram maintenance task registration; B used it. This distinct
diagnostic started its measurement after readiness and the warm-up GET.
It does not qualify startup time, latency or matched throughput. The §67
startup failure remains recorded.

Four new processes served 240,000 measured, signed 4 KiB GETs each on
one connection. Each final scrape included one additional warm-up GET.
Every body matched. Each server reported 240,001 complete GETs, 983,044,096
GET body bytes and two complete, empty PUT responses. Request and body
histogram counts agreed. No retries, incorrect drops or body errors were
recorded. These are default-transport HTTP/1.1 results, not evidence for
the separate sendfile counters or a network delivery guarantee.

| Arm | Load seconds | Pre-scrape RSS KiB | RSS slope KiB/min | Guest steal CPU s |
|---|---:|---:|---:|---:|
| A1 | 267.63 | 30,064 | 1,860 | 67.90 |
| B1 | 282.48 | 30,892 | 980 | 98.39 |
| B2 | 240.79 | 34,040 | 2,477 | 6.54 |
| A2 | 243.66 | 29,716 | 2,042 | 12.04 |

The least-squares slope uses samples from 60 seconds into load through
the last observation before the only scrape. The paired differences were
−880 and +435 KiB/min. Normalizing by completed requests also reversed
direction. B ended higher in both pairs. Guest steal and observed rates
varied, so the standalone recorder saving in §64 is not a measured server
RSS saving. Long-running mixed-load stability remains unresolved.

[All four server timelines, response counters and build identities](performance-evidence/2026-12/body-accounting-2026-12-31.json)
SHA-256 `2a2154c4a76da4a13967c43cb01868ffe7693a030cdd2fd5b03b6742fb8e2b02`.

[Per-arm resource and Writer evidence](performance-evidence/2026-12/xfs-stability-2026-12-30.jsonl)
SHA-256: `23d9043125399713084287011c1b341e16f22232e7526d601af6d7b0b80aec16`.

## 69. Partial endurance and allocation controls

**Hold.** The operator stopped the disk-backed mixed run on `434d9c6`
after 47,187 s (13 h 6 min 27 s). Its 44,923 samples are usable, but there
is no final workload verdict, verified operation total or terminal idle
window. The server exited cleanly; the interrupted supervisor exited 1.
The ext4 fixture unmounted and the disposable VM was removed.

The middle and last thirds **of this prefix** averaged 340.05 and 624.36 MiB
RSS (+83.6%, +284.31 MiB), above both growth thresholds (10% and 64 MiB).
The 954.12 MiB peak was below 1 GiB. Peak compliance does not establish a
plateau. At ten hours, activity and its indexes occupied 185.96 MiB, but
only 0.95 MiB of the database mapping was resident. The last sample had
729.79 MiB anonymous and 224.20 MiB file-backed; there is no corresponding
per-mapping census at shutdown.

### 69.1 Fixed-key controls

Separate ext4 runs used the original static musl binary and a lab-only
build of the same revision with `stats_alloc` 0.1.10 over the system
allocator and a two-second SQLite `SQLITE_STATUS_MEMORY_USED` probe.
Each cycle ran eight workers, 3,072 signed 4 KiB overwrites and 3,072
byte-checked GETs. At each boundary the HTTP counts, 64 keys, 64 versions
and one new activity row per PUT reconciled. The history fixture seeded
1,382,400 synthetic activity entries through the Writer before server
startup. Each arm kept one process across cycles. The table uses the
median of samples at 20, 25 and 30 seconds idle after cycle two; the
allocation columns use the matching final observation window.

| History / setting | RSS MiB | Database mapping RSS MiB | Live Rust MiB | Live SQLite MiB |
|---|---:|---:|---:|---:|
| Fresh, defaults | 49.13 | 1.82 | 14.61 | 3.64 |
| Seeded, defaults | 295.58 | 201.83 | 15.50 | 28.74 |
| Seeded, mapping disabled | 88.94 | 0 | 15.03 | 28.76 |
| Seeded, 4 MiB cache per connection | 251.75 | 199.65 | 15.86 | 6.25 |
| Seeded, original executable | 288.32 | 202.50 | — | — |
| Seeded separately, mapping disabled and 4 MiB cache | 49.21 | 0 | 16.28 | 6.29 |

The default seeded arm retained 201.33 MiB of database mappings after
900 seconds idle. That explains most of **this arm's** file-backed RSS;
it does not explain the earlier mixed workload's anonymous growth.

In the separate 14-cycle combined control, anonymous RSS rose 31.63 →
54.79 MiB. Live Rust and SQLite allocations increased only 0.42 and
0.18 MiB between these boundaries. After 300 seconds idle, anonymous RSS
was still 52.02 MiB.

At the individual 30-second checkpoints, the first and last cycles both
had 19 threads. Virtual mappings no larger than 1 MiB containing anonymous
pages increased from 218 to 373, accounting for 23,976 of the 24,440 KiB
increase in anonymous RSS at those two instants. Mapping size does not
identify the allocator or the number of live objects. These snapshots
are distinct from the three-sample medians above. Profile the pages still
occupied by live allocations before changing cache policy.

The 153,600 verified workload requests exclude
setup, census calls and smoke tests. Some starts lagged the 32 pairs/s
schedule by over 500 ms. No throughput or latency claim, production tuning
change or endurance qualification follows from these controls.

[Partial sample sums, process and disk checks, per-cycle measurements and build hashes](performance-evidence/2026-12/retention-2026-12-31.json)
SHA-256 `b5afee062ee3b0b2c5fd7a87d496da2e31f0e5f19690d58c0ac328615bfd18e1`.

## 70. Archive grant and reclamation boundaries

**Process recovery passed; power loss remains unqualified.** On a disposable
ext4 filesystem, Rust 1.101.0 built two debug executables using `fc1aa2f`'s
code and harness inputs. The failpoints build passed the four locked-inode
SIGKILL cases and [three additional process exits](testing-performance.md#294-crash-consistency-tests).
The full file existed after sync, but a wrong-version response on replay
kept reads denied. After the grant commit, offline full and range GETs
returned exact bytes without changing the deadline. After expiry reclamation,
offline GET stayed denied and a second restore succeeded. Each exit preserved
both receipt copies and the original quota charge before repair.

The ordinary build separately passed the interrupted expiry claim, index
rebuild, snapshot rejection, disconnected recovery and deletion checks.
Neither process exit nor SIGKILL removes power from the disk or its cache.
No real bucket or remote version participated.

[Build hashes, fixture checks and process-only scope](performance-evidence/2026-12/archive-publication-2026-12-31.json)
SHA-256 `2166089a20c4d50b9b5e55052663eaa7f049eb5673246126d25c16e5f9d80755`.

## 71. Allocation census and uninstrumented build controls

**Build profile matters; no release change qualified.** A diagnostic
`434d9c6` executable repeated the combined control in §69.1. It counted
requests to the wrapped allocation functions and the union of 4 KiB pages
spanned by their live byte ranges. That is not a residency measurement.
The first smoke test double-counted nested allocation calls (5,294 duplicate
registrations); it was discarded. The corrected census tracked only outermost
calls and passed the 1 MiB, 2 MiB, release and aligned 4 KiB calibration.
Across 1,026 observations and 86,016 verified workload requests it registered
54,623,497 allocations and 54,604,910 removals, with zero duplicates, unknown
frees or failed allocations. The remaining blocks were live at the final
sample, not a count of leaks.

From cycle one to fourteen, anonymous RSS rose 1.98 MiB, live requested
bytes rose 1.56 MiB and the spanned pages grew 1.74 MiB. This did **not**
reproduce the 23.17 MiB rise in §69.1. The new observer added a fixed table
and serialized accounting. It also required a different static link. The
census cannot explain the earlier run by itself.

### 71.1 Build profiles without the observer

Two uninstrumented optimized Linux x86-64 builds of `5ee9981` used the
same source, dependency lock, embedded console, Rust 1.101.0 and Zig 0.16.0.
A used the release recipe (`cargo zigbuild` 0.23.0, static executable).
B compiled native inputs with Zig and linked with `rust-lld` (static PIE).
Code generation, runtime selection and executable layout can all differ.

Each arm used a fresh server and a copy of the same stopped 1,382,400-row
history fixture within that trial. Five cycles per process repeated §69.1's
3,072 PUT/GET pairs and 30-second idle windows. The table shows the change
in **anonymous** RSS from the first to fifth idle median, in KiB. Neither
binary contained the allocation probe.

| Metadata settings | Run order | Pair 1: A / B | Pair 2: A / B |
|---|---|---:|---:|
| 4 MiB per connection, mapping off | A B B A | +13,956 / +736 | +3,340 / +488 |
| Defaults: 64 MiB per connection, 256 MiB mapping limit | B A A B | +68,956 / +35,516 | +73,844 / +36,664 |

Both orders favored B within each trial. With defaults, B still grew
34.68 and 35.80 MiB. The final database mapping alone occupied 239–241 MiB
RSS in each default arm. The two trials verified 245,760 requests in total,
excluding setup, smoke and census traffic. Starts over 500 ms late occurred
in every arm. Do not use this as a throughput, p99 or endurance result.
The comparison isolates the build profile from the observer; it does not
isolate a single linker flag or justify changing the shipping toolchain.

[Census calibration, input hashes, arm order and every cycle](performance-evidence/2026-12/build-memory-2026-12-31.json)
SHA-256 `1cdf653c1357a5132e9c45a71cad8336474b783f2319a560aeed6902519b3fc7`.

### 71.2 Allocator identity and limits of attribution

Rebuilt the same inputs with symbols retained on the final link. B's entire
`.text` matched its measured executable. It contains musl's `__malloc_context`,
`__malloc_size_classes` and `__libc_malloc_impl`. **A failed the whole-section
match** (10,616 differing bytes of 16,776,022). A narrower check at the same
section offsets matched all seven distinct allocator code ranges (2,216 bytes;
12 names including aliases). In that symbol build `malloc` aliases
`c.malloc.malloc`; the ranges include `heap.SmpAllocator.alloc` and the free
path. This supports allocator identification, not whole-binary equivalence.

In the pinned Zig 0.16.0 sources, `lib/c/malloc.zig` selects `SmpAllocator`
on threaded x86-64. `lib/std/heap/SmpAllocator.zig` returns smaller freed
slots to size-class free lists and unmaps large allocations. Retained slots
are a plausible contributor to resident growth. The census in §71 measured
the alternate link, not the release allocator. Neither the byte comparison
nor the build comparison proves that all growth comes from those lists.

## 72. Seeded mixed workload in both build orders

**Memory improved at a CPU cost. No change to the release recipe.** The
two uninstrumented §71.1 binaries ran on the same two-vCPU, 3 GiB disposable
VM profile, with the default cache and mapping budgets. Each pair copied
one stopped Writer-generated database with 1,382,400 activity rows to two
fresh ext4 stores. The reverse pair used a new seed of the same cardinality.
Each process ran the mixed feature workload for 1,110 seconds and idled for
120 seconds. This reproduces a large history, not a server's allocator state
after 13 hours. The driver retained its expiry, byte, cleanup and resource
checks. Every 30th sampler tick also recorded mapping residency.

| Order | Profile | Requests | Peak RSS MiB | Last-third anonymous MiB | CPU seconds / declared GiB |
|---|---|---:|---:|---:|---:|
| A/B | A: release recipe | 51,651 | 451.19 | 179.86 | 17.8 |
| A/B | B: alternate | 51,770 | 361.17 | 97.33 | 18.9 |
| B/A | B: alternate | 50,356 | 359.19 | 97.34 | 19.0 |
| B/A | A: release recipe | 51,229 | 459.88 | 185.85 | 17.9 |

All four short screens passed: 145,434 operations, 205,006 requests,
4,493 verified terminal multipart cleanups, zero 5xx responses and no
reported mismatches. B reduced peak RSS by 20.0% and 21.9%. Its CPU seconds
per declared GiB rose about 6% in both orders. The denominator sums declared
request and response lengths; it is not a verified download-throughput
measurement. Neither order qualifies the read or write adoption gates.

The last mapping samples showed roughly 246 MiB of database pages on both
builds. Anonymous memory rose through all six load windows in **every** arm.
Passing the short-run thresholds does not establish a plateau. A production
change needs repeatable performance controls and sustained memory evidence
on the intended release profile, including the other supported architecture.

[Both orders, binary identities, resource windows, expiry and cleanup results](performance-evidence/2027-01/seeded-builds-2027-01-01.json)
SHA-256 `6430b9a903e7e06f89498108ccc9448493f1acb2171e96342b74b40ad39ed109`.

## 73. Mixed-soak file descriptors

**The original CI failure stands.** On `d751cca` the 165 resource
observations gave 69 → 104 mean open descriptors, +50.8% and +35.
Both limits tripped. The peak was 265 and all 892 terminal cleanups
verified. The job did not record descriptor classes, so it cannot establish
which handles caused that specific increase.

The §69 prefix had 2,696 samples above 200 descriptors. In 2,690 cases
the next sample was below 100. Means by third were 84.57, 84.80 and
84.77. A selected 165-sample window starting at index 2,863 illustrates
the problem: the middle third caught one spike above 200 and the last
third caught ten. Their means rose by 33 while their medians moved from
72 to 75. This is a sensitivity example, not an independent run.

An independent observer on the `5ee9981` release-profile fixture recorded
8,973 load samples at a nominal 20 ms interval. It saw 99 bursts at or
above 200 descriptors (median 101.4 ms, longest 345.7 ms). The peak of
277 included 66 root handles, 72 bucket handles and 59 unlinked files.
The last five idle seconds averaged 30.96 descriptors, maximum 31.
This is consistent with the one-second cleanup loop holding directory
and file handles through a shared barrier for up to 64 concurrent rows.
It does not prove that every transient came from cleanup.

The [revised measurement](testing-performance.md#296-benchmarks-and-load)
uses a separate clock for the FD means and retains both peak sources.
A deterministic 1.01-second burst cycle moves the sparse means from 69
to 108.2 without a growing baseline. A persistent 69 → 104 step must
still fail. No claim about RSS or the other readiness gates follows.

The revised driver passed two 180-second ext4 runs. The GNU debug arm
reported 82 → 82 FDs over 8,997 samples (longest gap 47.03 ms), with a
275 peak versus 266 on the sparse clock. The static release-profile arm
reported 83 → 82 over 9,000 samples (36.20 ms), with a 272 peak versus
265. The sparse means were 80 → 84 and 81 → 89. All 366 terminal cleanups
verified and neither run returned a 5xx. These are separate local runs,
not a reconstruction of the failed runner's missing observations.

[Original failure, sparse window, burst attribution and validation results](performance-evidence/2027-01/fd-sampling-2027-01-01.json)
SHA-256 `27f10dc94a6f502f5053eb329445047878d5e23f0892e2dec53809fb47954360`.

## 74. Single-executable allocator isolation

**Rejected. Keep the release allocator.** A diagnostic `ec5daaa` build
linked both allocation paths into one fixed-layout Linux x86-64 executable.
Z selected the pinned Zig C allocation entry points using `SmpAllocator`;
M selected musl. Both selections passed startup calibration. The binary,
executable mapping and stopped database snapshot hashes matched in all six
arms. Only the selector differed. The switch applies to wrapped allocation
calls, not private calls inside libc. No selector ships in Cairn.

On a two-vCPU, 3 GiB guest with ext4, FULL durability and default database
budgets, eight clients repeatedly overwrote and verified 64 keys. Each
fresh process warmed up for 1,280 pairs, idled 30 seconds, ran 10,240
4 KiB PUT/GET pairs targeting 32 pairs/s and idled another 30 seconds.
Growth compares the two idle medians. Server CPU covers both operations
per verified payload GiB. Each p99 uses 10,240 observations of that
operation in that arm, without pooling or retries.

| Arm | Idle anonymous MiB | Growth MiB | Peak RSS MiB | CPU s/GiB | PUT p99 ms | GET p99 ms | Starts >500 ms late |
|---|---:|---:|---:|---:|---:|---:|---:|
| Z control 1 | 115.47 | 79.51 | 362.11 | 254.85 | 520.533 | 4.297 | 292 |
| Z control 2 | 102.00 | 68.29 | 348.29 | 247.68 | 542.216 | 4.674 | 3,875 |
| Z first | 102.29 | 69.28 | 347.07 | 251.78 | 544.070 | 4.792 | 1,281 |
| M second | 61.30 | 38.45 | 308.06 | 272.77 | 525.422 | 4.777 | 1,175 |
| M first | 61.42 | 39.10 | 306.54 | 286.21 | 548.698 | 5.303 | 866 |
| Z second | 102.06 | 69.65 | 347.73 | 257.79 | 544.691 | 6.983 | 3,107 |

All 122,880 scored operations reconciled. Wall rates were within 2% of target;
late starts remain visible. M lowered idle anonymous RSS by 40.07% and 39.82%
but increased CPU per GiB by 8.34% and 11.02%. Both paired tails met the 5%
limit, but unchanged Z controls differed by **+8.77% GET p99**, so latency
does not qualify. Both allocators retained additional memory. The result
supports an allocator contribution, not a leak diagnosis or an end to the
memory hold. Reduce allocation demand in the existing paths instead.

[Build, mapping, seed and timing hashes, per-arm counts and rejection gates](performance-evidence/2027-01/allocator-isolation-2027-01-01.json)
SHA-256 `8ef92dee18157ecc3f60f95e317b455ec53f24341f954f505a1f120a12bf3b89`.

## 75. Request labels and cleanup ownership

`945dfa3` classifies admitted requests while the adapter's path and query are
still borrowed. It moves the bucket label into the usage rollup instead of
copying the entire target and then cloning the label. Cleanup groups successful
completions directly and moves the original rows into the Writer in batches
of at most 64. All physical jobs still finish before retirement begins.
The claim, quota, generation, lease and directory-sync checks are unchanged.

**Allocation counts only.** A was the `d751cca` GNU debug executable
(same server inputs as `ec5daaa`); B was the revised server. A disposable
Linux guest used `libmemusage` on tmpfs, in A/B then B/A order. Each GET
arm verified 1,024 signed 4 KiB responses over one connection and reconciled
the completed-body count. Short requests used a five-byte key and no query.
Long requests used a 900-byte key and a 2,055-byte query. The cleanup arms
started from copies of one stopped fixture after a 512-key batch deletion.
All four retired all 1,024 pending rows and left no version rows or bucket
files. No retries or production data were involved.

| Whole-process difference (A minus B) | A/B | B/A |
|---|---:|---:|
| Short GET: fewer allocation calls | 2,051 | 2,064 |
| Short GET: requested bytes saved | −50,717 | −62,311 |
| Long GET: fewer allocation calls | 3,076 | 4,148 |
| Long GET: requested bytes saved | 3,087,325 | 3,024,011 |
| Cleanup: fewer allocation calls | 5,429 | 5,480 |
| Cleanup: requested bytes saved | 560,420 | 399,725 |

Calls sum `malloc`, `calloc` and `realloc`. Totals include startup, workers
and shutdown. Short GETs used fewer calls but slightly **more** cumulative
bytes; there is no universal byte saving. These diagnostics do not establish
lower RSS, throughput, latency or a steady-state plateau on the release build.

[Per-arm heap counters and executable identities](performance-evidence/2027-01/owned-request-cleanup-2027-01-01.json)
SHA-256 `761004cef143569e5491a9e756f04be58e0579dc161b7e79561f58723b4a12c1`.

## 76. Ownership control and acknowledged-write visibility

**Comparison rejected.** Both static builds used the shipping allocator,
toolchain, lockfile, console and FULL durability. A was `5ee9981`, B
`945dfa3`. The §74 fixture assigned each key to exactly one client. Each
scored PUT had to succeed before the GET of that key, with no intervening
write. Each completed arm verified 10,240 pairs independently.

| Arm | Pairs/s | CPU s/GiB | PUT p99 ms | GET p99 ms | Starts >500 ms late |
|---|---:|---:|---:|---:|---:|
| A control 1 | 31.98 | 236.54 | 537.919 | 3.991 | 722 |
| A control 2 | 27.25 | 231.30 | 1,519.339 | 5.152 | 6,937 |
| A first | 31.96 | 234.37 | 502.937 | 4.445 | 780 |
| B second | 31.95 | 237.31 | 562.592 | 4.364 | 1,578 |
| B first | 31.97 | 239.87 | 542.145 | 4.177 | 854 |
| A second | — | — | — | — | — |

The second control missed the ±2% rate band at 32 pairs/s and both
unchanged-control p99s missed the ±5% band. In the completed A/B pair,
PUT p99 rose 11.86%. The last A arm stopped on a 200 GET whose bytes did
not match the acknowledged PUT. It produced no completed timing record.
Do not substitute observations or infer a causal latency change from this
run. The driver did not retain the mismatching body or ETag.

**Independent regression.** Both binaries could publish a stale zero
pending count after a fold removed the last row, released the overlay
lock and waited for failure bookkeeping. A concurrent PUT could insert
and acknowledge its row during that gap. The old zero then let reads and
per-key waits skip the new row. The regression test blocks bookkeeping
to force this ordering. It failed before `9286039` and passed after the
count was published inside the map write lock. The same test checks
initial tags. This establishes a real visibility defect, not proof of the
specific payload returned by the interrupted arm.

[Completed arms and unscored failure](performance-evidence/2027-01/ownership-control-2027-01-01.json)
SHA-256 `ea2e9731b7c16f755ecdd5bb1800bf05b818cf28ac281f3df11bd6f80564dd8d`.

### 76.1 Corrected release readback

The static `9286039` executable used the §76 shipping recipe and a fresh
ext4 fixture seeded with 1,382,400 activity rows. Eight clients owned
disjoint subsets of 64 keys. Unlike the failed control, each overwrite
used a unique 4 KiB payload derived from key and sequence. The driver
verified the exact bytes and ETag on the immediate GET and the same ETag
on HEAD before issuing another PUT for that key. It would stop and retain
the request IDs, lengths and expected/observed digests on a mismatch.

Both phases reconciled: 1,280 then 10,240 signed PUT/GET/HEAD sequences.
All 64 final versions matched after a clean restart. The index still held
64 distinct keys and 64 version rows; activity remained at 1,393,984
rows across restart. The guest was removed after unmount. This was a
correctness drill, **not** a replacement B/A arm or latency result.

On pinned Rust 1.101.0, both default and fast-I/O debug builds passed
the create/CAS/last-writer checks and independently verified 512 immediate
overwrites plus 2,048 signed PUT/GET/HEAD sequences per build. The signed
fixture also verified all 64 final keys after restart in each build.

[Regression, executable and signed readback receipts](performance-evidence/2027-01/overlay-visibility-2027-01-01.json)
SHA-256 `5513f200a5e3aa45dede57f611df65b891fdb690cd0a569454017a093d9c412a`.

## 77. Corrected mixed soak and forced guest shutdowns

**Short soak passed; sustained stability is open.** The §76.1 static
executable ran the mixed feature driver on ext4 in a two-vCPU, 3 GiB guest
seeded with 1,382,400 activity rows. In 2,400.8 seconds it served 110,152
requests and completed 78,158 workload operations with no reported errors,
byte mismatches or 5xx responses. All 2,410 terminal multipart cleanups
verified. Expired credentials were refused and the sweeper reclaimed
abandoned sessions. The 119,961 FD observations gave 83 → 83 mean FDs and
a 284 peak across both clocks.

Middle to last third total RSS rose 430.80 → 438.58 MiB (+1.8%); peak
443.09 MiB. Anonymous means over six load slices were 85.43, 146.72,
170.12, 174.97, 176.39 and 178.34 MiB. The final mapping sample showed
250.89 MiB of database pages resident. Anonymous RSS reached 173.93 MiB
after 120 seconds idle. The growth slowed but never reversed during
load. The history seed does not recreate hours of allocation churn.

**Virtual disk recovery passed.** A separate network-isolated VM ran the
same uninstrumented binary with an ext4 loop filesystem. The controller
forced the guest off without server shutdown three times, checking four
distinct boot IDs and the same disk UUID. It inspected both receipt copies
and quota before each server restart.

| Last witnessed state before forced stop | Verified after reboot |
|---|---|
| Cold stub after remote verification | Offline metadata preserved the exact version and ETag; payload GET remained denied. |
| Temporary grant after full restore | Offline full and ranged reads matched. Restart preserved the grant deadline. |
| Expired grant, eviction counter and exact stub | Offline GET remained denied; a second restore returned the original bytes with no orphan scratch. |

The TLS fixture used a persisted synthetic remote payload and fixed version.
The expiry deadline was backdated in the stopped fixture before live
reclamation. The host and physical storage remained powered. This tests
guest memory loss at witnessed boundaries, **not** host cache loss, torn
device writes or representative production hardware. Both guests were removed.

[Soak counters, mapped pages and boot/disk identity receipts](performance-evidence/2027-01/visibility-soak-cuts-2027-01-01.json)
SHA-256 `047714cd3c583d9f4815145642abdc07ce8fc98798c3efb8a810a8d42c58716b`.
