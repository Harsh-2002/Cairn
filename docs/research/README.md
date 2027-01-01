# Cairn I/O and storage research — closed

**Decision, 1 January 2027:** stop the six experiments. They are outside
the release scope. This is a record of what we learned, not a roadmap,
configuration guide or list of release prerequisites. The production
baseline at `59d1fd4` used portable reads, blocking staging, rustls and
local payloads. Its pre-existing optional Linux paths were not promoted.

## What changed the decision

| Experiment | Strongest evidence | Why we stopped |
|---|---|---|
| Plaintext sendfile | GET-first traffic used 48% less server CPU per GiB. A handback prototype recovered 20,000/20,000 eligible file sends on mixed connections. | PUT p99 rose 63.8% on XFS and 7.0% in interleaved blocks. Forcing reconnects also penalized mixed clients. |
| io_uring staging | Five alternating pairs: 1 MiB throughput changed −3.9% serial and +14.3% concurrent. Concurrent 8 MiB fell 13.7%. | File sync dominated 96.7–98.6% of sampled finalization. Fewer handoffs did not clear the CPU screen. Do not remove file or directory barriers. |
| Kernel TLS | Streaming cost 1.06% more CPU/GiB on a private network and 14.3%/14.7% more at 1/8 MiB on loopback. | Less user CPU moved work into the kernel. Shared-core throughput trials had no eligible matched pairs. |
| HTTPS file transfers | Private 1 MiB file sends saved 16.99% median CPU/GiB in five pairs. The small-read latency guard passed. | Loopback saved only 10.0–10.1%. The two large-file guards verified 59,994 and 59,999 of 60,000 scheduled reads. Missing control samples invalidate the comparison. |
| Remote archive and restore | Two TLS peers restored exact pinned versions despite replacement. The fixture recovered 272 restores and eight lost replies. Seven process-interruption cases and three forced guest shutdowns passed. | The host disk remained powered. Production-device behavior, retention costs, free space and recovery targets were never qualified. No eviction mode or archive schema is carried forward. |
| S3 over RDMA | Software RoCE demonstrated authenticated KV-cache reads, cancellation, queue teardown and survivor progress without guest-wire TCP. | Virtual operation did not establish hardware acceleration. A Mumbai H4D pair required 384 vCPUs against the project's 32-vCPU limit at the time. |

## What to avoid repeating

- **Compare against unchanged Cairn, not just another engine.** Frozen
  `cd5fb13` beat RustFS 1.1.0 in both orders on the ten selected workloads
  (27,234 requests). Unchanged Cairn beat the candidate in both orders for
  4 KiB PUT, multipart PUT and batch DELETE. These are fixture results,
  not claims about the shipped server. SQLite batch classification,
  metadata serialization, selective header copying and grouped cleanup
  were rejected or inconclusive.
- **Measure the work actually done.** Keep the same filesystem, durability,
  client, population and CPU budget. Run identical controls and both
  orders. Count actual file sends, fallbacks, resets and reconnects.
  Include kernel and proxy CPU. For this study a read win required 15%
  less CPU/GiB or 10% more throughput at equal CPU. PUT required 20%
  improvement at 1 MiB without more than 10% protected regression.
  Each p99 needed 10,000 successes per operation per arm, with at most
  5% regression. Never pool arms, replace misses or discard slow starts.
- **Separate pacing from service time.** The last missing slot followed
  an 11.44 ms late dispatch and a 16.48 ms GET. The clocks could not
  localize the cause. A network-free test of a 1 ms rather than 250 µs
  spin window completed 60,000 checks, but worst new dispatch delay rose
  9% and 25% and client CPU rose about six percentage points. This was
  not an HTTPS test.
- **Separate resident memory from live allocations.** The operator stopped
  the mixed run at 13 h 6 min. Its 44,923 samples peaked at 954 MiB;
  middle-to-final-third mean RSS grew 83.6%. There was no final workload
  verdict. A seeded fixture attributed about 202 MiB of 296 MiB RSS to
  database mappings. With mapping disabled and a smaller page cache,
  anonymous memory still grew 23.17 MiB over 14 cycles. Freeing 12.73 MiB
  of live SQLite allocations in another run returned only 788 KiB of
  anonymous RSS. Neither a leak nor a lasting plateau was established.
- **Do not change allocator on RSS alone.** The alternate build used
  20–22% less peak RAM but about 6% more CPU per declared GiB in both
  mixed-load orders. Switching just the wrapped allocator in one fixed
  executable lowered idle anonymous RSS about 40%, but CPU per verified
  GiB rose 8.34% and 11.02%. Identical-control GET p99 drifted 8.77%.
  Keep the current allocator. A later queue-reuse draft also failed to
  reduce whole-process allocations consistently across both orders.
- **A successful response is not a correctness proof.** One baseline
  GET returned HTTP 200 with unexpected bytes after a PUT. The harness
  retained no mismatching body. A separate forced interleaving proved
  that publishing an old zero after releasing the overlay lock could
  hide a later acknowledged row. Publish the count under the map lock.
  The corrected executable passed 11,520 signed PUT/GET/HEAD sequences
  and 64 restart checks. Its 40-minute seeded run served 110,152 requests
  with zero 5xx and 2,410 verified cleanups; anonymous memory still rose
  across six windows. None of these tests repairs the failed latency arm.
- **Preserve recovery and measurement boundaries.** A durable restored
  file cannot by itself authorize reads. Verify the remote version and
  content, publish permission through the Writer, revoke permission before
  reclamation, and verify quota before startup repair. Distinguish process
  death, guest reset and physical power loss. Descriptor sampling also
  needs its own clock: short cleanup bursts near a one-second scrape can
  distort the mean. Retain the higher peak and require complete coverage.

## What was retained

The independent changes cover read-after-write visibility, request-label
and cleanup-row ownership, sanitized diagnostics, request and body
accounting, bounded histogram maintenance, dashboard corrections, test
coverage and a web tooling dependency fix. Fewer allocation calls did not
always mean fewer allocated bytes. The experiments do not justify changing
runtime defaults or making performance guarantees.

## Original record

The research is frozen at [PR #274](https://github.com/Harsh-2002/Cairn/pull/274),
commit `5601a8346cad351672eb46e433c10aeac2930b87`. Use these immutable
references instead of copying the experimental tree into a checkout:

- [Decision log, scope and six acceptance checklists](https://github.com/Harsh-2002/Cairn/blob/5601a8346cad351672eb46e433c10aeac2930b87/docs/io-archive-goal.md)
- [Benchmark methods, failed controls and measurements, §§19–77](https://github.com/Harsh-2002/Cairn/blob/5601a8346cad351672eb46e433c10aeac2930b87/docs/benchmarks.md)
- [RDMA transport notes and hardware constraints](https://github.com/Harsh-2002/Cairn/blob/5601a8346cad351672eb46e433c10aeac2930b87/docs/rdma-research.md)
- [Original research report](https://github.com/Harsh-2002/Cairn/blob/5601a8346cad351672eb46e433c10aeac2930b87/reports/Cairn%20IO%20and%20archive%20research.md)
- [Numeric results and hashes](https://github.com/Harsh-2002/Cairn/tree/5601a8346cad351672eb46e433c10aeac2930b87/docs/performance-evidence) and [test harnesses](https://github.com/Harsh-2002/Cairn/tree/5601a8346cad351672eb46e433c10aeac2930b87/conformance)
