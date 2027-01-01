# Cairn I/O, archive and RDMA goal

## Goal to assign

Make Cairn a fast, dependable single-node S3-compatible store. Aim to beat a pinned current
RustFS release on all ten established workloads at matched durability. Reduce CPU per verified
GiB on direct and proxied downloads, improve durable upload throughput without sacrificing
serial or tail latency, and reclaim local disk only after proving that an archived version
can be restored from its exact remote bytes after a crash or index loss. Preserve S3 correctness,
bounded memory, tenant isolation and recoverable backups. Evaluate S3 over RDMA as workstream
six, with an evidence-based decision on interoperability, security, deployment and performance.
Keep external KMS integration out of scope.

**Completion rule:** record a measured win, a measured rejection or a specific blocker for every
experiment. A rejected experiment can close a research question, not a product requirement.
No unproven path becomes the default. Record the commit, evidence, limitations and next action
here after each milestone. Do not mark a workstream complete merely because it compiles.

## Scorecard

Baseline: `59d1fd4`. First implementation: `452825f`. [Research](../reports/Cairn%20IO%20and%20archive%20research.md)
and [paired evidence](benchmarks.md#20-pooled-read-screen-and-tls-qualification-2026-12-30).

**Release decision: hold promotion.** The frozen default build led RustFS in both
run orders, but the unchanged-Cairn control and mixed guard exposed regressions.
The supported write path remains blocking staging, and portable streaming remains
the general read path. Local archive eviction and the virtual RDMA profile have
different acceptance criteria from ordinary S3. Passing the conformance suite does
not replace the deployment-specific gates below.

### Final readiness matrix

**2027-01-01: four performance rejections, one external deployment gate and
one virtual transport pass.** No experimental path is promoted to the default
release. The **production-ready baseline** is the existing
[supported single-node release](support.md) with portable reads, blocking writes,
ordinary TLS and local payloads. The PR is not a replacement for that release yet.

| Workstream | Verdict | Decisive evidence | Required before promotion |
|---|---|---|---|
| 1. Pooled plaintext sendfile | **Failed acceptance** | [GET-first CPU/GiB −48%](benchmarks.md#40-where-the-https-cpu-cost-moved). The [isolated prototype](benchmarks.md#46-mixed-http11-handback-prototype) recovered 20,000/20,000 eligible sends vs [0 previously](benchmarks.md#32-mixed-pooling-after-removing-forced-reconnects), but PUT p99 rose 63.8% on XFS and [7.0% in the interleaved control](benchmarks.md#462-short-interleaved-blocks). | Preserve socket reuse and engagement with ≤5% p99 regression in both orders on a repeatable host. Draft excluded. |
| 2. Bounded io_uring staging | **Failed acceptance** | [Five pairs](benchmarks.md#23-local-write-qualification): median 1 MiB throughput −3.9% serial and +14.3% concurrent. Concurrent 8 MiB throughput −13.7%. [File sync](benchmarks.md#43-separating-file-sync-from-ring-handoff) dominated sampled finalization. | Require stable A/A storage controls, ≥20% at 1 MiB and no protected regression >10%. Retain file and directory barriers. |
| 3. Kernel TLS | **Failed acceptance** | Streaming cost [1.06% more CPU/GiB on the private network](benchmarks.md#59-mumbai-private-network-fixed-rate-comparison). Loopback: [1 MiB +14.3%](benchmarks.md#40-where-the-https-cpu-cost-moved), [8 MiB +14.7%](benchmarks.md#42-fixed-bytes-versus-fixed-requests). | Profile bulk kernel work before changing dispatch. Demonstrate an end-to-end gain including handshakes while preserving negotiation and fallback. |
| 4. HTTPS file transfers | **Failed acceptance** | [Mumbai 1 MiB file sends](benchmarks.md#59-mumbai-private-network-fixed-rate-comparison) saved 16.99% CPU/GiB in the median. [4 KiB stream p99 passed](benchmarks.md#62-private-small-read-latency-guard); [1 MiB p99 lacked a complete control](benchmarks.md#66-file-send-guard-with-dispatch-timestamps). Loopback [1 MiB](benchmarks.md#40-where-the-https-cpu-cost-moved) and [8 MiB](benchmarks.md#42-fixed-bytes-versus-fixed-requests) saved only 10.0% and 10.1%. | Confirm repeatability across target workloads. Qualify mixed proxy traffic, large file-send p99 and reset accounting before promotion. |
| 5. Remote archive and restore | **Externally blocked** | **Interoperability passed** on [two real Cairn nodes](benchmarks.md#39-two-node-archive-interoperability). [4 KiB through 16 MiB](benchmarks.md#48-real-peer-restore-size-and-eligibility) restored exactly; 16 MiB + 1 stayed local. [272 restores plus eight lost replies](benchmarks.md#29-archive-backlog-under-foreground-load), disconnected backup and [process exits across restore publication and expiry](testing-performance.md#294-crash-consistency-tests) passed. | Production eviction requires a representative power-loss test, retention and cost evidence and recovery objectives. No commercial S3 account is required for functional testing. |
| 6. S3 over RDMA | **Passed — virtual scope** | [Five live Software RoCE runs](rdma-research.md#cancellation-and-queue-pair-teardown) after the shutdown fix. Zero bytes credited to cancelled readers, 24 MiB on the survivor and 48/8 MiB clean. Independent capture saw no guest-wire TCP. | [Hardware validation is externally blocked](rdma-research.md#deployment-and-alternatives): a Mumbai H4D pair needs 384 vCPUs against a 32-vCPU project limit. Production packaging and hardware speedups remain unverified. |

**Decision rules.** Production-ready requires all applicable gates on the candidate,
including required CI, rollback and workload evidence. Failed acceptance means a
measured threshold was missed, even when some measurements were favorable. Externally
blocked means a specified acceptance test requires resources or decisions outside this
checkout. Passed — virtual scope means the requested software transport is verified;
it does not imply production packaging or measured hardware acceleration.
Revisit the affected rows after changes, preserve
previous results and identify the exact binaries tested. Never average unmatched arms.
Run `python3 -B conformance/check_readiness.py` to reconcile the six decisions
against the retained evidence. The check fails on a missing arm, an unsubstantiated
promotion or a mismatched evidence digest. A passing check verifies the report,
not the suitability of any feature for production.

**Cross-cutting release blockers:** reproduce the [small-write and delete findings](benchmarks.md#27-unchanged-cairn-control)
under repeatable load, investigate [XFS small PUT cost](benchmarks.md#28-local-small-write-and-delete-control),
and resolve the [disk-backed anonymous-memory trend](benchmarks.md#475-smaller-page-cache-on-the-static-build).
The [same-allocator comparison](benchmarks.md#76-ownership-control-and-acknowledged-write-visibility)
also missed control stability, exceeded the paired PUT tail limit and stopped
on an incorrect readback in the baseline. Keep this result rejected even
after the separate overlay race fix. Require exact post-ACK visibility
and independent latency qualification on a corrected candidate.
The absolute leak threshold passed but anonymous RSS grew through all six windows
on both tmpfs and ext4. [Releasing 12.73 MiB of SQLite allocations](benchmarks.md#57-connectionless-sqlite-allocation-observations)
returned only 788 KiB of anonymous RSS. [Two loads on the same process](benchmarks.md#60-repeat-load-on-one-process)
showed +27.66 and +29.18 MiB RSS growth across their load windows despite
120 seconds idle in between. At [64 fixed keys](benchmarks.md#61-fixed-key-memory-control)
RSS grew 10.02 MiB during overwrites and 1.82/0.67 MiB during read-only
stages. The [13-hour prefix](benchmarks.md#69-partial-endurance-and-allocation-controls)
exceeded both RSS growth thresholds. It was stopped by request; no final
workload verdict exists. The [allocation controls](benchmarks.md#691-fixed-key-controls)
distinguish resident mappings from live allocations but do not establish
a plateau. [Uninstrumented builds](benchmarks.md#711-build-profiles-without-the-observer)
showed lower anonymous growth with an alternate static link in both orders,
but both builds still grew with defaults. The [seeded mixed comparison](benchmarks.md#72-seeded-mixed-workload-in-both-build-orders)
confirmed lower peak RSS at about 6% higher CPU per declared GiB. All
four arms showed rising anonymous memory. The [single-executable isolation](benchmarks.md#74-single-executable-allocator-isolation)
rejected the allocator switch: CPU/GiB rose 8.34% and 11.02%, and control
GET p99 drifted 8.77%. Keep the shipping build, memory hold and 72-hour
release-candidate soak gate. The [corrected 40-minute mixed workload](benchmarks.md#77-corrected-mixed-soak-and-forced-guest-shutdowns)
passed its short-run checks; six rising anonymous RSS means still preclude
a plateau claim.

### Milestone log

| Revision | Evidence | Decision |
|---|---|---|
| `452825f` | Rust 1.101: 1,861 nextest passes (183 blob + 1,678 other), five skipped; both Clippy profiles, doctests, RustSec, web and installer checks passed. [Read and write measurements](benchmarks.md#20-pooled-read-screen-and-tls-qualification-2026-12-30). | Keep optional I/O off by default. The proxy result and ring-write regression need separate follow-up. |
| `da1ac12` | Acceptance criteria recorded. Confirmed the official RustFS 1.1.0 GNU and Warp 1.8.2 executable digests against [the previous campaign](benchmarks.md#19-paired-warp-comparison-vs-rustfs-110). | Start remote-only recovery drills and prepare a fresh comparison; do not reuse old scores as candidate results. |
| Remote-only fixture | `python3 -B conformance/archive_restore.py --bin target/debug/cairn` passed lost-ack recovery, full remote verification, physical file replacement, loss of the index row, failed readbacks, temporary restore, expiry, second restore, deletion and disconnected snapshot restore. | The 1.07 s second restore used a loopback fixture and one-second scan interval. It is not a provider latency estimate. |
| `6f430a3` | [RDMA primary sources and test matrix](rdma-research.md). Both development host and Slate: `/sys/class/infiniband` had zero devices. | The later virtual lab supersedes the research-only decision. A physical trial still requires a matching client and fabric. |
| Recovery review | A second-restore race produced `409 OperationAborted` after re-eviction. Removed the redundant post-exchange receipt write. Replayed the drill after deleting the transition rule: GET stayed blocked through expiry; the second restore passed, with exactly one quota charge after index rebuild and zero after deletion. | `74bcc0c` supersedes the old deadline fence with a distinct `Expired` claim. Require single-shard FULL SQLite and a final receipt CAS before exchange. |
| Harness qualification | 13 offline tests for `goal_compare.py` and `goal_reads.py` passed. A five-second transport screen delivered all 40 scheduled 1 MiB GETs in each of seven arms, but six arms had fewer than 20 CPU ticks. | Use longer scored windows. Do not quote the five-second screen as a speedup. |
| `cd5fb13` | Isolated drills passed S3 lifecycle, objects, versioning, archive, backup, authorization, Object Lock, multipart, encryption, checksums, console session, shares and CLI/MCP. The upgrade drill from the `59d1fd4` source build verified lock preservation, incompatible-reader refusal and rollback. Three SIGKILL rounds recovered 456 + 455 + 451 acknowledged PUTs and multipart layouts. | This is process-kill evidence, not power-loss evidence. No production data was migrated. |
| `cd5fb13` release build | SHA-256 `35796c64355dbe87367b7480c7cfb281550649acd708cb13c9f49deeda48ca05`. Repeated the cold-only and rollback drills. A disposable 24 MiB tmpfs with 64 KiB left could not fit the 256 KiB restore. After two healthy remote responses the identical stub, pending receipt and GET denial survived; freeing space restored exact bytes on retry. | A separate 180.8 s development-build mixed soak completed 28,003 operations with no errors, 177 healthy probes and all three abandoned uploads reclaimed. Not a long-duration production soak. |
| Process-death gate | Linux 6.1.0-59-cloud-amd64 in a disposable guest: a frozen ext4 io_uring write kept the node and file locks through pending SIGKILL. Cleanup refused the live staging path; after thaw and reap, exact cleanup succeeded. | A transient stack sample previously failed although the diagnostic still showed `io_write` in `percpu_rwsem_wait`. Require the same positive post-signal witness within the existing deadline; never infer success from timeout. |
| Fixed-rate reads | [37 arms](benchmarks.md#21-fixed-rate-http-and-https-reads), 19,512 verified GETs, zero transfer errors. Four unmatched arms retained. | No default enablement. No p99 claim. |
| Pinned validation | Rust 1.101: 190 blob and 1,685 other nextest cases passed, five skipped. Both Clippy profiles, formatting and doctests passed. After correcting the migration fixture, the final workspace retest recompiled both metadata crates. | The privileged kernel teardown test ran separately, as recorded above. |
| Reader isolation | On the `6f430a3` transport build a slow 8 MiB GET retained the old bytes across overwrite, the next pooled GET read the replacement, the second part of a multipart object matched its 206 range, a 304 was bodyless and a signed HTTP/2 GET returned the right bytes without entering sendfile. | Add these assertions to the existing keep-alive gate. |
| Linux compatibility | Both `fast-io` musl debug ELFs were static with zero dynamic dependencies. x86-64 passed the pooled and HTTP/2 checks. ARM64 under a full emulated Linux 6.1 kernel served a signed 1 MiB PUT, GET and byte range, with two actual sendfile completions. | The userspace-only emulator could not implement `openat2`; the full guest exercised it without bypassing the storage guard. This is not ARM hardware performance. |
| TLS failure injection | All seven tests in `ktls::tests` passed with the Debian 6.1 software TLS modules loaded inside a private guest. The partial-install test configured TX, forced RX failure and received no HTTP bytes. Guest counters: `TlsTxSw=13`, `TlsRxSw=12`. | The feature remains gated to eligible connections. |
| Small-object latency | [Development-host guard](benchmarks.md#211-small-get-latency-guard-on-the-development-host): 100/s missed two control slots. At 50/s both arms verified 10,000 requests; 4 KiB p99 was 6.632 / 3.980 ms. | One qualified local pair; the cloud small-object guard remains unqualified. |
| Archive integration review | Found a stale renewal race and a collision between legacy payload bytes and the stub marker. The SQLite Writer regression passed both expiry/renewal orderings and a second restore after the new `Expired` claim. | Recheck restart and snapshot semantics with both fixes before acceptance. |
| Archive fault drill | [Restart and capacity evidence](benchmarks.md#22-archive-recovery-and-space): the full inode with a pending receipt remained gated, SIGKILL after expiry claim preserved the old reader, and the second restore returned exact bytes in 1.13 s after restart. | One synthetic version. Production backlog, cost and concurrent configuration changes remain unqualified. |
| Archive review fixes | 16 sidecar-rebuild and 10 archive-filtered tests passed. Legacy raw multipart files matching either marker or a complete stub require matching indexed identity, length and encoding. SQLite rejected publication after a replication, target, Object Lock or TTL change. | Retain the fail-closed behavior for unresolved stubs. |
| Static release-profile builds | Rust 1.101, Zig 0.16.0 and cargo-zigbuild 0.23.0, default features: both musl ELFs had no dynamic dependencies. x86-64 passed the original archive/backup drill. ARM64 under QEMU Linux 6.1 passed startup, signed PUT and exact full/range GETs. | [Build identities](benchmarks.md#221-linux-build-identities) predate the archive review fixes; these are portability checks. |
| `f010730` ring qualification | [96 arms](benchmarks.md#23-local-write-qualification), 20,160 objects verified. Median 1 MiB throughput −3.9% c1, +14.3% c16. A real 256 KiB kernel batch stopped at a 128 KiB file limit; retries and publication failed closed. | Reject adoption: both medians missed +20%, protected metrics regressed and A/A was noisy. |
| Cold GET screen | [384 verified GETs](benchmarks.md#24-page-cache-cold-gets), 160 sendfile completions, zero resident bytes required before each sample. | Median latency −0.3% vs 12.5% control variation. No cold improvement established. |
| Exchange barriers | Eight interruption/retry cases passed across both directions. On XFS the 128 KiB restore had 135,168 bytes staged and a 4,096-byte old stub at the file-sync barrier. | Per-object space only; no provider price or fleet backlog estimate. |
| `c5270a9` blob verification | Pinned `io-uring` blob suite: 197 passes and two fixture errors on the guest overlay. Both retests passed using `CAIRN_REFLINK_TEST_DIR` on tmpfs. All five assembly tests separately passed with `CAIRN_REQUIRE_REFLINK=1` on local XFS. | The guest checks fallback; XFS is the positive clone check. |
| `c5270a9` review gate | Matched hashes for all 62 changed non-document crate and Cargo files in the isolated build. Rust 1.101: 1,687 non-blob tests passed, three skipped, plus the blob results above. Formatting, both Clippy profiles and doctests passed. The live `fast-io` build passed pooled, HTTP/2, rustls rotation, abort and cold backup drills. | The ordinary VM used TLS fallback. Its listener pass is not kTLS evidence. |
| Pending restore recovery | [16 versions](benchmarks.md#222-retry-backlog-after-process-death) remained gated through two bad responses each and SIGKILL. All returned exact distinct bytes after restart in 1.134 s. | Synthetic local backlog only. |
| `cd5fb13` vs RustFS 1.1.0 | [All ten workloads](benchmarks.md#25-cairn-cd5fb13-vs-rustfs-110) led in both orders. All 40 arms passed, 27,234 requests, zero reported operation errors, matching canaries and strict RustFS bucket readbacks. | Default-feature candidate, not the subsequent review commit. No qualified p99 or power-loss equivalence claim. |
| Slate TLS listener | `goal_tls.py --require-ktls` passed rotation during a live file transfer, interrupted handshake, mid-transfer reset, healthy pooled recovery and AES fallback. The test TLS module was removed; all four monitored services were active. | Software TLS only. No evidence of NIC offload. |
| Mixed guard | [84,000 verified GETs](benchmarks.md#26-mixed-connection-and-latency-guard). Per scored arm, 20,000 non-GET closes forced 20,000 new sockets. The 1 MiB GET p99 regressed 9.9% and 9.0%. | No promotion. A new design must preserve mixed pooling without sacrificing engagement. |
| Benchmark tables | Recomputed all 20 means from unrounded scores and matched both three-column, ten-row tables. Website staging commit `7f810e5` passed check, build and dependency audit in an isolated Node 26.13.0 VM. | Publish the website after its methodology link is available on main. |
| In-flight archive conflicts | `goal_archive_races.py` paused a real TLS provider GET. Signed delete and bucket recreation won during both transition and restore; only the replacement version was readable after restart. A newly added expiration tag won over a pending transition, leaving the original version hot behind a delete marker. | All three passed. Keep the race and backlog drills in the existing validation job. |
| Unchanged Cairn | [60 control arms](benchmarks.md#27-unchanged-cairn-control) passed with 61,855 requests and no operation errors. Versus `59d1fd4`, `cd5fb13` lost both orders on 4 KiB PUT, multipart PUT and batch DELETE, won both on HEAD and multipart GET, and split the other five. | No across-the-board improvement claim. A/A ranged from 0.458× to 1.498×. Require a stable non-burstable host for release attribution on the final revision. |
| `ee968e6` | [PR #274 CI](https://github.com/Harsh-2002/Cairn/actions/runs/52638700688) passed all 66 jobs after two macOS ARM64 capacity cancellations. | This evidence predates the stability follow-up. Keep production on the existing release. |
| Expiry eligibility | Found that expiry used the ordinary restore savepoint after a separate policy read. Added an explicit due-time claim and repeated the eligibility checks on retry. The focused SQLite test, SQLite/libSQL/Turso/in-memory parity test and end-to-end expiry/restart drill passed. | Keep a separate startup receipt check for stubs that already exist. |
| Configuration and crash boundary | The SQLite fence test held a detached I/O lease while blocking replication and versioning changes and allowing CORS to commit. `goal_archive_crash.py` verified locked replacement inodes and SIGKILL before and after rename for eviction and restore. Versioning stayed enabled through the conflicting request and restart; exact bytes, quota and version identity recovered. | These four process deaths exercise real file jobs; they do not emulate loss of volatile drive caches. |
| Local XFS control | [24,000 objects](benchmarks.md#28-local-small-write-and-delete-control) verified in 12 arms. The frozen candidate trailed baseline on every 4 KiB PUT pair (median −3.6%). DELETE split the pairs and had substantial control variability. | Investigate the small PUT path; do not attribute the paired difference solely to the Writer. |
| Virtual RDMA | [Two guest lab](../conformance/rdma/README.md) delivered 8 MiB across 512 synthetic prefix tokens. The two peers matched 150 and 17 completions by direction; 8,945 RoCEv2 packets, zero TCP on guest Ethernet. Six offline cache tests passed. | Isolated TLS-over-verbs transport, no claim of GPU offload or performance. |
| RDMA cancellation | Killed the decoder relay after one byte. Added a bounded inactivity deadline after the first run exceeded the server wait. The rerun rejected partial data, issued no success receipt and passed ordinary HTTPS recovery. A fresh boot passed with 152/17 completions and 8,820 RoCEv2 packets, zero TCP packets on the wire. | Keep the negative case and the clean replay in the [lab procedure](../conformance/rdma/README.md). |
| Stability gate | Isolated Rust 1.101 validation passed formatting, both Clippy profiles, doctests and 1,887 nextest cases (199 `io-uring` blob and 1,688 other; eight skipped). The `fast-io` listener passed archive recovery, the 16-version queue and all three in-flight conflict drills. | The workspace pass preceded the two test-only `failpoints` hooks. |
| `6ae586f` armed build | Matched all 63 changed non-document crate and Cargo files against the pinned guest. Formatting and all-feature Clippy passed. The `failpoints` binary passed the four rename crash windows, expiry SIGKILL, disconnected restore, 16-version queue and all three in-flight conflict drills. | Executable SHA-256 `28326ef96959758f0667d3d6701ef246c399211b790f44abd714e5207e983fef`. Both disposable test VMs removed. |
| `c374611` | [All 66 validation jobs passed](https://github.com/Harsh-2002/Cairn/actions/runs/52677961232), including KV identity checks and both archive rename crash windows. | Prior head only. |
| Two-tenant virtual RDMA | [Pressure and cancellation](rdma-research.md#two-concurrent-decode-workers) verified 48 MiB across two tenants. With one decoder killed mid-block, the other verified 24 MiB and readiness remained healthy. Eight offline tests cover KV semantics and evidence rejection. | Two fixed lanes, 256 KiB registered message buffers per guest. Physical performance and general admission remain unqualified. |
| Archive review | Reclaim only prior stub materializations on expiry. Guard delayed GET and copy opens across replacement, skip unreferenced deleted stubs only with matching cleanup debt, and fence stale replication backfills. The four protocol tests and four-store parity check passed, including genuine truncation and delayed opens. | Preserve existing grants on renewal. Never infer that a retained original is disposable from an expired deadline. |
| [Archive paging and outage](benchmarks.md#29-archive-backlog-under-foreground-load) | 272 pending versions, eight lost acknowledgements, SIGKILL and ongoing foreground reads/writes. All versions verified in 9.808 s after the fault cleared. Exactly one provider PUT per version. | Validate real provider retention and pricing separately; capture retry costs. |
| `ff95271` | The retained-original regression verifies access expiry without a new eviction after rule removal. The conflict, snapshot and rebuild tests check replication isolation, delayed reads, exact cleanup ownership and unchanged 500 behavior for genuinely truncated files. | A reader already holding the old inode finishes on it. An open delayed until after reclamation must not read a stub. |
| `527d17f` | All eight ring tests passed, including cancellation before submission, a full slot and a subsequent byte-exact commit. Mixed-method connections now stay open under the ordinary HTTP handler. The pure GET pool retained 20/20 sends; the mixed functional test retained two sockets but used sendfile for only 1/9 eligible GETs. | Fewer reconnects cost sendfile coverage. Do not promote this transport without passing both latency and engagement gates. |
| Real kTLS pressure | On Linux 6.12.122, all four transfers in a stalled wave were counted as successful after a reset. Checking for pending socket errors and disconnection before reporting success fixed the observed misclassification. [The isolated guest](../conformance/kernel_tls_guest.sh) then passed 12 resets, three shed requests and six exact recovery ranges per transport. | `TlsTxSw=25`, `TlsRxSw=25`. A successful kernel write still cannot prove end-client receipt. |
| Ring saturation | [Real-ring pressure](../conformance/goal_ring_pressure.py) passed three waves of 72 partial signed PUTs. Each wave observed 64 staged 256 KiB batches, healthy reads and readiness, zero remaining aliases after resets and exact subsequent publication. Server high-water RSS was 77,856,768 bytes. | Debug binary `094df6a279fb02f7269a93c8164c1284d6861e5306ee4859d3a16b7cac5f920f`. The 16 MiB batch budget is not a process RSS limit or throughput claim. |
| `527d17f` pinned gate | Rust 1.101 formatting, both workspace Clippy profiles and doctests passed. Nextest: 200 `io-uring` blob tests plus 1,692 other cases passed, eight skips, no failures. | The later kTLS socket check and the added delayed hot-version test require separate verification. |
| `b3d7a7d` pinned follow-up | All 66 changed non-document crate and Cargo file hashes matched the isolated guest. Formatting, all-feature Clippy, five archive protocol tests, 16 fast GET tests, the armed rename and expiry crash drills, live conflicts, cold backup, outage smoke, pooled transfer and TLS recovery passed. | The ordinary guest used rustls. The [separate kernel guest](benchmarks.md#30-stalled-transfers-and-kernel-tls) verified positive software offload. |
| `527d17f` pooling replay | [All 84,000 reads verified](benchmarks.md#32-mixed-pooling-after-removing-forced-reconnects), zero response closes. The driver exited nonzero for lost file-transfer coverage and one HEAD p99 regression. | Keep ordinary streaming. The [HTTP transport analysis](../research_notes/GET%20PUT%20root%20cause/zero-copy-design.md#5-option-4--hyper-1x-transport-hooks) explains why simply handing an active mixed connection back is not supported. |
| [Extended mixed soak](benchmarks.md#31-extended-constant-load-soak) | 1,080.8 s, 103,436 operations, no 5xx or mismatches, 3,099 cleanups confirmed. Verified STS expiry and the abandoned-upload sweep. | Passed existing thresholds. RSS grew 16,421 KiB (+11.2%); check the trend on longer, disk-backed runs. |
| [8 MiB HTTPS](benchmarks.md#33-large-https-reads-and-fresh-connections) | 25/25 matched arms, 750 verified GETs. The proxy cleared the CPU target on a dedicated read pool. Native kTLS missed it. A separate 800-connection diagnostic verified all bodies. | Do not promote based on proxy-only CPU. The frozen connection diagnostic predates ALPN support. |
| [Memory attribution](benchmarks.md#34-anonymous-memory-follow-up) | A second 18-minute run verified 120,337 operations, 3,639 terminal cleanups and zero 5xx. Anonymous RSS rose 17.6%; file-backed RSS was flat. | The absolute leak gate passed. A sustained plateau is still unproven. |
| Protocol dispatch | Both listeners bind negotiated HTTP/1.1 and HTTP/2 to the corresponding parser. Focused tests passed in default (5) and fast-I/O (16) builds, with one required-kernel test skipped on the development host. | Keep the no-ALPN diagnostic separate from negotiated connection measurements. |
| `044c4ae` fresh TLS | [Strict ALPN](benchmarks.md#332-fresh-connections-with-negotiated-http11) passed all 800 scored requests and 64 warm-ups. The three paired candidate arms recorded 300/300 handoffs and verified 300 streamed responses. | Paired CPU was 67 vs 73 ticks. No CPU improvement established or p99 claim. |
| `044c4ae` pinned gate | Rust 1.101 formatting, both workspace Clippy profiles and doctests passed. 200 ring-enabled blob tests and 1,694 other tests passed (eight skips). The separate `fast-io` server suite passed 412 tests (three skips), including negotiated protocol dispatch on both listeners. Armed rename crashes, slow readers and pooled HTTP/2 fallback passed. | Server feature runs overlap the workspace suite; do not add their counts. The ordinary guest used rustls; positive kernel results used the separate lab. |
| [Stage attribution](benchmarks.md#35-staging-cost-attribution) | Verified 2,688 objects, 12 arms and seven timing samples per arm. Serial finalize averaged 8.975 ms blocking vs 14.982 ms ring; c16 reversed direction. Added sampled ring flush, queue, sync and rename timers. Nine ring tests passed, including a failed rename after successful sync. | Preserve the five-pair rejection. Do not infer kernel time from inclusive finalization. |
| Ring timing export | The real-ring debug server `68e13402…` verified 64 MiB and exported exactly two samples each for flush, queue, sync, rename and directory sync. | This checks instrumentation, not a speed improvement. |
| [40-minute memory follow-up](benchmarks.md#37-forty-minute-load-and-idle-memory) | 250,765 operations, no reported mismatches or 5xx, 7,523 cleanups confirmed. Anonymous RSS rose 18% between the middle and final thirds. It was still 192,492 KiB after two minutes idle. | Hold memory acceptance; isolate cache and allocator effects before changing defaults. |
| Mixed HTTP/1.1 dispatch review | The current Hyper connection API does not return the transport at an ordinary request boundary. A bounded one-request view would need to distinguish a synthetic end of input from a real disconnect and retain all pipelined bytes. | Keep the [mixed replay](benchmarks.md#32-mixed-pooling-after-removing-forced-reconnects) rejection. Require normal routing, complete input and output, no duplicate dispatch, exact bytes after HEAD and PUT, and a successful file send for each eligible GET before adopting a replacement. |
| Isolated handback prototype | The corrected draft pins HTTP/1 and passed partial flush, timeout, FIN, reset, shutdown and pipelining tests. [Both run orders](benchmarks.md#46-mixed-http11-handback-prototype) showed 100% handback and eligible sends. | Excluded. XFS failed one PUT tail. [Removing disk latency](benchmarks.md#461-storage-isolation-control) still left one pair above the limit for PUT, small GET and HEAD. |
| `81518c2` SQLite batch cost | [Rejected and reverted](benchmarks.md#45-sqlite-writer-classification-control). Avoiding the separate archive check in FULL mode gave −2.0% paired median 4 KiB PUT throughput and −0.2% batch DELETE across 24,000 verified objects. | Keep the independent archive check. The retained test verifies NORMAL → FULL → NORMAL through a rejected archive receipt surrounded by cleanup-only batches in both modes. |
| [4 MiB page-cache control](benchmarks.md#38-sqlite-page-cache-control) | 266,271 operations, no reported errors. Anonymous growth fell to 2.2%, while shared RSS grew 14,633 KiB. Total final-third RSS exceeded the default run. | Keep the default pending allocation and database mapping evidence. |
| `044c4ae` [real S3 peer](benchmarks.md#39-two-node-archive-interoperability) | Both builds restored the pinned version after an outage with a newer destination version present. Offline backup recovery succeeded without a provider connection. | Include the real peer in full CI alongside provider fault injection. |
| `044c4ae` [virtual RDMA recovery](rdma-research.md#cancellation-and-queue-pair-teardown) | Four single-reader shutdown timeouts. Two timed runs stalled destroying the queue pair. Explicit local error transition before destruction fixed all three cancellation trials. Both clean replays passed. | Keep the 45-second server guest exit deadline and require both endpoint receipts, clean shutdown and independent packet capture. |
| `044c4ae` [six-path comparison](benchmarks.md#40-where-the-https-cpu-cost-moved) | 7,200 scored bodies verified at matched rates. Plaintext fast streaming saved 2.1%, plaintext sendfile 48.0%. The kTLS file path saved 22.1% against kTLS streaming but only 10.0% against rustls. | Use rustls as the native reference. Investigate why the kernel cost outweighs user-space savings. |
| [Heap control](benchmarks.md#41-database-and-heap-attribution) | 257,150 operations, 7,770 cleanups, zero 5xx. A diagnostic trim after idle reclaimed 42.75 MiB of anonymous RSS. The activity table and indexes accounted for 99.65% of measured B-tree growth. | Distinguish reclaimable allocator pages from heap allocations. Confirm steady state on a disk-backed release build. |
| `044c4ae` [constant volume](benchmarks.md#42-fixed-bytes-versus-fixed-requests) | 900 GETs matched rate. Mean extra streaming system cost over plaintext remained 53.0 ticks at 8 MiB vs 55.2 ticks at 1 MiB per 240 MiB. | Five plaintext file-send arms fell below CPU resolution; all native arms qualified for measurement. |
| `01d4361` [finalization split](benchmarks.md#43-separating-file-sync-from-ring-handoff) | 2,688 one-MiB writes verified. Handoff averaged under 0.05 ms; file sync consumed 96.7–98.6% of sampled finalization time. Concurrent A/A throughput ratio 0.640. | Investigate storage variance before changing batching. Sparse wall times do not establish device latency. |
| `044c4ae` [equal-CPU throughput](benchmarks.md#441-slate-result-no-eligible-comparison-pairs) | 10,421 verified GETs. Both controls passed. All 15 comparison arms recorded throttling and missed one or more CPU windows. | Inconclusive: no eligible pairs. Retain the matched-rate rejection. |
| `c374611` hosted validation | [All 66 jobs passed](https://github.com/Harsh-2002/Cairn/actions/runs/52677961232). | Applies to that revision only. |
| `a75d61e` pinned validation | Rust 1.101 format, both workspace Clippy profiles and doctests passed. Nextest: 201 ring-enabled blob cases and 1,695 other cases passed, eight skipped. The separate `fast-io` server suite passed 412, three skipped. Real peer, four rename crash windows, provider conflicts, backlog smoke, 12 resets, three stalled-reader timeouts and six recovery ranges passed. | Excludes the rejected handback draft. The guest used rustls fallback; positive kernel engagement was measured separately. |
| [Interleaved handback control](benchmarks.md#462-short-interleaved-blocks) | 120,000 GETs verified over alternating blocks. Pair 2 PUT p99 rose 7.04%; identical controls differed by 14.43%. | Keep the guard. Resolve control variance before attributing the tail difference. |
| [Disk-backed pilot](benchmarks.md#471-fixture-verification) | The §37 debug build ran on ext4 over a virtual disk: 5,600 operations, 176 verified cleanups, zero 5xx or mismatches. Guest disk counters advanced throughout. | Fixture pass only. Anonymous RSS rose 18.3%; session expiry was skipped at 181 s. Require a sustained release-profile run. |
| `d3a0419` [mixed request timing](benchmarks.md#472-mixed-put-sync-overlap) | Static musl build, 1,024 timed overwrites and 2,048 byte-verified GETs. Sync calls overlapped 97.36% of measured PUT wall time and 98.03% for the slowest 52. | Separate object, bucket and cleanup costs. Overlap is not causation; no fsync removal or p99 claim. |
| `d3a0419` hosted validation | [All 66 jobs passed](https://github.com/Harsh-2002/Cairn/actions/runs/52721604713), including the required check and the two-Cairn archive step. | Applies to the published PR head, not later evidence changes. Performance and endurance gates remain independent. |
| `d3a0419` [static disk soak](benchmarks.md#473-static-release-profile-on-ext4) | 70,644 operations, 100,050 requests, 2,162 cleanups, no reported errors. Anonymous RSS rose 18.9% and fell only 992 KiB after idle. | Memory hold. The behavior also occurs with musl on disk; isolate the page-cache budget on that same build. |
| `d3a0419` [4 MiB disk control](benchmarks.md#475-smaller-page-cache-on-the-static-build) | 80,143 operations, 112,825 requests, 2,479 cleanups and zero 5xx. Anonymous RSS rose 49.3% from a lower starting level. Peak and idle total RSS both exceeded the default run. | Keep the default. A smaller cache alone did not establish steady state. |
| `d3a0419` [directory isolation](benchmarks.md#476-separate-bucket-directories) | With fresh writes and overwrites separated, all 219 extra bucket syncs and all 521 observed successful unlinks were in the overwrite bucket. | Evaluate coalescing cleanup work without dropping any claim's barrier. Overlap alone does not quantify savings. |
| `d3a0419` [sync split](benchmarks.md#474-separating-object-and-directory-syncs) | 512 fresh PUTs and 512 overwrites each overlapped a root, staged-file, bucket and final-object sync. 199 intervals included more than one bucket sync. | Attribute these additional operations with separate bucket directories. Preserve both file barriers. |
| [Archive sizing](operations.md#sizing-a-versioned-archive-destination) | Reconciled all 1,525 requests in the recovery drill, including 693 responses with status 503. Uploads consumed 36,700,440 bytes; readback and restore delivered 72,352,296 bytes. | Count traffic in both directions and every retained generation. These are fixture inputs, not cloud prices. |
| [Metadata CPU experiment](benchmarks.md#49-metadata-finalization-cpu-control) | Default blob tests: 60 passed; ring-enabled: 62 passed, two benchmarks ignored. 120,000 writes verified. Median CPU −1.6%, throughput −2.7%, PUT p99 +9.8%; identical p99 controls differed by 16.6%. | Rejected before the disk trial. Avoiding duplicate encoding and plan validation did not provide sufficient benefit. |
| [Header-copy experiment](benchmarks.md#50-mixed-dispatch-header-copy-control) | 120,000 verified HEAD handbacks, 12 byte-exact closing sendfile GETs, zero reconnects. Wide-header CPU fell 4.02–5.42% but p99 rose 30.55% in reversed order. | Rejected. Minimal-request CPU differences were smaller than control variation. |
| [Grouped cleanup](benchmarks.md#51-grouped-cleanup-barriers) | Cancellation and failed-sync tests passed. 3,072 PUTs and 6,144 GETs verified, with 265 unlinks and zero outstanding debt per arm. Bucket syncs fell 3.27–5.26%; median PUT latency rose in both orders. | Rejected. Keep the existing shared coordinator. No p99 claim. |
| [Terminal SQLite release](benchmarks.md#52-terminal-sqlite-memory-release) | 79,212 verified operations. Anonymous RSS rose 23,861 KiB between thirds. Releasing pager memory on one Writer and eight readers after idle returned 792 KiB of RSS, with no control drift. | Memory hold. This measures resident reclamation, not live pager allocation. |
| [PUT trace control](benchmarks.md#53-put-tail-attribution-and-observer-control) | 10,000 PUTs per arm, 10,000 exact ordinal joins. The p99 difference was +8.49%; slow requests clustered in both modes. | Inconclusive. Require a stable A/A timing control before using the measured server-stage share to select a fix. |
| [PUT handler boundary](benchmarks.md#531-lower-overhead-handler-boundary) | Three 10,000-PUT arms, two identical controls and one capture. All three p99 guards passed. 92.32% of excess time in the 100 slowest captured PUTs fell inside the server handler. | Separate worker queueing, file work and scheduling. This does not qualify the previously rejected handback draft. |
| [Trailer job timing](benchmarks.md#532-inline-trailer-job-timing) | 10,000 exact trailer spans. Identical controls differed by 35.69% at p99. | Inconclusive. Do not assign the handler delay to the worker queue or trailer sync. Require a repeatable host or independent timing source. |
| [Live allocation trial](benchmarks.md#54-live-sqlite-allocation-probe) | 78,281 operations passed on ext4. The 14th SQLite-wide sample missed its 250 ms execution budget. | No allocation verdict. Separate observer queueing from execution without extending deadlines or dropping samples. |
| [Connectionless allocation trial](benchmarks.md#57-connectionless-sqlite-allocation-observations) | 66,235 operations and all 21 observations passed. SQLite released 12.73 MiB; anonymous RSS dropped only 788 KiB. | Memory hold. Check whether later load reuses the retained memory and qualify the long-duration plateau. |
| [Same-process repeat load](benchmarks.md#60-repeat-load-on-one-process) | 78,961 operations, 111,364 phase requests and 2,452 verified cleanups. Anonymous RSS rose 28.33 and 29.55 MiB. | Growth recurred. Compare fixed key and bucket cardinality before attributing the cause. |
| [Fixed keyset](benchmarks.md#61-fixed-key-memory-control) | 35,549 requests. Same keys, versions and process; +11.27 MiB anonymous memory in the overwrite stage. | Cardinality alone does not explain growth. Check the impact of histogram maintenance without relying on scrapes. |
| [Recorder without scrapes](benchmarks.md#64-histogram-retention-without-scrapes) | Four standalone processes each preserved 1,890,000 observations. Periodic upkeep lowered pre-scrape RSS by about 69% in both orders. | Cairn now schedules one drain at a time on the blocking pool. The no-scrape regression, both Clippy profiles and 384 default / 413 fast server tests passed on Rust 1.101.0. Mixed-load memory stability remains open. |
| `6747131` dependency gate | `cargo-audit` 0.22.2 scanned 447 packages against RustSec `3231c6234257742c4c9db43aa07cf9eaad7f9279`: no known vulnerabilities. `Cargo.lock` matches `d3a0419` byte-for-byte. | Three warnings: unmaintained `chrono` 0.4.45 and `rustls-pemfile` 2.2.0, yanked `pin-project-lite` 0.2.17. A successful dependency scan does not close the performance or endurance gates. |
| `6747131` ext4 validation | Rust 1.101.0: 1,886 default workspace tests, 1,934 all-feature tests and two doctests passed via Cargo. The overlay fixture's directory and file reported different device IDs; the ext4 fixture passed the same-device guard. | This predates the body accounting correction. Exact-head CI remains required. |
| [Server recorder trial](benchmarks.md#67-server-recorder-trial-and-body-accounting) | 180,000 scored GETs verified. The reverse control missed setup; the first upkeep arm used 3,128 KiB more RSS than its control. All complete responses were wrongly classified as dropped. | No server memory or p99 verdict. Recheck actual completion counters and compare memory over a longer interval. |
| `ea85b6c` [real HTTP response accounting](benchmarks.md#68-corrected-response-accounting-on-live-servers) | 960,004 GETs including warm-ups and eight PUTs matched outcome, byte and histogram counters. RSS slope changed −880 then +435 KiB/min with upkeep. | Completion accounting passed on HTTP/1.1. No repeatable RSS benefit; retain the memory hold. |
| `ea85b6c` pinned validation | Rust 1.101.0 on ext4: formatting and both workspace Clippy profiles passed. Cargo test passed 1,887 default workspace cases (5 ignored), two doctests and 385 default / 414 fast server cases (2/3 ignored). | The workspace total includes server tests. The manual Linux kTLS case was ignored; the Mumbai transfer results apply to their frozen binaries only. Hosted CI must check the PR revision. |
| `434d9c6` [partial endurance and separate allocation controls](benchmarks.md#69-partial-endurance-and-allocation-controls) | 44,923 mixed-load samples; middle to late RSS +83.6%. Separate fixed-key trials verified 153,600 requests. With mappings disabled and 4 MiB caches, anonymous RSS still rose 23.17 MiB over 14 cycles. | No leak attribution or tuning change. Distinguish allocator retention and native allocations from stacks before another long soak. |
| `5a4888b` [validation](https://github.com/Harsh-2002/Cairn/actions/runs/52924420689) | All 66 jobs passed, including standard and fast logging and transfer accounting, key rotation and stress. | No repeat of the earlier READ stall; its cause is unresolved. This receipt predates the new archive crash cuts. |
| `fc1aa2f` [archive recovery](benchmarks.md#70-archive-grant-and-reclamation-boundaries) | The armed build passed all seven interruption points. The ordinary build passed disconnected recovery and quota checks. Rust 1.101.0 on ext4: formatting, both Clippy profiles, 1,896 workspace tests, two doctests and overlapping 388 default / 418 fast server tests passed. | Process recovery only. Representative storage power loss and site sizing still block production eviction. |
| `5ee9981` [CI](https://github.com/Harsh-2002/Cairn/actions/runs/52984399459) and [build controls](benchmarks.md#71-allocation-census-and-uninstrumented-build-controls) | All 66 jobs and CodeQL passed. Across 245,760 verified fixed-key requests, the alternate static profile reduced anonymous growth by 33,440 and 37,180 KiB in the default-cache pairs. | Check the linked runtime and seeded mixed workload before considering a build change. No throughput or sustained stability verdict. |
| `5ee9981` [allocator evidence](benchmarks.md#712-allocator-identity-and-limits-of-attribution) and [mixed screen](benchmarks.md#72-seeded-mixed-workload-in-both-build-orders) | Seven allocator code ranges matched on the release profile, not the entire code section. All 205,006 mixed requests and 4,493 cleanups reconciled across both orders. Alternate peak RAM fell 20–22%; CPU per declared GiB rose about 6%. | Hold the alternate profile. Separate allocator behavior from other build differences; qualify CPU, latency and steady-state memory before any switch. |
| `d751cca` [mixed-soak FD failure and investigation](benchmarks.md#73-mixed-soak-file-descriptors) | CI failed at 69 → 104 FDs. A local trace found 99 bursts above the usual baseline. At 20 ms sampling, debug and release-profile means were 82 → 82 and 83 → 82. Both clocks contribute to the peak. | Keep the +25% and +32 limits and reject gaps. CI did not retain descriptor classes; the local bursts do not prove the cause of that specific failure. |
| `ec5daaa` [CI](https://github.com/Harsh-2002/Cairn/actions/runs/53030839904) and [allocator isolation](benchmarks.md#74-single-executable-allocator-isolation) | 66 CI jobs and CodeQL passed. The FD gate measured 75 → 75 across 8,964 observations. In a separate fixed-layout experiment, 122,880 operations verified; musl lowered idle anonymous RSS by about 40% in both orders. | **Allocator change rejected.** CPU cost increased and the control missed the 5% tail-stability limit. Reduce request and cleanup allocations without changing the allocator or durability barriers. |
| `945dfa3` [request and cleanup ownership](benchmarks.md#75-request-labels-and-cleanup-ownership) | Both orders used fewer allocation calls across 8,192 verified GETs and 4,096 cleanup rows. Long targets and cleanup used fewer requested bytes; short GETs used slightly more. | Keep the existing allocator, claim fences and sync ordering. This is an allocation diagnostic, not a latency or endurance pass. |
| `9286039` [overlay visibility](benchmarks.md#76-ownership-control-and-acknowledged-write-visibility) | The final baseline GET returned mismatching bytes. A forced interleaving separately reproduced a stale empty-overlay hint; publishing under the map lock fixed that test. The [corrected release drill](benchmarks.md#761-corrected-release-readback) verified 11,520 signed overwrite sequences and 64 keys after restart. | No replacement arm. The unchanged control missed rate and tail stability; the completed pair's PUT p99 rose 11.86%. Correctness checks do not waive performance gates. |
| `9286039` [seeded soak and guest resets](benchmarks.md#77-corrected-mixed-soak-and-forced-guest-shutdowns) | 110,152 requests, zero 5xx, 2,410 cleanups. Three forced VM stops, four boots, one verified disk. The same runtime inputs passed [CI at `0e595a2`](https://github.com/Harsh-2002/Cairn/actions/runs/53057713854). | Keep the memory hold. Physical storage remained powered; production eviction still needs device-level evidence and sizing. |
| [Independent scheduling control](benchmarks.md#55-independent-scheduling-control) | 40,000 PUTs and 80,000 byte-verified GETs. Null p99s differed by 5.91%; snapshot cost reached 6.08% of observer-phase time. | Inconclusive. Disjoint affinity alone did not provide repeatable control tails. |
| `044c4ae` pooled TLS | [Strict replay](benchmarks.md#36-pooled-native-https-after-protocol-negotiation): 15 matched arms, 3,600 verified GETs, no scored reconnects. Native CPU/GiB −11.7% with sendfile, +12.8% streaming. | Functional pass, performance rejection. No p99 qualification. |
| `2bab685` pinned refresh | All 67 changed non-document Cargo and crate inputs matched. Both pinned Clippy profiles passed. All 201 ring-enabled blob cases passed, five skipped. The pressure harness initially required cgroup files absent in this guest; measuring its actual process high-water mark directly verified three waves of 72 partial uploads and no leftover staging aliases. | 79,462,400 bytes peak RSS. Scored CPU benchmarks still require matched cgroup settings. |
| Compatibility | The v25 legacy-share migration fixture lacked `user_stats`, now used by the v51 quota repair. Added the missing historical table to the fixture only; SQLite, libSQL and Turso all passed the pinned retest. Seven lockfiles passed RustSec. | Keep migration ordering append-only. No release or production change is implied by the test results. |

## Acceptance checklist

### 1. GET paths

- [x] Reconcile driver completions and digests with per-transport successful transfers. A
  connection handoff is not a GET. PR #140's reconnect strategy was measured and rejected
  for mixed traffic. Count eligible sends lost after handoff, not just socket reuse.
- [x] Preserve the small-read and transformed-body path, request admission, deadlines, source
  attribution, exact ranges and read ownership until the last physical send.
- [x] Exercise GET-first, HEAD/PUT before GET, mixed operations, conditional and partial reads,
  `partNumber`, overwrites during sends, disconnects, shutdown, HTTP/2, proxy pooling and TLS.
  Check authorization, framing, fallback and byte equality at the client.
- [ ] **Rejected for this implementation.** Require ≥15% lower total server-side CPU/GiB at matched throughput or ≥10% higher
  sustained throughput at equal CPU. Include proxy CPU where applicable. Reject regressions
  in low-concurrency, mixed and upload workloads or a >5% p99 increase.

### 2. PUT paths

- [x] Keep blocking I/O as the default. Bound ring buffers and ownership, preserve sync order,
  handle unavailable rings before serving, and keep multipart reflink eligibility.
- [x] Measure 4 KiB, 1 MiB and 8 MiB writes, serial and concurrent, plus multipart upload
  **and completion**. Match buffer placement, batching and durability. Check denied rings,
  disk full, short writes, cancellations, process death and recovery.
- [ ] **Rejected for this implementation.** Adopt only with ≥20% median 1 MiB throughput improvement across five interleaved pairs,
  no protected performance/resource regression >10%, and no integrity, fairness or durability
  regression. Do not remove a barrier to meet the target.
  [All ten 4 KiB comparisons](benchmarks.md#231-small-write-cpu-cost) used more
  server CPU on the ring path. [Removing the readiness handoff](benchmarks.md#63-ring-staging-handoff-control)
  missed the 5% CPU screen at both concurrency levels. Draft excluded.

### 3–4. TLS qualification

- [x] Verify real TX/RX and full/range sends in an isolated Linux network namespace, plus
  fallback, close ordering, truncated EOF and TLS 1.3 key updates.
- [x] Keep unsupported protocols, ciphers and hosts on rustls before handoff. Fault-inject
  partial handoff, aborts, slow clients and reload under load. Never continue in cleartext.
- [x] Measure direct and proxy connections separately. Keep missed-rate arms visible.
- [x] Test both Linux server architectures
  and static release builds. Separate software record offload, file-to-socket transfer and
  proven NIC offload. A skipped positive test is not evidence of engagement.
- [x] **Shared-core diagnostic.** The [first Slate comparison](benchmarks.md#441-slate-result-no-eligible-comparison-pairs)
  and [revised pacing](benchmarks.md#442-shared-core-pacing-diagnostic) both
  supplied zero eligible pairs. The second verified 10,437 GETs with 45
  missed comparison windows. Its two guest-visible logical CPUs are siblings on
  one core, so pinning the client and server to different logical CPUs
  cannot establish physical isolation. Keep shared-unit results distinct
  from dedicated-core qualification.
- [x] **Two-VM private-network screen.** Use a `c3-highcpu-4` server with
  8 GiB and one thread per core, and a separate 1-vCPU, 1 GiB Python client
  in the same Mumbai zone and VPC. Reproduce the [§40 native fixed-rate
  comparison](benchmarks.md#40-where-the-https-cpu-cost-moved) over internal
  IPv4 with two additional rustls controls. Charge all server process CPU
  between the start and end signals, including the coordination interval.
  Reject partial runs, unstable controls, missed slots and incorrect paths.
  This does not replace the [equal-CPU protocol](benchmarks.md#44-equal-cpu-native-read-protocol)
  or qualify p99.
  The first Mumbai launch reached both guests, but `044c4ae` stopped during
  blob-store initialization before readiness. **0/17 arms ran.** A separate
  [Debian service check](benchmarks.md#56-mumbai-private-network-startup)
  reproduced the syscall refusal and verified readiness with the revised unit.
  [The second pair](benchmarks.md#58-private-two-vm-transfer-control) verified
  720 MiB in three rustls arms before the first kTLS stream warm-up missed
  the exact path counter. No paired result.
  [The corrected run](benchmarks.md#59-mumbai-private-network-fixed-rate-comparison)
  verified 4,080 MiB in 17 arms; file sends passed this CPU screen but
  streaming did not. Do not pool the earlier partial measurements.
- [x] **Private small-read p99 guard.** Use the same pair of frozen binaries,
  server and client shapes, one TLS 1.2 HTTP/1.1 connection per arm, 4 KiB
  signed GETs below the file-send floor, 100 requests/s and 10,000 slots.
  Start with two rustls controls, then alternate rustls/fast stream and
  fast stream/rustls. Require one successful offload on each fast arm and
  exactly one verified fast stream per GET. Reject missed slots, reconnects
  or an incomplete arm. Score nearest-rank p99 separately per arm. Require
  A/A within ±5% and each paired fast p99 at most 1.05× its control.
  This measures the small-response path, not large file-send tail latency.
  [All 60,000 GETs verified](benchmarks.md#62-private-small-read-latency-guard).
  Control p99 differed by −0.97%; paired p99 changed +3.03% and −5.58%.
- [ ] **Private file-send p99 guard.** Repeat the same six-arm ordering
  and p99 limits at 1 MiB, now requiring a kTLS file send per experimental
  GET and no fast-stream substitution. Use the §44 limit of 80 launches/s
  for 125 s per arm. No retries or pooling: a single missed slot prevents
  that arm from reaching the 10,000-observation minimum. This fixed-rate
  guard cannot establish saturation throughput or mixed-operation safety.
  [First attempt](benchmarks.md#65-private-file-send-latency-attempt):
  59,994 verified reads with one missed slot in every arm. No p99 verdict.
  [Timed follow-up](benchmarks.md#66-file-send-guard-with-dispatch-timestamps):
  59,999 verified reads. One late start and long GET overlapped the next
  slot in control B. Both fast arms completed; control stability remains unknown.
  Offline replay found 17 and 48 dispatch delays over 1 ms beyond the
  earliest legal start in A/A, versus 0, 0, 2 and 0 in the paired arms.
  Separate driver wake delay from work after wake before another run.
- [ ] **Three-core reference.** The local development host has no isolated
  CPUs, no `cpuset` delegation to the benchmark user and no active kTLS module.
  For a dedicated-core claim, use a quiet Linux host with kTLS active, a private loopback network namespace
  and a host-wide benchmark lock. Reserve two physical cores for the server
  and one for the driver, including their SMT siblings. Provide separate empty
  sibling cgroup-v2 leaves with CPU, cpuset and memory accounting, uncapped
  CPU ancestry and permission to place the server child in its own leaf.
  Check one A/A and five alternating triplets; retain failed arms.
  This prerequisite is specific to the throughput alternative. It does not
  replace the measured fixed-rate rejections or affect virtual RDMA acceptance.

### 5. Archive recovery and capacity

- [x] Test a second versioned Cairn instance over HTTPS as an actual S3 destination.
  Verify the original pinned generation after a same-length replacement, source restart,
  provider outage, recovery and disconnected snapshot restore.
- [x] One explicit `GLACIER` class and Standard retrieval. Authorize the selected version;
  preserve `403 InvalidObjectState`, `202`, `409`, `200`, HEAD status, renewal and UTC expiry.
- [x] Guard outbound traffic, reserve an opaque remote key before upload, pin a non-null
  destination version, verify a complete readback against the stored digest, and fence updates
  through the Writer. Preserve the original local copy by default.
- [x] Persist a bounded per-version recovery record independent of the rebuildable index.
  Confirm bucket incarnation, key, version, row, path, size, digest, encoding and remote identity.
  Never trust a locator as an arbitrary URL.
- [x] In disposable fixtures, remove local payload bytes and the index row. Restart with the
  provider offline. Confirm local HEAD/LIST identity, cold GET denial and no resurrection of
  deleted or superseded data. Restore exact bytes from the pinned version, validate before
  publication, then exercise ranges, renewal, expiry and a second restore.
- [x] Prove self-contained offline backup **from a cold-only source**. Reject missing,
  corrupt, truncated or wrong-version downloads before manifest publication. Restore from that
  backup with the provider unreachable and no archive credentials.
- [x] Exercise lost upload replies, corrupt and incomplete downloads, injected exchange
  failures around file sync, rename and directory barriers, stale claims, retained readers,
  delete/restart, changed version permissions, generation and quota repair, and ENOSPC.
  The exchange tests are in `crates/cairn-blob/src/archive.rs`; the recovery test is in
  `crates/cairn-server/src/sidecar_rebuild.rs`.
- [x] [Interrupt restore after directory sync, after Writer publication and after expiry reclamation](testing-performance.md#294-crash-consistency-tests).
  Check the projection against the receipt before repair, retry with a wrong remote version,
  boot disconnected on both sides of expiry and restore again after lifecycle removal.
- [x] [Recover from abrupt loss of the guest](benchmarks.md#77-corrected-mixed-soak-and-forced-guest-shutdowns)
  at cold, restored and expired states with offline checks on the same virtual disk.
- [ ] Qualify full crash/race coverage at Writer commit, reclamation, restore publication and
  expiry, including concurrent bucket recreation, Object Lock, TTL, tags, replication and
  target rotation. Keep unsupported combinations ineligible.
  The live conflict drill, Writer tests and locked-rename crash drill cover pre-publication
  races and process death during exchange. The remaining production gate is power-loss
  testing on representative storage. SIGKILL and injected I/O errors cannot prove that boundary.
- [x] [Real peer sizing](benchmarks.md#48-real-peer-restore-size-and-eligibility): record
  local allocation and restore latency through verified bytes across three payload sizes,
  check the upper eligibility boundary and preserve logical quota. Measure peak staging
  and retry backlog in the [outage fixture](benchmarks.md#29-archive-backlog-under-foreground-load).
- [ ] **Blocked for production sizing:** confirm site-wide free space and recovery time,
  including retained versions, readback, egress, backups and any readers holding old inodes.
  Follow the [operator procedure](operations.md#experimental-archive-qualification).
  A provider rate card, retention schedule, workload distribution and representative outage
  are required to estimate a production bill and recovery time.

### 6. S3 over RDMA

- [ ] **Separate hardware trial — externally blocked.** The [Mumbai catalog
  check](rdma-research.md#deployment-and-alternatives) found no supported
  two-node hardware placement within the project's CPU quota. Virtual
  acceptance does not establish hardware throughput.
- [x] [Compare the available protocols and products](rdma-research.md): NVIDIA cuObject/SCADA,
  MinIO AIStor, RustFS 1.1.0 NIXL/UCX and cuObject options, IBM Storage Scale and AWS S3.
  An RDMA-capable Warp executable over HTTP is not an RDMA workload.
- [x] Assess signing, payload confidentiality, tenant isolation, memory registration, cancellation,
  ordinary SDK fallback, licensing, native dependencies and compatibility with static releases.
- [x] **Updated decision: implement a virtual lab.** Start with signed cache reads over
  TLS on reliable connected verbs between two isolated Linux guests. The earlier research-only
  decision is superseded. This does not change the static release contract.
- [x] **Scope decision:** two independent Linux kernels with Software RoCE count as
  RDMA endpoints. A physical adapter, GPU or paid hardware lab is not required for
  functional acceptance. Keep the two-sided TLS profile distinct from RustFS NIXL.
- [x] **Virtual lab:** verify full, plaintext-at-rest GETs, ordinary HTTPS, SigV4, exact
  versions, byte counts, fixture digests, RDMA completions and independent virtual-wire
  packet counts. Fail strict RDMA mode if it silently used TCP across the guest link.
- [x] **Isolation and recovery:** interrupt a reader during a transfer; count no
  success for the interrupted lane. Verify the surviving tenant and a fresh clean replay.

The [future deployment gates](rdma-research.md#gono-go-gates-and-test-matrix)
apply to shipping a native backend or advertising hardware performance. They are
separate from this virtual acceptance decision.

## Final comparison and delivery

1. Freeze a candidate and compare against both unchanged Cairn and pinned RustFS. Use the
   same client, filesystem, request signing, verified per-bucket durability, CPU/memory limits,
   object population and concurrency. Lock the host, check A/A variability and alternate order.
   Record host contention, throttling, cache state, errors, CPU, RSS, p50 and p99. Require
   10,000 successes per operation per arm for p99 claims. Publish every pair, including losses.
2. Score **PUT 4 KiB, PUT 1 MiB, GET 4 KiB, GET 1 MiB, HEAD 4 KiB, LIST 1,000 keys,
   mixed 1 MiB, multipart GET, multipart PUT and batch DELETE**. Keep small-VM, bare-metal,
   direct HTTPS and proxy findings distinct. Do not claim market leadership from one host.
   Keep published README and website tables at three columns and one mean per engine per row.
3. Run pinned formatting, both Clippy profiles, workspace tests and doctests, dependency
   audits, web and installer checks, S3 conformance, crash/recovery drills, mixed-load soak,
   upgrade and rollback. Preserve CLI, scoped MCP, console, OIDC and existing storage behavior.
4. Combine compatible work into one reviewed PR and one applicable CI run. Reuse valid
   exact-tree evidence. Record blockers explicitly; do not weaken required checks.
5. Release and production are separate decisions. Only on explicit direction, publish the
   signed date-only release after exact-commit CI, verify assets, take a verified rollback
   snapshot and validate the deployed digest. Never migrate production data, evict real
   payloads or delete remote versions as part of qualification.
