# S3 over RDMA: Cairn research and virtual implementation

**2026-12-30 · Virtual RDMA acceptance passed.** RustFS and MinIO AIStor
have documented client-to-server S3/RDMA paths. This is a credible option for large-object
transfers from dedicated clients on an RDMA fabric. It does not accelerate existing AWS SDK
clients by itself. The [I/O and archive goal](io-archive-goal.md) now includes a
two-guest Software RoCE implementation for shared inference prefixes. A physical NIC
or GPU is outside the requested functional gate. Production integration
requires a real workload, two qualified endpoints, and a security and packaging proposal
approved under [CONTRACT](../CONTRACT.md). The empty `/sys/class/infiniband` means there is no
enumerated RDMA device for qualification on the current host; it does not identify the NIC
or prove what its hardware could support with a different driver. The read-only check on
both the development host and Slate returned zero interfaces. The lab runs its own kernels.

## Virtual transport result

The useful precedent from [RustFS's NIXL profile](https://github.com/rustfs/rustfs/blob/main/docs/operations/nixl-s3-over-rdma.md)
is to distinguish a completed native transfer from a successful HTTP fallback.
RustFS negotiates a separate buffer transfer and reports completion in the HTTP
response. Cairn's virtual profile carries the full TLS stream over verbs instead.
The verdict therefore requires three independent observations: the application
verified the selected version and bytes, both peers reported matching completions,
and the virtual wire carried RoCEv2 with no TCP fallback. A cancelled lane must
not produce a success receipt. This is not a RustFS wire-compatibility claim.

### Cancellation and queue-pair teardown

Revalidation with optimized `044c4ae` first passed an 8 MiB read (8,941
RoCEv2 packets, no TCP), then hit four server exit timeouts after killing
the only reader. In one reproduction cleanup finished too late for server
shutdown. Two timed reproductions left the transfer loop after 9.166 and
8.971 seconds but entered `rdma_destroy_qp` without reaching the next marker
before the controller's 45-second deadline. The eight-second inactivity
check bounded the transfer loop, not destruction of the queue pair.

After a failed transfer the relay now moves the queue pair to `IBV_QPS_ERR`
locally before destroying it and releasing registered memory. Flushed work
earns no delivery credit. A failed transition or deregistration returns a
different status from an expected cancellation. The controller still requires
the server to exit within 45 seconds of client exit.

| Fresh boot | Verified MiB | RoCEv2 packets | HTTPS probes | Cancelled QP destruction |
|---|---:|---:|---:|---:|
| Only decoder interrupted | 0 | 1,052 | 41 | 4 ms |
| Only decoder interrupted again | 0 | 156 | 25 | 6 ms |
| First of two interrupted | 24 | 26,092 | 51 | 24 ms |
| Two clean decoders | 48 | 53,771 | 74 | — |
| One clean decoder | 8 | 8,752 | 36 | — |

All five boots reported both guest verdicts, successful server shutdown and
zero guest-wire TCP. The durations bracket queue-pair destruction on the
server guest's monotonic clock; they exclude detection of the dead peer.
These observations localize the stall without claiming a specific kernel defect.

[Failed attempts, teardown timestamps and clean completions](performance-evidence/2026-12/rdma-teardown-2026-12-30.txt)
SHA-256 `fed184514e5e1c94b3612a97d903e03a1fc5ba003cc8576931176158e64e95f1`.

### Initial single-reader study

**Passed on Software RoCE.** Two independent Debian 6.12.122 kernels in QEMU 10.0.13,
with rdma-core 56.1 and `rxe0` on virtio Ethernet, exchanged a synthetic 512-token
prefix. A prefill process published eight 1 MiB blocks and a manifest, then overwrote
one key. The decoder verified all 8,388,608 bytes of the pinned, older generations,
the different latest value, a cache miss, a bad signature and another tenant's denial.
The ordinary HTTPS listener remained usable afterwards.

The [lab implementation](../conformance/rdma/README.md) uses a dedicated, single-session
reliable connected QP. It relays the entire TLS 1.3 stream over two-sided verbs. There
is no exported memory key, separately authorized plaintext data channel, or server
request header selecting a destination. TLS terminates in the test client and Cairn.
One local message window per direction is registered per peer (128 KiB total per peer).
The guest Ethernet link is isolated inside a disposable test VM.

| Endpoint | Sent TLS bytes / send completions | Received TLS bytes / receive completions |
|---|---:|---:|
| Cairn-side relay | 8,410,934 / 150 | 8,608 / 17 |
| Decoder-side relay | 8,608 / 17 | 8,410,934 / 150 |

Independent virtual-wire capture counted **8,945 RoCEv2 packets and zero TCP packets**.
Completion counts include the terminal message. Byte counts include TLS framing and
S3 requests and responses. The first complete-body attempt failed because the decoder
closed before TLS shutdown finished. The corrected driver requires clean shutdown,
both local verdicts and matching byte and completion counts. It never scores an
incomplete connection as a success.

The forced-disconnect run killed the decoder relay after the first byte of a
pinned GET. The initial server wait exceeded the harness deadline, so the relay
now also bounds completion inactivity and local send stalls. The rerun rejected
the incomplete body, reported server-side transfer failure without a success
receipt and verified a fresh ordinary HTTPS request. A clean second boot with
the same updated helper delivered the same TLS byte totals, with 152/17
matched completions and 8,820 RoCEv2 packets, again zero TCP packets on the
guest link. Message boundaries and packet counts can vary between boots.

| Lab executable | SHA-256 |
|---|---|
| Cairn `fast-io` debug build with the archive fence | `280d5715ea45e98c9ff5f2ce748cb517e083223be75970093c93707cbb7cd104` |
| First verified relay | `7c86651b0c6441c5753c8345477d3124037477609f43e80d465998a3bf09d63f` |
| Relay with inactivity deadline | `76cdff9b39b1bf5f6264c72e0665241fe1c46c4c5477d6823d1ebd792b934725` |

This demonstrates transport correctness for the lab profile, not direct storage-to-GPU
DMA. The relay copies bytes and uses a fixed server-local TCP hop. It does not qualify
source-IP policy forwarding, a production client, multi-tenant capacity or a speedup.
The protocol and deployment alternatives below remain separate hardware decisions.

### Two concurrent decode workers

The follow-up used two independent member identities, private buckets and different
tenant-bound tensors for the same tokens. Each worker performed three passes of
eight pinned 1 MiB GETs on its own reliable connected QP. Every pass checked
cross-tenant denial, invalid credentials, misses and replacement identity. The
relay SHA-256 was `e93c1fc70c0425a3cd479233f7d3bea6f7a41fe5429d6da321389bce028e03b5`.

| Scenario | Verified bytes and CQ results | Virtual-wire and readiness results |
|---|---|---|
| Both readers active | 48 MiB total; 444/43 and 445/43 matching completions by direction | 52,737 RoCEv2 packets, no TCP; 67 successful readiness probes |
| Kill lane zero after one byte | No success on the cancelled lane; lane one verified 24 MiB, 448/43 completions | 26,288 RoCEv2 packets, no TCP; 57 successful readiness probes |

The four relays in the clean trial consumed 13.802 guest CPU seconds combined.
Peak individual RSS was 30,444 KiB; each guest registered two 64 KiB buffers per
lane (256 KiB total). These are relay-only observations in a software emulator.
They establish neither a cost saving nor an end-to-end CPU budget. A physical
trial must account for the model worker, server, transport and kernel together.

The [repeat with the corrected kernel TLS build](performance-evidence/2026-12/rdma-pressure-2026-12-30.txt)
also passed. Lane one verified 24 MiB during cancellation (66 readiness probes);
both verified 48 MiB on the next boot (80 probes). Captures recorded 26,974
and 53,281 RoCEv2 packets respectively, with zero guest-wire TCP. The clean
trial used 20.501 guest CPU seconds across the relays, demonstrating substantial
variability under concurrent host work. These trials use TLS 1.3 in userspace;
the separate kernel TLS test does not accelerate this path. Evidence SHA-256:
`078e968fe25bf011f3357a35f0c38034c49774bbf1490193f2a82221183ce197`.

## Which workloads are worth testing?

**First: a shared, read-mostly KV cache.** A prefill worker publishes complete immutable
blocks followed by a manifest containing exact version IDs and digests. A decode worker
fetches only the longest matching contiguous prefix. A miss at block 3 invalidates reuse
of block 4 even if its tokens are unchanged. Compare [vLLM prefix caching](https://docs.vllm.ai/en/latest/features/automatic_prefix_caching)
and the [LMCache S3/RDMA proposal](https://github.com/LMCache/LMCache/pull/2877).
The [KV fixture](../conformance/rdma/kv.py) is an independent workload, not a claim of
compatibility with either client.

For a conventional transformer, approximate uncompressed KV bytes per token as
`2 × layers × KV heads × head dimension × bytes per element`, divided across ranks
only where the KV heads are actually sharded. At 32 layers, eight KV heads, dimension
128 and BF16, that is 128 KiB/token or 32 MiB for 256 tokens before sharding.
The synthetic profile deliberately uses smaller blocks. Key by tenant, model and
tokenizer revision, adapter, tensor layout, dtype, rank, positional encoding and
all preceding tokens. In production also bind multimodal inputs, quantization scales,
engine ABI and a private tenant salt. An object key is never an access grant.

Keep active decode state in device memory and warm blocks in local memory where possible.
Remote reuse wins only if lookup, transfer, verification, unpacking and device copy together
take less time than recomputing the saved prefix. Measure end-to-end time to first token,
tokens of prefill avoided, GPU idle time, hit rate by bytes and tokens, and p99 under
cache churn. On a miss recompute the suffix. On integrity or authorization failure do
not admit bytes to the cache. Keep active KV out of the explicit-restore archive tier.

| Other workload | Transfer shape | Decision metric |
|---|---|---|
| Model cold start and adapter switching | Pinned, read-only weight shards streamed to several workers | Time until first successful inference and peak registered bytes |
| Checkpoint recovery | Versioned manifest, parallel shard GETs and digest verification | Time to resume training and proof that all shards belong to one step |
| Vector-index build or reload | Large immutable segment GETs, concurrent with short queries | Index-ready time and query p99 under contention |
| Disaggregated prefill handoff | One producer, one decoder, short-lived KV blocks | Compare direct worker-to-worker transfer; storage only earns its cost if reuse or recovery benefits justify it |

Start with read-heavy scenarios. Checkpoint PUT, write-through KV and multipart uploads
must remain on the existing durable path until separately qualified. Versioned caches
also need explicit noncurrent-version expiry and a budget for abandoned manifests.

## What interoperates today

| Option | Verified scope and limitations |
|---|---|
| **AWS S3** | The [S3 REST API](https://docs.aws.amazon.com/AmazonS3/latest/API/Welcome.html) uses HTTP semantics; [S3 Express One Zone uses regional and zonal endpoints](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-express-Endpoints.html). No AWS-managed S3 object-RDMA endpoint, AWS SDK RDMA mode, or AWS-defined negotiation for it was found in the reviewed AWS material. [EC2 EFA](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/efa.html) supports RDMA for supported EC2 workloads; it does not document an S3 payload transport. Keep standard AWS CLI/SDKs, browser access, and existing proxies on HTTPS. |
| **NVIDIA cuObject / SCADA** | [Protocol documentation](https://docs.nvidia.com/gpudirect-storage/cuobject/technical-specifications-and-protocols.html) describes an S3 request with `x-amz-rdma-token` and an `x-amz-rdma-reply` response. The server pushes GET bytes or pulls upload bytes into/from registered client memory over InfiniBand or RoCEv2. The [operation table](https://docs.nvidia.com/gpudirect-storage/cuobject/supported-s3-operations.html) lists GET, PUT and UploadPart. NVIDIA [announced GA client and server libraries](https://developer.nvidia.com/blog/expanding-ai-storage-access-with-nvidia-cuobject-and-the-nvidia-scada-server-sdk?output=1). The [client library is in CUDA Toolkit 13.1.1+](https://docs.nvidia.com/gpudirect-storage/cuobject/product-architecture-and-design-philosophy.html); the [server download](https://developer.nvidia.com/cuobjserver-downloads) lists Linux x86-64 and Arm64 SBSA. The [CUDA SDK EULA](https://docs.nvidia.com/cuda/eula) lists `libcuobjclient.so`, `libcuobjserver.so` and named headers as redistributable under conditions; this is not an open-source library grant. Check exact shipped versions and terms. NVIDIA describes xio-sig as an interoperability effort; [SNIA lists accelerated object I/O specification development](https://www.snia.org/groups). Neither is evidence that an AWS SDK or arbitrary third-party pairing interoperates. |
| **MinIO AIStor and Warp** | [AIStor’s RDMA server](https://docs.min.io/aistor/operations/rdma/deploy-the-rdma-server) is a separate build; [its fabric instructions](https://docs.min.io/aistor/operations/rdma/configure-the-rdma-fabric) separate client-to-server S3/RDMA from inter-node shard transfers. The [client guide](https://docs.min.io/aistor/developers/s3-over-rdma) requires RDMA-aware SDKs using `libminiocpp.so` and NVIDIA cuObjClient. A GPU is needed for device-memory transfers, not host-memory transfers. Warp 1.7.0+ has a [special client package](https://docs.min.io/aistor/installation/kubernetes/enable-rdma) with `libs3rdma`. [Warp’s RDMA notes](https://github.com/minio/warp/blob/master/RDMA.md) say ordinary binaries lack the support and failed RDMA operations may fall back silently; require transport counters. [Warp is AGPLv3](https://docs.min.io/warp/installation/baremetal/); [AIStor has separate product terms](https://www.min.io/legal/aistor-free-agreement). Neither establishes the terms for redistributing the bundled native libraries with Cairn. |
| **RustFS** | The **1.1.0 tag already contains [S3 over NIXL/UCX](https://raw.githubusercontent.com/rustfs/rustfs/refs/tags/1.1.0/docs/operations/nixl-s3-over-rdma.md)** for signed GET and PUT. Its [tagged manifest](https://raw.githubusercontent.com/rustfs/rustfs/refs/tags/1.1.0/rustfs/Cargo.toml) defines separate, non-default `nixl` and `cuobject` features. The NIXL path sends NIXL agent metadata and registered-buffer descriptors; reply-header similarity is not cuObject wire compatibility. Its [cuObject path](https://github.com/rustfs/rustfs/blob/main/docs/operations/cuobject-s3-over-rdma.md) links `libcuobjserver.so.2`. The [RustFS CLI guide](https://github.com/rustfs/cli/blob/main/docs/rdma-build.md) describes matching native builds, HTTPS aliases, HTTP default/auto modes, and an explicit RDMA mode requiring a transfer receipt. The [1.1.0 release](https://github.com/rustfs/rustfs/releases/tag/1.1.0) also discusses inter-node transport; qualify that separately. Pin the actual server artifact, build features and CLI revision before comparison. |
| **IBM Storage Scale** | [Storage Scale 6.0.1](https://www.ibm.com/docs/en/storage-scale/6.0.1?topic=overview-s3-over-rdma-deployment) documents S3 headers over its CES IP and direct CPU/GPU object transfers over RDMA interfaces, using NVIDIA libraries. It corroborates the two-channel approach; it does not prove cross-vendor compatibility. |

## Deployment and alternatives

- **Mumbai cloud hardware check (2026-12-30): blocked by CPU quota.** The
  [Cloud RDMA configuration](https://docs.cloud.google.com/compute/docs/instances/create-vm-with-rdma)
  uses a regular interface plus an IRDMA interface on a separate
  [Falcon VPC](https://docs.cloud.google.com/vpc/docs/rdma-network-profiles).
  In Mumbai the machine catalog returned `h4d-standard-192` in `asia-south1-c`
  and no smaller Z4M option. Two such endpoints need 384 vCPUs; the checked
  project has a 32-vCPU global limit. The small C3 and N1 test machines
  cannot supply that transport. No hardware trial ran. A future trial must
  establish `rdma_cm` connection setup and RC SEND/RECV compatibility with
  the driver, verify the bytes and completion counters in both directions,
  and exercise cancellation. Falcon results would not establish RoCEv2
  hardware performance.
- **Prefer bare-metal Linux for a first hardware trial.** Use one unchanged Cairn storage
  node and one separate Linux client. Both need supported NICs, firmware, kernel drivers,
  userspace providers and active, reachable RDMA ports. Match the provider and fabric to the
  client and server, not just the NIC model. Check PCIe bandwidth and NIC/NVMe/CPU NUMA locality;
  add peer-DMA GPU topology and vendor driver checks only for a later GPU workload. Place
  the RDMA addresses on an isolated fabric or dedicated interfaces and keep the authenticated
  HTTPS endpoint reachable separately. For RoCEv2, validate traffic class, MTU and the
  switch/NIC congestion profile end to end (ECN, and PFC where the selected profile requires
  it); for InfiniBand verify fabric and provider requirements. The
  [AIStor fabric guide](https://docs.min.io/aistor/operations/rdma/configure-the-rdma-fabric)
  recommends ConnectX-6 or newer for its stack; that is not a universal NIC minimum. See also
  [NVIDIA RoCE guidance](https://docs.nvidia.com/networking-ethernet-software/cumulus-linux/Layer-1-and-Switch-Ports/Quality-of-Service/RDMA-over-Converged-Ethernet-RoCE).
- The Linux [userspace verbs ABI](https://docs.kernel.org/infiniband/user_verbs.html) uses
  device nodes and accounts registered pinned memory against `RLIMIT_MEMLOCK`. Size the
  service limit and admission together; avoid unlimited memory locking as a production
  requirement. A container needs explicitly scoped device/provider access, compatible
  userspace, a reachable fabric interface and tested isolation; prove host deployment first.
  A TCP proxy can forward control requests if it preserves the signed request and reply
  headers. It does not relay the RNIC payload path, or make an inaccessible fabric reachable.
  [RXE/Soft-RoCE](https://github.com/linux-rdma/rdma-core/blob/master/Documentation/rxe.md)
  can screen correctness in a disposable compatible environment; it cannot qualify RNIC
  offload, hardware DMA isolation, congestion behavior or performance.
- **Use HTTPS as the baseline and near-term investment.** Measure pooled direct/proxied
  HTTPS, rustls and eligible kTLS sendfile using the existing goal. [Linux kTLS offload](https://docs.kernel.org/networking/tls-offload.html)
  is TLS record processing on a TCP connection. A NIC can be RDMA-capable while every
  object travels over ordinary HTTP(S); neither kTLS nor RNIC presence proves RDMA.
  [RPC-over-RDMA](https://www.rfc-editor.org/rfc/rfc8166.html) for file protocols and
  [NVMe over RDMA](https://nvmexpress.org/specification/rdma-transport-specification) for
  block I/O are different layers; mounting remote storage gives clients no S3/RDMA and
  would require separate durability qualification.
- **Choose the client before the stack.** Prefer a documented interoperable profile if a
  deployable client needs it. Native verbs/rdma-core provide Linux primitives, not an S3
  wire protocol; its [default dual license](https://github.com/linux-rdma/rdma-core/blob/master/COPYING.md)
  is BSD/MIT variant or GPLv2, with file-level exceptions. [NIXL](https://github.com/ai-dynamo/nixl/blob/main/LICENSE)
  and [UCX](https://github.com/openucx/ucx/blob/master/LICENSE) are Apache-2.0 and BSD-3-Clause
  respectively; their source terms do not remove native dependencies or create a shared
  protocol with cuObject. A new Cairn-only verbs protocol has the largest interoperability
  and maintenance cost. Vendor shared libraries and Rust FFI would change the current
  single-static-binary distribution and narrow the audited I/O boundary; get an explicit
  decision on packaging, platform coverage, dependency ownership and patching before adopting them.

## Candidate acceptance contract

The [virtual lab](../conformance/rdma/README.md) starts with explicit, full, large
plaintext-at-rest GETs against an isolated endpoint. Keep the normal HTTPS path for
standard clients, ranges, archives and
transformed bodies. A read must resolve the exact authorized object/version and send only
its payload length, excluding the `CRNI` trailer (ARCH 8–10, 14–15, 21). Keep the existing
read ownership through the last physical transfer. Compression and at-rest encryption may
still need materialization: do not claim storage-to-client zero-copy from an RNIC completion.
Consider PUT and multipart only after GET qualification; their input must enter the normal
bounded staging, checksum, quota and publication path. A transport completion is not a
durability ACK; never retry an ambiguous upload as a fresh HTTPS write automatically.

- **Authorization and confidentiality.** Require verified HTTPS and normal SigV4,
  including extension headers in `SignedHeaders` under the negotiated profile
  ([AWS header authentication](https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html)).
  Preserve bucket policy, ownership, object version and admission checks on every
  request. Bind any transfer authorization to the authenticated request, direction,
  version/range, exact length, peer and short-lived one-use context. Treat descriptors as
  sensitive; do not log or cache them. Reject unsolicited extensions, unapproved peer or
  fabric targets, invalid lengths and replays before DMA. Do not let a request create an
  arbitrary server-side connection. HTTPS and SigV4 protect the control exchange; neither
  encrypts the separate DMA payload. Require proven payload confidentiality and integrity
  or an explicit isolated-fabric threat model for the lab; isolation alone does not meet
  a production requirement to encrypt data in transit. Initially exclude presigned,
  anonymous and unsigned-payload writes from RDMA qualification.
- **Integrity and truthful fallback.** Require the right negotiated response and exact byte
  count, plus end-to-end verification of the payload against a trusted checksum for the
  selected object or upload. A transport checksum, an ETag treated as a universal digest,
  and an RDMA receipt alone are insufficient. Verify upload bytes before existing publication,
  even though they did not traverse the HTTP body. Explicit RDMA mode fails when the peer
  declines, transfer state is uncertain or the receipt is missing. Automatic HTTPS fallback
  may occur only before DMA or a write could have taken effect and must be observable.
- **Memory and cancellation.** Enforce hard global and per-tenant bounds on registered
  bytes/regions, in-flight and queued work, connections and completions, with backpressure
  and bounded transfer windows. Register only narrowly scoped buffers and necessary access;
  do not expose a whole shared arena. On cancel, timeout, device/link loss, or shutdown,
  stop issuing work and retain the buffers and object/staging ownership until both outstanding
  I/O and remote access are known to be quiescent or fenced. Then revoke, deregister, scrub
  as needed and recycle. Never equate a dropped HTTP future with completed DMA.
  If quiescence is uncertain, quarantine within the same hard budget and fail closed.
  See the [verbs memory-region interface](https://www.man7.org/linux/man-pages/man3/ibv_reg_mr.3.html).

## Go/no-go gates and test matrix

These are conditions for a **future production backend or hardware performance
claim**. They do not block the two-kernel virtual correctness result above.

| Gate | Required evidence before proceeding |
|---|---|
| Workload and rights | Named real client and object-size/concurrency distribution; agree a material target before measuring (suggested screen: ≥20% less combined client/server CPU per verified GiB at matched throughput, or ≥20% more verified throughput at matched CPU, with unchanged integrity, durability and p99). Require an approved threat model, distribution/license review and a non-RDMA default path. No named adopter or no justified advantage: stop. |
| Correctness and interoperability | Use a pinned matching native client plus ordinary AWS CLI/SDK clients on HTTPS. Confirm absent/unsupported negotiation, strict mode and fallback accounting, exact verified bytes, concurrent replacement/deletion and versioned reads. Exercise bad auth/policy, incorrect lengths, stale/wrong peers and checksums as defensive negative tests. Excluded ranges, transformed/archived bodies and multipart stay on their existing paths. |
| Resource safety and failure | Inject client cancel, lost reply, duplicate/retried requests, timeout, tail completion, link/device loss, memlock exhaustion, restart and saturated tenants. Demonstrate bounded pinning and cleanup without cross-tenant exposure, buffer reuse before quiescence, premature success or starvation of normal HTTPS. For any later upload phase, rerun ARCH 8 crash/recovery, checksum, quota and multipart tests. |
| Matched performance | Run A/A then interleaved runs with fixed binaries, data, signing, CPU/memory limits and durability. Separate host-memory from GPU, direct from proxied, warm from cold, eligible large transfers from small/mixed HTTPS. Compare native HTTPS/rustls, eligible kTLS and RDMA; include pinned RustFS with the same client if a common profile works. Otherwise disclose the different clients and keep those comparisons separate. Count verified GiB, CPU/GiB on both ends, throughput, p50/p99, errors, peak pinned bytes and HTTPS fallbacks. Correlate successful transfers with SDK/server completions and RNIC per-port counters on an isolated measurement fabric. |

The virtual implementation is confined to the conformance lab. No runtime dependency
was added to Cairn. Cross-vendor clients, device offload and hardware performance remain
unqualified.
