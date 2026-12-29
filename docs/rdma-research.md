# S3 over RDMA: Cairn research decision

**2026-12-30 · Research only · No-go for implementation now.** RustFS and MinIO AIStor
have documented client-to-server S3/RDMA paths. This is a credible option for large-object
transfers from dedicated clients on an RDMA fabric. It does not accelerate existing AWS SDK
clients by itself. Cairn should finish the direct/proxied HTTPS comparisons in the
[I/O and archive goal](io-archive-goal.md). Reopen RDMA only for a named workload with an
RDMA-aware client, two qualified endpoints, and a security and packaging proposal approved
under [CONTRACT](../CONTRACT.md). The reported empty `/sys/class/infiniband` means there is no
enumerated RDMA device for qualification on the current host; it does not identify the NIC
or prove what its hardware could support with a different driver. The read-only check on
both the development host and Slate returned zero interfaces. No RDMA transfer was run.

## What interoperates today

| Option | Verified scope and limitations |
|---|---|
| **AWS S3** | The [S3 REST API](https://docs.aws.amazon.com/AmazonS3/latest/API/Welcome.html) uses HTTP semantics; [S3 Express One Zone uses regional and zonal endpoints](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-express-Endpoints.html). No AWS-managed S3 object-RDMA endpoint, AWS SDK RDMA mode, or AWS-defined negotiation for it was found in the reviewed AWS material. [EC2 EFA](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/efa.html) supports RDMA for supported EC2 workloads; it does not document an S3 payload transport. Keep standard AWS CLI/SDKs, browser access, and existing proxies on HTTPS. |
| **NVIDIA cuObject / SCADA** | [Protocol documentation](https://docs.nvidia.com/gpudirect-storage/cuobject/technical-specifications-and-protocols.html) describes an S3 request with `x-amz-rdma-token` and an `x-amz-rdma-reply` response. The server pushes GET bytes or pulls upload bytes into/from registered client memory over InfiniBand or RoCEv2. The [operation table](https://docs.nvidia.com/gpudirect-storage/cuobject/supported-s3-operations.html) lists GET, PUT and UploadPart. NVIDIA [announced GA client and server libraries](https://developer.nvidia.com/blog/expanding-ai-storage-access-with-nvidia-cuobject-and-the-nvidia-scada-server-sdk?output=1). The [client library is in CUDA Toolkit 13.1.1+](https://docs.nvidia.com/gpudirect-storage/cuobject/product-architecture-and-design-philosophy.html); the [server download](https://developer.nvidia.com/cuobjserver-downloads) lists Linux x86-64 and Arm64 SBSA. The [CUDA SDK EULA](https://docs.nvidia.com/cuda/eula) lists `libcuobjclient.so`, `libcuobjserver.so` and named headers as redistributable under conditions; this is not an open-source library grant. Check exact shipped versions and terms. NVIDIA describes xio-sig as an interoperability effort; [SNIA lists accelerated object I/O specification development](https://www.snia.org/groups). Neither is evidence that an AWS SDK or arbitrary third-party pairing interoperates. |
| **MinIO AIStor and Warp** | [AIStor’s RDMA server](https://docs.min.io/aistor/operations/rdma/deploy-the-rdma-server) is a separate build; [its fabric instructions](https://docs.min.io/aistor/operations/rdma/configure-the-rdma-fabric) separate client-to-server S3/RDMA from inter-node shard transfers. The [client guide](https://docs.min.io/aistor/developers/s3-over-rdma) requires RDMA-aware SDKs using `libminiocpp.so` and NVIDIA cuObjClient. A GPU is needed for device-memory transfers, not host-memory transfers. Warp 1.7.0+ has a [special client package](https://docs.min.io/aistor/installation/kubernetes/enable-rdma) with `libs3rdma`. [Warp’s RDMA notes](https://github.com/minio/warp/blob/master/RDMA.md) say ordinary binaries lack the support and failed RDMA operations may fall back silently; require transport counters. [Warp is AGPLv3](https://docs.min.io/warp/installation/baremetal/); [AIStor has separate product terms](https://www.min.io/legal/aistor-free-agreement). Neither establishes the terms for redistributing the bundled native libraries with Cairn. |
| **RustFS** | The **1.1.0 tag already contains [S3 over NIXL/UCX](https://raw.githubusercontent.com/rustfs/rustfs/refs/tags/1.1.0/docs/operations/nixl-s3-over-rdma.md)** for signed GET and PUT. Its [tagged manifest](https://raw.githubusercontent.com/rustfs/rustfs/refs/tags/1.1.0/rustfs/Cargo.toml) defines separate, non-default `nixl` and `cuobject` features. The NIXL path sends NIXL agent metadata and registered-buffer descriptors; reply-header similarity is not cuObject wire compatibility. Its [cuObject path](https://github.com/rustfs/rustfs/blob/main/docs/operations/cuobject-s3-over-rdma.md) links `libcuobjserver.so.2`. The [RustFS CLI guide](https://github.com/rustfs/cli/blob/main/docs/rdma-build.md) describes matching native builds, HTTPS aliases, HTTP default/auto modes, and an explicit RDMA mode requiring a transfer receipt. The [1.1.0 release](https://github.com/rustfs/rustfs/releases/tag/1.1.0) also discusses inter-node transport; qualify that separately. Pin the actual server artifact, build features and CLI revision before comparison. |
| **IBM Storage Scale** | [Storage Scale 6.0.1](https://www.ibm.com/docs/en/storage-scale/6.0.1?topic=overview-s3-over-rdma-deployment) documents S3 headers over its CES IP and direct CPU/GPU object transfers over RDMA interfaces, using NVIDIA libraries. It corroborates the two-channel approach; it does not prove cross-vendor compatibility. |

## Deployment and alternatives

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

If approved, start with explicit, full, large plaintext GETs against an isolated lab
endpoint. Keep the normal HTTPS path for standard clients, ranges, archives and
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

| Gate | Required evidence before proceeding |
|---|---|
| Workload and rights | Named real client and object-size/concurrency distribution; agree a material target before measuring (suggested screen: ≥20% less combined client/server CPU per verified GiB at matched throughput, or ≥20% more verified throughput at matched CPU, with unchanged integrity, durability and p99). Require an approved threat model, distribution/license review and a non-RDMA default path. No named adopter or no justified advantage: stop. |
| Correctness and interoperability | Use a pinned matching native client plus ordinary AWS CLI/SDK clients on HTTPS. Confirm absent/unsupported negotiation, strict mode and fallback accounting, exact verified bytes, concurrent replacement/deletion and versioned reads. Exercise bad auth/policy, incorrect lengths, stale/wrong peers and checksums as defensive negative tests. Excluded ranges, transformed/archived bodies and multipart stay on their existing paths. |
| Resource safety and failure | Inject client cancel, lost reply, duplicate/retried requests, timeout, tail completion, link/device loss, memlock exhaustion, restart and saturated tenants. Demonstrate bounded pinning and cleanup without cross-tenant exposure, buffer reuse before quiescence, premature success or starvation of normal HTTPS. For any later upload phase, rerun ARCH 8 crash/recovery, checksum, quota and multipart tests. |
| Matched performance | Run A/A then interleaved runs with fixed binaries, data, signing, CPU/memory limits and durability. Separate host-memory from GPU, direct from proxied, warm from cold, eligible large transfers from small/mixed HTTPS. Compare native HTTPS/rustls, eligible kTLS and RDMA; include pinned RustFS with the same client if a common profile works. Otherwise disclose the different clients and keep those comparisons separate. Count verified GiB, CPU/GiB on both ends, throughput, p50/p99, errors, peak pinned bytes and HTTPS fallbacks. Correlate successful transfers with SDK/server completions and RNIC per-port counters on an isolated measurement fabric. |

No software, test, benchmark or production change was made. Primary sources above were
checked on the research date; native package binaries and cross-vendor pairs were not
qualified. The current host cannot supply the missing hardware evidence.
