# Cairn Software RoCE lab

This is a virtual, bounded transport for synthetic KV prefix readers.
The **fabric** is two Linux kernels joined only by a virtual Ethernet cable.
The client speaks SigV4 S3 over verified TLS 1.3 to the normal Cairn listener.
Its local socket pair and the server's fixed loopback API socket are bridged
by reliable connected verbs **SEND/RECV** on `rxe0`. The helper cannot dial a
destination selected by an S3 request. There is no cross-guest TCP fallback.

This is not cuObject, NIXL, a production proxy, an LMCache connector or GPUDirect.
There are CPU copies. RXE uses registered host memory, not physical NIC DMA.
The normal Rust binary has no native RDMA dependency. The lab-only helper is
isolated from release builds. Keep it off production networks: in particular,
the fixed loopback bridge cannot preserve original IP-based policy semantics.

## Run

Run from the repository root with an already built x86-64 GNU or static musl
`cairn` binary. Use an empty **disposable** Debian 13 microVM. Provisioning
installs test packages there and extracts, but does not install, a guest kernel.
The QEMU guests do not have Internet access. No real credentials or model
weights are required. Allow roughly 3 GiB of guest RAM and 12 GiB of root disk.

```bash
set -eu
vm=cairn-rxe-test
tmp=$(mktemp -d)
msb create --name "$vm" -c 2 -m 3G --root-disk 12G --max-duration 1h debian:trixie-slim
trap 'msb stop "$vm" && msb rm "$vm"; rm -f "$tmp/input.tgz"; rmdir "$tmp"' EXIT
msb copy conformance/rdma/setup.sh "$vm:/tmp/setup.sh"
msb exec "$vm" -- env CAIRN_DISPOSABLE_RDMA_LAB=yes bash /tmp/setup.sh
tar -czf "$tmp/input.tgz" -C conformance delete_single_key.py rustfs_compare.py sync_probe.py \
    -C rdma build.sh init relay.c run.py guest.py kv.py \
    -C ../../crates/cairn-server/testdata tls_a.crt tls_a.key
msb copy "$tmp/input.tgz" "$vm:/tmp/input.tgz"
msb copy target/debug/cairn "$vm:/lab/cairn"
msb exec "$vm" -- tar -xzf /tmp/input.tgz -C /lab
msb exec "$vm" -- chmod 700 /lab/cairn
msb exec "$vm" -- bash /lab/build.sh
msb exec "$vm" -- python3 -B /lab/run.py
msb exec "$vm" -- python3 -B /lab/run.py --interrupt
msb exec "$vm" -- python3 -B /lab/run.py --pressure
msb exec "$vm" -- python3 -B /lab/run.py --pressure --interrupt
```

Run the pure cache tests separately:

```sh
python3 -B -m unittest discover -s conformance/rdma -p 'test_*.py'
```

## Evidence and limits

`run.py` requires both guest verdicts, cross-matched byte and completion counts,
independent RoCEv2 packets and zero TCP packets **on the virtual wire**. The
failed-transfer path moves the QP to the error state before destruction and
deregistration. A cleanup error is distinct from expected cancellation. Guest
`RELAY_TIME` and `SERVER_STOP` markers use local monotonic milliseconds;
compare timestamps only within the same guest boot. The
QEMU process uses a private socket to carry Ethernet frames. The peer profile
is fixed to `192.0.2.1` and `192.0.2.2`. Each lane uses one QP, two 64 KiB local-only
message registrations per endpoint, one outstanding operation in each direction,
an eight-second idle limit checked at one-second granularity and a 120-second
hard process deadline. The 128 KiB refers to data buffers, not provider
bookkeeping or CQ memory. No per-request memory descriptors are exchanged.
The default is one lane. `--pressure` runs two independently authenticated readers
on ports 7471 and 7472, each reading its own manifest and three 8 MiB prefixes.
The controller limits each guest to two relays and 256 KiB of registered message
buffers. This is a static lab allocation, not a general tenant scheduler.
A temporary second serial port provisions the member credentials; do not export
initrds, the provisioning channel or raw traces.
The `--interrupt` run kills the decoder's verbs relay after reading one byte of
a pinned tensor. It requires an incomplete read, a failed server-side transfer,
no successful transport receipt and a fresh, successful local HTTPS request.
Under pressure, only lane zero is interrupted. Lane one must still verify all
24 MiB. CPU microseconds and peak RSS describe individual successful relays only,
not Cairn, the model, the kernel or QEMU.

The prefill guest publishes a manifest last and overwrites one object to prove the
decoder reads a pinned generation. The decoder verifies each length, named version,
SHA-256 and independently generated tensor. It checks a denied read from another
tenant, a bad signature and a missing key. The server also checks ordinary HTTPS.
Rejection or missing completion fails the trial. This exercise does not establish
GPU speedup, congestion behavior, multi-tenant fairness or hardware throughput.
