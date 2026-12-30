"""Real-ring admission, cancellation and recovery on a disposable local store."""

import argparse
from contextlib import ExitStack
import hashlib
import os
from pathlib import Path
import signal
import socket
import struct
import tempfile
import time
import xml.etree.ElementTree as ET

from delete_single_key import signed_headers, signed_request
from goal_compare import benchmark_lock
import goal_writes as writes
from rustfs_compare import cpu_rss
import sendfile_probe as probe


SLOTS = 64
EXTRA = 8
BATCH = 256 * 1024


def wait_until(condition, reason, seconds=15):
    end = time.monotonic() + seconds
    while not condition():
        probe.require(time.monotonic() < end, reason)
        time.sleep(0.05)


def run(node, staging):
    writes.require_ring(node.process.pid, "candidate")
    data = os.urandom(probe.MIB)
    digest = hashlib.sha256(data)
    with probe.PooledConnection(node.port) as hot:
        node.request(hot, "PUT", "", 200)
        node.request(hot, "PUT", "control", 200, body=data)
        wait_until(lambda: not any(staging.glob("*.tmp")), "fixture did not settle")
        peaks = []
        for wave in range(3):
            with ExitStack() as stalled:
                for i in range(SLOTS + EXTRA):
                    conn = stalled.enter_context(probe.PooledConnection(node.port))
                    path = f"{node.bucket_path}/pending-{wave}-{i}"
                    headers, _ = signed_headers(conn, node.secret, "PUT", path, digest=digest.hexdigest())
                    headers["content-length"] = str(len(data))
                    conn.request("PUT", path, data[:BATCH + 32768], headers)
                    conn.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))

                def saturated():
                    paths = list(staging.glob("*.tmp"))
                    probe.require(len(paths) <= SLOTS, "staging writer limit exceeded")
                    return len(paths) == SLOTS and all(p.stat().st_size == BATCH for p in paths)

                wait_until(saturated, "could not witness 64 admitted partial writes")
                probe.require(node.infra("/readyz")[0] == 200, "stalled uploads starved readiness")
                node.request(hot, "GET", "control", 200, size=len(data), digest=digest.digest())
                probe.require(saturated(), "stalled uploads did not retain their slots")
                # This is a process-lifetime test, not a throughput comparison.
                # Read the actual high-water mark even when an isolated guest
                # does not expose its enclosing hypervisor's cgroup controls.
                sample = cpu_rss(node.process.pid)
                probe.require(sample is not None and sample[2] >= sample[1] > 0,
                              "missing or inconsistent server RSS observation")
                peaks.append(sample[2])
            wait_until(lambda: not any(staging.glob("*.tmp")), "cancelled staging aliases survived", 30)
            writes.require_ring(node.process.pid, "candidate")
            # After saturation the same store must accept and publish a complete object.
            node.request(hot, "PUT", "control", 200, body=data)
            node.request(hot, "GET", "control", 200, size=len(data), digest=digest.digest())
            status, body = signed_request(hot, node.secret, "GET", node.bucket_path, (("list-type", "2"),))
            root = ET.fromstring(body)
            probe.require(status == 200 and root.findtext("{*}IsTruncated") == "false"
                          and [key.text for key in root.findall("{*}Contents/{*}Key")] == ["control"],
                          "a partial upload became visible")
        print(f"PASS: 3 waves x {SLOTS + EXTRA} partial uploads, {SLOTS} staged per wave, "
              f"zero surviving aliases, high-water RSS {max(peaks)} bytes")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    args = parser.parse_args()
    with benchmark_lock() as lock, tempfile.TemporaryDirectory(dir=args.work_dir) as work:
        with socket.socket() as free:
            free.bind(("127.0.0.1", 0))
            port = free.getsockname()[1]
        root = Path(work).resolve()
        settings = {**writes.LOCKED_SETTINGS, "CAIRN_REQUEST_TIMEOUT_SECS": "60"}
        with writes.running_node(args.bin.resolve(), port, root, lock, settings=settings) as node:
            run(node, root / "data/.staging")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, probe.terminate)
    main()
