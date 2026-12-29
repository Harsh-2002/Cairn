"""Closed-loop, single-client guard for the cost of switching GET and non-GET requests."""

import argparse
from collections import Counter, defaultdict
import hashlib
import json
import os
from pathlib import Path
import random
import signal
import time

from goal_compare import benchmark_lock
from goal_reads import binary_hash, latency_percentiles
from goal_writes import observation
import sendfile_probe as probe


def run_arm(binary, port, fast, count, large, small):
    large_hash = hashlib.sha256(large).digest()
    digests = [hashlib.sha256(body).digest() for body in small]
    with probe.running_node(binary, port, "mixed-guard", probe.READ_FLOOR) as node:
        with probe.PooledConnection(port) as setup:
            node.request(setup, "PUT", "", 200)
            node.request(setup, "PUT", "large", 200, body=large)
        samples = defaultdict(list)
        with probe.PooledConnection(port) as client:
            def timed(label, method, key, **kwargs):
                start = time.monotonic_ns()
                node.request(client, method, key, 200, **kwargs)
                samples[label].append(time.monotonic_ns() - start)

            def cycle(i):
                # Each GET follows a different non-GET. Alternate payloads so a
                # stale read of the preceding overwrite fails byte verification.
                timed("put", "PUT", "small", body=small[i % 2])
                timed("small", "GET", "small", size=4096, digest=digests[i % 2])
                timed("head", "HEAD", "large", size=probe.MIB)
                timed("large", "GET", "large", size=probe.MIB, digest=large_hash)

            for i in range(20):
                cycle(i)
            samples.clear()
            opened = client.opened
            before = node.measure()
            initial = observation(node.process.pid)
            start = time.monotonic_ns()
            for i in range(count):
                cycle(i)
                probe.require(time.monotonic_ns() - start < 600_000_000_000, "arm exceeded ten minutes")
            seconds = (time.monotonic_ns() - start) / 1e9
            final = observation(node.process.pid)
            connections = client.opened - opened
        delta = node.reconcile(before, Counter({("PUT", 200): count, ("GET", 200): count * 2,
                                                ("HEAD", 200): count}))
        sent = probe.sendfile_delta(delta, count, exact=count if fast else 0)
        ceded = delta.get((probe.CEDED, ()), 0)
        probe.require(ceded == (2 * count if fast else 0), "unexpected non-GET handoff count")
        probe.require(initial["host_limits"] == final["host_limits"], "host limits changed")
        return {
            "fast": fast, "cycles": count, "seconds": seconds, "ops_s": count * 4 / seconds,
            "server_cpu_s": final["server_cpu_s"] - initial["server_cpu_s"],
            "server_hwm_bytes": final["server_hwm_bytes"], "load_before": initial["host_load_avg"],
            "load_after": final["host_load_avg"], "connections": connections, "ceded": ceded,
            "sendfile": sent, "errors": 0, "verified_gets": 2 * count,
            "latency": {op: latency_percentiles(values, True) for op, values in samples.items()},
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", required=True, type=Path)
    parser.add_argument("--experimental", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--port", type=int, default=31978)
    args = parser.parse_args()
    binaries = [args.baseline.resolve(), args.experimental.resolve()]
    hashes = list(map(binary_hash, binaries))
    probe.require(hashes[0] != hashes[1], "need distinct binaries")
    rng = random.Random(187)
    large = rng.randbytes(probe.MIB)
    small = [rng.randbytes(4096) for _ in range(2)]
    with benchmark_lock(), args.output.open("x", encoding="utf-8") as output:
        for pair, order in enumerate(((False, False), (False, True), (True, False))):
            for fast in order:
                row = run_arm(binaries[fast], args.port, fast, 10000 if pair else 1000, large, small)
                row.update(pair=pair, sha256=hashes[fast], kernel=os.uname().release)
                print(json.dumps(row, allow_nan=False), file=output, flush=True)
                os.fsync(output.fileno())
                print(pair, fast, round(row["ops_s"], 2), "ops/s", row["connections"], "new sockets")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, probe.terminate)
    main()
