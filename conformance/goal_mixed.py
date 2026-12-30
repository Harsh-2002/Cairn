"""Closed-loop, single-client guard for the cost of switching GET and non-GET requests."""

import argparse
from collections import Counter, defaultdict
import hashlib
import json
import os
from pathlib import Path
import random
import signal
import sys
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
            closes = client.response_closes
            started_without_socket = client.sock is None
            before = node.measure()
            initial = observation(node.process.pid)
            start = time.monotonic_ns()
            for i in range(count):
                cycle(i)
                probe.require(time.monotonic_ns() - start < 600_000_000_000, "arm exceeded ten minutes")
            seconds = (time.monotonic_ns() - start) / 1e9
            final = observation(node.process.pid)
            connections = client.opened - opened
            response_closes = client.response_closes - closes
            ended_without_socket = client.sock is None
        delta = node.reconcile(before, Counter({("PUT", 200): count, ("GET", 200): count * 2,
                                                ("HEAD", 200): count}))
        sent = probe.sendfile_delta(delta, count, exact=None if fast else 0)
        streamed = delta.get((probe.STREAMS, (("result", "ok"),)), 0)
        portable = count * 2 - sent - streamed
        probe.require(portable >= 0 and (fast or streamed == 0),
                      "fast-path GET counters do not reconcile with verified GETs")
        ceded = delta.get((probe.CEDED, ()), 0)
        handoffs = delta.get((probe.FALLBACK, (("reason", "method"),)), 0)
        probe.require(ceded <= handoffs and ceded <= response_closes,
                      "non-GET forced-close counter exceeds handoffs or client-observed closes")
        probe.require(connections + ended_without_socket == response_closes + started_without_socket,
                      "new connections do not reconcile with client-observed closes")
        probe.require(initial["host_limits"] == final["host_limits"], "host limits changed")
        return {
            "fast": fast, "cycles": count, "seconds": seconds, "ops_s": count * 4 / seconds,
            "server_cpu_s": final["server_cpu_s"] - initial["server_cpu_s"],
            "server_hwm_bytes": final["server_hwm_bytes"], "load_before": initial["host_load_avg"],
            "load_after": final["host_load_avg"], "connections": connections,
            "response_closes": response_closes, "ceded": ceded, "method_handoffs": handoffs,
            "sendfile": sent, "fast_stream_gets": streamed, "portable_gets": portable,
            "eligible_gets": count, "eligible_sendfile_misses": count - sent if fast else None,
            "errors": 0, "verified_gets": 2 * count,
            "latency": {op: latency_percentiles(values, True) for op, values in samples.items()},
        }


def guard_failures(control, candidate):
    """Report qualification failures separately from the scored, reconciled observations."""
    failures = []
    for name, arm in (("control", control), ("experimental", candidate)):
        if arm["connections"] or arm["response_closes"] or arm["ceded"]:
            failures.append(f"{name} did not retain the warm socket")
    if candidate["eligible_sendfile_misses"]:
        failures.append(f'{candidate["eligible_sendfile_misses"]}/{candidate["eligible_gets"]} '
                        "eligible GETs did not use sendfile")
    for op in ("put", "small", "head", "large"):
        before = control["latency"][op]["p99"]
        after = candidate["latency"][op]["p99"]
        if not before["valid"] or not after["valid"]:
            failures.append(f"{op} p99 has fewer than {before['minimum_samples']} samples in an arm")
        elif after["ms"] > 1.05 * before["ms"]:
            failures.append(f'{op} p99 exceeds the +5% limit: {before["ms"]:.3f} → {after["ms"]:.3f} ms')
    return failures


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
    failures = []
    with benchmark_lock(), args.output.open("x", encoding="utf-8") as output:
        for pair, order in enumerate(((False, False), (False, True), (True, False))):
            arms = {}
            for fast in order:
                row = run_arm(binaries[fast], args.port, fast, 10000 if pair else 1000, large, small)
                row.update(pair=pair, sha256=hashes[fast], kernel=os.uname().release)
                arms[fast] = row
                print(json.dumps(row, allow_nan=False), file=output, flush=True)
                os.fsync(output.fileno())
                print(pair, fast, round(row["ops_s"], 2), "ops/s", row["connections"], "new sockets;",
                      f'{row["sendfile"]}/{row["eligible_gets"]} eligible GETs sent via sendfile')
            if pair:
                failures.extend(f"pair {pair}: {failure}" for failure in guard_failures(arms[False], arms[True]))
    if failures:
        sys.exit("Mixed guard did not qualify:\n" + "\n".join(failures))


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, probe.terminate)
    main()
