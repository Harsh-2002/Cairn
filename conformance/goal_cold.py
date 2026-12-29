"""Page-cache-cold c1 GET diagnostic, limited to four disposable private objects.

No global cache settings are touched. This does not evict device/controller caches.
"""
import argparse
from collections import Counter
import fcntl
import hashlib
import json
import os
from pathlib import Path
import random
import signal
import stat
import statistics
import subprocess
import time

import sendfile_probe as probe


def cold_fixture(path):
    with path.open("rb") as blob:
        info = os.fstat(blob.fileno())
        probe.require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, "not a private fixture")
        # A completed read can still have pages referenced by the network stack.
        # Bound the wait outside the timer; never time a partially resident GET.
        for attempt in range(9):
            if attempt:
                time.sleep(0.01 * 2 ** (attempt - 1))
            os.posix_fadvise(blob.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            resident = subprocess.check_output(
                ["fincore", "--bytes", "--noheadings", "--output", "RES", str(path)],
                text=True, timeout=5,
            )
            if int(resident.strip()) == 0:
                return attempt
        raise RuntimeError(f"{resident.strip()} fixture bytes still resident; no cold result")


def run_arm(args, binary, name, pair, payload, digest):
    record = {"pair": pair, "arm": name, "bytes": len(payload),
              "sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
              "load_before": os.getloadavg(), "kernel": os.uname().release}
    with probe.running_node(binary, args.port, "cold-fixture", probe.READ_FLOOR) as node:
        paths = {}
        bucket = node.fixture_data / "cold-fixture"
        with probe.PooledConnection(args.port) as conn:
            node.request(conn, "PUT", "", 200)
            # Do not immediately invalidate the inode used by the last transfer.
            for index in range(4):
                key = f"object-{index}"
                node.request(conn, "PUT", key, 200, body=payload)
                added = set(bucket.glob("?" * 32)).difference(paths.values())
                probe.require(len(added) == 1, "unexpected storage layout")
                path = added.pop()
                probe.require(not path.is_symlink(), "unexpected fixture link")
                paths[key] = path
        with probe.PooledConnection(args.port) as conn:
            def fetch(key):
                node.request(conn, "GET", key, 200, size=len(payload), digest=digest)
            fetch("object-3")
            before = node.measure()
            samples = []
            retries = []
            start_ticks = probe.process_ticks(node.process.pid)
            for index in range(args.count):
                key = f"object-{index % len(paths)}"
                retries.append(cold_fixture(paths[key]))
                start = time.monotonic_ns()
                fetch(key)
                samples.append(time.monotonic_ns() - start)
            ticks = probe.process_ticks(node.process.pid) - start_ticks
            probe.require(conn.opened == 1, "unexpected reconnect")
        delta = node.reconcile(before, Counter({("GET", 200): args.count}))
        sent = probe.sendfile_delta(delta, args.count, exact=args.count if name == "fast" else 0)
        record.update(verified=args.count, sendfile=sent, latency_ns=samples, eviction_retries=retries,
                      objects=len(paths),
                      median_ms=statistics.median(samples)/1e6,
                      cpu_ticks=ticks, hz=os.sysconf("SC_CLK_TCK"), load_after=os.getloadavg())
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--experimental", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--port", type=int, default=31977)
    parser.add_argument("--count", type=int, default=32)
    args = parser.parse_args()
    if not 1 <= args.count <= 64 or not 1024 <= args.port <= 65535:
        parser.error("invalid bounded count or port")
    base, fast = args.baseline.resolve(), args.experimental.resolve()
    probe.require(not base.samefile(fast), "need distinct control and experimental builds")
    payload = random.Random(295).randbytes(8 * probe.MIB)
    digest = hashlib.sha256(payload).digest()
    lock = os.open("/tmp/cairn-deep-perf.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(lock, "r+") as guard:
        info = os.fstat(lock)
        probe.require(stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid()
                      and info.st_nlink == 1, "unsafe benchmark lock")
        fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with args.output.open("x", encoding="utf-8") as out:
            for pair in range(6):
                arms = [(base, "baseline"), (fast, "fast") if pair else (base, "aa-control")]
                if pair and pair % 2 == 0:
                    arms.reverse()
                for binary, name in arms:
                    row = run_arm(args, binary, name, pair, payload, digest)
                    print(json.dumps(row, allow_nan=False), file=out, flush=True)
                    os.fsync(out.fileno())
                    print(pair, name, f"{row['verified']} verified, median {row['median_ms']:.2f} ms")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, probe.terminate)
    main()
