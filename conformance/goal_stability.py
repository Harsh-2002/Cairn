"""Local unversioned PUT and DeleteObjects guard; fresh XFS fixtures, archive disabled."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import signal
import statistics
import tempfile
import threading
import time
import xml.etree.ElementTree as ET

from delete_single_key import signed_request
from delete_single_key_cairn import scrape, stage_report
from goal_compare import benchmark_lock
from goal_reads import binary_hash
import goal_writes as writes
import sendfile_probe as probe


def metrics(port):
    # The server drains Writer samples every 15 s. Never include that delay in throughput.
    time.sleep(17)
    status, observations = scrape(port)
    probe.require(status == 200, "metrics unavailable")
    return observations


def delete_batches(node, items):
    batches = []
    for i in range(0, len(items), 100):
        keys = [item.key for item in items[i:i + 100]]
        request = ET.Element("Delete")
        for key in keys:
            ET.SubElement(ET.SubElement(request, "Object"), "Key").text = key
        batches.append((ET.tostring(request), sorted(keys)))
    gate = threading.Barrier(5, timeout=15)

    def worker(connection, group):
        samples = []
        gate.wait()
        for body, keys in group:
            start = time.monotonic()
            status, reply = signed_request(connection, node.secret, "POST", node.bucket_path,
                                           (("delete", ""),), body)
            samples.append(time.monotonic() - start)
            probe.require(status == 200 and connection.opened == 1, "DELETE failed or reconnected")
            result = ET.fromstring(reply)
            deleted = sorted(e.text for e in result.findall("{*}Deleted/{*}Key"))
            probe.require(result.find("{*}Error") is None and deleted == keys,
                          "batch did not delete exactly its requested keys")
        return samples

    with ExitStack() as stack:
        connections = [stack.enter_context(probe.PooledConnection(node.port)) for _ in range(4)]
        for conn in connections:
            conn.connect()
        pool = stack.enter_context(ThreadPoolExecutor(4))
        jobs = [pool.submit(worker, conn, batches[i::4]) for i, conn in enumerate(connections)]
        before = writes.observation(node.process.pid)
        start = time.monotonic()
        gate.wait()
        samples = [v for job in jobs for v in job.result()]
        seconds = time.monotonic() - start
        after = writes.observation(node.process.pid)
    return seconds, samples, before, after


def stats(count, seconds, samples, before, after, metrics_a, metrics_b):
    probe.require(before["host_limits"] == after["host_limits"], "host limits changed")
    return dict(objects_s=count / seconds, seconds=seconds, requests=len(samples),
                p50_ms=statistics.median(samples) * 1000,
                cpu_s=after["server_cpu_s"] - before["server_cpu_s"],
                hwm_bytes=after["server_hwm_bytes"], load=before["host_load_avg"],
                io=writes.process_io_delta(before["server_io"], after["server_io"]),
                writer=stage_report(metrics_a, metrics_b),
                dropped=metrics_b.get("cairn_writer_stage_samples_dropped_total", 0)
                - metrics_a.get("cairn_writer_stage_samples_dropped_total", 0))


def measure(node, shape, items, smoke):
    warm, *scored = items
    with probe.PooledConnection(node.port) as connection:
        client = writes.Client(connection, node.secret)
        client.request("create_bucket", "PUT")
        client.write(warm)
        client.readback(warm, 4096)
        status, _ = signed_request(connection, node.secret, "DELETE", node.bucket_path + "/" + warm.key)
        probe.require(status == 204, "warmup cleanup failed")
    snapshot = (lambda _: {}) if smoke else metrics
    initial = snapshot(node.port)
    completed, clients, wall, _, before, after = writes.score_writes(node, shape, scored)
    probe.require(len(completed) == shape.objects and not any(c.errors for c in clients), "PUT failed")
    put_samples = [v for c in clients for v in c.samples["put"]]
    with probe.PooledConnection(node.port) as connection:
        client = writes.Client(connection, node.secret)
        for item in scored:
            client.readback(item, 4096)
    middle = snapshot(node.port)
    put = stats(shape.objects, wall, put_samples, before, after, initial, middle)
    wall, samples, before, after = delete_batches(node, scored)
    with probe.PooledConnection(node.port) as connection:
        status, listing = signed_request(connection, node.secret, "GET", node.bucket_path,
                                         (("list-type", "2"),))
        root = ET.fromstring(listing)
        probe.require(status == 200 and root.findtext("{*}KeyCount") == "0"
                      and root.findtext("{*}IsTruncated") == "false", "objects survived deletion")
    delete = stats(shape.objects, wall, samples, before, after, middle, snapshot(node.port))
    return {"put": put, "delete": delete, "verified": shape.objects}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", required=True, type=Path)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--work-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    builds = [args.baseline.resolve(strict=True), args.candidate.resolve(strict=True)]
    hashes = list(map(binary_hash, builds))
    probe.require(hashes[0] != hashes[1], "expected different builds")
    root = args.work_dir.resolve(strict=True)
    fs = writes.filesystem(root)["type"]
    probe.require(fs == "xfs", "this diagnostic requires an XFS fixture")
    shape = writes.Workload("stability", (4096,), 8, 400 if args.smoke else 2000)
    items = writes.fixtures(shape)
    # The unchanged build predates the optional ring worker setting.
    settings = {k: v for k, v in writes.LOCKED_SETTINGS.items() if k != "CAIRN_URING_THREADS"}
    with benchmark_lock() as lock, args.output.open("x", encoding="utf8") as journal:
        for pair in range(1 if args.smoke else 6):
            order = (0, 1) if pair % 2 or args.smoke else ((1, 0) if pair else (0, 0))
            for build in order:
                with tempfile.TemporaryDirectory(dir=root, prefix="stability-") as work:
                    with writes.running_node(builds[build], 31979, Path(work), lock, settings=settings) as node:
                        writes.require_ring(node.process.pid, "baseline")
                        row = measure(node, shape, items, args.smoke)
                row.update(pair=pair, build=build, sha256=hashes[build], filesystem=fs,
                           kernel=os.uname().release, smoke=args.smoke)
                writes.append_row(journal, row)
                print(pair, build, *(round(row[k]["objects_s"], 2) for k in ("put", "delete")), flush=True)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, probe.terminate)
    main()
