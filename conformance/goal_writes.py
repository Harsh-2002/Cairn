#!/usr/bin/env python3
"""Fixed-count local A/A and A/B qualification for Cairn's staging writer.

Use clean release-profile builds of one revision: default features versus
`--features cairn-blob/io-uring`, both without `fast-io`. The version check
binds the embedded commit prefix; the build recipe and clean tree are operator
inputs. This is a healthy-write comparison, not a fault or durability test.
"""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import random
import re
import secrets
import shutil
import signal
import statistics
import subprocess
import sys
import threading
import time
from tempfile import TemporaryDirectory

from delete_single_key import percentile, signed_headers
from goal_compare import benchmark_lock, host_limits
from goal_reads import binary_hash, check_port, child_env, wait_ready
from multipart_complete import complete_body, composite_etag, parse_complete_etag, parse_upload_id
from rustfs_compare import cpu_rss, process_io_delta, process_io_snapshot
import sendfile_probe as probe


KIB, MIB, GIB = 1024, probe.MIB, probe.GIB
SEED = 485
BUCKET = "goal-writes"
WRITE_LIMIT = 10_000_000_000
SPACE_RESERVE = 256 * MIB
MIN_CPU_TICKS = 20
ARM_SECONDS = 120
LOCKED_SETTINGS = {
    "CAIRN_CONSOLE_ADDR": "off",
    "CAIRN_META_BACKEND": "sqlite",
    "CAIRN_META_SYNCHRONOUS": "full",
    "CAIRN_META_GROUP_COMMIT_LINGER_MICROS": "0",
    "CAIRN_META_SHARDS": "1",
    "CAIRN_RUNTIME_WORKER_THREADS": "2",
    "CAIRN_URING_THREADS": "1",
    "CAIRN_ENCRYPT_AT_REST": "false",
    "CAIRN_REQUEST_TIMEOUT_SECS": "20",
    "CAIRN_UPDATE_CHECK_ENABLED": "false",
    "CAIRN_LOG_LEVEL": "warn",
}
FAILURES = (RuntimeError, OSError, ValueError, http.client.HTTPException, subprocess.SubprocessError)


@dataclass(frozen=True)
class Workload:
    name: str
    sizes: tuple
    workers: int
    objects: int

    @property
    def multipart(self):
        return len(self.sizes) > 1

    @property
    def upload_bytes(self):
        return sum(self.sizes) * (self.objects + 1)  # One full warm-up object.

    @property
    def payload_write_budget(self):
        # Charge full assembly even if the filesystem supports reflink.
        return self.upload_bytes * (2 if self.multipart else 1)

    def expected(self, objects):
        if self.multipart:
            return {"create_upload": objects, "upload_part": objects * len(self.sizes),
                    "complete_upload": objects}
        return {"put": objects}


@dataclass(frozen=True)
class Arm:
    workload: str
    comparison: str
    pair: int
    order: int
    build: str


def workloads(profile):
    if profile == "attribution":
        # The first object warms the server. The next 224 include seven
        # samples at the server's one-in-32 ordinary-write sampling cadence.
        return [Workload(f"put-1m-c{workers}", (MIB,), workers, 224) for workers in (1, 16)]
    rows = (
        ("put-4k", (4 * KIB,), 512, 1024),
        ("put-1m", (MIB,), 40, 64),
        ("put-8m", (8 * MIB,), 4, 16),
        ("multipart", (5 * MIB, MIB), 4, 16),
    )
    shapes = []
    for name, sizes, serial, concurrent in rows:
        if profile == "small":
            serial, concurrent = 1, 16
        shapes.extend((Workload(f"{name}-c1", sizes, 1, serial),
                       Workload(f"{name}-c16", sizes, 16, concurrent)))
    return shapes


def arm_plan(shapes, pairs):
    for shape in shapes:
        for pair in range(pairs + 1):
            builds = ("baseline", "baseline") if pair == 0 else (
                ("baseline", "candidate") if pair % 2 else ("candidate", "baseline"))
            for order, build in enumerate(builds, 1):
                yield Arm(shape.name, "aa" if pair == 0 else "ab", pair, order, build)


def budget(shapes, pairs):
    arms_per_shape = 2 * (1 + pairs)
    return {
        "arms": arms_per_shape * len(shapes),
        "total_upload_bytes": arms_per_shape * sum(shape.upload_bytes for shape in shapes),
        "total_payload_write_bytes": arms_per_shape * sum(
            shape.payload_write_budget for shape in shapes),
        "peak_arm_payload_bytes": max(shape.payload_write_budget for shape in shapes),
        "required_free_bytes": max(shape.payload_write_budget for shape in shapes) + SPACE_RESERVE,
    }


@dataclass(frozen=True)
class Payload:
    prefix: bytes
    tail: bytes
    sha256: bytes
    md5: str


@dataclass(frozen=True)
class Fixture:
    key: str
    payloads: tuple
    sha256: bytes
    etag: str


def fixtures(shape):
    """Different signed bytes for each object/part, with at most one large tail per part."""
    rng = random.Random(f"{SEED}:{shape.name}")
    tails = tuple(rng.randbytes(size - 32) for size in shape.sizes)
    result = []
    for key in ["warmup", *(f"object-{i:05d}" for i in range(shape.objects))]:
        payloads = []
        whole = hashlib.sha256()
        for part, tail in enumerate(tails, 1):
            prefix = hashlib.sha256(f"{SEED}:{shape.name}:{key}:{part}".encode()).digest()
            sha, md5 = hashlib.sha256(prefix), hashlib.md5(prefix)
            sha.update(tail)
            md5.update(tail)
            whole.update(prefix)
            whole.update(tail)
            payloads.append(Payload(prefix, tail, sha.digest(), md5.hexdigest()))
        etag = composite_etag([part.md5 for part in payloads]) if shape.multipart else payloads[0].md5
        result.append(Fixture(key, tuple(payloads), whole.digest(), etag))
    return result


class Client:
    def __init__(self, conn, secret):
        self.conn = conn
        self.secret = secret
        self.attempts = Counter()
        self.samples = defaultdict(list)
        self.errors = []

    def request(self, op, method, key="", *, query=(), body=None, etag=None, xml=None, verify=None):
        self.attempts[op] += 1
        started = time.monotonic()
        try:
            path = f"/{BUCKET}/{key}" if key else f"/{BUCKET}"
            digest = probe.EMPTY_DIGEST if body is None else None
            size = None
            if isinstance(body, Payload):
                digest = body.sha256.hex()
                size = len(body.prefix) + len(body.tail)
                body = (body.prefix, body.tail)
            headers, canonical = signed_headers(
                self.conn, self.secret, method, path, query, body or b"", digest)
            if size is not None:
                # Send the shared tail without copying it or switching to chunked framing.
                headers["content-length"] = str(size)
            self.conn.request(method, f"{path}?{canonical}" if query else path, body, headers)
            with self.conn.getresponse() as response:
                probe.require(response.version == 11, "expected HTTP/1.1")
                probe.require(response.status == 200, f"unexpected HTTP {response.status}")
                probe.require(not response.will_close and self.conn.opened == 1,
                              "HTTP connection closed or reconnected")
                if etag is not None:
                    probe.require(response.getheader("etag") == f'"{etag}"', "wrong ETag")
                if verify is None:
                    data = response.read(8193)
                    probe.require(len(data) <= 8192, "unexpected response size")
                    if xml is None:
                        probe.require(not data, "unexpected response body")
                        value = None
                    else:
                        value = xml(data)
                else:
                    value = probe.verify_get(response, *verify)
        except FAILURES as error:
            self.errors.append({"operation": op, "key": key, "error": str(error)[:256]})
            raise
        self.samples[op].append(time.monotonic() - started)
        return value

    def write(self, item):
        started = time.monotonic()
        if len(item.payloads) == 1:
            self.request("put", "PUT", item.key, body=item.payloads[0], etag=item.etag)
        else:
            upload_id = self.request("create_upload", "POST", item.key, query=(("uploads", ""),),
                                     xml=parse_upload_id)
            upload = ("uploadId", upload_id)
            for number, part in enumerate(item.payloads, 1):
                self.request("upload_part", "PUT", item.key,
                             query=(("partNumber", str(number)), upload), body=part, etag=part.md5)

            def verify_completion(data):
                probe.require(parse_complete_etag(data) == item.etag, "wrong completion ETag")

            body = complete_body([f'"{part.md5}"' for part in item.payloads])
            self.request("complete_upload", "POST", item.key, query=(upload,), body=body,
                         xml=verify_completion)
        self.samples["object_cycle"].append(time.monotonic() - started)

    def readback(self, item, size):
        return self.request("get", "GET", item.key, etag=item.etag,
                            verify=(size, item.sha256, None))


def ring_fds(pid):
    count = 0
    for fd in Path(f"/proc/{pid}/fd").iterdir():
        try:
            count += os.readlink(fd) == "anon_inode:[io_uring]"
        except FileNotFoundError:
            continue  # An unrelated socket/file may close during enumeration.
    return count


def require_ring(pid, build):
    count = ring_fds(pid)
    expected = int(build == "candidate")
    probe.require(count == expected, f"{build}: expected {expected} io_uring fd, found {count}")
    return count


def check_transport(delta):
    # Any such counter was emitted by the optional fast-io transport, which is out of scope.
    probe.require(not any(count for (name, _), count in delta.items()
                          if name != probe.REQUESTS), "fast-io transport observed")


@contextmanager
def running_node(binary, port, directory, lock_fd, *, settings=LOCKED_SETTINGS):
    check_port(port)
    env = child_env(directory)
    secret = secrets.token_hex(32)
    env.update(settings, CAIRN_API_ADDR=f"127.0.0.1:{port}",
               CAIRN_DATA_DIR=str(directory / "data"), CAIRN_DB_PATH=str(directory / "data/cairn.db"),
               CAIRN_MASTER_KEY=secrets.token_hex(32), CAIRN_ROOT_ACCESS_KEY=probe.ACCESS,
               CAIRN_ROOT_SECRET_KEY=secret)
    options = dict(cwd=directory, env=env, pass_fds=(lock_fd,), stdin=subprocess.DEVNULL,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run([binary, "bootstrap"], check=True, timeout=30, **options)
    with subprocess.Popen([binary, "serve"], **options) as process:
        try:
            node = probe.Node(port, process, secret, BUCKET)
            wait_ready(process, lambda: node.infra("/readyz")[0] == 200, "Cairn")
            yield node
            probe.require(process.poll() is None, "Cairn exited during the arm")
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=25)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
        probe.require(process.returncode == 0, f"Cairn shutdown exited {process.returncode}")


def latency_summary(samples):
    result = {"count": len(samples)}
    if samples:
        result.update(p50_ms=statistics.median(samples) * 1000,
                      p99_ms=(percentile(samples, 0.99) * 1000
                              if len(samples) >= 10_000 else None))
    return result


def observation(pid):
    resources = cpu_rss(pid)
    probe.require(resources is not None, "could not sample Cairn CPU/RSS")
    limits, counters = host_limits()
    return {"server_cpu_s": resources[0], "server_rss_bytes": resources[1],
            "server_hwm_bytes": resources[2], "server_io": process_io_snapshot(pid),
            "host_load_avg": os.getloadavg(), "host_limits": limits, "cgroup_counters": counters}


def score_writes(node, shape, items):
    stop = threading.Event()
    gate = threading.Barrier(shape.workers + 1, timeout=20)
    pid = node.process.pid

    def worker(client, offset):
        gate.wait()
        finished = []
        for item in items[offset::shape.workers]:
            if stop.is_set():
                break
            if time.monotonic() > started + ARM_SECONDS:
                stop.set()
                client.errors.append({"operation": "object_cycle", "key": item.key,
                                      "error": "arm deadline exceeded"})
                break
            try:
                client.write(item)
            except FAILURES:
                stop.set()
                break
            finished.append(item)
        return finished

    with ExitStack() as stack:
        clients = []
        for _ in range(shape.workers):
            conn = stack.enter_context(probe.PooledConnection(node.port))
            conn.connect()
            clients.append(Client(conn, node.secret))
        pool = stack.enter_context(ThreadPoolExecutor(shape.workers))
        futures = [pool.submit(worker, client, i) for i, client in enumerate(clients)]
        try:
            before = observation(pid)
            client_cpu = time.process_time()
            started = time.monotonic()
        except BaseException:
            gate.abort()
            raise
        gate.wait()
        completed = [item for future in futures for item in future.result()]
        elapsed = time.monotonic() - started
        client_cpu = time.process_time() - client_cpu
        after = observation(pid)
    return completed, clients, elapsed, client_cpu, before, after


def stage_totals(text):
    """Extract only complete stage sum/count pairs. Never infer missing stages as zero."""
    totals = defaultdict(dict)
    dropped_seen = False
    for line in text.splitlines():
        if line.startswith("cairn_blob_object_write_timing_dropped_total "):
            probe.require(float(line.split()[-1]) == 0, "dropped blob timing samples")
            dropped_seen = True
        match = re.fullmatch(r'cairn_blob_object_write_stage_seconds_(sum|count)\{([^}]+)\} (\S+)', line)
        if not match:
            continue
        field, raw, value = match.groups()
        labels = dict(re.findall(r'(\w+)="(\w+)"', raw))
        value = float(value)
        probe.require(math.isfinite(value) and value >= 0, "invalid stage sample")
        probe.require(labels.get("result") == "ok" and "stage" in labels, "interrupted blob timing")
        stage = totals[labels["stage"]]
        probe.require(field not in stage, "duplicate timing series")
        stage[field] = value
    if totals:
        probe.require(dropped_seen, "missing blob timing drop counter")
    return dict(totals)


def sample_stages(node, expected):
    # Outside the timer. The refresh loop exports buffered samples every 15 seconds.
    deadline = time.monotonic() + 35
    while True:
        status, text = node.infra("/metrics")
        probe.require(status == 200, "metrics unavailable")
        stages = stage_totals(text.decode())
        if stages.get("body", {}).get("count") == expected:
            return stages
        probe.require(time.monotonic() < deadline, "missing or unexpected stage observations")
        time.sleep(1)


def stage_delta(before, after, expected):
    result = {}
    stages = ["permit_wait", "namespace", "staging_create", "body", "body_input_wait",
              "body_hash", "body_sink", "finalize", "directory_sync"]
    # Older ring builds only exposed inclusive finalize. Missing detail is
    # distinct from zero duration; a partial set is never a valid breakdown.
    detail = ("finalize_flush", "finalize_queue", "finalize_sync", "finalize_rename")
    if any(name in before or name in after for name in detail):
        stages.extend(detail)
    for name in stages:
        for window in (before, after):
            probe.require(set(window.get(name, {})) == {"sum", "count"}, f"missing timing for {name}")
        samples = after[name]["count"] - before[name]["count"]
        seconds = after[name]["sum"] - before[name]["sum"]
        probe.require(samples == expected and seconds >= 0, f"invalid {name} delta")
        result[name] = {"samples": int(samples), "mean_ms": 1000 * seconds / samples}
    return result


def run_arm(node, arm, shape, items, record, *, attribution=False):
    warm, *scored = items
    with probe.PooledConnection(node.port) as conn:
        client = Client(conn, node.secret)
        try:
            client.request("create_bucket", "PUT")
            client.write(warm)
            client.readback(warm, sum(shape.sizes))
        finally:
            record["warmup_attempts"] = dict(client.attempts)
            record["operation_errors"].extend(client.errors)
    record["ring_fds_before"] = require_ring(node.process.pid, arm.build)
    stage_start = sample_stages(node, 1) if attribution else None
    baseline = node.measure()
    check_transport(baseline)
    completed, clients, elapsed, client_cpu, before, after = score_writes(node, shape, scored)
    attempts = Counter()
    samples = defaultdict(list)
    for client in clients:
        attempts.update(client.attempts)
        for op, values in client.samples.items():
            samples[op].extend(values)
        record["operation_errors"].extend(client.errors)
    successes = {op: len(values) for op, values in samples.items() if op != "object_cycle"}
    ticks = round((after["server_cpu_s"] - before["server_cpu_s"]) * os.sysconf("SC_CLK_TCK"))
    transferred = len(completed) * sum(shape.sizes)
    record.update(
        attempted_writes=dict(attempts), successful_writes=successes,
        completed_objects=len(completed), completed_payload_bytes=transferred,
        elapsed_s=elapsed, client_cpu_s=client_cpu,
        server_cpu_ticks=ticks, server_cpu_s=after["server_cpu_s"] - before["server_cpu_s"],
        server_cpu_s_per_gib=(after["server_cpu_s"] - before["server_cpu_s"]) * GIB / transferred
        if transferred else None,
        observed_server_io=process_io_delta(before["server_io"], after["server_io"]),
        resources_before=before, resources_after=after,
        mib_s=transferred / MIB / elapsed, objects_s=len(completed) / elapsed,
        latency={op: latency_summary(values) for op, values in samples.items()},
    )
    with probe.PooledConnection(node.port) as conn:
        client = Client(conn, node.secret)
        deadline = time.monotonic() + ARM_SECONDS
        for item in completed:
            if time.monotonic() > deadline:
                client.errors.append({"operation": "get", "key": item.key,
                                      "error": "verification deadline exceeded"})
                break
            try:
                record["verified_bytes"] += client.readback(item, sum(shape.sizes))
                record["verified_objects"] += 1
            except FAILURES:
                break
        record["verification_attempts"] = client.attempts["get"]
        record["operation_errors"].extend(client.errors)
    expected = shape.expected(shape.objects)
    probe.require(attempts == expected and successes == expected
                  and record["verified_objects"] == shape.objects
                  and record["verified_bytes"] == shape.objects * sum(shape.sizes)
                  and not record["operation_errors"], "write or verification counts did not match")
    put_operation = "upload_part" if shape.multipart else "put"
    expected_s3 = Counter({("PUT", 200): expected[put_operation],
                           ("GET", 200): shape.objects})
    if shape.multipart:
        expected_s3[("POST", 200)] = expected["create_upload"] + expected["complete_upload"]
    delta = node.reconcile(baseline, expected_s3)
    check_transport(delta)
    record["reconciled_s3_requests"] = {f"{method} {status}": count
                                        for (method, status), count in expected_s3.items()}
    record["ring_fds_after"] = require_ring(node.process.pid, arm.build)
    if attribution:
        expected_samples = shape.objects // 32
        record["blob_stage_delta"] = stage_delta(
            stage_start, sample_stages(node, expected_samples + 1), expected_samples)


def compare(first, second):
    """Keep A/A order; normalize A/B to candidate divided by baseline."""
    if first["arm"]["comparison"] == "ab" and first["arm"]["build"] == "candidate":
        first, second = second, first
    enough_cpu = min(first["server_cpu_ticks"], second["server_cpu_ticks"]) >= MIN_CPU_TICKS
    return {
        "comparison": first["arm"]["comparison"],
        "pair": first["arm"]["pair"],
        "throughput_ratio": second["mib_s"] / first["mib_s"],
        "object_p50_ratio": second["latency"]["object_cycle"]["p50_ms"]
        / first["latency"]["object_cycle"]["p50_ms"],
        "server_cpu_per_gib_ratio": (second["server_cpu_s_per_gib"] / first["server_cpu_s_per_gib"]
                                     if enough_cpu else None),
        "process_hwm_ratio": second["resources_after"]["server_hwm_bytes"]
        / first["resources_after"]["server_hwm_bytes"],
    }


def summarize(records):
    scenarios = defaultdict(list)
    for first, second in zip(records[::2], records[1::2]):
        scenarios[first["arm"]["workload"]].append(compare(first, second))
    result = {}
    for shape, pairs in scenarios.items():
        medians = {}
        for metric in ("throughput_ratio", "object_p50_ratio", "server_cpu_per_gib_ratio",
                       "process_hwm_ratio"):
            ratios = [pair[metric] for pair in pairs
                      if pair["comparison"] == "ab" and pair[metric] is not None]
            medians[metric] = {"pairs": len(ratios), "median": statistics.median(ratios) if ratios else None}
        result[shape] = {"pairs": pairs, "ab_medians": medians}
    return result


def append_row(journal, row):
    journal.write(json.dumps(row, allow_nan=False) + "\n")
    journal.flush()
    os.fsync(journal.fileno())


def resume_rows(journal, header, plan):
    """Accept only a completed prefix; an in-flight arm may have spent its budget."""
    def rows():
        for line in journal:
            probe.require(line.endswith("\n"), "journal has an incomplete row")
            yield json.loads(line)

    prior = iter(rows())
    probe.require(next(prior, None) == header, "resume identity or plan changed")
    completed = []
    for arm in plan:
        marker = next(prior, None)
        if marker is None:
            return completed, False
        key = asdict(arm)
        probe.require(marker == {"type": "start", "arm": key}, "journal is out of plan order")
        row = next(prior, None)
        probe.require(row is not None and row.get("type") == "arm" and row.get("arm") == key
                      and row.get("status") == "ok", "journal ends in an unfinished or failed arm")
        completed.append(row)
    summary = next(prior, None)
    probe.require(summary is None or (summary == {"type": "summary", "workloads": summarize(completed)}
                                     and next(prior, None) is None), "invalid journal summary")
    return completed, summary is not None


def build_identity(path, revision, work_dir):
    digest = binary_hash(path)
    version = subprocess.run([path, "--version"], env=child_env(work_dir), cwd=work_dir,
                             check=True, capture_output=True, text=True, timeout=10).stdout.strip()
    prefix = re.fullmatch(r"cairn [\w.+-]+-dev\+g([0-9a-f]{8,40})", version)
    probe.require(prefix is not None and revision.startswith(prefix[1]),
                  f"{path}: build must embed a commit prefix matching --revision")
    return {"sha256": digest, "version": version}


def filesystem(path):
    mounts = []
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        mount, info = line.split(" - ", 1)
        target = Path(re.sub(r"\\([0-7]{3})", lambda code: chr(int(code[1], 8)), mount.split()[4]))
        if path.is_relative_to(target):
            mounts.append((len(target.parts), info.split()[0]))
    fs = max(mounts, key=lambda item: item[0])[1]
    probe.require(fs not in {"tmpfs", "ramfs"}, "use a disk-backed work directory")
    return {"st_dev": path.stat().st_dev, "type": fs}


def campaign(args, shapes, costs, plan):
    work_dir = args.work_dir.resolve(strict=True)
    probe.require(work_dir.is_dir(), "--work-dir must be a directory")
    identities = {"baseline": build_identity(args.baseline, args.revision, work_dir),
                  "candidate": build_identity(args.candidate, args.revision, work_dir)}
    probe.require(identities["baseline"]["sha256"] != identities["candidate"]["sha256"],
                  "baseline and candidate builds are identical")
    header = {
        "type": "campaign", "schema": 1, "revision": args.revision, "builds": identities,
        "host": os.uname().nodename, "kernel": os.uname().release,
        "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        "filesystem": filesystem(work_dir), "host_limits": host_limits()[0],
        "work_dir": str(work_dir), "port": args.port, "settings": LOCKED_SETTINGS,
        "profile": args.profile, "pairs": args.pairs, "seed": SEED, "budget": costs,
        "cache": "fresh data directory per arm; one warm-up object; no global cache changes",
    }
    with benchmark_lock() as lock_fd, args.output.open(
            "r+" if args.resume else "x", encoding="utf-8") as journal:
        if args.resume:
            records, summarized = resume_rows(journal, header, plan)
            if summarized:
                return
            journal.seek(0, os.SEEK_END)
        else:
            append_row(journal, header)
            records = []
        items = None
        by_name = {shape.name: shape for shape in shapes}
        current = None
        fixture_digest = None
        for arm in plan[len(records):]:
            shape = by_name[arm.workload]
            if current != shape.name:
                items = None  # Release the previous shape's shared tails before allocating more.
                items = fixtures(shape)
                fixture_digest = hashlib.sha256(
                    b"".join(item.key.encode() + b"\0" + item.sha256 for item in items)).hexdigest()
                current = shape.name
            probe.require(shutil.disk_usage(work_dir).free >= shape.payload_write_budget + SPACE_RESERVE,
                          "insufficient scratch space for one arm plus metadata reserve")
            record = {"type": "arm", "arm": asdict(arm), "shape": asdict(shape),
                      "started_unix_s": time.time(), "status": "error", "operation_errors": [],
                      "expected_writes": shape.expected(shape.objects),
                      "fixture_sha256": fixture_digest,
                      "verified_objects": 0, "verified_bytes": 0,
                      "payload_write_budget": shape.payload_write_budget}
            append_row(journal, {"type": "start", "arm": record["arm"]})
            try:
                with TemporaryDirectory(prefix="cairn-goal-writes-", dir=work_dir) as directory:
                    with running_node(getattr(args, arm.build), args.port, Path(directory), lock_fd) as node:
                        run_arm(node, arm, shape, items, record, attribution=args.profile == "attribution")
                probe.require(record["resources_before"]["host_limits"] == header["host_limits"]
                              == record["resources_after"]["host_limits"],
                              "cgroup limits or CPU affinity changed during the campaign")
                record["status"] = "ok"
            except BaseException as error:
                record["error"] = str(error) or type(error).__name__
                raise
            finally:
                record["finished_unix_s"] = time.time()
                append_row(journal, record)
            records.append(record)
        append_row(journal, {"type": "summary", "workloads": summarize(records)})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, help="default release-profile binary")
    parser.add_argument("--candidate", type=Path, help="release-profile binary with cairn-blob/io-uring")
    parser.add_argument("--revision", help="40-hex commit used for both clean builds")
    parser.add_argument("--work-dir", type=Path, help="existing disk-backed directory for isolated arms")
    parser.add_argument("--output", type=Path, help="new JSONL file, or matching completed prefix with --resume")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--dry-run", action="store_true", help="print counts and budget without starting a node")
    parser.add_argument("--profile", choices=("small", "qualification", "attribution"),
                        default="qualification")
    parser.add_argument("--pairs", type=int, choices=range(1, 6), default=5,
                        help="A/B pairs per workload; always adds one A/A pair")
    parser.add_argument("--port", type=int, default=31494)
    args = parser.parse_args()
    shapes = workloads(args.profile)
    costs = budget(shapes, args.pairs)
    probe.require(costs["total_payload_write_bytes"] <= WRITE_LIMIT, "campaign exceeds the write budget")
    if args.dry_run:
        print(json.dumps({"workloads": [asdict(shape) for shape in shapes], **costs}, indent=2))
        return
    if any(value is None for value in (args.baseline, args.candidate, args.work_dir, args.output)):
        parser.error("a live campaign requires --baseline, --candidate, --work-dir and --output")
    if not re.fullmatch(r"[0-9a-f]{40}", args.revision or ""):
        parser.error("a live campaign requires --revision with a full 40-hex commit")
    if not 1024 <= args.port < 65536:
        parser.error("--port must be in 1024..65535")
    args.baseline = args.baseline.resolve(strict=True)
    args.candidate = args.candidate.resolve(strict=True)
    campaign(args, shapes, costs, list(arm_plan(shapes, args.pairs)))
    print(f"Completed write qualification matrix: {args.output}")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, probe.terminate)
    try:
        main()
    except (*FAILURES, KeyboardInterrupt) as error:
        print(f"FAIL: {error or type(error).__name__}", file=sys.stderr)
        sys.exit(1)
