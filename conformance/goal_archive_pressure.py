"""Manual archive paging and outage drill against an existing Cairn binary.

Run with disk-backed TMPDIR and --bin PATH. Use --smoke for wiring only.
Uses a private HTTPS fixture, a private SQLite store, and the host benchmark lock.
"""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import dataclass
from functools import partial
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import signal
import sqlite3
import tempfile
import threading
import time
from urllib.parse import parse_qs, urlsplit

import archive_restore as fixture
from archive_restore import require, wait_for
from goal_compare import benchmark_lock
from goal_reads import binary_hash
from rustfs_compare import cpu_rss


PAGE_SIZE = 256
FULL = (272, 8)
SMOKE = (6, 2)
SIZE = 128 * 1024 + 1  # Above the default transition floor.
HOT_SIZE = 4096
HOT_WORKERS = 4
HOT_ROUNDS = 4
PAYLOAD_LIMIT = 250 * 1024 * 1024
BUCKET = fixture.SOURCE_BUCKET
VERSIONING = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
COLD = "cold_tier"


@dataclass(frozen=True)
class Object:
    key: str
    version: str
    etag: str
    size: int
    revision: str

    @property
    def identity(self):
        return self.key, self.version

    @property
    def path(self):
        return f"{BUCKET}/{self.key}"

    @property
    def query(self):
        return (("versionId", self.version),)

    def body(self):
        return payload(self.key, self.revision, self.size)


def payload(key, revision, size):
    return hashlib.shake_256(f"archive-pressure/{key}/{revision}".encode("ascii")).digest(size)


class Gate:
    def __init__(self):
        self.entered = threading.Event()
        self.release = threading.Event()
        self.timed_out = threading.Event()


class Provider(fixture.ArchiveHandler):
    """Count wire attempts separately from completed replies and retained bytes."""

    def begin(self):
        endpoint = self.server
        with endpoint.state_lock:
            phase, gate = endpoint.phase, endpoint.gate
            endpoint.attempts[phase, self.command] += 1
            if sum(endpoint.attempts.values()) > endpoint.request_limit:
                endpoint.errors.add("provider request budget exhausted")
            allowed = not endpoint.errors
        return phase, gate, allowed

    def respond(self, phase, path, status, version=None, body=b""):
        endpoint = self.server
        try:
            self.reply(status, version, body)
        except OSError:
            with endpoint.state_lock:
                endpoint.interrupted[phase, self.command] += 1
                if body and self.command == "GET":
                    endpoint.errors.add("interrupted nonempty provider GET response")
            return
        with endpoint.state_lock:
            endpoint.responses[phase, self.command, status, path] += 1
            if self.command == "GET":
                endpoint.get_body_bytes[phase] += len(body)

    def reject(self, phase, error):
        with self.server.state_lock:
            self.server.errors.add(error)
        self.respond(phase, "", 400)

    def do_PUT(self):
        phase, _, allowed = self.begin()
        endpoint = self.server
        if (not allowed or not fixture.DEST_PATH.fullmatch(self.path)
                or self.headers.get("If-None-Match") != "*"
                or self.headers.get("Content-Length") != str(SIZE)
                or "Transfer-Encoding" in self.headers):
            return self.reject(phase, "unexpected provider PUT")
        with endpoint.state_lock:
            duplicate = self.path in endpoint.versions
            full = len(endpoint.versions) >= endpoint.version_limit
        if duplicate or full:
            return self.reject(phase, "duplicate provider PUT or retained version budget exhausted")
        body = self.rfile.read(SIZE)
        if len(body) != SIZE:
            return self.reject(phase, "incomplete provider PUT body")
        with endpoint.state_lock:
            version = f"fixture-version+{len(endpoint.versions):04x}/="
            endpoint.versions[self.path] = version, body
            endpoint.put_body_bytes[phase] += len(body)
        # The data is retained even though the client gets no successful acknowledgement.
        if phase == "outage":
            return self.respond(phase, self.path, 503)
        self.respond(phase, self.path, 200, version)

    def lookup(self):
        phase, gate, allowed = self.begin()
        target = urlsplit(self.path)
        with self.server.state_lock:
            version, body = self.server.versions.get(target.path, (None, b""))
        query = parse_qs(target.query, keep_blank_values=True)
        expected = {"versionId": [version]} if self.command == "GET" else {}
        if not allowed or version is None or query != expected:
            self.reject(phase, "unexpected provider key or version pin")
            return

        if self.command == "GET" and gate is not None and not gate.entered.is_set():
            gate.entered.set()
            if not gate.release.wait(20):
                gate.timed_out.set()
                return self.reject(phase, "foreground did not finish before the provider gate timed out")

        if phase in {"outage", "restart-outage"}:
            return self.respond(phase, target.path, 503)
        if self.command == "GET":
            with self.server.state_lock:
                if sum(self.server.get_body_bytes.values()) + len(body) > self.server.get_body_limit:
                    self.server.errors.add("provider GET payload budget exhausted")
                    body = None
            if body is None:
                return self.reject(phase, "provider GET payload budget exhausted")
        self.respond(phase, target.path, 200, version, body)

    do_HEAD = lookup
    do_GET = lookup


def provider_counts(endpoint, phase, method, status):
    with endpoint.state_lock:
        require(not endpoint.errors, "; ".join(sorted(endpoint.errors)))
        return Counter({path: count
                        for (step, verb, code, path), count in endpoint.responses.items()
                        if (step, verb, code) == (phase, method, status)})


def put(call, key, revision, size):
    headers, _ = call("PUT", f"{BUCKET}/{key}", 200, body=payload(key, revision, size))
    version, etag = headers.get("x-amz-version-id"), headers.get("etag")
    require(version not in {None, "", "null"} and etag, f"{key}: missing version or ETag")
    return Object(key, version, etag, size, revision)


def check_read(call, obj, *, cold=False):
    headers, body = call("GET", obj.path, 200, query=obj.query)
    fixture.require_read(headers, body, obj.version, obj.etag, obj.body())
    require((headers.get("x-amz-storage-class") == "GLACIER") == cold,
            f"{obj.key}: unexpected storage class on GET")


def check_head(call, obj, *, cold, restore=""):
    headers, _ = call("HEAD", obj.path, 200, query=obj.query)
    require(headers.get("x-amz-version-id") == obj.version and headers.get("etag") == obj.etag
            and headers.get("content-length") == str(obj.size),
            f"{obj.key}: HEAD changed version, ETag or length")
    actual = headers.get("x-amz-restore", "")
    matches_restore = actual.startswith(restore) if restore else not actual
    require((headers.get("x-amz-storage-class") == "GLACIER") == cold and matches_restore,
            f"{obj.key}: incorrect HEAD archive/restore state")


@contextmanager
def db_reader(source):
    uri = (source / "cairn.db").as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1)) as db:
        yield db


def placements(source):
    """Read every row in the private, bounded namespace and its durable receipt."""
    with db_reader(source) as db:
        rows = db.execute(
            "SELECT o.key, o.version_id, o.storage_path, o.storage_class, o.cold_locator,"
            "       r.cold_locator"
            " FROM object_versions o JOIN buckets b ON b.name=o.bucket_name"
            " LEFT JOIN archive_receipts r"
            "   ON r.bucket_name=o.bucket_name AND r.incarnation_id=b.incarnation_id"
            "   AND r.key=o.key AND r.version_id=o.version_id AND r.row_id=o.id"
            "   AND r.storage_path=o.storage_path AND r.size_logical=o.size_logical"
            "   AND r.internal_blake3=o.internal_blake3 AND r.storage_class=o.storage_class"
            " WHERE o.bucket_name=?",
            (BUCKET[1:],),
        ).fetchall()
    result = {}
    for key, version, path, storage_class, locator, receipt in rows:
        require(locator == receipt, f"{key}: row and independent receipt disagree")
        result[key, version] = path, storage_class, json.loads(locator) if locator else None
    return result


def select(rows, objects, *, storage_class, restore):
    selected = {}
    for obj in objects:
        row = rows.get(obj.identity)
        if row is None or row[1] != storage_class:
            return
        path, _, locator = row
        if locator is None:
            return
        state = locator["restore"]
        if isinstance(state, dict):
            state, = state
        if state != restore:
            return
        selected[obj.identity] = path, locator
    return selected


def file_space(source, paths, magic):
    length = allocated = 0
    for relative in paths:
        with (source / relative).open("rb") as file:
            info = os.fstat(file.fileno())
            file.seek(-4, 2)
            if file.read() != magic:
                return
        length += info.st_size
        allocated += info.st_blocks * 512
    return dict(file_bytes=length, allocated_bytes=allocated)


def local_paths(rows, objects):
    return [rows[obj.identity][0] for obj in objects]


def bindings(endpoint, objects, selected, *, published):
    """Check one-to-one source identity, remote key, remote version, and bytes."""
    require(len({obj.version for obj in objects}) == len(objects), "source reused a version ID")
    with endpoint.state_lock:
        versions = dict(endpoint.versions)
    result = {}
    for obj in objects:
        _, locator = selected[obj.identity]
        path = f"/{fixture.DEST_BUCKET}/{locator['remote_key']}"
        remote = versions.get(path)
        require(remote is not None and remote[1] == obj.body(),
                f"{obj.key}: reserved destination did not retain the correct body")
        remote_version = remote[0]
        require(locator["remote_version"] == (remote_version if published else None),
                f"{obj.key}: wrong remote version or reservation state")
        result[obj.identity] = path, remote_version
    require(len({path for path, _ in result.values()}) == len(objects)
            and len({version for _, version in result.values()}) == len(objects),
            "source versions share a destination key or version")
    return result


def bursts(call, stage, gate):
    # Half the operations complete with the provider blocked; the other half
    # keep issuing work as the scanner resumes. Every worker owns its own key.
    resume_provider = threading.Barrier(HOT_WORKERS, action=gate.release.set, timeout=15)

    def worker(index):
        objects = []
        for turn in range(HOT_ROUNDS):
            obj = put(call, f"hot/{index:02d}", f"{stage}-{turn}", HOT_SIZE)
            check_read(call, obj)
            call("GET", "/readyz", 200)
            objects.append(obj)
            if turn + 1 == HOT_ROUNDS // 2:
                resume_provider.wait()
        return objects

    with ThreadPoolExecutor(max_workers=HOT_WORKERS) as pool:
        return [obj for objects in pool.map(worker, range(HOT_WORKERS)) for obj in objects]


def archive_metrics(call, action):
    _, metrics = call("GET", "/metrics", 200)
    result = {}
    for name, label in (("operations", "result"), ("verified_bytes", "action")):
        metric = f'cairn_archive_{name}_total{{{label}="{action}"}}'
        match = re.search(rb"^" + re.escape(metric.encode()) + rb" (\d+)$", metrics, re.MULTILINE)
        if match is None:
            return
        result[name] = int(match[1])
    return result


def check_metrics(call, process, action, count):
    expected = dict(operations=count, verified_bytes=count * SIZE)
    wait_for(f"worker {action} counters to agree with verified objects",
             lambda: archive_metrics(call, action) == expected, process, 15)
    return expected


@contextmanager
def provider_gate(endpoint, phase):
    gate = Gate()
    with endpoint.state_lock:
        endpoint.phase, endpoint.gate = phase, gate
    try:
        yield gate
        require(not gate.timed_out.is_set(), "missed the live provider gate")
    finally:
        gate.release.set()
        with endpoint.state_lock:
            endpoint.gate = None


def check_accounting(source, objects, archived):
    expected = (len(objects), len({obj.key for obj in objects}), sum(obj.size for obj in objects))
    with db_reader(source) as db:
        counters = db.execute("SELECT versions, objects, logical_bytes FROM bucket_stats").fetchall()
        owner = db.execute("SELECT logical_bytes FROM user_stats").fetchall()
        receipts = db.execute("SELECT COUNT(*) FROM archive_receipts").fetchone()[0]
    if counters != [expected] or sum(row[0] for row in owner) != expected[2]:
        return
    require(receipts == archived, f"expected {archived} receipts, got {receipts}")
    require(set(placements(source)) == {obj.identity for obj in objects},
            "durable namespace has missing or unexpected versions")
    return dict(versions=expected[0], current_objects=expected[1], logical_bytes=expected[2],
                owner_logical_bytes=expected[2], archive_receipts=receipts)


def wait_accounting(source, process, objects, archived):
    wait_for("exact bucket and owner accounting",
             lambda: check_accounting(source, objects, archived), process, 20)
    return check_accounting(source, objects, archived)


@contextmanager
def sample_resources(process, source):
    peaks = Counter()
    stop = threading.Event()

    def sample():
        memory_cpu = cpu_rss(process.pid)
        if memory_cpu is None:
            peaks["unreadable_process_samples"] += 1
            return
        cpu, rss, hwm = memory_cpu
        staging = 0
        for path in (source / ".staging").glob("*.archive.tmp"):
            try:
                staging += path.stat().st_blocks * 512
            except FileNotFoundError:  # Rename raced the observation.
                continue
        wal = source / "cairn.db-wal"
        try:
            wal_bytes = wal.stat().st_size
        except FileNotFoundError:
            wal_bytes = 0
        peaks["samples"] += 1
        for label, value in (
            ("rss_bytes", rss), ("rss_high_water_bytes", hwm), ("cpu_seconds", cpu),
            ("archive_scratch_allocated_bytes", staging), ("wal_file_bytes", wal_bytes),
            ("open_fds", len(list(Path(f"/proc/{process.pid}/fd").iterdir()))),
        ):
            peaks[label] = max(peaks[label], value)

    def loop():
        try:
            while not stop.wait(0.05):
                sample()
        except OSError:
            peaks["unreadable_process_samples"] += 1

    sample()
    sampler = threading.Thread(target=loop)
    sampler.start()
    try:
        yield peaks
    finally:
        stop.set()
        sampler.join()
        sample()
    require(peaks["samples"] >= 2 and not peaks["unreadable_process_samples"],
            "resource sampling did not cover the serving process")


def setup_cold(call, source, process, endpoint, count, evidence):
    call("PUT", BUCKET, 200)
    call("PUT", BUCKET, 200, query=(("versioning", ""),), body=VERSIONING)
    objects = [put(call, f"payload.bin/early/{index:04d}", "first", SIZE) for index in range(count)]
    wait_for("all archive inputs indexed", lambda: len(placements(source)) == count, process, 30)
    paths = local_paths(placements(source), objects)
    evidence["before_eviction"] = file_space(source, paths, b"CRNI")
    require(evidence["before_eviction"] is not None, "expected inline archive inputs")
    call("PUT", BUCKET, 204, query=(("lifecycle", ""),), body=fixture.transition_rule())

    def cold_space():
        selected = select(placements(source), objects, storage_class=COLD, restore="None")
        return selected and file_space(source, paths, b"CRNA")

    wait_for("all archived versions and local stubs", cold_space, process, 90)
    evidence["initial_cold"] = cold_space()
    require(evidence["initial_cold"]["file_bytes"] < evidence["before_eviction"]["file_bytes"],
            "archive stubs did not shrink the files")
    evidence["observed_blob_allocation_reduction_bytes"] = (
        evidence["before_eviction"]["allocated_bytes"] - evidence["initial_cold"]["allocated_bytes"]
    )
    selected = select(placements(source), objects, storage_class=COLD, restore="None")
    bound = bindings(endpoint, objects, selected, published=True)
    remote_paths = {path for path, _ in bound.values()}
    expected = Counter(dict.fromkeys(remote_paths, 1))
    require(provider_counts(endpoint, "initial", "PUT", 200) == expected
            and provider_counts(endpoint, "initial", "GET", 200) == expected,
            "initial archive did not upload and read back each version exactly once")
    evidence["initial_transition_metrics"] = check_metrics(call, process, "transition", count)
    return objects, bound


def outage(call, source, process, endpoint, objects, bound, late_count):
    with endpoint.state_lock:
        endpoint.phase = "outage"
    for obj in objects:
        call("POST", obj.path, 202, query=(*obj.query, ("restore", "")), body=fixture.RESTORE_XML)
    with provider_gate(endpoint, "outage") as gate:
        wait_for("an in-flight failing pinned GET", gate.entered.is_set, process, 30)
        hot = bursts(call, "outage", gate)
        require(not gate.timed_out.is_set(), "foreground outage requests missed the overlap")
    late = [put(call, f"payload.bin/late/{index:04d}", "reserved", SIZE)
            for index in range(late_count)]
    remote_paths = {path for path, _ in bound.values()}

    def retried():
        failures = provider_counts(endpoint, "outage", "GET", 503)
        return all(failures[path] >= 2 for path in remote_paths)

    wait_for("two failed pinned GETs for every restore (including the final page)",
             retried, process, 90)
    wait_for("all late uploads retained with failed acknowledgements",
             lambda: sum(provider_counts(endpoint, "outage", "PUT", 503).values()) == late_count,
             process, 90)
    late_selected = select(placements(source), late, storage_class="standard", restore="None")
    require(late_selected is not None, "outage lost or published a late reservation")
    reservations = bindings(endpoint, late, late_selected, published=False)
    require(remote_paths.isdisjoint(path for path, _ in reservations.values())
            and {version for _, version in bound.values()}.isdisjoint(
                version for _, version in reservations.values()),
            "late reservations reused an archived destination key or version")
    check_pending(call, source, objects, late)
    return hot, late, reservations


def check_pending(call, source, objects, late):
    rows = placements(source)
    require(file_space(source, local_paths(rows, objects), b"CRNA") is not None,
            "outage materialized a failed restore")
    require(file_space(source, local_paths(rows, late), b"CRNI") is not None,
            "late reservation lost its source payload")
    for obj in objects:
        check_head(call, obj, cold=True, restore='ongoing-request="true"')
        call("GET", obj.path, 403, query=obj.query, code="InvalidObjectState")
    for obj in late:
        check_head(call, obj, cold=False)
        check_read(call, obj)
    call("GET", "/readyz", 200)


def recover(call, source, process, endpoint, objects, bound, late, reservations, hot, evidence):
    rows = placements(source)
    pending = select(rows, objects, storage_class=COLD, restore="Pending")
    reserved = select(rows, late, storage_class="standard", restore="None")
    require(pending is not None and reserved is not None, "queued work did not survive SIGKILL")
    require(bindings(endpoint, objects, pending, published=True) == bound
            and bindings(endpoint, late, reserved, published=False) == reservations,
            "SIGKILL changed an archive or reservation binding")
    check_pending(call, source, objects, late)
    for obj in hot:
        check_read(call, obj)
    evidence["restart_accounting"] = wait_accounting(source, process, objects + late + hot,
                                                      len(objects) + len(late))
    wait_for("a replay attempt with the provider still failed",
             lambda: provider_counts(endpoint, "restart-outage", "GET", 503), process, 30)

    start = time.monotonic()
    with provider_gate(endpoint, "recovery") as gate:
        wait_for("an in-flight recovery GET", gate.entered.is_set, process, 30)
        hot.extend(bursts(call, "recovery", gate))
        require(not gate.timed_out.is_set(), "foreground recovery requests missed the overlap")

    def drained():
        rows = placements(source)
        restored = select(rows, objects, storage_class=COLD, restore="Temporary")
        resolved = select(rows, late, storage_class=COLD, restore="None")
        if restored and resolved:
            return restored, resolved

    wait_for("restores ready and reserved uploads published", drained, process, 90)
    evidence["fault_clear_to_queue_drained_observed_s"] = time.monotonic() - start
    restored, resolved = drained()
    rows = placements(source)
    evidence["restored"] = file_space(source, local_paths(rows, objects), b"CRNI")
    require(evidence["restored"] is not None, "restored version has no inline payload")
    wait_for("late uploads evicted", lambda: file_space(source, local_paths(rows, late), b"CRNA"),
             process, 30)
    require(bindings(endpoint, objects, restored, published=True) == bound
            and bindings(endpoint, late, resolved, published=True) == reservations,
            "recovery changed a reserved destination key or pinned version")
    for obj in objects:
        check_head(call, obj, cold=True, restore='ongoing-request="false"')
        check_read(call, obj, cold=True)
    evidence["fault_clear_to_all_restores_byte_verified_s"] = time.monotonic() - start
    for obj in late:
        check_head(call, obj, cold=True)
        call("GET", obj.path, 403, query=obj.query, code="InvalidObjectState")
    for obj in hot:
        check_read(call, obj)
    call("GET", "/readyz", 200)
    wait_for("no remaining archive scratch files",
             lambda: not any((source / ".staging").glob("*.archive.tmp")), process, 30)
    evidence["recovery_restore_metrics"] = check_metrics(call, process, "restore", len(objects))
    evidence["recovery_transition_metrics"] = check_metrics(call, process, "transition", len(late))


def exercise(binary, root, endpoint, archive, profile):
    count, late_count = SMOKE if profile == "smoke" else FULL
    total = count + late_count
    # Budget body copies at the S3 and provider boundaries, including repeated canary reads.
    # Failed provider responses in this fixture have no response body.
    hot_rounds = HOT_WORKERS * HOT_ROUNDS
    # Each of the two bursts writes and reads its canaries; all are reread at
    # the end, and the outage canaries are also reread immediately after restart.
    source_bytes = (total + count + 2 * late_count) * SIZE + 7 * hot_rounds * HOT_SIZE
    get_ceiling = 3 * total * SIZE
    body_ceiling = source_bytes + total * SIZE + get_ceiling
    require(body_ceiling <= PAYLOAD_LIMIT, "fixture exceeds the synthetic payload budget")
    endpoint.versions, endpoint.errors = {}, set()
    endpoint.phase, endpoint.gate = "initial", None
    endpoint.attempts, endpoint.responses, endpoint.interrupted = Counter(), Counter(), Counter()
    endpoint.get_body_bytes, endpoint.put_body_bytes = Counter(), Counter()
    endpoint.version_limit = total
    endpoint.request_limit = 64 * total
    endpoint.get_body_limit = get_ceiling

    secret = secrets.token_hex(32)
    source = root / "node"
    port, env = fixture.node_env(source, archive, secrets.token_hex(32), secret)
    env.update(CAIRN_META_SHARDS="1", CAIRN_META_SYNCHRONOUS="full",
               CAIRN_RUNTIME_WORKER_THREADS="2", CAIRN_REPLICATION_DELIVERY_TIMEOUT_SECS="25")
    fixture.offline(binary, env, "bootstrap")
    call = partial(fixture.request, port, secret)
    evidence = {}
    with fixture.serving(binary, env, port, crash_on_exit=True) as process:
        with sample_resources(process, source) as first_resources:
            objects, bound = setup_cold(call, source, process, endpoint, count, evidence)
            hot, late, reservations = outage(call, source, process, endpoint, objects, bound, late_count)
            evidence["outage_accounting"] = wait_accounting(source, process, objects + late + hot, total)
    with endpoint.state_lock:
        endpoint.phase = "restart-outage"
    with fixture.serving(binary, env, port) as process:
        with sample_resources(process, source) as second_resources:
            recover(call, source, process, endpoint, objects, bound, late, reservations, hot, evidence)

    accounting = check_accounting(source, objects + late + hot, total)
    require(accounting is not None, "bucket or owner accounting did not reconcile")
    recovered = {path for path, _ in (*bound.values(), *reservations.values())}
    reserved_paths = {path for path, _ in reservations.values()}
    require(set(provider_counts(endpoint, "recovery", "GET", 200)) == recovered
            and set(provider_counts(endpoint, "recovery", "HEAD", 200)) == reserved_paths,
            "recovery skipped a pinned readback or did not recover the reserved uploads via HEAD")
    failures = provider_counts(endpoint, "outage", "GET", 503)
    per_version = [failures[bound[obj.identity][0]] for obj in objects]
    with endpoint.state_lock:
        require(len(endpoint.versions) == total
                and sum(value for (_, method), value in endpoint.attempts.items() if method == "PUT") == total,
                "remote versions or PUT attempts were duplicated")
        retained = sum(len(body) for _, body in endpoint.versions.values())
        require(retained == total * SIZE == sum(endpoint.put_body_bytes.values()),
                "provider PUT bytes and retained versions do not reconcile")
        synthetic_payload_bytes = source_bytes + retained + sum(endpoint.get_body_bytes.values())
        provider = dict(
            requests={" ".join(key): value for key, value in sorted(endpoint.attempts.items())},
            completed_replies=reduce_replies(endpoint.responses),
            interrupted_replies={" ".join(key): value for key, value in sorted(endpoint.interrupted.items())},
            put_bodies_consumed_bytes=dict(endpoint.put_body_bytes),
            get_bodies_written_bytes=dict(endpoint.get_body_bytes),
            retained_versions=total,
            retained_payload_bytes=retained,
        )
    return dict(
        result="pass", profile=profile, binary_sha256=binary_hash(binary),
        archived_versions=count, late_reservations=late_count, bytes_each=SIZE,
        archive_scan_page_size=PAGE_SIZE, crossed_archive_scan_page=count > PAGE_SIZE,
        synthetic_payload_bytes=synthetic_payload_bytes, payload_budget_bytes=body_ceiling,
        provider_request_budget=endpoint.request_limit,
        outage_attempts_per_restore=dict(min=min(per_version), max=max(per_version),
                                         beyond_first_page_min=min(per_version[PAGE_SIZE:], default=None)),
        foreground_per_phase=dict(puts=hot_rounds, verified_gets=hot_rounds, readiness_200=hot_rounds,
                                  of_each_while_provider_blocked=HOT_WORKERS * (HOT_ROUNDS // 2)),
        source_accounting=accounting, provider=provider, archive_file_space_and_drain=evidence,
        server_sampled_resources=dict(before_restart=dict(first_resources),
                                      after_restart=dict(second_resources), interval_s=0.05),
        limits=("Loopback HTTPS with a paused request and HTTP 503 responses; SIGKILL is not power loss. "
                "Provider body bytes exclude HTTP/TLS framing, and completed writes do not establish "
                "provider billing. Allocated blocks exclude SQLite, provider storage and replaced "
                "open inodes. Sampled scratch/WAL/fd peaks are lower bounds; zero sampled scratch "
                "does not prove that no scratch file was staged. CPU is observed before shutdown."),
    )


def reduce_replies(responses):
    totals = Counter()
    for (phase, method, status, _), value in responses.items():
        totals[f"{phase} {method} {status}"] += value
    return dict(sorted(totals.items()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True, type=Path)
    parser.add_argument("--smoke", action="store_true", help="6 restores and 2 reservations; no paging claim")
    args = parser.parse_args()
    binary = args.bin.resolve()
    require(binary.is_file(), f"missing existing Cairn binary: {binary}")
    with benchmark_lock(), tempfile.TemporaryDirectory(prefix="archive-pressure-") as temp:
        root = Path(temp).resolve()
        with fixture.archive_endpoint(root, Provider) as (endpoint, archive):
            report = exercise(binary, root, endpoint, archive, "smoke" if args.smoke else "full")
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    def terminate(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, terminate)
    main()
