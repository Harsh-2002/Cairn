#!/usr/bin/env python3
"""Short, paired HTTP loopback comparison for the ten I/O goal workloads.

Run with --dry-run to print the matrix. The live run needs a private
/var/tmp/cairn-performance-* directory on the benchmark filesystem, native
release binaries, and Linux procfs. Run the whole command in the intended
cgroup/CPU set; the driver starts both engines and Warp in that same group.
The strict settings are verified, but this is not a power-loss test.
"""

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import stat
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET

import delete_single_key as s3
import rustfs_compare as common


GIB = 1 << 30
LOCK = Path("/tmp/cairn-deep-perf.lock")
PINS = {
    "rustfs": ("1.1.0", "591c3fbc2a98debaf71b2a6f23bd3b43cbc923a657549271ec9b1ec5a119a5fc"),
    "warp": ("1.8.2", "118c359e4bafa292a61712b22141d0283855f38686a96a4aa4b95f7a9e59b488"),
}
WARP_ENV = {"GOMEMLIMIT": "64MiB"}
# Match the constrained-host control deadline from docs/benchmarks.md §19.
# This is outside the scored Warp load and identical for both engines.
CONTROL_TIMEOUT = 45
CAIRN_ENV = {
    "CAIRN_META_BACKEND": "sqlite",
    "CAIRN_ENCRYPT_AT_REST": "false",
}
DELETE_COUNT = 6000
DELETE_BATCH = 100
LIST_COUNT = 1000
PARTS = ("--parts", "10", "--part.size", "5MiB")
P99_MIN_REQUESTS = 10_000
MAX_ATTEMPTS = 3
LOG_TAIL = 20_000


@dataclass(frozen=True)
class Case:
    name: str
    command: str
    count_as: str
    workers: int
    unit: str
    flags: tuple


CASES = (
    Case("put_4k", "put", "PUT", 8, "obj/s", ("--obj.size", "4KiB")),
    Case("put_1m", "put", "PUT", 4, "MiB/s", ("--obj.size", "1MiB")),
    Case("get_4k", "get", "GET", 8, "obj/s", ("--obj.size", "4KiB", "--objects", "1000")),
    Case("get_1m", "get", "GET", 4, "MiB/s", ("--obj.size", "1MiB", "--objects", "64")),
    Case("head_4k", "stat", "STAT", 8, "obj/s", ("--obj.size", "4KiB", "--objects", "1000")),
    Case("list_4k", "list", "LIST", 4, "keys/s",
         ("--obj.size", "4KiB", "--objects", str(LIST_COUNT), "--noprefix",
          "--prefix", "goal-list", "--max-keys", "1000")),
    Case("mixed_1m", "mixed", "TOTAL", 4, "ops/s",
         ("--obj.size", "1MiB", "--objects", "100", "--get-distrib", "45",
          "--stat-distrib", "30", "--put-distrib", "15", "--delete-distrib", "10")),
    Case("multipart_5m", "multipart", "GET", 4, "MiB/s", PARTS),
    Case("multipart_put_5m", "multipart-put", "PUTPART", 2, "MiB/s",
         PARTS + ("--part.concurrent", "2")),
    Case("delete_4k", "delete", "DELETE", 4, "obj/s",
         ("--objects", str(DELETE_COUNT), "--batch", str(DELETE_BATCH), "--list-existing")),
)


def warp_command(warp, case, duration, port, output):
    return [warp, case.command, "--host", f"127.0.0.1:{port}", "--region", "us-east-1",
            "--lookup", "path", "--bucket", common.BUCKET, "--concurrent", str(case.workers),
            "--duration", f"{duration}s", "--no-color", "--benchdata", str(output), "--noclear",
            *case.flags]


def pair_order(pair):
    return ("cairn", "rustfs") if pair == 1 else ("rustfs", "cairn")


def score(aggregate, case, text):
    """Use Warp v2 aggregates; short finite DELETE pools need an explicit window."""
    parsed = common.parse_warp(text, case.command)
    if aggregate["v"] != 2 or aggregate["final"] is not True:
        raise ValueError("expected a final Warp v2 aggregate")
    total = aggregate["total"]
    operations = aggregate["by_op_type"]
    if total["total_errors"] != 0 or parsed["reported_errors"] != 0 or any(
            op["total_errors"] != 0 for op in operations.values()):
        raise ValueError("Warp reported operation errors")
    counts = {name: op["total_requests"] for name, op in operations.items()}
    wanted = ("GET", "STAT", "PUT", "DELETE") if case.command == "mixed" else (case.count_as,)
    if any(type(counts.get(op)) is not int or counts[op] <= 0 for op in wanted):
        raise ValueError("missing successful requests for a requested workload operation")
    selected = total if case.command == "mixed" else operations[case.count_as]
    window = selected["throughput"]
    seconds = window["measure_duration_millis"] / 1000
    if case.command == "delete":
        # A fast engine can drain the 6,000-key pool before Warp's trimmed
        # one-second segments exist. Use the same untrimmed DELETE-only
        # request envelope for *both* engines, even if one has a trimmed rate.
        started = common.parse_warp_timestamp(selected["start_time"])
        seconds = common.parse_warp_timestamp(selected["end_time"]) - started
        amount = selected["total_objects"]
        if amount != counts["DELETE"] * DELETE_BATCH or not 0 < amount <= DELETE_COUNT:
            raise ValueError("unexpected DELETE batch/key count")
        interval = "first DELETE started to last DELETE finished; untrimmed"
    else:
        amount = window["bytes"] / (1 << 20) if case.unit == "MiB/s" else window["objects"]
        interval = "Warp v1.8.2 trimmed throughput window"
        if seconds < 2 or window["errors"] != 0:
            raise ValueError("too few clean Warp throughput segments to score")
        if case.command == "list" and selected["total_objects"] != counts["LIST"] * LIST_COUNT:
            raise ValueError("LIST did not return exactly 1,000 keys per operation")
        started = common.parse_warp_timestamp(window["start_time"])
    if not (math.isfinite(seconds) and seconds > 0 and math.isfinite(amount) and amount > 0):
        raise ValueError("invalid or empty scored window")
    return {"score": amount / seconds, "unit": case.unit, "scored_seconds": seconds,
            "scored_start_unix_seconds": started,
            "interval": interval, "requests_by_operation": counts,
            "p99_min_requests_met": {op: counts[op] >= P99_MIN_REQUESTS for op in wanted},
            "warp_text_report": parsed}


def verify_delete_count(port, secret, deleted):
    """Reconcile DeleteObjects' successful key count with real S3 listing."""
    remaining = 0
    query = (("list-type", "2"), ("max-keys", "1000"))
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        for _ in range(1 + DELETE_COUNT // 1000):
            status, body = s3.signed_request(connection, secret, "GET", f"/{common.BUCKET}", query)
            if status != 200:
                raise RuntimeError(f"post-DELETE listing failed with HTTP {status}")
            page = ET.fromstring(body)
            remaining += len(page.findall("{*}Contents"))
            truncated = page.findtext("{*}IsTruncated")
            if truncated == "false" and remaining + deleted == DELETE_COUNT:
                return remaining
            token = page.findtext("{*}NextContinuationToken")
            if truncated != "true" or not token:
                break
            query = (("list-type", "2"), ("max-keys", "1000"), ("continuation-token", token))
    finally:
        connection.close()
    raise RuntimeError(f"DELETE expected {DELETE_COUNT - deleted} remaining, observed {remaining}")


def verify_payload(port, secret):
    """Untimed signed PUT/GET canary in the exact benchmark bucket."""
    data = bytes(range(256)) * 16
    path = f"/{common.BUCKET}/goal-compare-canary"
    common.signed_request(port, secret, "PUT", path, data)
    observed = common.signed_request(port, secret, "GET", path)
    if observed != data:
        raise RuntimeError("benchmark bucket payload readback mismatch")
    return {"bytes": len(data), "sha256": hashlib.sha256(observed).hexdigest()}


def private_root(path):
    path = Path(os.path.abspath(path))
    if (path.parent != Path("/var/tmp") or not path.name.startswith("cairn-performance-")
            or path.resolve(strict=True) != path):
        raise ValueError("use a real /var/tmp/cairn-performance-* directory")
    meta = path.stat()
    if not stat.S_ISDIR(meta.st_mode) or meta.st_uid != os.getuid() or meta.st_mode & 0o077:
        raise ValueError("benchmark root must be an existing directory private to its owner")
    return path


@contextmanager
def benchmark_lock():
    fd = os.open(LOCK, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        meta = os.fstat(fd)
        if not stat.S_ISREG(meta.st_mode) or meta.st_nlink != 1 or meta.st_uid != os.getuid():
            raise RuntimeError("invalid host-wide benchmark lock file")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError(f"another benchmark owns {LOCK}") from error
        # Children inherit the locked description. A killed driver cannot release
        # the host lock while one of its benchmark processes is still alive.
        yield fd
    finally:
        os.close(fd)


def host_limits():
    unified = next((line[3:] for line in Path("/proc/self/cgroup").read_text().splitlines()
                    if line.startswith("0::")), None)
    if unified is None:
        raise RuntimeError("the benchmark requires a unified cgroup v2 mount")
    relative = Path(unified)
    mount = Path("/sys/fs/cgroup")
    group = (mount / relative.relative_to("/")).resolve()
    if not group.is_relative_to(mount):
        raise RuntimeError("cgroup namespace does not expose the benchmark limits")
    files = ("cpu.max", "cpu.max.burst", "memory.high", "memory.max", "memory.swap.max",
             "cpuset.cpus.effective", "cpu.stat", "memory.events")
    readings = {name: (group / name).read_text().strip() for name in files
                if (group / name).is_file()}
    if "cpu.max" not in readings or "memory.max" not in readings:
        raise RuntimeError("cannot observe the benchmark's cgroup v2 limits")
    counters = {name: readings.pop(name, None) for name in ("cpu.stat", "memory.events")}
    return {"cgroup": str(relative), "cpu_affinity": sorted(os.sched_getaffinity(0)),
            "limits": readings}, counters


def read_tail(path):
    if not path.exists():
        return ""
    with path.open("rb") as source:
        source.seek(max(0, path.stat().st_size - LOG_TAIL))
        return source.read(LOG_TAIL).decode(errors="replace")


def run_arm(args, root, case, engine, result, deadline, lock_fd):
    if not s3.port_available(args.port):
        raise RuntimeError(f"loopback port {args.port} is already in use")
    if shutil.disk_usage(root).free < (args.max_gib + 2) * GIB:
        raise RuntimeError("insufficient free space for one bounded arm plus 2 GiB reserve")
    with tempfile.TemporaryDirectory(prefix="goal-arm-", dir=root) as path:
        arm = Path(path)
        volume = arm / "volume"
        volume.mkdir()
        endpoint = f"127.0.0.1:{args.port}"
        secret, master = secrets.token_hex(24), "a" + secrets.token_hex(32)[1:]
        sandbox_env = {"PATH": os.defpath, "HOME": path, "TMPDIR": path, "LC_ALL": "C.UTF-8"}
        env = {key: value for key, value in common.server_environment(
            engine, volume, endpoint, secret, master).items()
               if key.startswith(("RUSTFS_", "CAIRN_"))}
        env.update(sandbox_env)
        settings = dict(common.STRICT_SETTINGS[engine])
        if engine == "cairn":
            settings.update(CAIRN_ENV)
        env.update(settings)
        result["server_settings"] = settings
        result["host_limits"], result["cgroup_before"] = host_limits()
        result["load_average_before"] = os.getloadavg()
        deadline = min(deadline, time.monotonic() + args.arm_timeout)
        server_log, warp_log = arm / "server.log", arm / "warp.log"
        server = None
        try:
            if engine == "cairn":
                for verb in ("validate-config", "bootstrap"):
                    subprocess.run([args.cairn, verb], cwd=arm, env=env, timeout=30,
                                   stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                   stderr=subprocess.DEVNULL, pass_fds=(lock_fd,), check=True)
                command = [args.cairn, "serve"]
                health = "/readyz"
                result["cairn_config_validation"] = "configuration valid"
            else:
                command = [args.rustfs, "server", "--address", endpoint, str(volume)]
                health = "/minio/health/live"
            with server_log.open("wb") as stream:
                server = subprocess.Popen(command, cwd=arm, env=env, stdin=subprocess.DEVNULL,
                                          stdout=stream, stderr=subprocess.STDOUT,
                                          start_new_session=True, pass_fds=(lock_fd,))
            common.wait_health(f"http://{endpoint}{health}", server)
            result["durability_before"] = common.prepare_verified_bucket(
                args.port, secret, engine, timeout=CONTROL_TIMEOUT)
            if case.command == "delete":
                start = time.monotonic()
                common.prefill_pool(args.port, secret, DELETE_COUNT, 4096,
                                    deadline - args.duration - 15)
                result["prefill"] = {"objects": DELETE_COUNT, "seconds": time.monotonic() - start}
            environment = dict(sandbox_env, **WARP_ENV, WARP_ACCESS_KEY=common.ACCESS,
                               WARP_SECRET_KEY=secret)
            base, benchdata = common.warp_benchdata_paths(arm)
            result["warp_command"] = warp_command(args.warp, case, args.duration, args.port, base)
            result["warp_command"] = [str(arg) for arg in result["warp_command"]]
            samples = monitor_warp(args, arm, server, warp_log, environment, result, deadline,
                                   lock_fd)
            if (not benchdata.is_file()
                    or not 0 < benchdata.stat().st_size <= common.MAX_WARP_BENCHDATA_BYTES):
                raise RuntimeError("missing or oversized Warp aggregate")
            result["warp_benchdata_sha256"] = common.sha256(benchdata)
            analyzed = subprocess.run(
                [args.warp, "analyze", "--json", str(benchdata)], cwd=arm, env=environment,
                capture_output=True, timeout=min(15, max(1, deadline - time.monotonic())),
            )
            result["warp_analyze_exit"] = analyzed.returncode
            if analyzed.returncode:
                result["warp_analyze_error"] = analyzed.stderr[-LOG_TAIL:].decode(
                    errors="replace").replace(secret, "<redacted>").replace(master, "<redacted>")
                raise RuntimeError("Warp could not read its aggregate")
            if len(analyzed.stdout) > common.MAX_WARP_AGGREGATE_BYTES:
                raise RuntimeError("oversized decoded Warp aggregate")
            aggregate = json.loads(analyzed.stdout)
            # Save counts and error details before scoring, including failed arms.
            result["operations"] = {
                name: {field: value.get(field) for field in
                       ("total_requests", "total_errors", "total_objects", "total_bytes",
                        "start_time", "end_time", "first_errors")}
                for name, value in aggregate["by_op_type"].items()
            }
            result["total_operation_errors"] = aggregate["total"]["total_errors"]
            result.update(score(aggregate, case, read_tail(warp_log)))
            result["scored_cpu_sample"] = scored_cpu_samples(
                samples, result["scored_start_unix_seconds"], result["scored_seconds"])
            if engine == "rustfs":
                result["durability_after"] = common.verify_rustfs_durability(
                    args.port, secret, timeout=CONTROL_TIMEOUT)
            if case.command == "delete":
                count = result["operations"]["DELETE"]["total_objects"]
                result["remaining_keys"] = verify_delete_count(args.port, secret, count)
            result["payload_canary_after"] = verify_payload(args.port, secret)
            if server.poll() is not None:
                raise RuntimeError(f"server exited while benchmarking: {server.returncode}")
            if time.monotonic() > deadline:
                raise RuntimeError("arm exceeded its wall-time guard during post-load checks")
        finally:
            if server is not None:
                common.stop_group(server)
            # Logs can contain the arm's ephemeral credentials. Only keep redacted tails.
            for name, file in (("server", server_log), ("warp", warp_log)):
                result[f"{name}_log_tail"] = read_tail(file).replace(secret, "<redacted>").replace(
                    master, "<redacted>")
            for op in result.get("operations", {}).values():
                if op["first_errors"]:
                    op["first_errors"] = [str(error).replace(secret, "<redacted>").replace(
                        master, "<redacted>")[:2000] for error in op["first_errors"][:10]]
            result["cgroup_after"] = host_limits()[1]
            result["load_average_after"] = os.getloadavg()


def scored_cpu_samples(samples, start, seconds):
    """Use only complete sample intervals inside the selected score window."""
    inside = [point for point in samples if start <= point["at"] <= start + seconds]
    if len(inside) < 2:
        return None
    return {"seconds_covered": inside[-1]["at"] - inside[0]["at"],
            **{name: inside[-1][name] - inside[0][name] for name in ("server", "warp")
               if name in inside[0] and name in inside[-1]}}


def monitor_warp(args, arm, server, log, env, result, deadline, lock_fd):
    before_server = common.cpu_rss(server.pid)
    result["peak_rss_bytes"] = {"server": 0, "warp": 0}
    result["peak_arm_bytes"] = 0
    samples = []
    start = time.monotonic()
    with log.open("wb") as stream:
        process = subprocess.Popen(result["warp_command"], cwd=arm, env=env,
                                   stdin=subprocess.DEVNULL, stdout=stream,
                                   stderr=subprocess.STDOUT, start_new_session=True,
                                   pass_fds=(lock_fd,))
    try:
        while True:
            sample = {"at": time.time()}
            for name, pid in (("server", server.pid), ("warp", process.pid)):
                point = common.cpu_rss(pid)
                if point:
                    result["peak_rss_bytes"][name] = max(result["peak_rss_bytes"][name], point[2])
                    sample[name] = point[0]
            samples.append(sample)
            used, _ = common.tree_usage(arm)
            result["peak_arm_bytes"] = max(result["peak_arm_bytes"], used)
            if used > args.max_gib * GIB or shutil.disk_usage(arm).free < 2 * GIB:
                raise RuntimeError("working-space guard reached; retain host filesystem reserve")
            if server.poll() is not None or time.monotonic() > deadline - 20:
                raise RuntimeError("server exited or arm wall-time guard reached")
            if process.poll() is not None:
                if process.returncode:
                    raise RuntimeError(f"Warp exited with status {process.returncode}")
                break
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                continue
    finally:
        # Reap the exact client group before the server and its fresh volume.
        common.stop_group(process)
        result["warp_exit"] = process.returncode
        result["warp_wall_seconds_including_prep"] = time.monotonic() - start
        after_server = common.cpu_rss(server.pid)
        result["server_cpu_seconds_including_prep"] = (
            after_server[0] - before_server[0] if before_server and after_server else None)
    return samples


def write_record(path, value):
    handle = tempfile.NamedTemporaryFile(dir=path.parent, prefix=".goal-", mode="w", delete=False)
    tmp = Path(handle.name)
    try:
        with handle:
            json.dump(value, handle, indent=2, allow_nan=False)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def next_attempt(records, case, pair):
    related = [row for row in records if (row["case"], row["pair"]) == (case, pair)]
    for number in range(1, MAX_ATTEMPTS + 1):
        attempt = [row for row in related if row["attempt"] == number]
        if [(row["engine"], row["status"]) for row in attempt] == [
                (engine, "PASS") for engine in pair_order(pair)]:
            return None
        if not attempt:
            return number
    raise RuntimeError(f"{case} pair {pair} exhausted {MAX_ATTEMPTS} attempts; see arm evidence")


def pair_results(records, case):
    rows = []
    for pair in (1, 2):
        for attempt in range(1, MAX_ATTEMPTS + 1):
            matching = {row["engine"]: row for row in records if
                        (row["case"], row["pair"], row["attempt"], row["status"])
                        == (case, pair, attempt, "PASS")}
            if len(matching) == 2:
                cairn, rustfs = (matching[name]["score"] for name in ("cairn", "rustfs"))
                rows.append({"pair": pair, "attempt": attempt, "cairn": cairn, "rustfs": rustfs,
                             "cairn_over_rustfs": cairn / rustfs, "unit": matching["cairn"]["unit"]})
                break
    return rows


def binary_identity(args):
    results = {}
    for name in ("cairn", "rustfs", "warp"):
        value = getattr(args, name)
        if not value:
            raise ValueError(f"--{name} is required for a live run")
        path = Path(value).resolve(strict=True)
        if not path.is_file() or not os.access(path, os.X_OK):
            raise ValueError(f"{name} binary is not a regular executable")
        observed = common.sha256(path)
        if name in PINS and observed != getattr(args, f"{name}_sha256"):
            raise ValueError(f"{name} digest mismatch (observed {observed})")
        setattr(args, name, str(path))
        results[name] = {"sha256": observed, "path": str(path)}
        if name in PINS:
            version = subprocess.run([str(path), "--version"], capture_output=True, timeout=10,
                                     text=True, env={"PATH": os.defpath}, check=True).stdout.strip()
            if not re.search(rf"(?<![\d.]){re.escape(PINS[name][0])}(?![\d.])", version):
                raise ValueError(f"{name} did not report the pinned version {PINS[name][0]}")
            results[name]["version"] = version
    return results


def run_campaign(args, cases, plan):
    root = private_root(args.root)
    with benchmark_lock() as lock_fd:
        if any(root.glob("goal-arm-*")):
            raise RuntimeError("interrupted run left a volume; inspect the owned root before resuming")
        # The existing readiness helper uses urllib; force it to contact loopback directly.
        os.environ["no_proxy"] = "127.0.0.1"
        plan["binaries"] = binary_identity(args)
        plan["host"] = {"uname": list(os.uname()), "capacity": common.host_capacity(),
                        "volume": common.volume_identity(root, root.stat().st_dev),
                        **host_limits()[0]}
        plan["driver_sha256"] = {file: common.sha256(Path(__file__).with_name(file)) for file in
                                 ("goal_compare.py", "rustfs_compare.py", "delete_single_key.py",
                                  "sync_probe.py")}
        manifest = root / "goal-comparison.json"
        if manifest.is_symlink():
            raise ValueError("campaign record must not be a symlink")
        if manifest.exists():
            state = json.loads(manifest.read_text())
            if state["plan"] != plan:
                raise ValueError("resume plan, host, limits or binary changed; use a new root")
        else:
            state = {"plan": plan, "arms": []}
            write_record(manifest, state)
        deadline = time.monotonic() + args.max_seconds
        for case in cases:
            for pair in (1, 2):
                attempt = next_attempt(state["arms"], case.name, pair)
                if attempt is None:
                    continue
                for engine in pair_order(pair):
                    if deadline - time.monotonic() < args.arm_timeout + 15:
                        raise RuntimeError("campaign time budget reached; rerun to resume")
                    row = {"case": case.name, "pair": pair, "attempt": attempt, "engine": engine,
                           "started_unix_seconds": time.time(), "status": "INCONCLUSIVE"}
                    print(f"{case.name} pair {pair} attempt {attempt}: {engine}", flush=True)
                    state["arms"].append(row)
                    write_record(manifest, state)
                    try:
                        run_arm(args, root, case, engine, row, deadline, lock_fd)
                        row["status"] = "PASS"
                        print(f"  {row['score']:.2f} {row['unit']}", flush=True)
                    except (Exception, KeyboardInterrupt) as error:
                        row["error"] = f"{type(error).__name__}: {error}"
                        raise
                    finally:
                        row["ended_unix_seconds"] = time.time()
                        write_record(manifest, state)
        state["pairs"] = {case.name: pair_results(state["arms"], case.name) for case in cases}
        write_record(manifest, state)
        print(f"Both pairs complete for {len(cases)} workloads: {manifest}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--root", type=Path)
    parser.add_argument("--cairn")
    for tool, (_, digest) in PINS.items():
        parser.add_argument(f"--{tool}")
        parser.add_argument(f"--{tool}-sha256", default=digest,
                            help="trusted digest if using a different native release asset")
    parser.add_argument("--duration", type=int, choices=range(10, 16), default=14)
    parser.add_argument("--case", action="append", choices=[case.name for case in CASES],
                        help="repeat to select a diagnostic subset; default is all ten")
    parser.add_argument("--port", type=int, default=18000)
    parser.add_argument("--arm-timeout", type=int, default=360)
    parser.add_argument("--max-seconds", type=int, default=7200, help="per invocation wall budget")
    parser.add_argument("--max-gib", type=int, default=16,
                        help="sampled per-arm working-space guard, plus 2 GiB free reserve")
    args = parser.parse_args()
    if not (1024 <= args.port <= 65535 and 60 <= args.arm_timeout <= 600
            and args.arm_timeout + 15 <= args.max_seconds <= 14400 and 1 <= args.max_gib <= 128):
        parser.error("port, time or working-space bound out of range")
    cases = [case for case in CASES if not args.case or case.name in args.case]
    plan = {"schema": 1, "seconds_requested": args.duration, "port": args.port,
            "max_gib_per_arm": args.max_gib, "arm_timeout_seconds": args.arm_timeout,
            "pairs": [list(pair_order(pair)) for pair in (1, 2)],
            "durability": common.STRICT_SETTINGS, "additional_cairn_settings": CAIRN_ENV,
            "warp_env": WARP_ENV, "control_timeout_seconds": CONTROL_TIMEOUT,
            "pinned_versions": {tool: version for tool, (version, _) in PINS.items()},
            "required_sha256": {tool: getattr(args, f"{tool}_sha256") for tool in PINS},
            "delete_prefill_objects": DELETE_COUNT,
            "cache": "warm after fixture load; no host cache eviction",
            "transport": "HTTP loopback; SigV4; us-east-1; path-style",
            "workloads": {case.name: {"unit": case.unit, "count_as": case.count_as, "flags":
                warp_command(args.warp or "warp", case, args.duration, args.port, "<arm>/warp")[1:]}
                          for case in cases}}
    if args.dry_run:
        print(json.dumps(plan, indent=2))
        return
    if args.root is None:
        parser.error("--root is required for a live run")
    signal.signal(signal.SIGTERM, lambda _signal, _frame: signal.raise_signal(signal.SIGINT))
    try:
        run_campaign(args, cases, plan)
    except (OSError, ValueError, RuntimeError, KeyboardInterrupt, subprocess.SubprocessError) as error:
        raise SystemExit(f"comparison stopped: {error}") from error


if __name__ == "__main__":
    main()
