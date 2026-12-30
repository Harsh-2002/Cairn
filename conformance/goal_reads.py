#!/usr/bin/env python3
"""Matched-rate Cairn GET comparison; run manually in a dedicated Linux cgroup/netns.

Use optimized default-feature and fast-io builds. The native TLS arms force TLS 1.2
ChaCha20-Poly1305; the proxy terminates TLS 1.3 and forwards HTTP/1.1 on loopback.
All arms use one warm HTTP/1.1 client socket, one hot object and no pipelining.
Hold the host benchmark lock outside this script. See --help for a short-run example.
"""

import argparse
from collections import Counter
from contextlib import contextmanager, nullcontext
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import random
import secrets
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import time

# This standalone fixture must not create import caches in the checkout.
sys.dont_write_bytecode = True
import sendfile_probe as probe
from rustfs_compare import process_io_delta, process_io_snapshot


ROOT = Path(__file__).resolve().parent.parent
SEED = 42
WARMUP = 8
LATENCY_FLOORS = {"p50": 30, "p99": 10_000}
WALL_RATE_TOLERANCE = 0.02
BARE = "portable"
STREAM = "fast_stream"
SEND = "sendfile"
SUITES = {
    "native": (("rustls", BARE), ("ktls-stream", STREAM), ("ktls-sendfile", SEND)),
    "plain": (("baseline", BARE), ("sendfile", SEND)),
    "plain-stages": (("baseline", BARE), ("fast-stream", STREAM), ("sendfile", SEND)),
    "proxy": (("baseline", BARE), ("sendfile", SEND)),
    "guard-4k": (("baseline", BARE), ("fast-small-read", STREAM)),
}
ERRORS = (RuntimeError, OSError, ValueError, http.client.HTTPException, subprocess.SubprocessError)


def binary_hash(path):
    probe.require(path.is_file() and os.access(path, os.X_OK), f"not executable: {path}")
    digest = hashlib.sha256()
    with path.open("rb") as binary:
        for chunk in iter(lambda: binary.read(probe.MIB), b""):
            digest.update(chunk)
    return digest.hexdigest()


def child_env(work):
    # Do not propagate application configuration, search paths, TLS key logging or proxy settings.
    return {
        "HOME": str(work),
        "TMPDIR": str(work),
        "XDG_CONFIG_HOME": str(work / "config"),
        "XDG_DATA_HOME": str(work / "share"),
        "XDG_CACHE_HOME": str(work / "cache"),
        "XDG_STATE_HOME": str(work / "state"),
        "LANG": "C",
    }


def check_port(port):
    with socket.socket() as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", port))


@contextmanager
def serving(command, env, directory, name):
    with subprocess.Popen(command, env=env, cwd=directory, stdin=subprocess.DEVNULL,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as process:
        try:
            yield process
            probe.require(process.poll() is None, f"{name} exited during the arm ({process.returncode})")
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
        probe.require(process.returncode == 0, f"{name} shutdown exited {process.returncode}")


def wait_ready(process, ready, name):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        probe.require(process.poll() is None, f"{name} exited before readiness ({process.returncode})")
        try:
            if ready():
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise RuntimeError(f"{name} did not become ready")


@contextmanager
def running_node(args, arm, binary, directory, floor, native):
    check_port(args.port)
    env = child_env(directory)
    secret = secrets.token_hex(32)
    env.update(
        CAIRN_API_ADDR=f"127.0.0.1:{args.port}",
        CAIRN_CONSOLE_ADDR="off",
        CAIRN_DATA_DIR=str(directory / "data"),
        CAIRN_DB_PATH=str(directory / "data/cairn.db"),
        CAIRN_META_SYNCHRONOUS="full",
        CAIRN_MASTER_KEY=secrets.token_hex(32),
        CAIRN_ROOT_ACCESS_KEY=probe.ACCESS,
        CAIRN_ROOT_SECRET_KEY=secret,
        CAIRN_ENCRYPT_AT_REST="false",
        CAIRN_UPDATE_CHECK_ENABLED="false",
        CAIRN_FASTIO_MIN_BYTES=str(floor),
        CAIRN_RUNTIME_WORKER_THREADS="2",
    )
    infra_tls = None
    if native:
        env.update(CAIRN_TLS_CERT_PATH=str(args.cert), CAIRN_TLS_KEY_PATH=str(args.key))
        # Setup and scrapes must not add successful kTLS handoffs.
        infra_tls = probe.tls_client_context(args.cert, ssl.TLSVersion.TLSv1_3)
    subprocess.run([binary, "bootstrap"], cwd=directory, env=env, timeout=30, check=True,
                   stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    with serving([binary, "serve"], env, directory, arm) as process:
        node = probe.Node(args.port, process, secret, "goal-reads", infra_tls)
        wait_ready(process, lambda: node.infra("/readyz")[0] == 200, arm)
        yield node


@contextmanager
def running_proxy(args, directory):
    check_port(args.proxy_port)
    config = directory / "Caddyfile"
    config.write_text(f"""{{
    admin off
    auto_https off
    persist_config off
    servers {{
        protocols h1
    }}
}}
https://:{args.proxy_port} {{
    bind 127.0.0.1
    tls {json.dumps(str(args.cert))} {json.dumps(str(args.key))}
    reverse_proxy 127.0.0.1:{args.port}
}}
""", encoding="utf-8")
    context = probe.tls_client_context(args.cert, ssl.TLSVersion.TLSv1_3)
    env = child_env(directory)
    env["GOMAXPROCS"] = "1"

    def ready():
        with probe.PooledConnection(args.proxy_port, context) as conn:
            conn.connect()
            return conn.sock.version() == "TLSv1.3"

    with serving([args.caddy, "run", "--config", config], env, directory, "Caddy") as process:
        wait_ready(process, ready, "Caddy")
        yield process, context


def tcp_active_opens():
    # Scope is the whole network namespace. Interpret as upstream attribution only
    # if the operator guarantees it contains just this fixture.
    rows = [line.split()[1:] for line in Path("/proc/net/snmp").read_text().splitlines()
            if line.startswith("Tcp:")]
    fields, values = rows
    return int(values[fields.index("ActiveOpens")])


def cgroup_sample():
    membership = Path("/proc/self/cgroup").read_text().splitlines()
    group = next((row[3:] for row in membership if row.startswith("0::")), None)
    if group is None:
        return None
    root = Path("/sys/fs/cgroup")
    directory = root / group.lstrip("/")
    files = ("cpu.max", "cpu.stat", "memory.max", "memory.current", "memory.events")
    if not all((directory / name).is_file() for name in files):
        return None
    return {
        "cpu_max": (directory / "cpu.max").read_text().strip(),
        "cpu_stat": {k: int(v) for k, v in (line.split() for line in
                     (directory / "cpu.stat").read_text().splitlines())},
        "memory_max": (directory / "memory.max").read_text().strip(),
        "memory_current": int((directory / "memory.current").read_text()),
        "memory_events": {k: int(v) for k, v in (line.split() for line in
                          (directory / "memory.events").read_text().splitlines())},
    }


def validate_path(delta, count, path, native, new_ktls):
    transport = "ktls" if native else "plain"
    probe.sendfile_delta(delta, count, exact=count if path == SEND else 0, transport=transport)
    streamed = delta.get((probe.STREAMS, (("result", "ok"),)), 0)
    probe.require(streamed == (count if path == STREAM else 0),
                  f"unexpected fast-stream completions: {streamed} of {count} GETs")
    offloads = delta.get((probe.KTLS, (("result", "ok"),)), 0)
    probe.require(offloads == new_ktls, f"expected {new_ktls} kTLS handoffs, got {offloads}")
    probe.require(delta.get((probe.KTLS, (("result", "error"),)), 0) == 0, "kTLS handoff failed")
    probe.require(delta.get((probe.CEDED, ()), 0) == 0, "unexpected ceded connection close")
    for (metric, tags), value in delta.items():
        # The plain metrics GET itself falls through to hyper. Other fallback reasons
        # would make the scored path ambiguous even if the client read correct bytes.
        if metric == probe.FALLBACK and value:
            probe.require(dict(tags)["reason"] == "not_object", f"unexpected GET fallback: {tags}")


def counter_rows(delta):
    return [{"metric": metric, "labels": dict(tags), "delta": value}
            for (metric, tags), value in sorted(delta.items())]


def wait_until(deadline):
    delay = deadline - time.monotonic_ns()
    if delay > 0:
        time.sleep(delay / 1e9)


def paced_reads(get, slots, rate, tally):
    """One GET per absolute deadline slot, skipping expired slots without retrying."""
    samples = []
    period = round(1e9 / rate)
    start = time.monotonic_ns()
    max_lag = 0
    for i in range(slots):
        due = start + i * period
        wait_until(due)
        now = time.monotonic_ns()
        if now >= due + period:
            continue
        max_lag = max(max_lag, now - due)
        try:
            tally["verified_bytes"] += get()
        except ERRORS:
            tally["scored_request_errors"] += 1
            raise
        tally["verified_gets"] += 1
        samples.append(time.monotonic_ns() - now)
    wait_until(start + slots * period)
    elapsed = (time.monotonic_ns() - start) / 1e9
    tally.update(elapsed_s=elapsed, missed_slots=slots - len(samples), max_dispatch_lag_ms=max_lag / 1e6)
    return samples


def latency_percentiles(samples, rate_valid):
    ordered = sorted(samples)
    results = {}
    for name, percentile in (("p50", 0.5), ("p99", 0.99)):
        floor = LATENCY_FLOORS[name]
        valid = rate_valid and len(ordered) >= floor
        results[name] = {
            "valid": valid, "minimum_samples": floor,
            "ms": ordered[math.ceil(percentile * len(ordered)) - 1] / 1e6 if valid else None,
        }
    return results


def record_tls_peer(sock, record, *, native, require_http11_alpn):
    version = sock.version()
    cipher = sock.cipher()[0]
    probe.require(version == ("TLSv1.2" if native else "TLSv1.3"),
                  f"unexpected TLS version: {version}")
    probe.require(not native or cipher in probe.TLS12_CHACHA,
                  f"unexpected native TLS cipher: {cipher}")
    record.update(tls_version=version, tls_cipher=cipher)
    if native:
        alpn = sock.selected_alpn_protocol()
        record["tls_alpn"] = alpn
        probe.require(not require_http11_alpn or alpn == "http/1.1",
                      "native TLS did not negotiate http/1.1 ALPN")


def cpu_snapshot(pid):
    # comm can contain spaces and ')'. Include starttime to detect PID reuse.
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[-1].split()
    probe.require(len(fields) >= 20, "short process stat")
    return int(fields[19]), int(fields[11]), int(fields[12])


def cpu_delta(before, after):
    probe.require(before[0] == after[0], "process changed during scored window")
    user, system = after[1] - before[1], after[2] - before[2]
    probe.require(min(user, system) >= 0, "CPU counters moved backwards")
    return {"user": user, "system": system}


def run_arm(args, record, payload, digest, slots, rate, name, path, work):
    case = record["case"]
    native = case == "native"
    proxy = case == "proxy"
    floor = len(payload) + 1 if path == STREAM and case != "guard-4k" else probe.READ_FLOOR
    binary = args.baseline if path == BARE else args.experimental
    record["sendfile_min_bytes"] = floor
    record["expected_path"] = path
    with running_node(args, name, binary, work, floor, native) as node:
        with probe.PooledConnection(args.port, node.tls_context) as setup:
            node.request(setup, "PUT", "", 200)
            node.request(setup, "PUT", "fixture", 200, body=payload)
            record["setup_client_connections"] = setup.opened
        proxy_context = running_proxy(args, work) if proxy else nullcontext((None, None))
        with proxy_context as (caddy, client_tls):
            if native:
                client_tls = probe.tls_client_context(args.cert, ssl.TLSVersion.TLSv1_2)
                if args.require_http11_alpn:
                    client_tls.set_alpn_protocols(["http/1.1"])
            client_port = args.proxy_port if proxy else args.port
            with probe.PooledConnection(client_port, client_tls) as conn:
                def get():
                    verified = node.request(conn, "GET", "fixture", 200, size=len(payload), digest=digest)
                    probe.require(conn.sock is not None and conn.opened == 1, "workload socket was not reused")
                    return verified

                warm_before = node.measure()
                warm_opens = tcp_active_opens()
                conn.connect()
                try:
                    if client_tls:
                        record_tls_peer(conn.sock, record, native=native,
                                        require_http11_alpn=args.require_http11_alpn)
                    for _ in range(WARMUP):
                        get()
                    record["warmup_netns_active_opens"] = tcp_active_opens() - warm_opens
                    record["warmup_client_connections"] = conn.opened
                    expected = Counter({("GET", 200): WARMUP})
                    warm_delta = node.reconcile(warm_before, expected)
                    record["warmup_counters"] = counter_rows(warm_delta)
                    validate_path(warm_delta, WARMUP, path, native, int(native and path != BARE))

                    before = node.measure()
                    opens_before = tcp_active_opens()
                    cg_before = cgroup_sample()
                    processes = {"cairn": node.process, "caddy": caddy}
                    io_before = process_io_snapshot(node.process.pid)
                    ticks_before = {k: cpu_snapshot(p.pid) for k, p in processes.items() if p}
                    client_begin = time.process_time()
                    samples = paced_reads(get, slots, rate, record)
                    client_cpu = time.process_time() - client_begin
                    breakdown = {k: cpu_delta(ticks_before[k], cpu_snapshot(p.pid))
                                 for k, p in processes.items() if p}
                    ticks = {k: sum(breakdown[k].values()) if p else 0 for k, p in processes.items()}
                    record["cpu_ticks_by_mode"] = breakdown
                    record["cairn_process_io"] = process_io_delta(
                        io_before, process_io_snapshot(node.process.pid))
                    record["scored_netns_active_opens"] = tcp_active_opens() - opens_before
                    cg_after = cgroup_sample()
                    record["cgroup_before"] = cg_before
                    record["cgroup_after"] = cg_after
                    record["scored_client_connections"] = conn.opened - record["warmup_client_connections"]
                finally:
                    record["workload_client_connections"] = conn.opened
                if args.netns_accounting:
                    extra = record["warmup_netns_active_opens"] - record["warmup_client_connections"]
                    if proxy:
                        record["proxy_upstream_connections_warmup"] = extra
                        record["proxy_upstream_connections_scored"] = record["scored_netns_active_opens"]
                    probe.require(extra == int(proxy) and record["scored_netns_active_opens"] == 0,
                                  "unexpected TCP opens in the dedicated network namespace")
                if cg_before and cg_after:
                    probe.require(cg_before["memory_events"]["oom"] == cg_after["memory_events"]["oom"],
                                  "cgroup OOM during the scored window")
                count = record["verified_gets"]
                expected = Counter({("GET", 200): count}) if count else Counter()
                delta = node.reconcile(before, expected)
                record["scored_counters"] = counter_rows(delta)
                validate_path(delta, count, path, native, 0)
                if caddy:
                    probe.require(caddy.poll() is None, "Caddy exited during the arm")
    rate_actual = count / record["elapsed_s"]
    rate_valid = count == slots and abs(rate_actual / rate - 1) <= WALL_RATE_TOLERANCE
    gib = record["verified_bytes"] / probe.GIB
    hz = os.sysconf("SC_CLK_TCK")
    seconds = {key: value / hz for key, value in ticks.items()}
    total = sum(seconds.values())
    per_gib = {key: value / gib if gib else None for key, value in seconds.items()}
    record.update(
        rate_valid=rate_valid, verified_rps=rate_actual,
        verified_mib_s=(record["verified_bytes"] / probe.MIB) / record["elapsed_s"],
        latency_samples=count, latency=latency_percentiles(samples, rate_valid),
        cpu_ticks_hz=hz, cpu_ticks=ticks, cpu_seconds=seconds, client_cpu_seconds=client_cpu,
        cpu_seconds_per_verified_gib=per_gib,
        server_plus_proxy_cpu_seconds_per_verified_gib=total / gib if gib else None,
        cpu_resolution_ok=sum(ticks.values()) >= 20,
    )


def bounded_int(low, high):
    def parse(value):
        number = int(value)
        if not low <= number <= high:
            raise argparse.ArgumentTypeError(f"must be in {low}..{high}")
        return number
    return parse


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="Short screen: python3 -B conformance/goal_reads.py --baseline /path/base "
               "--experimental /path/fast --output /path/new.jsonl --pairs 1 --seconds 5",
    )
    parser.add_argument("--baseline", required=True, type=Path, help="optimized build without fast-io")
    parser.add_argument("--experimental", required=True, type=Path, help="optimized build with fast-io")
    parser.add_argument("--output", required=True, type=Path, help="new JSONL file, one record per attempted arm")
    parser.add_argument("--caddy", type=Path, default=Path("/usr/local/bin/caddy"))
    parser.add_argument("--cert-dir", type=Path, default=ROOT / "crates/cairn-server/testdata")
    parser.add_argument("--work-dir", type=Path, default=Path("/tmp"), help="existing scratch parent")
    parser.add_argument("--port", type=bounded_int(1024, 65535), default=31494)
    parser.add_argument("--proxy-port", type=bounded_int(1024, 65535), default=31495)
    parser.add_argument("--pairs", type=bounded_int(1, 5), default=5)
    parser.add_argument("--seconds", type=bounded_int(1, 1800), default=12, help="duration per primary arm")
    parser.add_argument("--rps", type=bounded_int(1, 500), default=8, help="primary target GETs/sec")
    parser.add_argument("--object-mib", type=int, choices=(1, 8), default=1,
                        help="primary GET payload; report the two sizes separately")
    parser.add_argument("--suite", choices=("native", "plain", "plain-stages", "proxy"), action="append",
                        help="repeat to select a subset; defaults to all three")
    parser.add_argument("--require-http11-alpn", action="store_true",
                        help="offer and require negotiated http/1.1 on native TLS workload sockets")
    parser.add_argument("--guard-4k", action="store_true", help="add one direct c1 pair, 10,000 GETs per arm")
    parser.add_argument("--guard-rps", type=bounded_int(10, 1000), default=100)
    parser.add_argument("--netns-accounting", action="store_true",
                        help="require exact TCP open counts; use only in a private loopback-only namespace")
    args = parser.parse_args()
    args.baseline = args.baseline.resolve()
    args.experimental = args.experimental.resolve()
    args.caddy = args.caddy.resolve()
    args.cert = (args.cert_dir / "tls_a.crt").resolve()
    args.key = (args.cert_dir / "tls_a.key").resolve()
    cases = list(dict.fromkeys(args.suite or ("native", "plain", "proxy")))
    if args.require_http11_alpn and "native" not in cases:
        parser.error("--require-http11-alpn requires the native TLS suite")
    if args.guard_4k:
        cases.append("guard-4k")
    if args.port == args.proxy_port or args.seconds * args.rps * args.object_mib > 100_000:
        parser.error("ports must differ and primary arms are capped at 100,000 MiB")
    # ssl.create_default_context otherwise honors a caller's SSLKEYLOGFILE.
    os.environ.pop("SSLKEYLOGFILE", None)
    base_sha = binary_hash(args.baseline)
    fast_sha = binary_hash(args.experimental)
    probe.require(base_sha != fast_sha, "baseline and experimental binaries are identical")
    proxy_sha = binary_hash(args.caddy) if "proxy" in cases else None
    kernel = os.uname().release
    matching = True
    with args.output.open("x", encoding="utf-8") as output:
        for case in cases:
            guard = case == "guard-4k"
            size, rate, pairs = ((4096, args.guard_rps, 1) if guard else
                                 (args.object_mib * probe.MIB, args.rps, args.pairs))
            slots = 10_000 if guard else args.seconds * rate
            payload = random.Random(SEED).randbytes(size)
            digest = hashlib.sha256(payload).digest()
            for pair in range(1, pairs + 1):
                arms = SUITES[case] if pair % 2 else tuple(reversed(SUITES[case]))
                for order, (name, path) in enumerate(arms, start=1):
                    record = {
                        "schema_version": 1, "case": case, "pair": pair, "order": order, "arm": name,
                        "binary_sha256": base_sha if path == BARE else fast_sha,
                        "caddy_sha256": proxy_sha if case == "proxy" else None, "kernel": kernel,
                        "client_target_connections": 1, "warmup_gets": WARMUP,
                        "netns_accounting": args.netns_accounting, "offered_rps": rate,
                        "scheduled_gets": slots, "object_bytes": size, "object_sha256": digest.hex(),
                        "verified_gets": 0, "verified_bytes": 0, "scored_request_errors": 0,
                        "started_unix_s": time.time(),
                        "load_before": os.getloadavg(), "status": "error",
                    }
                    try:
                        with tempfile.TemporaryDirectory(prefix="cairn-goal-reads-", dir=args.work_dir) as scratch:
                            run_arm(args, record, payload, digest, slots, rate, name, path, Path(scratch).resolve())
                        matching &= record["rate_valid"]
                        record["status"] = "ok" if record["rate_valid"] else "rate_unmatched"
                    except ERRORS as err:
                        record["error"] = str(err)
                        raise
                    finally:
                        record["load_after"] = os.getloadavg()
                        output.write(json.dumps(record, allow_nan=False) + "\n")
                        output.flush()
                        os.fsync(output.fileno())
    probe.require(matching, "one or more arms missed the fixed-rate gate; see the JSONL")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, probe.terminate)
    try:
        main()
    except ERRORS as err:
        print(f"FAIL: {err}", file=sys.stderr)
        sys.exit(1)
