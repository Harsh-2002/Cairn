#!/usr/bin/env python3
"""Manual fresh HTTPS connection benchmark for Slate (Linux x86-64 GNU).

Run in an isolated loopback-only network namespace and the intended constrained
cgroup, with trusted same-revision optimized binaries and an existing fixture cert.
The A/A control precedes A/B, B/A, A/B. Each scored connection sends one signed
4 KiB GET, so this measures a different workload from goal_reads.py's pooled GETs.
Timing ends at body receipt. Signing and digest verification are outside the
client latency samples; server process ticks cover the entire scored batch.
"""

import argparse
from collections import Counter
from contextlib import contextmanager
import hashlib
import http.client
import json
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

sys.dont_write_bytecode = True
from goal_compare import benchmark_lock
import goal_reads as reads
import sendfile_probe as probe


HOST = "127.0.0.1"
SIZE = 4096
ALPN = "http/1.1"
TLS_VERSION = "TLSv1.2"
ARMS = (("rustls", "rustls"), ("rustls", "ktls"), ("ktls", "rustls"), ("rustls", "ktls"))
STAGES = ("tcp_connect", "tls_handshake", "tcp_tls_handshake", "first_get", "total")
WALL_SECONDS = 150
SHUTDOWN_SECONDS = 4


class InvalidRun(RuntimeError):
    """Fixed, safe-to-report failure reason."""


def require(condition, code):
    if not condition:
        raise InvalidRun(code)


class SingleRequestConnection(http.client.HTTPConnection):
    def connect(self):
        # The socket and both handshake boundaries must be explicit.
        raise InvalidRun("implicit_reconnect")


def client_context(cert):
    context = probe.tls_client_context(cert, ssl.TLSVersion.TLSv1_2)
    context.options |= ssl.OP_NO_TICKET
    context.set_alpn_protocols([ALPN])
    return context


def verify_tls(sock, allow_no_alpn, row):
    version, cipher = sock.version(), sock.cipher()[0]
    require(version == TLS_VERSION and cipher in probe.TLS12_CHACHA, "unexpected_tls")
    require(not sock.session_reused, "resumed_tls_session")
    negotiated = sock.selected_alpn_protocol()
    require(negotiated in (None, ALPN), "unexpected_alpn")
    observed = {"version": version, "cipher": cipher, "alpn": negotiated}
    require(row.setdefault("tls", observed) == observed, "inconsistent_tls")
    require(negotiated == ALPN or allow_no_alpn, "http11_alpn_not_negotiated")


def fresh_get(node, context, digest, allow_no_alpn, row):
    conn = SingleRequestConnection(HOST, node.port)
    path = f"{node.bucket_path}/fixture"
    headers, _ = probe.signed_headers(conn, node.secret, "GET", path, digest=probe.EMPTY_DIGEST)
    headers["connection"] = "close"
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as tcp:
        tcp.settimeout(2)
        tcp.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        start = time.perf_counter_ns()
        tcp.connect((HOST, node.port))
        connected = time.perf_counter_ns()
        with context.wrap_socket(tcp, server_hostname=probe.TEST_TLS_NAME,
                                 do_handshake_on_connect=False) as tls:
            tls.do_handshake()
            handshaken = time.perf_counter_ns()
            verify_tls(tls, allow_no_alpn, row)
            row["fresh_connections"] += 1
            conn.sock = tls
            get_started = time.perf_counter_ns()
            conn.request("GET", path, headers=headers)
            with conn.getresponse() as response:
                require(response.version == 11 and response.status == 200, "unexpected_get_response")
                require(response.getheader("content-length") == str(SIZE)
                        and response.getheader("content-range") is None
                        and response.getheader("transfer-encoding") is None
                        and response.will_close, "unexpected_get_framing")
                body = response.read(SIZE)
                finished = time.perf_counter_ns()
    require(len(body) == SIZE and hashlib.sha256(body).digest() == digest, "get_body_mismatch")
    row["verified_gets"] += 1
    row["verified_bytes"] += len(body)
    return (connected - start, handshaken - connected, handshaken - start,
            finished - get_started, finished - start)


@contextmanager
def running_node(args, binary, directory, lock_fd):
    reads.check_port(args.port)
    env = reads.child_env(directory)
    secret = secrets.token_hex(32)
    env.update(
        CAIRN_API_ADDR=f"{HOST}:{args.port}",
        CAIRN_CONSOLE_ADDR="off",
        CAIRN_DATA_DIR=str(directory / "data"),
        CAIRN_DB_PATH=str(directory / "data" / "cairn.db"),
        CAIRN_META_SYNCHRONOUS="full",
        CAIRN_MASTER_KEY="a" + secrets.token_hex(32)[1:],
        CAIRN_ROOT_ACCESS_KEY=probe.ACCESS,
        CAIRN_ROOT_SECRET_KEY=secret,
        CAIRN_UPDATE_CHECK_ENABLED="false",
        CAIRN_FASTIO_MIN_BYTES=str(probe.READ_FLOOR),
        CAIRN_RUNTIME_WORKER_THREADS="2",
        CAIRN_TLS_CERT_PATH=str(args.cert),
        CAIRN_TLS_KEY_PATH=str(args.key),
    )
    # TLS 1.3 probes cannot add kTLS successes. Their fallback events are accounted for below.
    infra = probe.tls_client_context(args.cert, ssl.TLSVersion.TLSv1_3)
    child = dict(cwd=directory, env=env, pass_fds=(lock_fd,), stdin=subprocess.DEVNULL,
                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run([binary, "bootstrap"], **child, timeout=15, check=True)
    process = subprocess.Popen([binary, "serve"], **child)
    try:
        node = probe.Node(args.port, process, secret, "goal-handshakes", infra)
        reads.wait_ready(process, lambda: node.infra("/readyz")[0] == 200, "Cairn")
        yield node
        require(process.poll() is None, "server_exited")
    finally:
        try:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=SHUTDOWN_SECONDS)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
    require(process.returncode == 0, "server_shutdown_failed")


def verify_counters(delta, count, candidate, scrapes, row):
    def result(metric, value):
        return delta.get((metric, (("result", value),)), 0)

    requests = probe.s3_delta(delta)
    row.update(
        server_gets=requests[("GET", 200)],
        other_s3_requests=sum(requests.values()) - requests[("GET", 200)],
        ktls_offloads=result(probe.KTLS, "ok"),
        ktls_fallbacks=result(probe.KTLS, "fallback"),
        ktls_errors=result(probe.KTLS, "error"),
        tls13_metrics_scrapes=scrapes,
        fast_stream_gets=result(probe.STREAMS, "ok"),
        fast_stream_errors=result(probe.STREAMS, "error"),
        fast_stream_shutdowns=result(probe.STREAMS, "shutdown"),
        sendfile_events=sum(value for (metric, _), value in delta.items() if metric == probe.SENDS),
        fast_get_fallbacks=sum(value for (metric, _), value in delta.items() if metric == probe.FALLBACK),
        ceded_closes=delta.get((probe.CEDED, ()), 0),
    )
    require(requests == Counter({("GET", 200): count}), "s3_request_count_mismatch")
    require(row["ktls_errors"] == row["fast_stream_errors"] == row["fast_stream_shutdowns"] == 0,
            "tls_or_transfer_error")
    require(row["ktls_offloads"] == (count if candidate else 0), "ktls_offload_count_mismatch")
    # Each verified TLS 1.3 metrics connection on the kTLS-enabled listener
    # increments fallback before it can serve /metrics. Any additional fallback
    # came from outside those scrapes and invalidates the measured batch.
    require(row["ktls_fallbacks"] == (scrapes if candidate else 0), "unexpected_ktls_fallback")
    require(row["fast_stream_gets"] == (count if candidate else 0), "fast_stream_count_mismatch")
    require(row["sendfile_events"] == row["fast_get_fallbacks"] == row["ceded_closes"] == 0,
            "unexpected_get_path")


def run_batch(node, context, digest, count, candidate, allow_no_alpn, row, *, scored):
    row.update(expected_gets=count, fresh_connections=0, verified_gets=0, verified_bytes=0)
    before = node.measure()
    opens = reads.tcp_active_opens()
    ticks = probe.process_ticks(node.process.pid)
    start = time.monotonic()
    samples = [fresh_get(node, context, digest, allow_no_alpn, row) for _ in range(count)]
    elapsed = time.monotonic() - start
    ticks = probe.process_ticks(node.process.pid) - ticks
    row["netns_tcp_active_opens"] = reads.tcp_active_opens() - opens
    require(row["fresh_connections"] == row["verified_gets"] == row["netns_tcp_active_opens"] == count
            and row["verified_bytes"] == count * SIZE, "client_count_mismatch")

    # The last body can arrive just before the server records its completion.
    expected = Counter({("GET", 200): count})
    deadline = time.monotonic() + 3
    scrapes = 0
    while True:
        scrapes += 1
        delta = probe.counter_delta(before, node.measure())
        observed = probe.s3_delta(delta)
        if observed == expected or observed - expected or time.monotonic() >= deadline:
            verify_counters(delta, count, candidate, scrapes, row)
            break
        time.sleep(0.01)

    if scored:
        require(ticks >= 0, "invalid_cpu_ticks")
        # Process ticks are quantized and do not account for all kernel networking work.
        row.update(
            elapsed_s=elapsed, server_cpu_ticks=ticks, cpu_ticks_hz=os.sysconf("SC_CLK_TCK"),
            cpu_resolution_ok=ticks >= 20,
            latency_ms={
                stage: {key: sample["ms"] for key, sample in reads.latency_percentiles(values, True).items()
                        if sample["valid"]}
                for stage, values in zip(STAGES, zip(*samples), strict=True)
            },
        )


def run_arm(args, binary, candidate, digest, payload, row, lock_fd):
    row["stage"] = "setup"
    context = client_context(args.cert)
    with tempfile.TemporaryDirectory(prefix="goal-handshakes-", dir=args.work_dir) as directory:
        with running_node(args, binary, Path(directory), lock_fd) as node:
            with probe.PooledConnection(args.port, node.tls_context) as setup:
                node.request(setup, "PUT", "", 200)
                node.request(setup, "PUT", "fixture", 200, body=payload)
            row["stage"] = "warmup"
            run_batch(node, context, digest, reads.WARMUP, candidate, args.allow_no_alpn,
                      row.setdefault("warmup", {}), scored=False)
            row["stage"] = "measurement"
            row["cgroup_before"] = reads.cgroup_sample()
            row["load_average_before"] = os.getloadavg()
            run_batch(node, context, digest, args.requests, candidate, args.allow_no_alpn,
                      row.setdefault("scored", {}), scored=True)
            row["cgroup_after"] = reads.cgroup_sample()
            row["load_average_after"] = os.getloadavg()
            if row["cgroup_before"] and row["cgroup_after"]:
                before = row["cgroup_before"]["memory_events"]
                after = row["cgroup_after"]["memory_events"]
                require(before["oom"] == after["oom"], "cgroup_oom")
            require(row["scored"]["tls"] == row["warmup"]["tls"], "inconsistent_tls")
            row["stage"] = "shutdown"


def failure_code(error):
    return str(error) if isinstance(error, InvalidRun) else type(error).__name__


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--baseline", required=True, type=Path, help="optimized build without fast-io")
    parser.add_argument("--experimental", required=True, type=Path, help="optimized build with fast-io")
    parser.add_argument("--cert-dir", type=Path, default=reads.ROOT / "crates/cairn-server/testdata",
                        help="directory with existing tls_a.crt and tls_a.key for cairn-test-a")
    parser.add_argument("--work-dir", required=True, type=Path, help="existing scratch parent")
    parser.add_argument("--output", required=True, type=Path, help="new per-arm JSONL file")
    parser.add_argument("--port", type=reads.bounded_int(1024, 65535), default=31496)
    parser.add_argument("--requests", type=reads.bounded_int(30, 10_000), default=100,
                        help="scored GETs per arm (default 100; p99 requires 10,000)")
    parser.add_argument("--allow-no-alpn", action="store_true",
                        help="diagnostic only: accept absent ALPN with verified HTTP/1.1 responses")
    args = parser.parse_args()
    require(sys.platform == "linux" and os.uname().machine == "x86_64", "requires_linux_x86_64")
    binaries = {"rustls": args.baseline.resolve(), "ktls": args.experimental.resolve()}
    args.work_dir = args.work_dir.resolve()
    args.cert = (args.cert_dir / "tls_a.crt").resolve()
    args.key = (args.cert_dir / "tls_a.key").resolve()
    os.environ.pop("SSLKEYLOGFILE", None)

    payload = random.Random(reads.SEED).randbytes(SIZE)
    digest = hashlib.sha256(payload).digest()
    with benchmark_lock() as lock_fd:
        hashes = {arm: reads.binary_hash(path) for arm, path in binaries.items()}
        require(hashes["rustls"] != hashes["ktls"], "identical_binaries")
        require(args.cert.is_file() and args.key.is_file(), "missing_tls_fixture")
        cert_hash = hashlib.sha256(args.cert.read_bytes()).hexdigest()
        campaign_tls = None
        with args.output.open("x", encoding="utf-8") as journal:
            for pair, arms in enumerate(ARMS):
                for order, arm in enumerate(arms, 1):
                    row = {
                        "schema_version": 1, "case": "fresh_https_4k", "pair": pair, "order": order,
                        "arm": arm, "binary_sha256": hashes[arm], "cert_file_sha256": cert_hash,
                        "object_bytes": SIZE, "object_sha256": digest.hex(), "kernel": os.uname().release,
                        "alpn_offered": ALPN, "diagnostic_allow_no_alpn": args.allow_no_alpn,
                        "scored_get_target": args.requests, "sendfile_min_bytes": probe.READ_FLOOR,
                    }
                    try:
                        run_arm(args, binaries[arm], arm == "ktls", digest, payload, row, lock_fd)
                        row["stage"] = "cross_arm_validation"
                        arm_tls = row["scored"]["tls"]
                        if campaign_tls is None:
                            campaign_tls = arm_tls
                        require(arm_tls == campaign_tls, "tls_differs_across_arms")
                    except reads.ERRORS as error:
                        row.update(status="failed", failure=failure_code(error))
                        raise
                    else:
                        row.update(status="ok" if arm_tls["alpn"] == ALPN else "diagnostic",
                                   stage="complete")
                    finally:
                        print(json.dumps(row, allow_nan=False), file=journal, flush=True)
                        os.fsync(journal.fileno())
    print("Wrote eight verified fresh HTTPS arms" + (" (ALPN diagnostic)" if args.allow_no_alpn else ""))


def expire(_signum, _frame):
    raise InvalidRun("wall_time_budget_exhausted")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, probe.terminate)
    signal.signal(signal.SIGALRM, expire)
    # Reserve time for the owned server to shut down and the final row to flush.
    signal.setitimer(signal.ITIMER_REAL, WALL_SECONDS - SHUTDOWN_SECONDS - 1)
    try:
        main()
    except reads.ERRORS as error:
        sys.exit(f"FAIL: {failure_code(error)}")
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
