"""Exercise operator logs and the actual Prometheus endpoint on a disposable node."""

import argparse
from contextlib import closing, contextmanager
import http.client
import json
import os
from pathlib import Path
import re
import socket
import sqlite3
import secrets
import subprocess
import tempfile
import time
from types import SimpleNamespace
import xml.etree.ElementTree as ET

from delete_single_key import ACCESS, signed_headers, signed_request


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def connection(port):
    return closing(http.client.HTTPConnection("127.0.0.1", port, timeout=10))


@contextmanager
def running_node(binary, port, bucket, log_format):
    with tempfile.TemporaryDirectory(prefix="cairn-logs-") as folder:
        data = Path(folder).resolve() / "data"
        secret = secrets.token_hex(32)
        node = SimpleNamespace(port=port, secret=secret, fixture_data=data, bucket_path="/" + bucket)
        env = dict(PATH=os.defpath, HOME=folder, TMPDIR=folder, CAIRN_API_ADDR=f"127.0.0.1:{port}",
                   CAIRN_CONSOLE_ADDR="off", CAIRN_DATA_DIR=str(data), CAIRN_DB_PATH=str(data / "cairn.db"),
                   CAIRN_MASTER_KEY=secrets.token_hex(32), CAIRN_ROOT_ACCESS_KEY=ACCESS,
                   CAIRN_ROOT_SECRET_KEY=secret, CAIRN_UPDATE_CHECK_ENABLED="false",
                   CAIRN_REQUEST_METRICS_ENABLED=str(log_format == "json").lower(),
                   CAIRN_CONCURRENCY_LIMIT="1", CAIRN_REQUEST_TIMEOUT_SECS="3", CAIRN_LOG_FORMAT=log_format)
        subprocess.run([binary, "bootstrap"], env=env, check=True, timeout=30,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        with (data.parent / "server.log").open("w") as log, subprocess.Popen(
                [binary, "serve"], env=env, stdout=log, stderr=subprocess.STDOUT) as server:
            try:
                deadline = time.monotonic() + 20
                while server.poll() is None and time.monotonic() < deadline:
                    try:
                        with connection(port) as client:
                            client.request("GET", "/readyz")
                            if client.getresponse().status == 200:
                                break
                    except OSError:
                        pass
                    time.sleep(0.05)
                else:
                    raise RuntimeError("fixture did not become ready")
                yield node
            finally:
                server.terminate()
                try:
                    server.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    server.kill()
                    raise
        require(server.returncode == 0, "fixture shutdown failed")
        if log_format == "json":
            check_history(node)


def series(text, name, labels):
    values = []
    for line in text.splitlines():
        if not line.startswith(name + "{"):
            continue
        tags, value = line.rsplit(" ", 1)
        if dict(re.findall(r'(\w+)="([^"]*)"', tags)) == labels:
            values.append(int(value))
    require(len(values) == 1, f"expected a unique {name} series for {labels}")
    return values[0]


def check_rejections(node):
    # A 100 Continue proves the first PUT owns the only handler permit.
    path = node.bucket_path + "/pending"
    with connection(node.port) as upload, connection(node.port) as other:
        headers, _ = signed_headers(upload, node.secret, "PUT", path, body=b"x")
        upload.putrequest("PUT", path, skip_host=True)
        for name, value in headers.items():
            upload.putheader(name, value)
        upload.putheader("Expect", "100-continue")
        upload.putheader("Content-Length", "1")
        upload.endheaders()
        with upload.sock.makefile("rb", buffering=0) as incoming:
            require(incoming.readline(256).startswith(b"HTTP/1.1 100 "), "PUT did not enter the handler")
            require(incoming.readline(256) == b"\r\n", "unexpected interim response")
        other.request("GET", path)
        with other.getresponse() as response:
            rejected = response.getheader("x-amz-request-id")
            require(response.status == 503 and rejected, "missing overload response or request ID")
            response.read()
        with upload.getresponse() as response:
            timed_out = response.getheader("x-amz-request-id")
            require(response.status == 503 and timed_out and timed_out != rejected,
                    "missing timeout response or request ID")
            response.read()
    with connection(node.port) as client:
        client.request("GET", "/metrics")
        with client.getresponse() as response:
            require(response.status == 200, "metrics unavailable after overload")
            scrape = response.read()
    for method, identifier, outcome in (("GET", rejected, "request_budget_exhausted"),
                                        ("PUT", timed_out, "handler_timed_out")):
        require(series(scrape.decode(), "cairn_requests_total",
                       {"method": method, "route": "s3", "status": "503"}) == 1,
                "missing or duplicated failure count")
        logs = (node.fixture_data.parent / "server.log").read_text()
        require(any(identifier in line and outcome in line and "503" in line for line in logs.splitlines()),
                "cannot distinguish rejected and timed-out requests")


def exercise_history(node, bucket, key):
    """Exercise query-based classification and both outcomes of DeleteBucket."""
    empty = bucket + "-empty"
    with connection(node.port) as client:
        def call(method, path, expected, query=()):
            status, body = signed_request(client, node.secret, method, path, query)
            require(status == expected, f"unexpected history fixture status: {status}")
            return body

        path = f"/{bucket}/{key}"
        upload = ET.fromstring(call("POST", path, 200, [("uploads", "")])).findtext("{*}UploadId")
        require(upload, "missing upload ID")
        call("DELETE", path, 204, [("uploadId", upload)])
        call("DELETE", f"/{bucket}", 409)
        call("PUT", f"/{empty}", 200)
        call("DELETE", f"/{empty}", 204)


def check_history(node):
    """Read the final Writer flush before the disposable store is removed."""
    bucket = node.bucket_path.removeprefix("/")
    uri = (node.fixture_data / "cairn.db").as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
        rows = {(op, name, status): count for op, name, status, count in db.execute(
            "SELECT operation, bucket_name, status_class, SUM(count) FROM request_metrics "
            "GROUP BY operation, bucket_name, status_class"
        )}
    for op, status in (("GetObject", "2xx"), ("GetObject", "4xx"), ("CreateMultipartUpload", "2xx"),
                       ("AbortMultipartUpload", "2xx"), ("DeleteBucket", "4xx")):
        require(rows.get((op, bucket, status)) == 1, f"lost or duplicated history for {op} {status}")
    require(rows.get(("DeleteBucket", "", "2xx")) == 1 and all(name != bucket + "-empty" for _, name, _ in rows),
            "successful deletion recreated per-bucket history")
    require(("GetObject", bucket, "5xx") not in rows and rows.get(("PutObject", bucket, "5xx")) == 1,
            "early rejection and admitted timeout history were not distinguished")


def check(log_format, binary):
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    bucket, key = "private-fixture-bucket", "sensitive-key-canary"
    payload = b"fixture" * 1024
    history = log_format == "json"
    with running_node(binary, port, bucket, log_format) as node:
        with connection(port) as setup:
            require(signed_request(setup, node.secret, "PUT", f"/{bucket}")[0] == 200, "bucket setup failed")
            require(signed_request(setup, node.secret, "PUT", f"/{bucket}/{key}", body=payload)[0] == 200,
                    "payload setup failed")
        ids = {}
        for target, expected in ((key, 200), ("missing-key-canary", 404)):
            with connection(port) as client:
                path = f"/{bucket}/{target}"
                headers, query = signed_headers(client, node.secret, "GET", path, [("probe", "private-query-canary")])
                client.request("GET", f"{path}?{query}", headers=headers)
                with client.getresponse() as response:
                    require(response.status == expected, f"expected HTTP {expected}, got {response.status}")
                    request_id = response.getheader("x-amz-request-id")
                    require(request_id and request_id not in ids, "missing or reused response request ID")
                    ids[request_id] = expected
                    data = response.read()
                    if expected == 200:
                        require(data == payload, "wrong object body")
        with connection(port) as client:
            client.request("GET", "/metrics")
            with client.getresponse() as scrape:
                require(scrape.status == 200 and scrape.getheader("content-type", "").startswith("text/plain"),
                        "missing Prometheus response")
                metrics = scrape.read().decode()
        for status in ("200", "404"):
            require(series(metrics, "cairn_requests_total", {"method": "GET", "route": "s3", "status": status}) == 1,
                    "missing or duplicated GET")
        require(series(metrics, "cairn_request_duration_seconds_count", {"method": "GET", "route": "s3"}) == 2,
                "duration sample count differs from request count")
        failures = [line for line in metrics.splitlines() if line.startswith("cairn_request_metrics_flush_failures_total ")]
        require(failures == (["cairn_request_metrics_flush_failures_total 0"] if history else []),
                "request-history health counter does not match the enabled subsystem")
        described = {line.split()[2] for line in metrics.splitlines() if line.startswith("# HELP cairn_")}
        emitted = {line.split()[2] for line in metrics.splitlines() if line.startswith("# TYPE cairn_")}
        require(emitted and emitted <= described, "Cairn emitted a metric without HELP text")
        require(series(metrics, "cairn_response_body_completed_total",
                       {"method": "GET", "route": "s3", "outcome": "complete"}) == 2,
                "GET bodies incorrectly marked dropped")
        require(series(metrics, "cairn_response_body_bytes_total",
                       {"method": "GET", "route": "s3"}) == len(payload) + len(data),
                "GET body bytes disagree with the client")
        if log_format == "json":
            check_rejections(node)
            exercise_history(node, bucket, key)
        logs = (node.fixture_data.parent / "server.log").read_text()
        require("Probe succeeded" not in logs, "successful probes should not emit routine info logs")
        for marker in (bucket, key, "missing-key-canary", "private-query-canary", node.secret, "AWS4-HMAC-SHA256"):
            require(marker not in logs and marker not in metrics, "private request data in diagnostics")
        if log_format == "json":
            for line in logs.splitlines():
                require(isinstance(json.loads(line), dict), "invalid structured log entry")
        else:
            require("\x1b[" not in logs, "redirected text logs contain terminal escape sequences")
        for request_id, status in ids.items():
            require(any(request_id in line and str(status) in line and "GET" in line and "s3" in line
                        for line in logs.splitlines()), "cannot correlate GET response with operator log")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, required=True)
    args = parser.parse_args()
    for fmt in ("text", "json"):
        check(fmt, args.bin.resolve())
        print(f"PASS: {fmt} request correlation, private fields, request and transfer metrics")
