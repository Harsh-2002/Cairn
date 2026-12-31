"""Plaintext sendfile benchmark and deterministic HTTP/1.1 regression driver."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import http.client
import os
from pathlib import Path
import random
import re
import secrets
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import xml.etree.ElementTree as ET

from delete_single_key import ACCESS, signed_headers, signed_request_with_headers


MIB = 1024**2
GIB = 1024**3
READ_FLOOR = 256 * 1024
REQUESTS = "cairn_requests_total"
SENDS = "cairn_sendfile_get_total"
STREAMS = "cairn_fastio_stream_get_total"
FALLBACK = "cairn_sendfile_fallback_total"
CEDED = "cairn_sendfile_ceded_close_total"
KTLS = "cairn_ktls_offload_total"
METRICS = {REQUESTS, SENDS, STREAMS, FALLBACK, CEDED, KTLS}
EMPTY_DIGEST = hashlib.sha256(b"").hexdigest()
TEST_TLS_NAME = "cairn-test-a"
TLS12_CHACHA = ("ECDHE-RSA-CHACHA20-POLY1305", "ECDHE-ECDSA-CHACHA20-POLY1305")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def parse_counters(text):
    """Parse the counter families used here; these labels have no escaped values."""
    counters = {}
    schemas = {REQUESTS: {"method", "status", "route"}, SENDS: {"result", "transport"},
               STREAMS: {"result"}, FALLBACK: {"reason"}, CEDED: set(), KTLS: {"result"}}
    for line in text.splitlines():
        name = re.match(r"[a-zA-Z_][a-zA-Z_0-9]*", line)
        if name is None or name[0] not in METRICS:
            continue
        sample = re.fullmatch(r'(\w+)(?:\{([^{}]+)\})?\s+([0-9]+)', line)
        require(sample is not None, f"malformed metrics sample: {line!r}")
        metric, raw_labels, value = sample.groups()
        labels = {}
        for field in raw_labels.split(",") if raw_labels else ():
            pair = re.fullmatch(r'(\w+)="([a-zA-Z0-9_./-]+)"', field)
            require(pair is not None and pair[1] not in labels, f"invalid metrics labels: {line!r}")
            labels[pair[1]] = pair[2]
        require(labels.keys() == schemas[metric], f"unexpected metrics labels: {line!r}")
        if metric == SENDS:
            require(labels["transport"] in {"plain", "ktls"} and labels["result"] in {"ok", "error", "shutdown"},
                    f"unexpected sendfile series: {line!r}")
        if metric == STREAMS:
            require(labels["result"] in {"ok", "error", "shutdown"}, f"unexpected fast-I/O stream series: {line!r}")
        if metric == KTLS:
            require(labels["result"] in {"ok", "fallback", "error"}, f"unexpected kTLS series: {line!r}")
        key = (metric, tuple(sorted(labels.items())))
        require(key not in counters, f"duplicate metrics sample: {line!r}")
        counters[key] = int(value)
    require(any(metric == REQUESTS for metric, _ in counters), "missing Cairn request counters")
    return counters


def counter_delta(before, after):
    for key, value in before.items():
        require(key in after and after[key] >= value, f"counter disappeared or decreased: {key}")
    return {key: value - before.get(key, 0) for key, value in after.items()}


def s3_delta(delta):
    requests = Counter()
    for (metric, tags), value in delta.items():
        labels = dict(tags)
        if metric == REQUESTS and labels["route"] == "s3" and value:
            requests[(labels["method"], int(labels["status"]))] += value
    return requests


def sendfile_delta(delta, eligible_count, exact=None, *, transport="plain"):
    results = {}
    for (metric, tags), value in delta.items():
        if metric == SENDS and value:
            labels = dict(tags)
            require(labels["transport"] == transport, f"unexpected sendfile transport: {labels}")
            results[labels["result"]] = value
    ok = results.get("ok", 0)
    errors = results.get("error", 0)
    shutdown = results.get("shutdown", 0)
    require(errors == shutdown == 0,
            f"sendfile attempts={ok + errors + shutdown}: ok={ok} error={errors} shutdown={shutdown}")
    require(delta.get((STREAMS, (("result", "error"),)), 0) == 0, "fast-I/O streaming reported an error")
    require(delta.get((STREAMS, (("result", "shutdown"),)), 0) == 0, "fast-I/O streaming interrupted by shutdown")
    require(ok <= eligible_count, f"sendfile reported {ok} successes for {eligible_count} eligible GETs")
    require(exact is None or ok == exact, f"expected {exact} successful sendfile GETs, got {ok}")
    return ok


class PooledConnection(http.client.HTTPConnection):
    def __init__(self, port, tls_context=None):
        super().__init__("127.0.0.1", port, timeout=10)
        self.tls_context = tls_context
        self.opened = 0
        self.response_closes = 0

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def connect(self):
        super().connect()
        if self.tls_context is not None:
            try:
                # The fixture cert names cairn-test-a; the TCP dial and S3 Host stay on loopback.
                self.sock = self.tls_context.wrap_socket(self.sock, server_hostname=TEST_TLS_NAME)
            except OSError:
                self.close()
                raise
        self.opened += 1

    def getresponse(self):
        response = super().getresponse()
        self.response_closes += int(response.will_close)
        return response


def verify_get(response, size, digest, content_range):
    require(response.getheader("content-length") == str(size), "wrong GET Content-Length")
    require(response.getheader("content-range") == content_range, "wrong GET Content-Range")
    received = 0
    payload = hashlib.sha256()
    while chunk := response.read(MIB):
        received += len(chunk)
        payload.update(chunk)
    require(received == size, f"incomplete GET: received {received} of {size} bytes")
    require(payload.digest() == digest, "GET body differs from fixture")
    return received


class Node:
    def __init__(self, port, process, secret, bucket, tls_context=None):
        self.port = port
        self.process = process
        self.secret = secret
        self.bucket_path = f"/{bucket}"
        self.tls_context = tls_context

    def infra(self, target):
        # Always probe through TLS 1.3 on an HTTPS node; scrapes must not cause a kTLS success.
        with PooledConnection(self.port, self.tls_context) as conn:
            conn.request("GET", target)
            with conn.getresponse() as response:
                body = response.read(4 * MIB + 1)
                require(len(body) <= 4 * MIB, f"{target} response is unexpectedly large")
                return response.status, body

    def measure(self):
        status, body = self.infra("/metrics")
        require(status == 200, f"metrics scrape returned HTTP {status}")
        require(self.process.poll() is None, "Cairn exited during measurement")
        return parse_counters(body.decode("utf-8"))

    def reconcile(self, before, expected):
        # The client can read the last byte before the fast loop records the completed request.
        # Poll the independent S3 request counts, then scrape once more for completed-send counts.
        deadline = time.monotonic() + 3
        while True:
            observed = s3_delta(counter_delta(before, self.measure()))
            if observed == expected:
                break
            require(not (observed - expected) and time.monotonic() < deadline,
                    f"S3 request counters did not reconcile: expected {expected}, got {observed}")
            time.sleep(0.01)
        delta = counter_delta(before, self.measure())
        require(s3_delta(delta) == expected, "unexpected S3 requests after client completion")
        return delta

    def request(self, conn, method, key, status, *, body=b"", digest=None, size=None,
                byte_range=None, close=False):
        path = f"{self.bucket_path}/{key}" if key else self.bucket_path
        headers, _ = signed_headers(
            conn, self.secret, method, path, body=body, digest=EMPTY_DIGEST if not body else None)
        content_range = None
        if byte_range is not None:
            first, last, total = byte_range
            headers["range"] = f"bytes={first}-{last}"
            content_range = f"bytes {first}-{last}/{total}"
        if close:
            headers["connection"] = "close"
        # http.client adds Content-Length: 0 for b"", which makes a GET ineligible for sendfile.
        conn.request(method, path, body=body if method == "PUT" else None, headers=headers)
        with conn.getresponse() as response:
            require(response.version == 11, f"{method} {key}: expected HTTP/1.1")
            require(response.status == status, f"{method} {key}: expected {status}, got {response.status}")
            if close:
                require(response.getheader("connection", "").lower() == "close" and response.will_close,
                        f"{method} {key}: server did not honor explicit Connection: close")
            if method == "GET":
                return verify_get(response, size, digest, content_range)
            if method == "HEAD":
                require(response.getheader("content-length") == str(size), "wrong HEAD Content-Length")
            require(response.read(1) == b"", f"{method} {key}: unexpected response body")
        return 0


@contextmanager
def running_node(binary, port, bucket, floor, *, tls_cert=None, tls_key=None, tls_context=None,
                 read_slots=None, prepare=None, log_format=None, concurrency=None, request_metrics=True,
                 after_stop=None):
    require(os.access(binary, os.X_OK) and binary.is_file(), f"binary not executable: {binary}")
    with socket.socket() as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        probe.bind(("127.0.0.1", port))
    with tempfile.TemporaryDirectory(prefix="cairn-sendfile-") as directory:
        data = Path(directory) / "data"
        secret = secrets.token_hex(32)
        env = {key: value for key, value in os.environ.items()
               if not key.startswith("CAIRN_") and key not in {"FAILPOINTS", "LD_PRELOAD"}}
        env.update(CAIRN_API_ADDR=f"127.0.0.1:{port}", CAIRN_CONSOLE_ADDR="off",
                   CAIRN_DATA_DIR=str(data), CAIRN_DB_PATH=str(data / "cairn.db"),
                   CAIRN_MASTER_KEY=secrets.token_hex(32), CAIRN_ROOT_ACCESS_KEY=ACCESS,
                   CAIRN_ROOT_SECRET_KEY=secret, CAIRN_ENCRYPT_AT_REST="false",
                   CAIRN_UPDATE_CHECK_ENABLED="false", CAIRN_FASTIO_MIN_BYTES=str(floor))
        if log_format is not None:
            env.update(CAIRN_LOG_FORMAT=log_format, CAIRN_LOG_LEVEL="info")
        if concurrency is not None:
            env.update(CAIRN_CONCURRENCY_LIMIT=str(concurrency), CAIRN_REQUEST_TIMEOUT_SECS="3")
        if not request_metrics:
            env["CAIRN_REQUEST_METRICS_ENABLED"] = "false"
        if tls_cert is not None:
            env.update(CAIRN_TLS_CERT_PATH=str(tls_cert), CAIRN_TLS_KEY_PATH=str(tls_key))
        # Bootstrap stdout contains credentials. Do not place it in the report or failure output.
        subprocess.run([binary, "bootstrap"], env=env, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, timeout=30, check=True)
        if prepare is not None:
            # Keep setup (including a large, signed PUT under emulation) outside
            # the short request deadline used to verify saturation.
            with serve_fixture(binary, port, bucket, tls_context, data, secret, env, directory) as node:
                prepare(node)
        if read_slots is not None:
            env.update(CAIRN_BLOB_IO_READ_POOL_SIZE=str(read_slots), CAIRN_REQUEST_TIMEOUT_SECS="2")
        with serve_fixture(binary, port, bucket, tls_context, data, secret, env, directory) as node:
            yield node
        if after_stop is not None:
            after_stop(node)


@contextmanager
def serve_fixture(binary, port, bucket, tls_context, data, secret, env, directory):
    with open(Path(directory) / "server.log", "w") as log:
        with subprocess.Popen([binary, "serve"], env=env, stdout=log,
                              stderr=subprocess.STDOUT) as process:
            try:
                node = Node(port, process, secret, bucket, tls_context)
                node.fixture_data = data
                deadline = time.monotonic() + 15
                while True:
                    require(process.poll() is None, f"Cairn exited before it became ready: {process.returncode}")
                    try:
                        if node.infra("/readyz")[0] == 200 and process.poll() is None:
                            break
                    except OSError:
                        pass
                    require(time.monotonic() < deadline, "Cairn never became ready")
                    time.sleep(0.05)
                yield node
                require(process.poll() is None, f"Cairn exited during the run: {process.returncode}")
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=20)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
                        raise RuntimeError("Cairn did not shut down within 20 seconds")
                if sys.exc_info()[0] is None:
                    require(process.returncode == 0, f"Cairn shut down with status {process.returncode}")


def keepalive(binary, port, count):
    size = MIB
    large = os.urandom(size)
    small = os.urandom(4096)
    large_hash = hashlib.sha256(large).digest()
    small_hash = hashlib.sha256(small).digest()
    range_size = MIB // 2
    range_hash = hashlib.sha256(large[1:1 + range_size]).digest()
    small_range_hash = hashlib.sha256(large[1:1 + len(small)]).digest()
    with running_node(binary, port, "keepalive", READ_FLOOR) as node:
        with PooledConnection(port) as conn:
            node.request(conn, "PUT", "", 200)
            node.request(conn, "PUT", "large", 200, body=large)
            node.request(conn, "PUT", "small", 200, body=small)
            require(conn.opened == 1 and conn.sock is not None, "PUT-only pool did not retain its socket")

        before = node.measure()
        with PooledConnection(port) as conn:
            for _ in range(count):
                node.request(conn, "GET", "large", 200, size=size, digest=large_hash)
            require(conn.opened == 1 and conn.sock is not None, "GET burst did not keep one socket open")
        delta = node.reconcile(before, Counter({("GET", 200): count}))
        sendfile_delta(delta, count, exact=count)
        print(f"  keep-alive: {count}/{count} byte-exact sendfile GETs on one TCP connection")

        start_together = threading.Barrier(2, timeout=5)

        def mixed(index):
            key = f"scratch-{index}"
            with PooledConnection(port) as conn:
                start_together.wait()
                if index:
                    node.request(conn, "GET", "large", 200, size=size, digest=large_hash)
                    node.request(conn, "PUT", key, 200, body=large)
                node.request(conn, "HEAD", "large", 200, size=size)
                for _ in range(2):
                    node.request(conn, "GET", "large", 200, size=size, digest=large_hash)
                node.request(conn, "GET", "large", 206, size=range_size, digest=range_hash,
                             byte_range=(1, range_size, size))
                # Read back an exact overwrite, then verify that later large GETs still work.
                node.request(conn, "PUT", key, 200, body=small)
                node.request(conn, "GET", key, 200, size=len(small), digest=small_hash)
                node.request(conn, "DELETE", key, 204)
                node.request(conn, "GET", "large", 200, size=size, digest=large_hash)
                require(conn.opened == 1 and conn.sock is not None,
                        "mixed pool did not retain its socket across method changes")

        before = node.measure()
        with ThreadPoolExecutor(max_workers=2) as workers:
            list(workers.map(mixed, range(2)))
        delta = node.reconcile(before, Counter({("GET", 200): 9, ("GET", 206): 2,
                                               ("HEAD", 200): 2, ("PUT", 200): 3, ("DELETE", 204): 2}))
        sent = sendfile_delta(delta, 9, exact=1)
        require(delta.get((FALLBACK, (("reason", "method"),)), 0) == 2,
                "expected one non-GET handoff per mixed connection")
        require(delta.get((CEDED, ()), 0) == 0, "mixed pool reported a forced close")
        print(f"  mixed pool: {sent}/9 eligible GETs used sendfile before handoff; two TCP connections")

        with PooledConnection(port) as conn:
            node.request(conn, "HEAD", "large", 200, size=size, close=True)
            require(conn.opened == 1 and conn.sock is None, "client-requested close did not end the socket")

        with PooledConnection(port) as conn:
            cases = (
                ("small", len(small), small_hash, None, 0),
                ("large", size, large_hash, None, 1),
                ("large", len(small), small_range_hash, (1, len(small), size), 0),
                ("large", size, large_hash, None, 1),
            )
            for key, length, digest, byte_range, eligible in cases:
                status = 206 if byte_range else 200
                before = node.measure()
                node.request(conn, "GET", key, status, size=length, digest=digest, byte_range=byte_range)
                delta = node.reconcile(before, Counter({("GET", status): 1}))
                sendfile_delta(delta, eligible, exact=eligible)
                require(delta.get((STREAMS, (("result", "ok"),)), 0) == 1 - eligible,
                        f"{key} ({status}, {length} bytes): unexpected fast-I/O stream outcome")
            require(conn.opened == 1 and conn.sock is not None, "small/range GETs broke keep-alive")
        print("PASS: small GET and short range streamed byte-exactly; both later GETs used sendfile on the same socket")
        verify_reader_isolation(node, port)


def verify_reader_isolation(node, port):
    """Pin a transfer to an opened inode, even when the current key changes underneath it."""
    original = os.urandom(8 * MIB)
    replacement = os.urandom(MIB)
    path = f"{node.bucket_path}/generation"
    with PooledConnection(port) as writer, PooledConnection(port) as reader:
        node.request(writer, "PUT", "generation", 200, body=original)
        reader.connect()
        reader.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 128 * 1024)
        headers, _ = signed_headers(reader, node.secret, "GET", path)
        before = node.measure()
        reader.request("GET", path, headers=headers)
        with reader.getresponse() as response:
            require(response.status == 200 and response.read(1) == original[:1], "initial GET failed")
            node.request(writer, "PUT", "generation", 200, body=replacement)
            require(node.infra("/readyz")[0] == 200, "slow read starved readiness")
            require(response.read(len(original)) == original[1:], "overwrite changed the opened payload")
        node.request(reader, "GET", "generation", 200, size=len(replacement),
                     digest=hashlib.sha256(replacement).digest())
        delta = node.reconcile(before, Counter({("GET", 200): 2, ("PUT", 200): 1}))
        sendfile_delta(delta, 2, exact=2)
        require(reader.opened == 1, "GET after overwrite lost its connection")

    # Select the second part of a real multipart object. A single PUT with
    # partNumber=1 is a whole-object 200, which would not exercise span offsets.
    multipart_path = f"{node.bucket_path}/multipart"
    first_part = original[:5 * MIB]
    with PooledConnection(port) as conn:
        status, _, result = signed_request_with_headers(
            conn, node.secret, "POST", multipart_path, (("uploads", ""),))
        require(status == 200, "create multipart failed")
        upload = ET.fromstring(result).findtext("{*}UploadId")
        require(upload, "missing upload ID")
        complete = ET.Element("CompleteMultipartUpload")
        for number, payload in enumerate((first_part, replacement), 1):
            status, part_headers, _ = signed_request_with_headers(
                conn, node.secret, "PUT", multipart_path,
                (("uploadId", upload), ("partNumber", str(number))), body=payload)
            require(status == 200 and "etag" in part_headers, "upload part failed")
            part = ET.SubElement(complete, "Part")
            ET.SubElement(part, "PartNumber").text = str(number)
            ET.SubElement(part, "ETag").text = part_headers["etag"]
        status, _, result = signed_request_with_headers(
            conn, node.secret, "POST", multipart_path, (("uploadId", upload),),
            body=ET.tostring(complete))
        require(status == 200 and ET.fromstring(result).findtext("{*}ETag"), "complete multipart failed")

    with PooledConnection(port) as conn:
        headers, query = signed_headers(conn, node.secret, "GET", multipart_path, (("partNumber", "2"),))
        before = node.measure()
        conn.request("GET", multipart_path + "?" + query, headers=headers)
        with conn.getresponse() as response:
            require(response.status == 206, "partNumber did not return partial content")
            total = len(first_part) + len(replacement)
            verify_get(response, len(replacement), hashlib.sha256(replacement).digest(),
                       f"bytes {len(first_part)}-{total-1}/{total}")
            etag = response.getheader("etag")
        require(etag, "missing ETag on part response")
        headers, _ = signed_headers(conn, node.secret, "GET", multipart_path)
        headers["if-none-match"] = etag
        conn.request("GET", multipart_path, headers=headers)
        with conn.getresponse() as response:
            require(response.status == 304 and not response.read(1), "conditional read sent a body")
        node.request(conn, "GET", "generation", 200, size=len(replacement),
                     digest=hashlib.sha256(replacement).digest())
        require(conn.opened == 1, "conditional GET handoff lost its connection")
        delta = node.reconcile(before, Counter({("GET", 206): 1, ("GET", 304): 1, ("GET", 200): 1}))
        sendfile_delta(delta, 2, exact=1)
    print("PASS: concurrent overwrite preserved the open generation; partNumber and conditional GET matched")

    if "HTTP2" not in subprocess.check_output(["curl", "--version"], text=True).split():
        print("SKIP: curl lacks HTTP/2; no HTTP/2 claim for this host")
        return
    with tempfile.TemporaryDirectory(prefix="cairn-h2-") as temp:
        output = Path(temp) / "download"
        headers, _ = signed_headers(node, node.secret, "GET", path)
        before = node.measure()
        result = subprocess.run(
            ["curl", "-q", "--silent", "--show-error", "--fail", "--noproxy", "*",
             "--http2-prior-knowledge", "--header", "@-", "--output", str(output),
             "--write-out", "%{http_version}:%{response_code}", f"http://127.0.0.1:{port}{path}"],
            input="".join(f"{key}: {value}\n" for key, value in headers.items()),
            capture_output=True, text=True, timeout=12, check=True,
        )
        require(result.stdout == "2:200" and output.read_bytes() == replacement, "HTTP/2 fallback failed")
        sendfile_delta(node.reconcile(before, Counter({("GET", 200): 1})), 0, exact=0)
    print("PASS: signed HTTP/2 GET stayed on the portable transport and returned exact bytes")


def tls_client_context(cert, version):
    context = ssl.create_default_context(cafile=str(cert))
    context.minimum_version = version
    context.maximum_version = version
    if version == ssl.TLSVersion.TLSv1_2:
        context.set_ciphers(":".join(TLS12_CHACHA))
    return context


def verify_tls_metrics(delta, *, tls12, require_ktls=False):
    offloads = delta.get((KTLS, (("result", "ok"),)), 0)
    require(delta.get((KTLS, (("result", "error"),)), 0) == 0, "TLS handshake or kTLS handoff failed")
    require(delta.get((CEDED, ()), 0) == 0, "TLS fallback unexpectedly forced a connection close")
    if not tls12:
        require(offloads == 0, f"TLS 1.3 unexpectedly reported {offloads} kTLS offloads")
        sendfile_delta(delta, 0, exact=0, transport="ktls")
        return False

    # Only one scored TLS 1.2 connection was made. The other connections (metrics/readiness)
    # negotiate TLS 1.3. An offload without both completed sends is a failure, not an unsupported host.
    require(offloads <= 1, f"expected at most one kTLS offload, got {offloads}")
    sendfile_delta(delta, 2, exact=2 if offloads else 0, transport="ktls")
    require(not require_ktls or offloads == 1, "REQUIRE_KTLS=1 but verified TLS 1.2 did not engage kTLS")
    return offloads == 1


def native_https(binary, port, cert_dir, require_ktls):
    cert = cert_dir / "tls_a.crt"
    key = cert_dir / "tls_a.key"
    tls13 = tls_client_context(cert, ssl.TLSVersion.TLSv1_3)
    tls12 = tls_client_context(cert, ssl.TLSVersion.TLSv1_2)
    body = os.urandom(MIB)
    digest = hashlib.sha256(body).digest()
    first, last = 17, MIB // 2 + 16
    range_digest = hashlib.sha256(body[first:last + 1]).digest()
    with running_node(binary, port, "native-https", READ_FLOOR,
                      tls_cert=cert, tls_key=key, tls_context=tls13) as node:
        with PooledConnection(port, tls13) as conn:
            node.request(conn, "PUT", "", 200)
            node.request(conn, "PUT", "large", 200, body=body)

        def roundtrip(context, version):
            before = node.measure()
            with PooledConnection(port, context) as conn:
                conn.connect()
                require(conn.sock.version() == version, f"expected {version} negotiation")
                if version == "TLSv1.2":
                    require(conn.sock.cipher()[0] in TLS12_CHACHA, "TLS 1.2 did not negotiate CHACHA20-POLY1305")
                node.request(conn, "GET", "large", 200, size=len(body), digest=digest)
                node.request(conn, "GET", "large", 206, size=last - first + 1, digest=range_digest,
                             byte_range=(first, last, len(body)))
                # The TLS fast loop cedes HEAD to hyper without forcing a reconnect. The last
                # GET verifies continued service on the same connection after the cede.
                node.request(conn, "HEAD", "large", 200, size=len(body))
                node.request(conn, "GET", "large", 200, size=len(body), digest=digest)
                require(conn.opened == 1 and conn.sock is not None, f"{version} did not retain the TLS socket")
            return node.reconcile(before, Counter({("GET", 200): 2, ("GET", 206): 1, ("HEAD", 200): 1}))

        verify_tls_metrics(roundtrip(tls13, "TLSv1.3"), tls12=False)
        print("  TLS 1.3 rustls: verified full/range bodies and socket reuse after HEAD")
        if verify_tls_metrics(roundtrip(tls12, "TLSv1.2"), tls12=True, require_ktls=require_ktls):
            print("PASS: TLS 1.2 CHACHA20-POLY1305 engaged kTLS and delivered both sendfile bodies")
        else:
            print("SKIP: kTLS did not engage; TLS 1.2 CHACHA20-POLY1305 full/range and reuse passed via rustls")


def process_ticks(pid):
    # /proc/<pid>/stat starts with PID and a parenthesized command which may contain spaces or ')'.
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
    return int(fields[11]) + int(fields[12])


def bench_arm(label, binary, port, bucket, floor, size, objects, concurrency, duration, seed):
    with running_node(binary, port, bucket, floor) as node:
        rng = random.Random(seed)
        fixtures = []
        with PooledConnection(port) as conn:
            node.request(conn, "PUT", "", 200)
            for index in range(objects):
                key = f"object-{index}"
                fixture = rng.randbytes(size)
                node.request(conn, "PUT", key, 200, body=fixture)
                fixtures.append((key, hashlib.sha256(fixture).digest()))
            del fixture

        before = node.measure()
        with PooledConnection(port) as conn:
            for key, digest in fixtures:
                node.request(conn, "GET", key, 200, size=size, digest=digest)
        warm = node.reconcile(before, Counter({("GET", 200): len(fixtures)}))
        sendfile_delta(warm, len(fixtures), exact=len(fixtures) if label == "fast" else 0)

        stop = threading.Event()

        def download(index, deadline):
            count = received = 0
            try:
                with PooledConnection(port) as conn:
                    while not stop.is_set() and time.monotonic() < deadline:
                        key, digest = fixtures[(index + count) % len(fixtures)]
                        received += node.request(conn, "GET", key, 200, size=size, digest=digest)
                        count += 1
                    return count, received, conn.opened
            except Exception:
                stop.set()
                raise

        before = node.measure()
        with ThreadPoolExecutor(max_workers=concurrency) as workers:
            cpu_before = process_ticks(node.process.pid)
            started = time.monotonic()
            try:
                outcomes = list(workers.map(download, range(concurrency), [started + duration] * concurrency))
            finally:
                stop.set()
            elapsed = time.monotonic() - started
            cpu_after = process_ticks(node.process.pid)
        count, received, connections = map(sum, zip(*outcomes))
        require(all(worker_count > 0 for worker_count, _, _ in outcomes)
                and received == count * size, "missing client completions or byte totals")
        require(cpu_after > cpu_before and elapsed > 0, "invalid or insufficient server CPU/time sample")
        delta = node.reconcile(before, Counter({("GET", 200): count}))
        sent = sendfile_delta(delta, count, exact=0 if label == "base" else None)
        ceded = delta.get((CEDED, ()), 0)
        fallbacks = {dict(tags)["reason"]: value for (metric, tags), value in delta.items()
                     if metric == FALLBACK and value}
        cpu = (cpu_after - cpu_before) / os.sysconf("SC_CLK_TCK")
        cpu_per_gib = cpu / (received / GIB)
        print(f"\n=== {label} ===")
        print(f"  client-confirmed eligible GETs: {count}; delivered bytes: {received}")
        print(f"  successful sendfile GETs: {sent}/{count} ({sent / count:.1%})")
        print(f"  successful sendfile bytes: {sent * size}/{received} ({sent * size / received:.1%})")
        print(f"  sendfile attempts: {sent}; errors: 0; shutdown: 0; ceded closes: {ceded}")
        print(f"  fallback decisions (includes probes): {fallbacks}")
        print(f"  client TCP connections: {connections}; elapsed: {elapsed:.3f} s")
        print(f"  client throughput: {received / MIB / elapsed:.2f} MiB/s")
        print(f"  server CPU: {cpu:.3f} s; CPU/GiB: {cpu_per_gib:.3f} s/GiB")
        return cpu_per_gib, sent


def env_int(name, default, minimum, maximum):
    value = int(os.environ.get(name, default))
    require(minimum <= value <= maximum, f"{name} must be in {minimum}..{maximum}")
    return value


def main(mode, root):
    keepalive_mode = mode == "keepalive"
    flavor = "debug" if keepalive_mode else "release"
    binary = Path(os.environ.get("BIN", root / "target" / flavor / "cairn")).resolve()
    port = env_int("PORT", 9100 if keepalive_mode else 9085, 1, 65535)
    if keepalive_mode:
        require_ktls = env_int("REQUIRE_KTLS", 0, 0, 1) == 1
        keepalive(binary, port, env_int("N", 20, 2, 1000))
        native_https(binary, port, root / "crates/cairn-server/testdata", require_ktls)
        return

    size = re.fullmatch(r"([0-9]+)(B|KiB|MiB|GiB)?", os.environ.get("OBJ_SIZE", "32MiB"))
    duration = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)(s|m|h)?", os.environ.get("DURATION", "20s"))
    require(size is not None, "OBJ_SIZE must be bytes or use B, KiB, MiB or GiB")
    require(duration is not None, "DURATION must be seconds or use s, m or h")
    size = int(size[1]) * {None: 1, "B": 1, "KiB": 1024, "MiB": MIB, "GiB": GIB}[size[2]]
    duration = float(duration[1]) * {None: 1, "s": 1, "m": 60, "h": 3600}[duration[2]]
    floor = env_int("CAIRN_FASTIO_MIN_BYTES", READ_FLOOR, 0, 256 * MIB)
    require(READ_FLOOR < size <= 256 * MIB and size >= floor,
            f"OBJ_SIZE must be above {READ_FLOOR} bytes, at least the sendfile floor, and at most 256 MiB")
    require(0 < duration <= 3600, "DURATION must be positive and at most one hour")
    objects = env_int("OBJECTS", 16, 1, 4096)
    concurrency = env_int("CONCURRENT", 8, 1, 128)
    bucket = os.environ.get("BUCKET", "sendfile-bench")
    require(re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", bucket), "invalid BUCKET name")
    require(os.environ.get("REGION", "us-east-1") == "us-east-1", "the fixture uses us-east-1")
    seed = secrets.randbits(64)
    print(f"Plaintext benchmark: {objects} x {size} bytes, {concurrency} workers, {duration:g} s, "
          f"fixture seed {seed}")
    fast, sent = bench_arm("fast", binary, port, bucket, floor, size, objects, concurrency, duration, seed)
    baseline = os.environ.get("BASELINE_BIN")
    if baseline:
        base, _ = bench_arm("base", Path(baseline).resolve(), port, bucket, floor, size, objects,
                            concurrency, duration, seed)
        if sent:
            print(f"\nObserved base/fast CPU/GiB ratio: {base / fast:.3f}x; compare the client throughputs above.")
        else:
            print("\nNo A/B attribution: the fast arm had no successful sendfile GETs during scoring.")


def terminate(signum, _frame):
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    try:
        main(sys.argv[1], Path(sys.argv[2]))
    except (RuntimeError, OSError, ValueError, http.client.HTTPException, subprocess.SubprocessError) as err:
        print(f"FAIL: {err}", file=sys.stderr)
        sys.exit(1)
