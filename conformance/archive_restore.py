"""Opt-in Phase 5 archive conformance against a prebuilt Cairn binary.

Run: python3 -B conformance/archive_restore.py --bin target/debug/cairn
Only loopback listeners and disposable directories are used. The fixture verifies
remote-only recovery after local payload eviction, online and through a cold backup.
"""

import argparse
import fcntl
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import re
import secrets
import signal
import socket
import sqlite3
import ssl
import subprocess
import tempfile
import threading
import time
from urllib.parse import parse_qs, urlsplit
import xml.etree.ElementTree as ET

from delete_single_key import ACCESS, signed_headers


ROOT = Path(__file__).resolve().parent.parent
SOURCE_BUCKET = "/archive-source"
OBJECT = f"{SOURCE_BUCKET}/payload.bin"
DEST_BUCKET = "archive-dest"
DEST_PATH = re.compile(rf"/{DEST_BUCKET}/cairn-archive/v1/[0-9a-f]{{32}}")
DEST_VERSION = "remote-version+1/="
SIZE = 256 * 1024
PAYLOAD = hashlib.shake_256(b"Cairn archive conformance").digest(SIZE)
RESTORE_XML = (
    b"<RestoreRequest><Days>1</Days><GlacierJobParameters>"
    b"<Tier>Standard</Tier></GlacierJobParameters></RestoreRequest>"
)

# Public test certificate signed with the repository's tls_a.key. The original
# tls_a.crt has no localhost SAN; the guarded client must verify the hostname.
LOCALHOST_CERT = """-----BEGIN CERTIFICATE-----
MIIDOzCCAiOgAwIBAgIMQ0FJUk5BUkNISVZFMA0GCSqGSIb3DQEBCwUAMBQxEjAQ
BgNVBAMMCWxvY2FsaG9zdDAeFw0yNjEyMjkyMDEzNDJaFw0zNjEyMjYyMDEzNDJa
MBQxEjAQBgNVBAMMCWxvY2FsaG9zdDCCASIwDQYJKoZIhvcNAQEBBQADggEPADCC
AQoCggEBALFicgtBIyLH7KMQh8CcX1RcSHf+7AwIUbNIbEkPZapSQkorS7o1Wyml
AK93b3pPeP2Y8KrAV1mtIlcWueG19sZt1b8tD4jq2S88DcHg3fm42bOrtp2458TI
WvzGnh0qKv7DE8uvwxRy+v1AQeT4Ga3m4bZIHCOtLElRmN6AtQ0fftMV4W5dS+zp
SP4LEmU/YpmyXdh7BvJHZF9eUg5WQt6+Y73wqnkwYD5WoEFIoZ6ZfyK9biKmQNbf
G3apernMkhyPGkxQvxmlNzFCb+utvVC6xpjH9y485ErS1+qw9/xiPlb0pHsVpX2E
2yhy7/Nllg1UYOm8JOEkYdsMJ3PyB1sCAwEAAaOBjDCBiTAdBgNVHQ4EFgQUCh7z
gmfzanJJZp8KdJH//IX3vk0wHwYDVR0jBBgwFoAUCh7zgmfzanJJZp8KdJH//IX3
vk0wFAYDVR0RBA0wC4IJbG9jYWxob3N0MAwGA1UdEwEB/wQCMAAwDgYDVR0PAQH/
BAQDAgWgMBMGA1UdJQQMMAoGCCsGAQUFBwMBMA0GCSqGSIb3DQEBCwUAA4IBAQAp
u8JbUR6go+HW85TDC+H6hKWI4GlJtyD+4tbCJKBPPIfg5mfRWH0XTO6tYbD0lLsj
veUzk9IQBqqjN5ObClgSUoMylQxFG3RUyTcZPDCIL5ef9XJtRixZYnLhmk99R273
HFtCWUUC8cSVj8xjHAr+FPVeup9S+RU63vzIYyR7wDv1Cvfy+krzHNFLAm+Su8rN
5+WjFNlLSIAff5Li36eNtjKMOJ1QIGW6cSHgVhCX+DasJhZMbsrVwQqLRUwcK1dA
oUfOBzhZ4+x4mCUeVcy1vSoilSIdNa/KgC3Ki+Dxp7yBz2+BDWrOgsNdORqe5liq
i7UEUBqc+bpOksj7YOSb
-----END CERTIFICATE-----
"""


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


class ArchiveEndpoint(HTTPServer):
    def __init__(self, tls, handler=None):
        self.tls = tls
        self.state_lock = threading.Lock()
        self.object_path = None
        self.payload = None
        self.version_reads = 0
        self.response_bytes = 0
        self.heads = 0
        self.corrupt = threading.Event()
        self.short = threading.Event()
        self.missing = threading.Event()
        self.wrong_version = threading.Event()
        self.offline = threading.Event()
        self.offline_connections = 0
        super().__init__(("127.0.0.1", 0), handler or ArchiveHandler)

    def get_request(self):
        connection, peer = super().get_request()
        if self.offline.is_set():
            self.offline_connections += 1
            connection.close()
            raise ConnectionRefusedError("archive fixture offline")
        connection.settimeout(3)
        try:
            return self.tls.wrap_socket(connection, server_side=True), peer
        except OSError:
            connection.close()
            raise

    def evidence(self):
        with self.state_lock:
            return self.payload, self.version_reads


class ArchiveHandler(BaseHTTPRequestHandler):
    """Single-object TLS fixture; no bucket administration or authentication emulation."""

    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def reply(self, status, version=None, body=b""):
        self.send_response(status)
        self.send_header("Connection", "close")
        self.send_header("Content-Length", str(len(body)))
        if version is not None:
            self.send_header("x-amz-version-id", version)
        self.end_headers()
        self.close_connection = True
        if self.command != "HEAD":
            self.wfile.write(body)

    def do_PUT(self):
        if not DEST_PATH.fullmatch(self.path):
            return self.reply(404)
        if self.headers.get("If-None-Match") != "*":
            return self.reply(400)
        if self.server.object_path is not None:
            return self.reply(412)
        if self.headers.get("Content-Length") != str(SIZE) or "Transfer-Encoding" in self.headers:
            return self.reply(400)
        body = self.rfile.read(SIZE)
        if len(body) != SIZE:
            return self.reply(400)
        with self.server.state_lock:
            self.server.object_path = self.path
            self.server.payload = body
        # The destination committed the version but the reply was lost. The next
        # scanner pass must recover the pinned key, not mint a second upload.
        self.close_connection = True

    def do_HEAD(self):
        if self.path != self.server.object_path:
            return self.reply(404)
        self.server.heads += 1
        self.reply(200, DEST_VERSION, self.server.payload)

    def do_GET(self):
        target = urlsplit(self.path)
        if (target.path != self.server.object_path
                or parse_qs(target.query, keep_blank_values=True) != {"versionId": [DEST_VERSION]}):
            return self.reply(404)
        payload = self.server.payload
        if self.server.corrupt.is_set():
            payload = bytes([payload[0] ^ 1]) + payload[1:]
        if self.server.short.is_set():
            payload = payload[:-1]
        with self.server.state_lock:
            self.server.version_reads += 1
            if not self.server.missing.is_set():
                self.server.response_bytes += len(payload)
        if self.server.missing.is_set():
            return self.reply(404)
        self.reply(200, "unrelated-version" if self.server.wrong_version.is_set() else DEST_VERSION, payload)


@contextmanager
def archive_endpoint(directory, handler=None):
    cert = directory / "localhost.crt"
    cert.write_text(LOCALHOST_CERT, encoding="ascii")
    key = ROOT / "crates/cairn-server/testdata/tls_a.key"
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(str(cert), str(key))
    with ArchiveEndpoint(tls, handler) as endpoint:
        thread = threading.Thread(target=endpoint.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield endpoint, {
                "endpoint": f"https://localhost:{endpoint.server_port}",
                "region": "us-east-1",
                "bucket": DEST_BUCKET,
                "access_key": "local-archive-fixture",
                "secret": secrets.token_hex(32),
                "ca_path": str(cert),
                "evict_local": True,
            }
        finally:
            endpoint.shutdown()
            thread.join()


def node_env(directory, archive, master_key, secret):
    directory.mkdir()
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    env = {
        "PATH": os.defpath,
        "HOME": str(directory.parent),
        "TMPDIR": str(directory.parent),
        "CAIRN_DATA_DIR": str(directory),
        "CAIRN_DB_PATH": str(directory / "cairn.db"),
        "CAIRN_API_ADDR": f"127.0.0.1:{port}",
        "CAIRN_CONSOLE_ADDR": "off",
        "CAIRN_MASTER_KEY": master_key,
        "CAIRN_ROOT_ACCESS_KEY": ACCESS,
        "CAIRN_ROOT_SECRET_KEY": secret,
        "CAIRN_ENCRYPT_AT_REST": "false",
        "CAIRN_UPDATE_CHECK_ENABLED": "false",
        "CAIRN_ALLOW_INTERNAL_ENDPOINTS": "true",
        "CAIRN_LIFECYCLE_INTERVAL_SECS": "1",
    }
    if archive is not None:
        env["CAIRN_ARCHIVE_TARGET"] = json.dumps(archive)
    return port, env


def offline(binary, env, command, *args, expect_failure=False, error=None):
    result = subprocess.run(
        [binary, command, *args], env=env, stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=45,
    )
    if expect_failure:
        require(result.returncode > 0, f"cairn {command} did not reject the fixture input")
        if error is not None:
            require(error in result.stderr, f"cairn {command} rejected the input for another reason")
    else:
        require(result.returncode == 0, f"cairn {command} exited with status {result.returncode}")


def wait_for(description, probe, process, timeout):
    deadline = time.monotonic() + timeout
    while True:
        require(process.poll() is None,
                f"Cairn exited while waiting for {description}: {process.returncode}")
        if probe():
            return
        require(time.monotonic() < deadline, f"timed out waiting for {description}")
        time.sleep(0.1)


@contextmanager
def serving(binary, env, port, *, crash_on_exit=False, expected_exit=None):
    require(not (crash_on_exit and expected_exit is not None), "conflicting crash modes")
    with subprocess.Popen(
        [binary, "serve"], env=env, stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    ) as process:
        def ready():
            try:
                with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=1)) as conn:
                    conn.request("GET", "/readyz")
                    return conn.getresponse().status == 200
            except (OSError, http.client.HTTPException):
                return False

        try:
            wait_for("local node readiness", ready, process, 20)
            yield process
            if expected_exit is None:
                require(process.poll() is None, f"Cairn exited unexpectedly: {process.returncode}")
            else:
                require(process.wait(timeout=30) == expected_exit,
                        f"expected archive exit {expected_exit}, got {process.returncode}")
        finally:
            if crash_on_exit and process.poll() is None:
                process.kill()
                require(process.wait(timeout=10) == -signal.SIGKILL, "fixture did not die by SIGKILL")
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=20)
                except subprocess.TimeoutExpired as error:
                    process.kill()
                    process.wait()
                    raise RuntimeError("Cairn failed to shut down within 20 seconds") from error
                require(process.returncode == 0, f"Cairn shutdown status: {process.returncode}")


def request(port, secret, method, path, expected, *, query=(), body=b"", extra=None, code=None):
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as conn:
        headers, canonical_query = signed_headers(conn, secret, method, path, query, body)
        headers.update(extra or {})
        target = f"{path}?{canonical_query}" if query else path
        conn.request(method, target, body=body if method in {"PUT", "POST"} else None, headers=headers)
        with conn.getresponse() as response:
            status = response.status
            response_headers = {name.lower(): value for name, value in response.getheaders()}
            payload = response.read(SIZE + 1)
    require(len(payload) <= SIZE, f"{method} {target}: oversized response")
    actual_code = None
    if status >= 400 and method != "HEAD" and payload:
        try:
            actual_code = ET.fromstring(payload).findtext("{*}Code")
        except ET.ParseError:
            actual_code = "(non-XML error)"
    require(status == expected,
            f"{method} {target}: expected HTTP {expected}, got {status} ({actual_code})")
    if code is not None:
        require(actual_code == code, f"{method} {target}: expected {code}, got {actual_code}")
    return response_headers, payload


def transition_rule():
    yesterday = (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()
    return (
        '<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        '<Rule><ID>archive</ID><Filter><Prefix>payload.bin</Prefix></Filter>'
        '<Status>Enabled</Status><Transition>'
        f'<Date>{yesterday}T00:00:00Z</Date><StorageClass>GLACIER</StorageClass>'
        '</Transition></Rule></LifecycleConfiguration>'
    ).encode("ascii")


def require_read(headers, body, version, etag, expected_bytes):
    require(body == expected_bytes, "GET body differs from the original payload")
    require(headers.get("x-amz-version-id") == version, "GET returned a different source version")
    require(headers.get("etag") == etag, "GET returned a different ETag")


def object_head(port, secret, query, version, etag):
    headers, _ = request(port, secret, "HEAD", OBJECT, 200, query=query)
    require(headers.get("x-amz-version-id") == version, "HEAD returned a different source version")
    require(headers.get("etag") == etag, "HEAD returned a different ETag")
    require(headers.get("content-length") == str(SIZE), "HEAD changed the logical length")
    return headers


def require_cold(port, secret, endpoint, query, version, etag):
    reads_before = endpoint.evidence()[1]
    headers = object_head(port, secret, query, version, etag)
    require(headers.get("x-amz-storage-class") == "GLACIER", "HEAD did not report GLACIER")
    _, listing = request(port, secret, "GET", SOURCE_BUCKET, 200, query=(("list-type", "2"),))
    objects = ET.fromstring(listing).findall("{*}Contents")
    require(len(objects) == 1 and objects[0].findtext("{*}Key") == "payload.bin"
            and objects[0].findtext("{*}StorageClass") == "GLACIER"
            and objects[0].findtext("{*}Size") == str(SIZE)
            and objects[0].findtext("{*}ETag") == etag,
            "LIST did not preserve archived object identity")
    request(port, secret, "GET", OBJECT, 403, query=query, code="InvalidObjectState")
    require(endpoint.evidence()[1] == reads_before, "cold HEAD or GET accessed the archive target")


def require_range(port, secret, query, version, etag):
    first, last = 1011, 6543
    headers, body = request(port, secret, "GET", OBJECT, 206, query=query,
                            extra={"range": f"bytes={first}-{last}"})
    require(headers.get("content-range") == f"bytes {first}-{last}/{SIZE}", "range bounds changed")
    require_read(headers, body, version, etag, PAYLOAD[first:last + 1])


def require_inline_payload(path):
    contents = path.read_bytes()
    require(len(contents) > SIZE and contents.endswith(b"CRNI") and contents[:SIZE] == PAYLOAD,
            f"{path.name}: expected original full payload and CRNI trailer")


def transition(port, secret, process, endpoint, bucket_directory):
    request(port, secret, "PUT", SOURCE_BUCKET, 200)
    request(port, secret, "PUT", SOURCE_BUCKET, 200, query=(("versioning", ""),),
            body=b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
    headers, _ = request(port, secret, "PUT", OBJECT, 200, body=PAYLOAD,
                         extra={"content-type": "application/octet-stream"})
    version, etag = headers.get("x-amz-version-id"), headers.get("etag")
    require(version not in {None, "", "null"} and etag, "PUT did not return a named version and ETag")
    query = (("versionId", version),)
    objects = [path for path in bucket_directory.iterdir() if re.fullmatch(r"[0-9a-f]{32}", path.name)]
    require(len(objects) == 1, "source must contain one immutable generation")
    object_path = objects[0]
    require_inline_payload(object_path)
    original = object_path.stat()

    endpoint.corrupt.set()
    request(port, secret, "PUT", SOURCE_BUCKET, 204, query=(("lifecycle", ""),), body=transition_rule())
    wait_for("recovery of lost PUT reply", lambda: endpoint.evidence()[1] >= 1, process, 30)
    require(endpoint.heads > 0, "upload retry did not inspect the existing destination key")
    headers = object_head(port, secret, query, version, etag)
    require(headers.get("x-amz-storage-class") != "GLACIER", "corrupt readback published GLACIER")
    headers, body = request(port, secret, "GET", OBJECT, 200, query=query)
    require_read(headers, body, version, etag, PAYLOAD)
    require_inline_payload(object_path)
    reads_before = endpoint.evidence()[1]
    endpoint.corrupt.clear()

    def evicted():
        headers = object_head(port, secret, query, version, etag)
        return (
            headers.get("x-amz-storage-class") == "GLACIER"
            and object_path.read_bytes().endswith(b"CRNA")
        )

    wait_for("GLACIER transition and local payload eviction", evicted, process, 30)
    stub = object_path.read_bytes()
    require(4 < len(stub) < SIZE, "archive stub is not smaller than the payload")
    require(not any(PAYLOAD[offset:offset + 64] in stub for offset in range(0, SIZE, 64)),
            "archive stub contains a fragment of the original payload")
    cold = object_path.stat()
    require(cold.st_ino != original.st_ino, "archive stub did not replace the original inode")
    print(f"Object file bytes: {original.st_size} full, {cold.st_size} cold; "
          f"allocated bytes: {original.st_blocks * 512} full, {cold.st_blocks * 512} cold", flush=True)
    remote_payload, reads_at_transition = endpoint.evidence()
    require(remote_payload == PAYLOAD and reads_at_transition > reads_before,
            "transition did not upload exact bytes and read back the remote version")
    require_cold(port, secret, endpoint, query, version, etag)
    print("PASS: lost PUT acknowledgment recovered; full TLS readback preceded CRNA eviction", flush=True)
    return query, version, etag, object_path, stub


def cold_backup(binary, env, endpoint, snapshot, object_path, stub):
    for label, fault in (("wrong", endpoint.corrupt), ("short", endpoint.short),
                         ("missing", endpoint.missing), ("version", endpoint.wrong_version)):
        rejected = snapshot.with_name(f"snapshot-{label}")
        reads_before = endpoint.evidence()[1]
        fault.set()
        try:
            offline(binary, env, "backup", rejected, expect_failure=True)
        finally:
            fault.clear()
        require(endpoint.evidence()[1] > reads_before, f"backup did not request the {label} remote version")
        require(not (rejected / "manifest.json").exists(), f"backup published a manifest with {label} bytes")
        require(object_path.read_bytes() == stub, f"failed backup with {label} bytes changed the source stub")

    reads_before = endpoint.evidence()[1]
    offline(binary, env, "backup", snapshot)
    require(endpoint.evidence()[1] > reads_before, "cold backup did not fetch the exact remote version")
    require((snapshot / "manifest.json").is_file(), "backup has no completed manifest")
    require(object_path.read_bytes() == stub, "successful cold backup changed the source stub")
    snapshot_object = snapshot / "blobs" / object_path.parent.name / object_path.name
    require_inline_payload(snapshot_object)
    print("PASS: cold backup rejected damaged, short, missing and wrong-version responses before publication", flush=True)
    return snapshot_object


def restore(port, secret, process, endpoint, query, version, etag, object_path, stub):
    reads_before = endpoint.evidence()[1]
    restore_query = (*query, ("restore", ""))
    endpoint.corrupt.set()
    request(port, secret, "POST", OBJECT, 202, query=restore_query, body=RESTORE_XML)
    # A retry means the worker processed the first corrupt response and still
    # considered the version pending.
    wait_for("retry after corrupt restore", lambda: endpoint.evidence()[1] >= reads_before + 2, process, 30)
    request(port, secret, "POST", OBJECT, 409, query=restore_query, body=RESTORE_XML,
            code="RestoreAlreadyInProgress")
    headers = object_head(port, secret, query, version, etag)
    require(headers.get("x-amz-restore", "").startswith('ongoing-request="true"'),
            "corrupt restore did not remain pending")
    request(port, secret, "GET", OBJECT, 403, query=query, code="InvalidObjectState")
    require(object_path.read_bytes() == stub, "corrupt restore replaced the archive stub")
    reads_before = endpoint.evidence()[1]
    endpoint.corrupt.clear()

    def restore_ready():
        headers = object_head(port, secret, query, version, etag)
        if not headers.get("x-amz-restore", "").startswith('ongoing-request="false"'):
            return False
        require_inline_payload(object_path)
        require(headers.get("x-amz-storage-class") == "GLACIER", "restore changed the storage class")
        return True

    wait_for("completed restore", restore_ready, process, 30)
    require(endpoint.evidence()[1] > reads_before, "restore did not read the exact remote version")
    headers, body = request(port, secret, "GET", OBJECT, 200, query=query)
    require_read(headers, body, version, etag, PAYLOAD)
    require_range(port, secret, query, version, etag)
    request(port, secret, "POST", OBJECT, 200, query=restore_query, body=RESTORE_XML)
    print("PASS: corrupt restore stayed gated; valid remote restore rebuilt CRNI and enabled reads", flush=True)


def set_fixture_restore(env, version, state, *, previous="Temporary"):
    """Recreate a durable cut in a stopped fixture, keeping both receipt copies in sync."""
    with closing(sqlite3.connect(env["CAIRN_DB_PATH"])) as db, db:
        identity = (SOURCE_BUCKET[1:], "payload.bin", version)
        condition = "bucket_name=? AND key=? AND version_id=?"
        old = db.execute(f"SELECT cold_locator FROM object_versions WHERE {condition}", identity).fetchone()[0]
        receipt = json.loads(old)
        require(previous in receipt["restore"], "lost restore provenance before expiry")
        receipt["restore"] = state
        updated = json.dumps(receipt, separators=(",", ":"))
        for table in ("archive_receipts", "object_versions"):
            result = db.execute(
                f"UPDATE {table} SET cold_locator=? WHERE {condition} AND cold_locator=?",
                (updated, *identity, old),
            )
            require(result.rowcount == 1, "fixture has inconsistent archive bindings")


def interrupted_restore(binary, env, port, secret, endpoint, query, version, etag, object_path):
    # Model death after the restore rename but before publishing Ready. A full
    # local file cannot by itself authorize GET, even across a cold boot.
    set_fixture_restore(env, version, {"Restoring": {"days": 1}})
    endpoint.corrupt.set()
    reads = endpoint.evidence()[1]
    with serving(binary, env, port) as process:
        wait_for("pending replay", lambda: endpoint.evidence()[1] > reads, process, 30)
        require_inline_payload(object_path)
        request(port, secret, "GET", OBJECT, 403, query=query, code="InvalidObjectState")
        headers = object_head(port, secret, query, version, etag)
        require(headers.get("x-amz-restore", "").startswith('ongoing-request="true"'),
                "a full inode granted access before the Writer published Ready")
        endpoint.corrupt.clear()
        wait_for("replayed restore",
                 lambda: object_head(port, secret, query, version, etag)
                 .get("x-amz-restore", "").startswith('ongoing-request="false"'), process, 30)
        headers, body = request(port, secret, "GET", OBJECT, 200, query=query)
        require_read(headers, body, version, etag, PAYLOAD)
    print("PASS: full inode with Restoring receipt stayed gated until validated replay", flush=True)


def check_accounting(env, expected):
    """The fixture has exactly one owner and one bucket. A retained roll-up cannot be charged twice."""
    with closing(sqlite3.connect(Path(env["CAIRN_DB_PATH"]).as_uri() + "?mode=ro", uri=True)) as db:
        counters = db.execute(
            "SELECT COALESCE(SUM(versions),0), COALESCE(SUM(objects),0), "
            "COALESCE(SUM(logical_bytes),0) FROM bucket_stats"
        ).fetchone()
        user_bytes = db.execute("SELECT COALESCE(SUM(logical_bytes),0) FROM user_stats").fetchone()[0]
        require(counters == (expected, expected, expected * SIZE) and user_bytes == expected * SIZE,
                f"wrong quota after recovery: versions/objects/bytes {counters}, owner bytes {user_bytes}")


def run(binary):
    require(binary.is_file() and os.access(binary, os.X_OK), f"build Cairn first: {binary}")
    with tempfile.TemporaryDirectory(prefix="cairn-archive-") as temporary:
        directory = Path(temporary).resolve()
        snapshot = directory / "snapshot"
        master_key, secret = secrets.token_hex(32), secrets.token_hex(32)
        with archive_endpoint(directory) as (endpoint, archive):
            source = directory / "source"
            port, env = node_env(source, archive, master_key, secret)
            offline(binary, env, "bootstrap")
            with serving(binary, env, port) as process:
                query, version, etag, object_path, stub = transition(
                    port, secret, process, endpoint, source / SOURCE_BUCKET[1:],
                )
            check_accounting(env, 1)
            # Offline fault injection, confined to the disposable test node. Keep the
            # durable stub and control-plane receipt but lose the rebuildable projection.
            with closing(sqlite3.connect(env["CAIRN_DB_PATH"])) as db, db:
                deleted = db.execute(
                    "DELETE FROM object_versions WHERE bucket_name=? AND key=? AND version_id=?",
                    (SOURCE_BUCKET[1:], "payload.bin", version),
                )
                require(deleted.rowcount == 1, "did not remove the fixture's exact index row")
            unresolved = directory / "missing-index"
            offline(binary, env, "backup", unresolved, expect_failure=True)
            require(not (unresolved / "manifest.json").exists(), "orphan stub escaped into a completed snapshot")
            reads_before = endpoint.evidence()[1]
            endpoint.offline.set()
            with serving(binary, env, port):
                require_cold(port, secret, endpoint, query, version, etag)
                require(object_path.read_bytes() == stub, "rebuild changed the source stub")
            require(endpoint.evidence()[1] == reads_before, "startup accessed the archive target")
            require(endpoint.offline_connections == 0, "cold startup or metadata access depended on network")
            endpoint.offline.clear()
            check_accounting(env, 1)
            print("PASS: disconnected index rebuild from CRNA; HEAD is GLACIER and GET is gated", flush=True)
            snapshot_object = cold_backup(binary, env, endpoint, snapshot, object_path, stub)
            with serving(binary, env, port) as process:
                restore(port, secret, process, endpoint, query, version, etag, object_path, stub)
                request(port, secret, "DELETE", SOURCE_BUCKET, 204, query=(("lifecycle", ""),))
            check_accounting(env, 1)
            interrupted_restore(binary, env, port, secret, endpoint, query, version, etag, object_path)
            set_fixture_restore(env, version, {"Temporary": {"until": 86_400_000}})
            # Stop reclamation after the expiry claim but before the rename. A
            # retained reader holds the old generation's shared inode lock.
            with object_path.open("rb") as reader:
                fcntl.flock(reader, fcntl.LOCK_SH)
                with serving(binary, env, port, crash_on_exit=True) as process:
                    def claimed():
                        with closing(sqlite3.connect(f"file:{env['CAIRN_DB_PATH']}?mode=ro", uri=True)) as db:
                            row = db.execute("SELECT cold_locator FROM archive_receipts WHERE version_id=?",
                                             (version,)).fetchone()
                        return row and json.loads(row[0])["restore"] == "Expired"
                    wait_for("durable expiry claim", claimed, process, 30)
                    request(port, secret, "GET", OBJECT, 403, query=query, code="InvalidObjectState")
                    require_inline_payload(object_path)
                require(reader.read(SIZE) == PAYLOAD, "expiry damaged an outstanding reader")
            print("PASS: SIGKILL after Writer expiry claim with old inode held", flush=True)
            # A different target must not receive the pinned generation. Rotating
            # credentials for the original destination must still permit recovery.
            changed = {**env, "CAIRN_ARCHIVE_TARGET": json.dumps({**archive, "bucket": "other-target"})}
            reads = endpoint.evidence()[1]
            with serving(binary, changed, port):
                request(port, secret, "POST", OBJECT, 403, query=(*query, ("restore", "")),
                        body=RESTORE_XML, code="InvalidObjectState")
                require_inline_payload(object_path)
            require(endpoint.evidence()[1] == reads, "target change redirected a pinned request")
            env["CAIRN_ARCHIVE_TARGET"] = json.dumps({**archive, "secret": secrets.token_hex(32)})
            with serving(binary, env, port) as process:
                request(port, secret, "GET", OBJECT, 403, query=query, code="InvalidObjectState")
                wait_for("expiry and physical re-eviction", lambda: object_path.read_bytes() == stub,
                         process, 30)
                start = time.monotonic()
                request(port, secret, "POST", OBJECT, 202, query=(*query, ("restore", "")), body=RESTORE_XML)
                wait_for("second restore",
                         lambda: object_head(port, secret, query, version, etag)
                         .get("x-amz-restore", "").startswith('ongoing-request="false"'), process, 30)
                headers, body = request(port, secret, "GET", OBJECT, 200, query=query)
                require_read(headers, body, version, etag, PAYLOAD)
                print(f"PASS: expiry, re-eviction and second restore in {time.monotonic()-start:.2f}s; "
                      f"{SIZE} payload bytes, {len(stub)} stub bytes", flush=True)
                request(port, secret, "DELETE", OBJECT, 204, query=query)
            with serving(binary, env, port):
                request(port, secret, "GET", OBJECT, 404, query=query, code="NoSuchVersion")
                print("PASS: deleted version absent after restart", flush=True)
            check_accounting(env, 0)
            print(f"Provider fixture: one retained version, {endpoint.heads} HEADs, "
                  f"{endpoint.version_reads} pinned GETs, {endpoint.response_bytes} response body bytes "
                  "including deliberate faults and backups", flush=True)
            print("PASS: exact version count, logical quota and owner charge through rebuild and delete", flush=True)

        restored_port, restored_env = node_env(directory / "restored", None, master_key, secret)
        # The archive endpoint is shut down and the fresh node has no target.
        with snapshot_object.open("r+b") as stream:
            first = stream.read(1)
            stream.seek(0)
            stream.write(bytes([first[0] ^ 1]))
        offline(binary, restored_env, "restore", snapshot, expect_failure=True,
                error=b"verified local archive payload")
        require(not Path(restored_env["CAIRN_DB_PATH"]).exists(), "failed restore published database")
        with snapshot_object.open("r+b") as stream:
            stream.write(first)
        print("PASS: tampered cold snapshot rejected before offline publication", flush=True)
        offline(binary, restored_env, "restore", snapshot)
        with serving(binary, restored_env, restored_port):
            headers, body = request(restored_port, secret, "GET", OBJECT, 200, query=query)
            require_read(headers, body, version, etag, PAYLOAD)
            require(headers.get("x-amz-storage-class", "STANDARD") == "STANDARD",
                    "offline restore retained a live remote dependency")
            require_range(restored_port, secret, query, version, etag)
        print("PASS: disconnected fresh-node restore from pre-restore cold snapshot", flush=True)
        check_accounting(restored_env, 1)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--bin", type=Path, default=ROOT / "target/debug/cairn")
    args = parser.parse_args()

    # A caller's SIGTERM must unwind both listener contexts, just like Ctrl-C.
    def terminate(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, terminate)
    try:
        run(args.bin.resolve())
    except (RuntimeError, OSError, http.client.HTTPException, subprocess.TimeoutExpired) as error:
        parser.exit(1, f"archive conformance: {error}\n")
    except KeyboardInterrupt:
        parser.exit(130, "archive conformance interrupted\n")


if __name__ == "__main__":
    main()
