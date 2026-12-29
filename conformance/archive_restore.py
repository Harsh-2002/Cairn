"""Opt-in Phase 5 archive conformance against a prebuilt Cairn binary.

Run: python3 -B conformance/archive_restore.py --bin target/debug/cairn
Only loopback listeners and disposable directories are used. The snapshot leg
qualifies the retained local safety copy, not recovery after physical eviction.
"""

import argparse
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
    def __init__(self, tls):
        self.tls = tls
        self.state_lock = threading.Lock()
        self.object_path = None
        self.payload = None
        self.version_reads = 0
        self.heads = 0
        self.corrupt = threading.Event()
        super().__init__(("127.0.0.1", 0), ArchiveHandler)

    def get_request(self):
        connection, peer = super().get_request()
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
        with self.server.state_lock:
            self.server.version_reads += 1
        self.reply(200, DEST_VERSION, payload)


@contextmanager
def archive_endpoint(directory):
    cert = directory / "localhost.crt"
    cert.write_text(LOCALHOST_CERT, encoding="ascii")
    key = ROOT / "crates/cairn-server/testdata/tls_a.key"
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(str(cert), str(key))
    with ArchiveEndpoint(tls) as endpoint:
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
            }
        finally:
            endpoint.shutdown()
            thread.join()


def node_env(directory, archive, master_key, secret):
    directory.mkdir()
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    return port, {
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
        "CAIRN_ARCHIVE_TARGET": json.dumps(archive),
    }


def offline(binary, env, command, *args):
    result = subprocess.run(
        [binary, command, *args], env=env, stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=45,
    )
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
def serving(binary, env, port):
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
            require(process.poll() is None, f"Cairn exited unexpectedly: {process.returncode}")
        finally:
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


def transition(port, secret, process, endpoint):
    request(port, secret, "PUT", SOURCE_BUCKET, 200)
    request(port, secret, "PUT", SOURCE_BUCKET, 200, query=(("versioning", ""),),
            body=b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
    headers, _ = request(port, secret, "PUT", OBJECT, 200, body=PAYLOAD,
                         extra={"content-type": "application/octet-stream"})
    version, etag = headers.get("x-amz-version-id"), headers.get("etag")
    require(version not in {None, "", "null"} and etag, "PUT did not return a named version and ETag")
    query = (("versionId", version),)

    def head():
        headers, _ = request(port, secret, "HEAD", OBJECT, 200, query=query)
        require(headers.get("x-amz-version-id") == version, "HEAD returned a different source version")
        require(headers.get("etag") == etag, "HEAD returned a different ETag")
        require(headers.get("content-length") == str(SIZE), "HEAD changed the logical length")
        return headers

    endpoint.corrupt.set()
    request(port, secret, "PUT", SOURCE_BUCKET, 204, query=(("lifecycle", ""),), body=transition_rule())
    wait_for("recovery of lost PUT reply", lambda: endpoint.evidence()[1] >= 1, process, 30)
    require(endpoint.heads > 0, "upload retry did not inspect the existing destination key")
    require(head().get("x-amz-storage-class") != "GLACIER", "corrupt readback published GLACIER")
    headers, body = request(port, secret, "GET", OBJECT, 200, query=query)
    require_read(headers, body, version, etag, PAYLOAD)
    endpoint.corrupt.clear()
    wait_for("GLACIER transition", lambda: head().get("x-amz-storage-class") == "GLACIER", process, 30)
    remote_payload, reads_at_transition = endpoint.evidence()
    require(remote_payload == PAYLOAD and reads_at_transition >= 1,
            "transition did not upload exact bytes and read back the remote version")
    request(port, secret, "GET", OBJECT, 403, query=query, code="InvalidObjectState")
    require(endpoint.evidence()[1] == reads_at_transition, "a cold GET accessed the archive target")
    print("PASS: verified TLS archive transition and explicit-restore read gate", flush=True)
    return query, version, etag


def restore(port, secret, process, endpoint, query, version, etag):
    def head():
        headers, _ = request(port, secret, "HEAD", OBJECT, 200, query=query)
        require(headers.get("x-amz-version-id") == version and headers.get("etag") == etag,
                "archive rebuild or restore changed version identity")
        return headers

    require(head().get("x-amz-storage-class") == "GLACIER", "rebuild lost the archive receipt")
    request(port, secret, "GET", OBJECT, 403, query=query, code="InvalidObjectState")
    print("PASS: index rebuild recovered GLACIER and the exact version read gate", flush=True)
    reads_at_transition = endpoint.evidence()[1]

    restore_query = (*query, ("restore", ""))
    endpoint.corrupt.set()
    request(port, secret, "POST", OBJECT, 202, query=restore_query, body=RESTORE_XML)
    wait_for("rejected corrupt restore", lambda: endpoint.evidence()[1] > reads_at_transition, process, 30)
    request(port, secret, "POST", OBJECT, 409, query=restore_query, body=RESTORE_XML,
            code="RestoreAlreadyInProgress")
    request(port, secret, "GET", OBJECT, 403, query=query, code="InvalidObjectState")
    endpoint.corrupt.clear()

    def restore_ready():
        return head().get("x-amz-restore", "").startswith('ongoing-request="false"')

    wait_for("completed restore", restore_ready, process, 30)
    require(endpoint.evidence()[1] > reads_at_transition, "restore did not read the exact remote version")
    require(head().get("x-amz-storage-class") == "GLACIER", "restore changed the storage class")
    headers, body = request(port, secret, "GET", OBJECT, 200, query=query)
    require_read(headers, body, version, etag, PAYLOAD)
    first, last = 1011, 6543
    headers, body = request(port, secret, "GET", OBJECT, 206, query=query,
                            extra={"range": f"bytes={first}-{last}"})
    require(headers.get("content-range") == f"bytes {first}-{last}/{SIZE}", "range bounds changed")
    require_read(headers, body, version, etag, PAYLOAD[first:last + 1])
    request(port, secret, "POST", OBJECT, 200, query=restore_query, body=RESTORE_XML)
    print("PASS: version-pinned restore, exact body/range, and renewal", flush=True)


def run(binary):
    require(binary.is_file() and os.access(binary, os.X_OK), f"build Cairn first: {binary}")
    with tempfile.TemporaryDirectory(prefix="cairn-archive-") as temporary:
        directory = Path(temporary).resolve()
        snapshot = directory / "snapshot"
        master_key, secret = secrets.token_hex(32), secrets.token_hex(32)
        with archive_endpoint(directory) as (endpoint, archive):
            port, env = node_env(directory / "source", archive, master_key, secret)
            offline(binary, env, "bootstrap")
            with serving(binary, env, port) as process:
                query, version, etag = transition(port, secret, process, endpoint)
            # Offline fault injection, confined to the disposable test node. Keep the
            # durable file and control-plane receipt but lose the rebuildable projection.
            with closing(sqlite3.connect(env["CAIRN_DB_PATH"])) as db, db:
                deleted = db.execute(
                    "DELETE FROM object_versions WHERE bucket_name=? AND key=? AND version_id=?",
                    (SOURCE_BUCKET[1:], "payload.bin", version),
                )
                require(deleted.rowcount == 1, "did not remove the fixture's exact index row")
            with serving(binary, env, port) as process:
                restore(port, secret, process, endpoint, query, version, etag)
            offline(binary, env, "backup", snapshot)
            require((snapshot / "manifest.json").is_file(), "backup has no completed manifest")
            restored_port, restored_env = node_env(directory / "restored", archive, master_key, secret)

        # A local safety copy with a damaged payload cannot be promoted to STANDARD.
        # Alter only this disposable fixture after the provider shuts down.
        del restored_env["CAIRN_ARCHIVE_TARGET"]
        objects = list((snapshot / "blobs" / SOURCE_BUCKET[1:]).glob("?" * 32))
        require(len(objects) == 1, "snapshot must contain one immutable generation")
        with objects[0].open("r+b") as stream:
            first = stream.read(1)
            stream.seek(0)
            stream.write(bytes([first[0] ^ 1]))
        rejected = subprocess.run(
            [binary, "restore", snapshot], env=restored_env, stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=45,
        )
        require(rejected.returncode != 0 and b"verified local archive payload" in rejected.stderr,
                "restore did not reject the corrupted archive payload")
        require(not Path(restored_env["CAIRN_DB_PATH"]).exists(), "failed restore published database")
        with objects[0].open("r+b") as stream:
            stream.write(first)
        print("PASS: damaged archive payload rejected before offline publication")
        offline(binary, restored_env, "restore", snapshot)
        with serving(binary, restored_env, restored_port):
            headers, body = request(restored_port, secret, "GET", OBJECT, 200, query=query)
            require_read(headers, body, version, etag, PAYLOAD)
            require(headers.get("x-amz-storage-class", "STANDARD") == "STANDARD",
                    "offline restore retained a live remote dependency")
        print("PASS: offline backup and disconnected fresh-node restore with retained local bytes")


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
