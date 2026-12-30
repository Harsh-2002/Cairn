#!/usr/bin/env python3
"""Bounded archive interoperability against two real loopback Cairn nodes."""

import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import hashlib
import hmac
import http.client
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
from urllib.parse import quote, urlencode
import xml.etree.ElementTree as ET

import archive_restore as fixture
from archive_restore import require, wait_for


# The checked-in IP-SAN certificate is valid from 2020 to 2070.
TLS = fixture.ROOT / "crates/cairn-replication/src/sink/archive"
SOURCE = fixture.SOURCE_BUCKET
DESTINATION = f"/{fixture.DEST_BUCKET}"
OBJECT = fixture.OBJECT
PAYLOAD = fixture.PAYLOAD
DECOY = hashlib.shake_256(b"Cairn archive peer decoy").digest(fixture.SIZE)
VERSIONING = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
LIST = (("list-type", "2"),)
VERSIONS = (("versions", ""),)
RANGE = (1011, 6543)


def signed_headers(access, secret, method, path, query, headers, body):
    # The archive_restore signer fixes the access ID and cannot sign extra headers.
    # Fixture paths are already S3-encoded: only fixed names and an opaque hex archive key.
    now = datetime.now(timezone.utc)
    stamp, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    digest = hashlib.sha256(body).hexdigest()
    headers = {**headers, "x-amz-date": stamp, "x-amz-content-sha256": digest}
    names = sorted(headers)
    signed = ";".join(names)
    canonical = "\n".join((method, path, query,
                           "".join(f"{key}:{headers[key]}\n" for key in names), signed, digest))
    scope = f"{day}/us-east-1/s3/aws4_request"
    message = "\n".join(("AWS4-HMAC-SHA256", stamp, scope,
                         hashlib.sha256(canonical.encode()).hexdigest()))
    key = ("AWS4" + secret).encode()
    for component in (day, "us-east-1", "s3", "aws4_request"):
        key = hmac.digest(key, component.encode(), "sha256")
    signature = hmac.digest(key, message.encode(), "sha256").hex()
    headers["authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access}/{scope}, SignedHeaders={signed}, Signature={signature}"
    )
    return headers


class Peer:
    def __init__(self, directory, *, master=None, credentials=None, listen_port=None):
        self.access, self.secret = credentials or (secrets.token_hex(12), secrets.token_hex(32))
        self.master = master or secrets.token_hex(32)
        self.port, self.env = fixture.node_env(directory, None, self.master, self.secret)
        self.port = listen_port or self.port
        self.env.update(
            CAIRN_API_ADDR=f"127.0.0.1:{self.port}",
            CAIRN_ROOT_ACCESS_KEY=self.access,
            CAIRN_TLS_CERT_PATH=str(TLS / "fixture.crt"),
            CAIRN_TLS_KEY_PATH=str(TLS / "fixture.key"),
            CAIRN_META_SYNCHRONOUS="full",
            CAIRN_ALLOW_INTERNAL_ENDPOINTS="false",
        )
        self.tls = ssl.create_default_context(cafile=str(TLS / "fixture.crt"))

    def request(self, method, path, expected, *, query=(), body=b"", extra=None, code=None,
                credentials=None, unsigned=False):
        encoded = urlencode(sorted(query), quote_via=quote)
        headers = {"host": f"127.0.0.1:{self.port}", **(extra or {})}
        if not unsigned:
            access, secret = credentials or (self.access, self.secret)
            headers = signed_headers(access, secret, method, path, encoded, headers, body)
        target = f"{path}?{encoded}" if query else path
        with closing(http.client.HTTPSConnection("127.0.0.1", self.port, timeout=5,
                                                 context=self.tls)) as connection:
            connection.request(method, target, body=body if method in {"PUT", "POST"} else None,
                               headers=headers)
            with connection.getresponse() as response:
                status = response.status
                result = {name.lower(): value for name, value in response.getheaders()}
                data = response.read(fixture.SIZE + 1)
        require(len(data) <= fixture.SIZE, f"{method}: response exceeds fixture bound")
        require(status == expected, f"{method}: expected HTTP {expected}, got {status}")
        if code:
            require(ET.fromstring(data).findtext("{*}Code") == code,
                    f"{method}: HTTP {status} did not report {code}")
        return result, data

    def metric(self, metric, label, value):
        _, data = self.request("GET", "/metrics", 200, unsigned=True)
        key = f'cairn_archive_{metric}_total{{{label}="{value}"}}'.encode()
        match = re.search(rb"^" + re.escape(key) + rb" ([0-9]+)$", data, re.MULTILINE)
        return int(match[1]) if match else 0

    @contextmanager
    def serving(self, binary, env=None):
        with subprocess.Popen([binary, "serve"], env=env or self.env, stdin=subprocess.DEVNULL,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as process:
            def ready():
                try:
                    self.request("GET", "/readyz", 200, unsigned=True)
                    return True
                except (ConnectionError, TimeoutError, RuntimeError, http.client.HTTPException):
                    return False

            try:
                wait_for("native TLS readiness", ready, process, 20)
                yield process
                require(process.poll() is None, "Cairn exited unexpectedly")
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=20)
                    except subprocess.TimeoutExpired as error:
                        process.kill()
                        process.wait(timeout=5)
                        raise RuntimeError("Cairn did not shut down in time") from error
                    require(process.returncode == 0, "Cairn did not shut down cleanly")


def configured(peer, target, *, allow_loopback=True):
    return {
        **peer.env,
        "CAIRN_ARCHIVE_TARGET": json.dumps(target),
        "CAIRN_ALLOW_INTERNAL_ENDPOINTS": str(allow_loopback).lower(),
    }


def versioned(peer, bucket):
    peer.request("PUT", bucket, 200)
    peer.request("PUT", bucket, 200, query=(("versioning", ""),), body=VERSIONING)
    _, versioning = peer.request("GET", bucket, 200, query=(("versioning", ""),))
    require(ET.fromstring(versioning).findtext("{*}Status") == "Enabled",
            "fixture bucket versioning is not enabled")


def object_head(peer, version, etag):
    headers, _ = peer.request("HEAD", OBJECT, 200, query=(("versionId", version),))
    fixture.require_read(headers, b"", version, etag, b"")
    require(headers.get("content-length") == str(fixture.SIZE), "HEAD changed logical length")
    return headers


def require_cold(peer, version, etag):
    require(object_head(peer, version, etag).get("x-amz-storage-class") == "GLACIER",
            "cold HEAD did not report GLACIER")
    _, listing = peer.request("GET", SOURCE, 200, query=LIST)
    objects = ET.fromstring(listing).findall("{*}Contents")
    fields = ("Key", "StorageClass", "Size", "ETag")
    require(len(objects) == 1 and tuple(objects[0].findtext("{*}" + k) for k in fields) ==
            ("payload.bin", "GLACIER", str(fixture.SIZE), etag),
            "cold LIST lost source object identity")
    first, last = RANGE
    for headers in ({}, {"range": f"bytes={first}-{last}"}):
        peer.request("GET", OBJECT, 403, query=(("versionId", version),), extra=headers,
                     code="InvalidObjectState")


def require_readable(peer, version, etag, storage_class):
    query = (("versionId", version),)
    headers, body = peer.request("GET", OBJECT, 200, query=query)
    fixture.require_read(headers, body, version, etag, PAYLOAD)
    require(headers.get("x-amz-storage-class", "STANDARD") == storage_class,
            "read returned the wrong storage class")
    first, last = RANGE
    headers, body = peer.request("GET", OBJECT, 206, query=query,
                                 extra={"range": f"bytes={first}-{last}"})
    require(headers.get("content-range") == f"bytes {first}-{last}/{fixture.SIZE}",
            "read returned the wrong range")
    fixture.require_read(headers, body, version, etag, PAYLOAD[first:last + 1])


def generations(peer):
    _, xml = peer.request("GET", DESTINATION, 200, query=VERSIONS)
    listing = ET.fromstring(xml)
    require(listing.findtext("{*}IsTruncated") == "false"
            and not listing.findall("{*}DeleteMarker"), "destination version listing is incomplete")
    return [
        (entry.findtext("{*}Key"), entry.findtext("{*}VersionId"), entry.findtext("{*}IsLatest"))
        for entry in listing.findall("{*}Version")
    ]


def require_remote(peer, path, version, payload, *, current=False):
    query = () if current else (("versionId", version),)
    headers, body = peer.request("GET", path, 200, query=query)
    require(headers.get("x-amz-version-id") == version and body == payload,
            "destination returned the wrong generation or bytes")


def require_inline(path):
    data = path.read_bytes()
    require(len(data) > fixture.SIZE and data.endswith(b"CRNI") and data[:fixture.SIZE] == PAYLOAD,
            "expected the original inline payload on disk")
    return len(data)


def prove_peer_boundaries(binary, source, destination, target, evidence):
    # The CLI deliberately redacts the validation reason. Validate the control
    # first so either negative result can be attributed to its one changed field.
    fixture.offline(binary, configured(source, target), "validate-config")
    invalid = b"configuration error: invalid CAIRN_* environment configuration"
    fixture.offline(binary, configured(source, target, allow_loopback=False), "validate-config",
                    expect_failure=True, error=invalid)
    plaintext = {**target, "endpoint": target["endpoint"].replace("https://", "http://", 1)}
    fixture.offline(binary, configured(source, plaintext), "validate-config",
                    expect_failure=True, error=invalid)
    evidence["rejected_archive_configs"] = 2
    with socket.create_connection(("127.0.0.1", destination.port), timeout=5) as connection:
        try:
            destination.tls.wrap_socket(connection, server_hostname="localhost").close()
        except ssl.SSLCertVerificationError as error:
            require(error.verify_code == 62, "destination TLS failed for a reason other than hostname")
            evidence["hostname_mismatch_rejections"] = 1
        else:
            raise RuntimeError("destination accepted the wrong TLS hostname")
    destination.request("GET", DESTINATION, 403, query=LIST,
                        credentials=(destination.access, secrets.token_hex(32)),
                        code="SignatureDoesNotMatch")
    evidence["invalid_signed_requests_rejected"] = 1


def transition(binary, directory, source, destination, target, evidence):
    prove_peer_boundaries(binary, source, destination, target, evidence)
    faults = (
        # Default trust must reject the self-signed peer; no second cert or clock needed.
        ("untrusted_ca", {**target, "ca_path": None}),
        ("wrong_secret", {**target, "secret": secrets.token_hex(32)}),
    )
    env = configured(source, target)
    fixture.offline(binary, env, "bootstrap")
    with source.serving(binary, env):
        versioned(source, SOURCE)
        headers, _ = source.request("PUT", OBJECT, 200, body=PAYLOAD,
                                    extra={"content-type": "application/octet-stream"})
        version, etag = headers.get("x-amz-version-id"), headers.get("etag")
        require(version not in {None, "", "null"} and etag, "source PUT lacks a named version or ETag")
        bucket = directory / "source" / SOURCE[1:]
        objects = [path for path in bucket.iterdir() if re.fullmatch(r"[0-9a-f]{32}", path.name)]
        require(len(objects) == 1, "source needs exactly one immutable file")
        path = objects[0]
        evidence["source_inline_file_bytes"] = require_inline(path)
        inode = path.stat().st_ino
    for index, (fault, rejected_target) in enumerate(faults):
        with source.serving(binary, configured(source, rejected_target)) as process:
            if index == 0:
                source.request("PUT", SOURCE, 204, query=(("lifecycle", ""),),
                               body=fixture.transition_rule())
            wait_for(f"{fault} archive attempt", lambda: source.metric("operations", "result", "error"),
                     process, 20)
            require_readable(source, version, etag, "STANDARD")
            require_inline(path)
            require(path.stat().st_ino == inode and not generations(destination),
                    "failed archive attempt changed a source file or published a destination version")
            evidence[f"{fault}_archive_attempt_rejected"] = 1

    with source.serving(binary, env) as process:
        wait_for("verified GLACIER transition and CRNA exchange",
                 lambda: (object_head(source, version, etag).get("x-amz-storage-class") == "GLACIER"
                          and path.read_bytes().endswith(b"CRNA")), process, 30)
        wait_for("transition and eviction counters",
                 lambda: (source.metric("operations", "result", "transition")
                          and source.metric("operations", "result", "evicted")
                          and source.metric("verified_bytes", "action", "transition")), process, 5)
        evidence["transitions"] = source.metric("operations", "result", "transition")
        evidence["evictions"] = source.metric("operations", "result", "evicted")
        evidence["transition_verified_bytes"] = source.metric("verified_bytes", "action", "transition")
        require(evidence["transitions"] == evidence["evictions"] == 1
                and evidence["transition_verified_bytes"] == fixture.SIZE,
                "archive counters do not confirm one fully verified eviction")
        stub = path.read_bytes()
        require(4 < len(stub) < fixture.SIZE and path.stat().st_ino != inode,
                "source payload was not replaced by a compact stub")
        require(not any(PAYLOAD[offset:offset + 64] in stub
                        for offset in range(0, fixture.SIZE, 64)), "stub contains payload fragments")
        evidence["source_stub_bytes"] = len(stub)
        require_cold(source, version, etag)
        evidence["cold_source_checks"] = 1
    fixture.check_accounting(env, 1)
    return env, path, stub, version, etag


def install_decoy(destination, source_env, version, evidence):
    rows = generations(destination)
    require(len(rows) == 1, "transition did not produce exactly one destination generation")
    key, pinned, latest = rows[0]
    require(key is not None and fixture.DEST_PATH.fullmatch(f"{DESTINATION}/{key}")
            and pinned not in {None, "", "null"} and latest == "true",
            "destination generation is not a named archive object")
    with closing(sqlite3.connect(Path(source_env["CAIRN_DB_PATH"]).as_uri() + "?mode=ro", uri=True)) as db:
        receipt = db.execute("SELECT cold_locator FROM archive_receipts WHERE version_id=?",
                             (version,)).fetchone()
    require(receipt is not None, "archive receipt is missing")
    locator = json.loads(receipt[0])
    require((locator["remote_key"], locator["remote_version"]) == (key, pinned),
            "source receipt is pinned to a different destination generation")
    evidence["pinned_receipts"] = 1
    path = f"{DESTINATION}/{key}"
    require_remote(destination, path, pinned, PAYLOAD)
    destination.request("PUT", path, 412, body=DECOY, extra={"if-none-match": "*"},
                        code="PreconditionFailed")
    require(generations(destination) == rows, "conditional PUT created an extra version")
    evidence["conditional_put_rejections"] = 1
    headers, _ = destination.request("PUT", path, 200, body=DECOY)
    decoy = headers.get("x-amz-version-id")
    require(decoy not in {None, "", "null", pinned}, "decoy lacks a new named generation")
    require_remote_history(destination, path, pinned, decoy, evidence)
    return path, pinned, decoy


def require_remote_history(destination, path, pinned, decoy, evidence):
    key = path.removeprefix(DESTINATION + "/")
    rows = generations(destination)
    require(len(rows) == 2 and set(rows) == {(key, pinned, "false"), (key, decoy, "true")},
            "destination did not retain exactly both generations with the decoy current")
    require_remote(destination, path, decoy, DECOY, current=True)
    require_remote(destination, path, pinned, PAYLOAD)
    evidence["destination_versions"] = 2


def require_offline(destination):
    try:
        destination.request("GET", "/readyz", 200, unsigned=True)
    except ConnectionRefusedError:
        return
    raise RuntimeError("archive listener is still available")


def run(binary, sha, evidence):
    with binary.open("rb") as handle:
        require(hashlib.file_digest(handle, "sha256").hexdigest() == sha, "binary SHA-256 mismatch")
    evidence["binary_identity_verified"] = 1
    with tempfile.TemporaryDirectory(prefix="cairn-archive-peer-") as temporary:
        directory = Path(temporary)
        destination = Peer(directory / "destination")
        fixture.offline(binary, destination.env, "bootstrap")
        with destination.serving(binary):
            source = Peer(directory / "source")
            require(source.port != destination.port, "fixture listeners must be distinct")
            evidence["distinct_nodes"] = 2
            versioned(destination, DESTINATION)
            target = {
                "endpoint": f"https://127.0.0.1:{destination.port}",
                "region": "us-east-1",
                "bucket": fixture.DEST_BUCKET,
                "access_key": destination.access,
                "secret": destination.secret,
                "ca_path": str(TLS / "fixture.crt"),
                "evict_local": True,
            }
            env, path, stub, version, etag = transition(
                binary, directory, source, destination, target, evidence,
            )
            remote_path, pinned, decoy = install_decoy(destination, env, version, evidence)
            snapshot = directory / "snapshot"
            fixture.offline(binary, env, "backup", snapshot)
            require((snapshot / "manifest.json").is_file() and path.read_bytes() == stub,
                    "cold backup did not complete without changing the source stub")
            require_inline(snapshot / "blobs" / path.parent.name / path.name)
            evidence["cold_backups_verified"] = 1

        require_offline(destination)
        failed = directory / "outage-backup"
        fixture.offline(binary, env, "backup", failed, expect_failure=True)
        require(not (failed / "manifest.json").exists() and path.read_bytes() == stub,
                "unavailable provider allowed backup publication or changed the source stub")
        evidence["outage_backups_rejected"] = 1
        with source.serving(binary, env) as process:
            require_cold(source, version, etag)
            evidence["cold_source_checks"] += 1
            query = (("versionId", version), ("restore", ""))
            source.request("POST", OBJECT, 202, query=query, body=fixture.RESTORE_XML)
            wait_for("restore attempt during destination outage",
                     lambda: source.metric("operations", "result", "error"), process, 20)
            source.request("POST", OBJECT, 409, query=query, body=fixture.RESTORE_XML,
                           code="RestoreAlreadyInProgress")
            require(object_head(source, version, etag).get("x-amz-restore", "")
                    .startswith('ongoing-request="true"') and path.read_bytes() == stub,
                    "offline restore escaped pending state or replaced the stub")
            require_cold(source, version, etag)
            evidence["cold_source_checks"] += 1
            evidence["pending_restores_verified"] = 1
            with destination.serving(binary):
                wait_for("restore from the pinned destination generation",
                         lambda: object_head(source, version, etag).get("x-amz-restore", "")
                         .startswith('ongoing-request="false"'), process, 30)
                require_inline(path)
                wait_for("restore verification counter",
                         lambda: source.metric("verified_bytes", "action", "restore"), process, 5)
                evidence["restore_verified_bytes"] = source.metric("verified_bytes", "action", "restore")
                require(evidence["restore_verified_bytes"] == fixture.SIZE,
                        "restore counters do not confirm verification of all bytes")
                require_remote_history(destination, remote_path, pinned, decoy, evidence)
            require_offline(destination)
            require_readable(source, version, etag, "GLACIER")
            evidence["archive_restores_verified"] = 1

        fixture.check_accounting(env, 1)
        restored = Peer(directory / "restored", master=source.master,
                        credentials=(source.access, source.secret), listen_port=source.port)
        fixture.offline(binary, restored.env, "restore", snapshot)
        require_offline(destination)
        with restored.serving(binary):
            require_offline(destination)
            require_readable(restored, version, etag, "STANDARD")
        fixture.check_accounting(restored.env, 1)
        evidence["offline_snapshot_restores_verified"] = 1
        evidence["exact_read_range_bytes"] = RANGE[1] - RANGE[0] + 1


def write_report(path, evidence):
    # All keys are fixed labels and all values are numeric. Publish in one rename.
    handle = tempfile.NamedTemporaryFile(mode="w", encoding="ascii", dir=path.parent,
                                         prefix=".archive-peer-", delete=False)
    temporary = Path(handle.name)
    try:
        with handle:
            json.dump(evidence, handle, indent=2, sort_keys=True)
            handle.write("\n")
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def sha256_arg(value):
    if not re.fullmatch(r"[0-9a-fA-F]{64}", value):
        raise argparse.ArgumentTypeError("expected a 64-digit hexadecimal SHA-256")
    return value.lower()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True, type=Path)
    parser.add_argument("--sha256", required=True, type=sha256_arg, help="expected SHA-256 of --bin")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    def terminate(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, terminate)
    evidence = {"passed": 0}
    try:
        run(args.bin.resolve(), args.sha256, evidence)
        evidence["passed"] = 1
    except RuntimeError as error:
        parser.exit(1, f"archive peer: {error}\n")
    except (OSError, ValueError, KeyError, sqlite3.Error, ET.ParseError, http.client.HTTPException,
            subprocess.TimeoutExpired, KeyboardInterrupt) as error:
        parser.exit(1, f"archive peer: fixture failed ({type(error).__name__})\n")
    finally:
        write_report(args.output, evidence)


if __name__ == "__main__":
    main()
