"""Interrupt archive rename, durable replacement, restore publication and expiry."""

import argparse
from collections import Counter
from contextlib import closing
import fcntl
import http.client
import json
from pathlib import Path
import secrets
import signal
import sqlite3
import tempfile

import archive_restore as fixture
from goal_archive_queue import Provider


def require_locked(path):
    with path.open("rb") as file:
        try:
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
    raise RuntimeError("archive exchange did not hold the expected inode lock")


def drill(binary, root, endpoint, archive, phase):
    endpoint.versions = {}
    endpoint.failed_reads = Counter()
    endpoint.verified_reads = Counter()
    secret = secrets.token_hex(32)
    data = root / "source"
    port, env = fixture.node_env(data, archive, secrets.token_hex(32), secret)
    paused = {**env, "FAILPOINTS": f"archive_{phase}_replace=pause"}
    fixture.offline(binary, env, "bootstrap")
    bucket, key = fixture.SOURCE_BUCKET, fixture.OBJECT

    def call(method, path, expected, **kwargs):
        return fixture.request(port, secret, method, path, expected, **kwargs)

    def witness(process, suffix):
        observed = scratch if phase == "before" else path
        fixture.wait_for("locked archive replacement",
                         lambda: observed.is_file() and observed.read_bytes().endswith(suffix),
                         process, 30)
        require_locked(observed)
        if phase == "before":
            require_locked(path)
        call("GET", key, 403, query=query, code="InvalidObjectState")

    with fixture.serving(binary, paused, port, crash_on_exit=True) as process:
        call("PUT", bucket, 200)
        call("PUT", bucket, 200, query=(("versioning", ""),),
             body=b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
        headers, _ = call("PUT", key, 200, body=fixture.PAYLOAD)
        version, etag = headers["x-amz-version-id"], headers["etag"]
        query = (("versionId", version),)
        path, = (data / bucket[1:]).glob("?" * 32)
        scratch = data / ".staging" / (path.name + ".archive.tmp")
        call("PUT", bucket, 204, query=(("lifecycle", ""),), body=fixture.transition_rule())
        witness(process, b"CRNA")

        # Suspending versioning must wait for the physical job. The independent
        # versioning GET remains live; SIGKILL must not commit the waiting request.
        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=1)) as client:
            body = b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>"
            signed, params = fixture.signed_headers(client, secret, "PUT", bucket,
                                                    (("versioning", ""),), body)
            client.request("PUT", bucket + "?" + params, body, signed)
            try:
                response = client.getresponse()
            except TimeoutError:
                pass
            else:
                raise RuntimeError(f"versioning changed or failed during exchange: {response.status}")
            _, config = call("GET", bucket, 200, query=(("versioning", ""),))
            fixture.require(b"<Status>Enabled</Status>" in config, "versioning raced the exchange")
            require_locked(scratch if phase == "before" else path)

    with fixture.serving(binary, env, port) as process:
        _, config = call("GET", bucket, 200, query=(("versioning", ""),))
        fixture.require(b"<Status>Enabled</Status>" in config, "queued config survived process death")
        fixture.wait_for("recovered cold version", lambda: path.read_bytes().endswith(b"CRNA"),
                         process, 30)
        fixture.require_cold(port, secret, endpoint, query, version, etag)
        fixture.require(not scratch.exists(), "stale eviction scratch")
        call("DELETE", bucket, 204, query=(("lifecycle", ""),))
    fixture.check_accounting(env, 1)

    with fixture.serving(binary, paused, port, crash_on_exit=True) as process:
        call("POST", key, 202, query=(*query, ("restore", "")), body=fixture.RESTORE_XML)
        witness(process, b"CRNI")
        headers = fixture.object_head(port, secret, query, version, etag)
        fixture.require(headers.get("x-amz-restore", "").startswith('ongoing-request="true"'),
                        "restore granted reads before directory sync")

    with fixture.serving(binary, env, port) as process:
        fixture.wait_for("resumed restore",
                         lambda: fixture.object_head(port, secret, query, version, etag)
                         .get("x-amz-restore", "").startswith('ongoing-request="false"'), process, 30)
        headers, body = call("GET", key, 200, query=query)
        fixture.require_read(headers, body, version, etag, fixture.PAYLOAD)
        fixture.require(not scratch.exists(), "stale restore scratch")
    fixture.check_accounting(env, 1)
    fixture.require(len(endpoint.versions) == 1, "recovery duplicated the remote object")
    print(f"PASS: SIGKILL {phase} rename on eviction and restore; version, quota and bytes exact")


def stopped_receipt(env, version, endpoint):
    """Check both durable copies before a restart can repair the projection."""
    with closing(sqlite3.connect(Path(env["CAIRN_DB_PATH"]).as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute(
            "SELECT r.cold_locator, o.cold_locator FROM archive_receipts r "
            "JOIN object_versions o USING (bucket_name, key, version_id) "
            "WHERE r.bucket_name=? AND r.key=? AND r.version_id=?",
            (fixture.SOURCE_BUCKET[1:], "payload.bin", version),
        ).fetchall()
    fixture.require(len(rows) == 1 and rows[0][0] and rows[0][0] == rows[0][1],
                    "archive receipt and object index disagree at process exit")
    state = json.loads(rows[0][0])
    fixture.require(state["remote_version"] == fixture.DEST_VERSION
                    and endpoint.object_path == f"/{fixture.DEST_BUCKET}/{state['remote_key']}",
                    "archive destination changed at process exit")
    fixture.check_accounting(env, 1)
    return state["restore"]


def publication_drill(binary, root, endpoint, archive):
    source = root / "source"
    secret = secrets.token_hex(32)
    port, env = fixture.node_env(source, archive, secrets.token_hex(32), secret)
    fixture.offline(binary, env, "bootstrap")

    def stop_at(name, code):
        fault = {**env, "FAILPOINTS": f"archive_{name}=return"}
        return fixture.serving(binary, fault, port, expected_exit=code)

    with fixture.serving(binary, env, port) as process:
        query, version, etag, path, stub = fixture.transition(
            port, secret, process, endpoint, source / fixture.SOURCE_BUCKET[1:],
        )
        fixture.request(port, secret, "DELETE", fixture.SOURCE_BUCKET, 204, query=(("lifecycle", ""),))
    scratch = source / ".staging" / (path.name + ".archive.tmp")
    with stop_at("restore_synced", 86):
        fixture.request(port, secret, "POST", fixture.OBJECT, 202,
                        query=(*query, ("restore", "")), body=fixture.RESTORE_XML)
    fixture.require_inline_payload(path)
    fixture.require(not scratch.exists(), "stale scratch after directory sync")
    fixture.require(stopped_receipt(env, version, endpoint) == {"Restoring": {"days": 1}},
                    "durable bytes alone must not grant reads")

    # Force revalidation to fail on restart, even though the inode contains the full payload.
    endpoint.wrong_version.set()
    reads = endpoint.evidence()[1]
    with stop_at("restore_published", 87) as process:
        fixture.wait_for("two rejected replays", lambda: endpoint.evidence()[1] >= reads + 2, process, 30)
        headers = fixture.object_head(port, secret, query, version, etag)
        fixture.require(headers.get("x-amz-restore", "").startswith('ongoing-request="true"'),
                        "wrong remote version completed restore")
        fixture.request(port, secret, "GET", fixture.OBJECT, 403, query=query, code="InvalidObjectState")
        endpoint.wrong_version.clear()
    grant = stopped_receipt(env, version, endpoint)
    fixture.require("Temporary" in grant and grant["Temporary"]["until"] > 0, "missing temporary grant")
    fixture.require_inline_payload(path)
    endpoint.offline.set()
    with fixture.serving(binary, env, port):
        headers, body = fixture.request(port, secret, "GET", fixture.OBJECT, 200, query=query)
        fixture.require_read(headers, body, version, etag, fixture.PAYLOAD)
        fixture.require_range(port, secret, query, version, etag)
    fixture.require(stopped_receipt(env, version, endpoint) == grant, "restart changed restore deadline")
    fixture.require(endpoint.offline_connections == 0, "published grant depended on the provider")
    endpoint.offline.clear()
    print("PASS: sync alone denied reads; committed grant survived restart and offline full/range GET")

    # Advance only the stopped fixture's deadline. Reclamation itself runs through the live Writer.
    fixture.set_fixture_restore(env, version, {"Temporary": {"until": 86_400_000}})
    endpoint.corrupt.set()
    reads = endpoint.evidence()[1]
    with stop_at("eviction_synced", 88) as process:
        fixture.wait_for("rejected expiry verification", lambda: endpoint.evidence()[1] > reads, process, 30)
        fixture.request(port, secret, "GET", fixture.OBJECT, 403, query=query, code="InvalidObjectState")
        fixture.require_inline_payload(path)
        endpoint.corrupt.clear()
    fixture.require(stopped_receipt(env, version, endpoint) == "Expired", "expiry claim was not durable")
    fixture.require(path.read_bytes() == stub and not scratch.exists(), "wrong stub or orphan after expiry")
    endpoint.offline.set()
    with fixture.serving(binary, env, port) as process:
        fixture.require_cold(port, secret, endpoint, query, version, etag)
        fixture.require(endpoint.offline_connections == 0, "expired stub depended on the provider")
        endpoint.offline.clear()
        fixture.restore(port, secret, process, endpoint, query, version, etag, path, stub)
    fixture.require("Temporary" in stopped_receipt(env, version, endpoint), "lost second restore provenance")
    print("PASS: durable expiry stayed cold offline; exact second restore after lifecycle rule removal")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True, type=Path)
    args = parser.parse_args()
    for phase in ("before", "after"):
        with tempfile.TemporaryDirectory(prefix="cairn-exchange-") as temp:
            root = Path(temp).resolve()
            with fixture.archive_endpoint(root, Provider) as (endpoint, archive):
                drill(args.bin.resolve(), root, endpoint, archive, phase)
    with tempfile.TemporaryDirectory(prefix="cairn-publication-") as temp:
        root = Path(temp).resolve()
        with fixture.archive_endpoint(root) as (endpoint, archive):
            publication_drill(args.bin.resolve(), root, endpoint, archive)


if __name__ == "__main__":
    def terminate(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, terminate)
    main()
