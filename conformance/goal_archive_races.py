"""Hold a pinned provider GET across a conflicting signed S3 request on a private node."""

import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re
import secrets
import signal
import tempfile
import threading

import archive_restore as fixture
from goal_archive_queue import Provider
from goal_compare import benchmark_lock


class PausedProvider(Provider):
    def reply(self, status, version=None, body=b""):
        if self.command == "GET" and status == 200 and self.server.pause.is_set():
            self.server.entered.set()
            if not self.server.release.wait(15):
                self.server.timed_out.set()
                return super().reply(503)
        super().reply(status, version, body)


def race(binary, directory, endpoint, archive, conflict):
    endpoint.versions = {}
    endpoint.failed_reads = Counter()
    endpoint.verified_reads = Counter()
    endpoint.entered = threading.Event()
    endpoint.release = threading.Event()
    endpoint.timed_out = threading.Event()
    endpoint.pause = threading.Event()
    if conflict != "restore-delete":
        endpoint.pause.set()
    secret = secrets.token_hex(32)
    source = directory / "data"
    port, env = fixture.node_env(source, archive, secrets.token_hex(32), secret)
    fixture.offline(binary, env, "bootstrap")
    bucket, path = fixture.SOURCE_BUCKET, fixture.OBJECT

    def call(method, resource, status, **kwargs):
        return fixture.request(port, secret, method, resource, status, **kwargs)

    def worker_errors():
        _, metrics = call("GET", "/metrics", 200)
        match = re.search(rb'^cairn_archive_operations_total\{result="error"\} (\d+)$',
                          metrics, re.MULTILINE)
        return int(match[1]) if match else 0

    def create(payload):
        call("PUT", bucket, 200)
        call("PUT", bucket, 200, query=(("versioning", ""),),
             body=b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
        headers, _ = call("PUT", path, 200, body=payload)
        return (("versionId", headers["x-amz-version-id"]),)

    replacement = b"new bucket incarnation"
    with fixture.serving(binary, env, port) as process:
        query = create(fixture.PAYLOAD)
        rule = fixture.transition_rule()
        if conflict == "expiry-tag":
            yesterday = (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()
            expiration = (
                '<Rule><ID>expire</ID><Filter><Tag><Key>expire</Key><Value>yes</Value></Tag></Filter>'
                f'<Status>Enabled</Status><Expiration><Date>{yesterday}T00:00:00Z</Date></Expiration></Rule>'
            ).encode()
            rule = rule.replace(b"</LifecycleConfiguration>", expiration + b"</LifecycleConfiguration>")
        call("PUT", bucket, 204, query=(("lifecycle", ""),), body=rule)
        if conflict == "restore-delete":
            files = list((source / bucket[1:]).glob("?" * 32))
            fixture.require(len(files) == 1, "expected one local version")
            fixture.wait_for("stub publication", lambda: files[0].read_bytes().endswith(b"CRNA"), process, 30)
            endpoint.pause.set()
            call("POST", path, 202, query=(*query, ("restore", "")), body=fixture.RESTORE_XML)
        try:
            fixture.wait_for("in-flight pinned GET", endpoint.entered.is_set, process, 30)
            errors = worker_errors()
            if conflict == "expiry-tag":
                call("PUT", path, 200, query=(*query, ("tagging", "")),
                     body=b"<Tagging><TagSet><Tag><Key>expire</Key><Value>yes</Value></Tag></TagSet></Tagging>")
            else:
                call("DELETE", path, 204, query=query)
                call("DELETE", bucket, 204)
                new_query = create(replacement)
                fixture.require(query != new_query, "replacement reused a version id")
            fixture.require(not endpoint.timed_out.is_set(), "provider gate timed out before mutation")
        finally:
            endpoint.release.set()
        if conflict == "expiry-tag":
            def has_delete_marker():
                _, body = call("GET", bucket, 200, query=(("versions", ""),))
                return b"<DeleteMarker>" in body
            fixture.wait_for("tag-filtered expiration", has_delete_marker, process, 30)
        else:
            # Prove the worker actually resumed and rejected the stale version.
            # A shutdown that only cancelled the pending request would not test the race.
            fixture.wait_for("rejected stale worker", lambda: worker_errors() > errors, process, 30)
        # Graceful shutdown joins the worker, so the response cannot race the restart assertions.
    with fixture.serving(binary, env, port):
        if conflict == "expiry-tag":
            headers, body = call("GET", path, 200, query=query)
            fixture.require(body == fixture.PAYLOAD and headers.get("x-amz-storage-class") != "GLACIER",
                            "expiration lost priority to archive publication")
        else:
            call("GET", path, 404, query=query, code="NoSuchVersion")
            for selected in ((), new_query):
                headers, body = call("GET", path, 200, query=selected)
                fixture.require(body == replacement and headers.get("x-amz-storage-class") != "GLACIER",
                                "stale worker changed the new bucket")
    fixture.require(len(endpoint.versions) == 1 and not endpoint.timed_out.is_set(),
                    "lost the controlled remote version or missed the conflict window")
    print(f"PASS: {conflict} during provider readback; exact version and class after restart")


def retained_original(binary, directory, endpoint, archive):
    """An expired read grant alone cannot authorize first-time physical eviction."""
    endpoint.versions = {}
    endpoint.failed_reads = Counter()
    endpoint.verified_reads = Counter()
    secret = secrets.token_hex(32)
    source = directory / "retained"
    port, env = fixture.node_env(source, {**archive, "evict_local": False}, secrets.token_hex(32), secret)
    fixture.offline(binary, env, "bootstrap")
    bucket, key = fixture.SOURCE_BUCKET, fixture.OBJECT

    def call(method, path, expected, **kwargs):
        return fixture.request(port, secret, method, path, expected, **kwargs)

    def ready(path, query):
        return call("HEAD", path, 200, query=query)[0].get("x-amz-restore", "").startswith(
            'ongoing-request="false"')

    with fixture.serving(binary, env, port) as process:
        call("PUT", bucket, 200)
        call("PUT", bucket, 200, query=(("versioning", ""),),
             body=b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
        version = call("PUT", key, 200, body=fixture.PAYLOAD)[0]["x-amz-version-id"]
        path, = (source / bucket[1:]).glob("?" * 32)
        inode = path.stat().st_ino
        query = (("versionId", version),)
        # A later key acts as a positive witness that the scanner has already
        # visited the expired original after the restart.
        later = key + "-witness"
        other = call("PUT", later, 200, body=fixture.PAYLOAD)[0]["x-amz-version-id"]
        witness = (("versionId", other),)
        call("PUT", bucket, 204, query=(("lifecycle", ""),), body=fixture.transition_rule())
        fixture.wait_for("both retained receipts",
                         lambda: all(call("HEAD", k, 200)[0].get("x-amz-storage-class") == "GLACIER"
                                     for k in (key, later)), process, 30)
        call("POST", key, 202, query=(*query, ("restore", "")), body=fixture.RESTORE_XML)
        fixture.wait_for("retained restore", lambda: ready(key, query), process, 30)
        call("POST", key, 200, query=(*query, ("restore", "")), body=fixture.RESTORE_XML)
        call("DELETE", bucket, 204, query=(("lifecycle", ""),))
    fixture.set_fixture_restore(env, version, {"Ready": {"until": 86_400_000}}, previous="Ready")
    env["CAIRN_ARCHIVE_TARGET"] = json.dumps(archive)
    reads = sum(endpoint.verified_reads.values())
    with fixture.serving(binary, env, port) as process:
        call("POST", later, 202, query=(*witness, ("restore", "")), body=fixture.RESTORE_XML)
        fixture.wait_for("scan beyond expired retained original", lambda: ready(later, witness), process, 30)
        call("GET", key, 403, query=query, code="InvalidObjectState")
        fixture.require_inline_payload(path)
        fixture.require(path.stat().st_ino == inode, "expiry replaced the retained original")
        fixture.require(sum(endpoint.verified_reads.values()) == reads + 1,
                        "unrequested eviction readback after lifecycle removal")
    print("PASS: expiry revoked access without evicting a retained original after rule removal")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True, type=Path)
    args = parser.parse_args()
    with benchmark_lock():
        with tempfile.TemporaryDirectory(prefix="archive-retained-") as temp:
            directory = Path(temp).resolve()
            with fixture.archive_endpoint(directory, Provider) as (endpoint, archive):
                retained_original(args.bin.resolve(), directory, endpoint, archive)
        for conflict in ("upload-delete", "restore-delete", "expiry-tag"):
            with tempfile.TemporaryDirectory(prefix="archive-race-") as temp:
                directory = Path(temp).resolve()
                with fixture.archive_endpoint(directory, PausedProvider) as (endpoint, archive):
                    race(args.bin.resolve(), directory, endpoint, archive, conflict)


if __name__ == "__main__":
    def terminate(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, terminate)
    main()
