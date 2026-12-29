"""Hold a pinned provider GET across a conflicting signed S3 request on a private node."""

import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True, type=Path)
    args = parser.parse_args()
    with benchmark_lock():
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
