"""Bounded retry and recovery drill using only a disposable loopback archive."""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import secrets
import signal
import tempfile
import time
from urllib.parse import parse_qs, urlsplit

import archive_restore as fixture
from goal_compare import benchmark_lock
from goal_reads import binary_hash


COUNT = 16


class Provider(fixture.ArchiveHandler):
    def do_PUT(self):
        if (not fixture.DEST_PATH.fullmatch(self.path)
                or self.headers.get("If-None-Match") != "*"
                or self.headers.get("Content-Length") != str(fixture.SIZE)
                or "Transfer-Encoding" in self.headers):
            return self.reply(400)
        body = self.rfile.read(fixture.SIZE)
        if len(body) != fixture.SIZE:
            return self.reply(400)
        with self.server.state_lock:
            if self.path in self.server.versions or len(self.server.versions) >= COUNT:
                return self.reply(412)
            self.server.versions[self.path] = (secrets.token_hex(12), body)
        self.reply(200, self.server.versions[self.path][0])

    def do_GET(self):
        target = urlsplit(self.path)
        with self.server.state_lock:
            version, body = self.server.versions.get(target.path, (None, None))
            if not version or parse_qs(target.query) != {"versionId": [version]}:
                return self.reply(404)
            if self.server.corrupt.is_set():
                self.server.failed_reads[target.path] += 1
                body = bytes([body[0] ^ 1]) + body[1:]
            else:
                self.server.verified_reads[target.path] += 1
        self.reply(200, version, body)


def exercise(binary, directory, endpoint, archive):
    endpoint.versions = {}
    endpoint.failed_reads = Counter()
    endpoint.verified_reads = Counter()
    secret = secrets.token_hex(32)
    source = directory / "node"
    port, env = fixture.node_env(source, archive, secrets.token_hex(32), secret)
    fixture.offline(binary, env, "bootstrap")
    bucket = fixture.SOURCE_BUCKET
    objects = []

    def call(method, path, expected, **kwargs):
        return fixture.request(port, secret, method, path, expected, **kwargs)

    def all_failed_twice():
        with endpoint.state_lock:
            return (len(endpoint.failed_reads) == COUNT
                    and min(endpoint.failed_reads.values()) >= 2)

    def remaining():
        return sum(call("HEAD", path, 200, query=query)[0].get("x-amz-restore", "")
                   .startswith('ongoing-request="true"') for path, query, _ in objects)

    with fixture.serving(binary, env, port, crash_on_exit=True) as process:
        call("PUT", bucket, 200)
        call("PUT", bucket, 200, query=(("versioning", ""),),
             body=b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
        for i in range(COUNT):
            path = f"{fixture.OBJECT}-{i:02d}"
            body = hashlib.shake_256(path.encode()).digest(fixture.SIZE)
            headers, _ = call("PUT", path, 200, body=body)
            objects.append((path, (("versionId", headers["x-amz-version-id"]),), body))
        call("PUT", bucket, 204, query=(("lifecycle", ""),), body=fixture.transition_rule())

        def all_cold():
            files = list((source / bucket[1:]).glob("?" * 32))
            return len(files) == COUNT and all(f.read_bytes().endswith(b"CRNA") for f in files)

        fixture.wait_for("all local stubs", all_cold, process, 60)
        endpoint.corrupt.set()
        for path, query, _ in objects:
            call("POST", path, 202, query=(*query, ("restore", "")), body=fixture.RESTORE_XML)
        fixture.wait_for("two rejected readbacks per version", all_failed_twice, process, 60)
        fixture.require(remaining() == COUNT and all_cold(), "failed readback released a version")
        for path, query, _ in objects:
            call("GET", path, 403, query=query, code="InvalidObjectState")
    with fixture.serving(binary, env, port) as process:
        fixture.require(remaining() == COUNT, "pending queue did not survive SIGKILL")
        with endpoint.state_lock:
            rejected = sum(endpoint.failed_reads.values())
            before = endpoint.verified_reads.copy()
            start = time.monotonic()
            endpoint.corrupt.clear()
        fixture.wait_for("drain after recovery", lambda: remaining() == 0, process, 60)
        for path, query, expected in objects:
            _, body = call("GET", path, 200, query=query)
            fixture.require(body == expected, "restored bytes crossed version boundaries")
        seconds = time.monotonic() - start
        with endpoint.state_lock:
            reads = endpoint.verified_reads - before
            fixture.require(set(reads) == set(endpoint.versions) and len(reads) == COUNT,
                            "replay skipped a pinned version")
            return dict(binary_sha256=binary_hash(binary), versions=COUNT, bytes_each=fixture.SIZE,
                        rejected=rejected, good_reads_before=sum(before.values()),
                        good_reads_after=sum(reads.values()), drain_and_verify_s=seconds)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, required=True)
    args = parser.parse_args()
    with benchmark_lock(), tempfile.TemporaryDirectory(prefix="archive-queue-") as temp:
        directory = Path(temp).resolve()
        with fixture.archive_endpoint(directory, Provider) as (endpoint, archive):
            print(json.dumps(exercise(args.bin.resolve(), directory, endpoint, archive)))


if __name__ == "__main__":
    def terminate(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, terminate)
    main()
