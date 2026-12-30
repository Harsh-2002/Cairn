"""Kill a disposable failpoints build on either side of the archive rename."""

import argparse
from collections import Counter
from contextlib import closing
import fcntl
import http.client
from pathlib import Path
import secrets
import signal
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True, type=Path)
    args = parser.parse_args()
    for phase in ("before", "after"):
        with tempfile.TemporaryDirectory(prefix="cairn-exchange-") as temp:
            root = Path(temp).resolve()
            with fixture.archive_endpoint(root, Provider) as (endpoint, archive):
                drill(args.bin.resolve(), root, endpoint, archive, phase)


if __name__ == "__main__":
    def terminate(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, terminate)
    main()
