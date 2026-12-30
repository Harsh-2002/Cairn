"""Isolated prefill/decode peers. Fabric carries end-to-end TLS, not cleartext KV."""

from contextlib import ExitStack, closing
import hashlib
import http.client
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import ssl
import subprocess
import sys
import time

import delete_single_key as signer
import kv


PORT = 17443
BUCKETS = ("/kv-tenant-a", "/kv-tenant-b")
TOKENS = list(range(kv.BLOCK_TOKENS * kv.MAX_BLOCKS))
CERT = "/lab/tls_a.crt"
INTERRUPT = "cairn_interrupt" in Path("/proc/cmdline").read_text().split()
LANES = 2 if "cairn_pressure" in Path("/proc/cmdline").read_text().split() else 1
ROUNDS = 3 if LANES == 2 else 1


def check(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def connection(stream=None):
    tls = ssl.create_default_context(cafile=CERT)
    tls.minimum_version = ssl.TLSVersion.TLSv1_3
    if stream is None:
        stream = socket.create_connection(("127.0.0.1", PORT), timeout=20)
    stream.settimeout(45)
    client = http.client.HTTPConnection("127.0.0.1", PORT, timeout=45)
    client.sock = tls.wrap_socket(stream, server_hostname="cairn-test-a")
    # HTTPConnection must never open its own cleartext socket on disconnect.
    client.auto_open = False
    return client


def request(client, secret, method, path, body=None, query=(), expected=200, headers=None):
    signed, params = signer.signed_headers(client, secret, method, path, query, body or b"")
    signed.update(headers or {})
    client.request(method, path + ("?" + params if params else ""), body, signed)
    with client.getresponse() as response:
        check(response.status == expected, f"{method} expected {expected}, got {response.status}")
        payload = response.read(kv.BLOCK_BYTES + 1)
        check(len(payload) <= kv.BLOCK_BYTES, "oversized response")
        if method == "GET" and expected == 200:
            check(response.getheader("content-length") == str(len(payload)), "length mismatch")
        return response.getheader("x-amz-version-id"), payload


def profile(lane):
    return {**kv.PROFILE, "tenant": BUCKETS[lane][1:]}


def prepare(bearer, lane):
    bucket = BUCKETS[lane]
    binding = profile(lane)
    with closing(connection()) as client:
        client.request("POST", "/api/v1/users",
                       json.dumps({"display_name": f"kv-reader-{lane}", "role": "member"}),
                       {"authorization": "Bearer " + bearer, "content-type": "application/json"})
        with client.getresponse() as response:
            check(response.status == 201, f"fixture member creation failed: {response.status}")
            user = json.loads(response.read(8192))
    signer.ACCESS = user["s3_access_key_id"]
    secret = user["s3_secret_key"]
    with closing(connection()) as client:
        request(client, secret, "PUT", bucket, b"")
        request(client, secret, "PUT", bucket,
                b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
                (("versioning", ""),))
        manifest = {"profile": kv.identity(binding), "blocks": []}
        for key in kv.block_keys(binding, TOKENS):
            body = kv.tensor(key)
            version, _ = request(client, secret, "PUT", bucket + "/" + key, body)
            check(version and version != "null", "cache did not publish a named version")
            manifest["blocks"].append({"key": key, "version": version,
                                       "sha256": hashlib.sha256(body).hexdigest()})
        request(client, secret, "PUT", bucket + "/manifest", json.dumps(manifest).encode())
        # A later generation must never be joined to the pinned prefix.
        request(client, secret, "PUT", bucket + "/" + manifest["blocks"][0]["key"], b"replacement")
    return signer.ACCESS, secret


def run_relays(members):
    # Fixed lanes cap the whole lab. The two decoders are independent processes.
    with ExitStack() as stack:
        processes = []
        for lane in range(LANES):
            child = stack.enter_context(subprocess.Popen(["/lab/relay", "server", str(lane)]))
            stack.callback(child.kill)
            processes.append(child)
        deadline = time.monotonic() + 135
        probes = 0
        while any(child.poll() is None for child in processes):
            check(time.monotonic() < deadline, "relay deadline")
            with closing(connection()) as conn:
                conn.request("GET", "/readyz")
                with conn.getresponse() as reply:
                    check(reply.status == 200, "readiness failed under load")
            probes += 1
            time.sleep(0.5)
        for lane, child in enumerate(processes):
            expected = int(INTERRUPT and lane == 0)
            check(child.returncode == expected, "unexpected server relay status")
    for lane, (access, secret) in enumerate(members):
        signer.ACCESS = access
        with closing(connection()) as conn:
            _, raw = request(conn, secret, "GET", BUCKETS[lane] + "/manifest")
            check(len(json.loads(raw)["blocks"]) == kv.MAX_BLOCKS, "ordinary HTTPS failed")
    print(f"HTTPS_OK probes={probes}", flush=True)


def server():
    admin = secrets.token_hex(32)
    env = dict(PATH=os.defpath, CAIRN_API_ADDR=f"127.0.0.1:{PORT}", CAIRN_CONSOLE_ADDR="off",
               CAIRN_TLS_CERT_PATH=CERT, CAIRN_TLS_KEY_PATH="/lab/tls_a.key",
               CAIRN_DATA_DIR="/data", CAIRN_DB_PATH="/data/cairn.db",
               CAIRN_UPDATE_CHECK_ENABLED="false", CAIRN_MASTER_KEY=secrets.token_hex(32),
               CAIRN_ROOT_ACCESS_KEY=signer.ACCESS, CAIRN_ROOT_SECRET_KEY=admin,
               CAIRN_RUNTIME_WORKER_THREADS="2")
    boot = subprocess.check_output(["/lab/cairn", "bootstrap"], env=env,
                                   stderr=subprocess.DEVNULL, timeout=30, text=True)
    bearer = next(line.split("Bearer ")[1].strip() for line in boot.splitlines()
                  if "Authorization: Bearer " in line)
    with subprocess.Popen(["/lab/cairn", "serve"], env=env, stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL) as process:
        try:
            deadline = time.monotonic() + 30
            while process.poll() is None and time.monotonic() < deadline:
                try:
                    with closing(connection()) as conn:
                        conn.request("GET", "/readyz")
                        if conn.getresponse().status == 200:
                            break
                except ConnectionRefusedError:
                    pass
                time.sleep(0.1)
            else:
                raise RuntimeError("Cairn did not become ready")
            if LANES == 1:
                with closing(connection()) as client:
                    request(client, admin, "PUT", BUCKETS[1], b"")
                    request(client, admin, "PUT", BUCKETS[1] + "/manifest", b"private")
            members = [prepare(bearer, lane) for lane in range(LANES)]
            with open("/dev/ttyS1", "wb", buffering=0) as channel:
                channel.write(json.dumps(members).encode("ascii") + b"\n")
            print(f"PREFILL_OK blocks={kv.MAX_BLOCKS * LANES}", flush=True)
            run_relays(members)
        finally:
            print(f"SERVER_STOP requested ms={int(time.monotonic() * 1000)}", flush=True)
            process.terminate()
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                raise
        check(process.returncode == 0, "unclean Cairn shutdown")
        print(f"SERVER_STOP complete ms={int(time.monotonic() * 1000)}", flush=True)


def decode(conn, secret, lane):
    bucket, binding = BUCKETS[lane], profile(lane)
    _, raw = request(conn, secret, "GET", bucket + "/manifest")
    manifest = json.loads(raw)
    request(conn, secret, "GET", BUCKETS[1-lane] + "/manifest", expected=403)
    request(conn, secrets.token_hex(32), "GET", bucket + "/manifest", expected=403)
    request(conn, secret, "GET", bucket + "/uncached", expected=404)
    print(f"AUTH_OK lane={lane} tenant_denied=1 bad_signature=1 miss=1", flush=True)

    def fetch(key, version):
        actual, payload = request(conn, secret, "GET", bucket + "/" + key,
                                  query=(("versionId", version),))
        check(actual == version, "wrong generation")
        return payload

    blocks = kv.reuse(binding, TOKENS, manifest, fetch)
    keys = kv.block_keys(binding, TOKENS)
    check(len(blocks) == len(keys) == kv.MAX_BLOCKS, "missing KV blocks")
    check(all(block == kv.tensor(key) for key, block in zip(keys, blocks)), "wrong tensor bytes")
    _, latest = request(conn, secret, "GET", bucket + "/" + keys[0])
    check(latest == b"replacement", "overwrite did not take effect")
    print(f"KV_OK lane={lane} blocks={len(blocks)} tokens={len(TOKENS)} bytes={sum(map(len, blocks))}", flush=True)


def interrupt(conn, secret, process):
    _, raw = request(conn, secret, "GET", BUCKETS[0] + "/manifest")
    block = json.loads(raw)["blocks"][0]
    path = BUCKETS[0] + "/" + block["key"]
    headers, params = signer.signed_headers(conn, secret, "GET", path, (("versionId", block["version"]),))
    conn.request("GET", path + "?" + params, headers=headers)
    with conn.getresponse() as response:
        check(response.status == 200 and response.getheader("content-length") == str(kv.BLOCK_BYTES),
              "interruption did not target a full GET")
        check(len(response.read(1)) == 1, "no bytes before cancellation")
        process.kill()
        check(process.wait(timeout=10) == -signal.SIGKILL, "relay survived cancellation")
        try:
            tail = response.read()
        except (OSError, http.client.IncompleteRead):
            print("CANCEL_OK incomplete=1", flush=True)
            return
        check(len(tail) < kv.BLOCK_BYTES - 1, "transfer completed before fault")
        print("CANCEL_OK incomplete=1", flush=True)


def decoder(lane):
    signer.ACCESS, secret = json.loads(sys.stdin.buffer.readline())
    local, relay = socket.socketpair()
    with local, relay:
        with subprocess.Popen(["/lab/relay", "client", str(lane)], stdin=relay) as process:
            relay.close()
            try:
                with closing(connection(local)) as conn:
                    if INTERRUPT and lane == 0:
                        interrupt(conn, secret, process)
                        return
                    for _ in range(ROUNDS):
                        decode(conn, secret, lane)
                    # Finish TLS in both directions before closing the socketpair.
                    # Otherwise the peer's close_notify can hit a broken pipe and
                    # a verified body would mask a failed transport completion.
                    with conn.sock.unwrap() as raw:
                        raw.shutdown(socket.SHUT_WR)
                        check(raw.recv(1) == b"", "bytes after TLS close")
                check(process.wait(timeout=15) == 0, "incomplete RDMA transfer")
            finally:
                if process.poll() is None:
                    process.kill()


def client():
    path = Path("/lab/member")
    members = json.loads(path.read_bytes())
    path.unlink()
    check(len(members) == LANES, "wrong credential count")
    with ExitStack() as stack:
        workers = []
        for lane, member in enumerate(members):
            worker = stack.enter_context(subprocess.Popen(
                [sys.executable, "-Bu", __file__, "decode", str(lane)], stdin=subprocess.PIPE))
            stack.callback(worker.kill)
            worker.stdin.write(json.dumps(member).encode("ascii") + b"\n")
            worker.stdin.close()
            workers.append(worker)
        for worker in workers:
            check(worker.wait(timeout=135) == 0, "decoder failed")


if __name__ == "__main__":
    if sys.argv[1] == "decode":
        decoder(int(sys.argv[2]))
    else:
        {"server": server, "client": client}[sys.argv[1]]()
