"""Isolated prefill/decode peers. Fabric carries end-to-end TLS, not cleartext KV."""

from contextlib import closing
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
BUCKET = "/kv-tenant-a"
DENIED = "/kv-tenant-b/private"
TOKENS = list(range(kv.BLOCK_TOKENS * kv.MAX_BLOCKS))
CERT = "/lab/tls_a.crt"
INTERRUPT = "cairn_interrupt" in Path("/proc/cmdline").read_text().split()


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


def prepare(admin, bearer):
    with closing(connection()) as client:
        request(client, admin, "PUT", "/kv-tenant-b", b"")
        request(client, admin, "PUT", DENIED, b"not readable by the decoder")
        client.request("POST", "/api/v1/users",
                       json.dumps({"display_name": "kv-reader", "role": "member"}),
                       {"authorization": "Bearer " + bearer, "content-type": "application/json"})
        with client.getresponse() as response:
            check(response.status == 201, f"fixture member creation failed: {response.status}")
            user = json.loads(response.read(8192))
    signer.ACCESS = user["s3_access_key_id"]
    secret = user["s3_secret_key"]
    with closing(connection()) as client:
        request(client, secret, "PUT", BUCKET, b"")
        request(client, secret, "PUT", BUCKET,
                b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
                (("versioning", ""),))
        manifest = {"profile": kv.identity(kv.PROFILE), "blocks": []}
        for key in kv.block_keys(kv.PROFILE, TOKENS):
            body = kv.tensor(key)
            version, _ = request(client, secret, "PUT", BUCKET + "/" + key, body)
            check(version and version != "null", "cache did not publish a named version")
            manifest["blocks"].append({"key": key, "version": version,
                                       "sha256": hashlib.sha256(body).hexdigest()})
        request(client, secret, "PUT", BUCKET + "/manifest", json.dumps(manifest).encode())
        # A later generation must never be joined to the pinned prefix.
        request(client, secret, "PUT", BUCKET + "/" + manifest["blocks"][0]["key"], b"replacement")
    # Out-of-band, ephemeral guest provisioning. Never write credentials to the console.
    with open("/dev/ttyS1", "wb", buffering=0) as channel:
        channel.write(json.dumps([signer.ACCESS, secret]).encode("ascii") + b"\n")
    return secret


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
            secret = prepare(admin, bearer)
            print("PREFILL_OK blocks=8", flush=True)
            relay = subprocess.run(["/lab/relay", "server"], timeout=135)
            check(relay.returncode == (1 if INTERRUPT else 0), "unexpected server relay status")
            with closing(connection()) as conn:
                _, raw = request(conn, secret, "GET", BUCKET + "/manifest")
                check(len(json.loads(raw)["blocks"]) == kv.MAX_BLOCKS, "ordinary HTTPS failed")
            print("HTTPS_OK", flush=True)
        finally:
            process.terminate()
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                raise
        check(process.returncode == 0, "unclean Cairn shutdown")


def decode(conn, secret):
    _, raw = request(conn, secret, "GET", BUCKET + "/manifest")
    manifest = json.loads(raw)
    request(conn, secret, "GET", DENIED, expected=403)
    request(conn, secrets.token_hex(32), "GET", BUCKET + "/manifest", expected=403)
    request(conn, secret, "GET", BUCKET + "/uncached", expected=404)
    print("AUTH_OK tenant_denied=1 bad_signature=1 miss=1", flush=True)

    def fetch(key, version):
        actual, payload = request(conn, secret, "GET", BUCKET + "/" + key,
                                  query=(("versionId", version),))
        check(actual == version, "wrong generation")
        return payload

    blocks = kv.reuse(kv.PROFILE, TOKENS, manifest, fetch)
    keys = kv.block_keys(kv.PROFILE, TOKENS)
    check(len(blocks) == len(keys) == kv.MAX_BLOCKS, "missing KV blocks")
    check(all(block == kv.tensor(key) for key, block in zip(keys, blocks)), "wrong tensor bytes")
    _, latest = request(conn, secret, "GET", BUCKET + "/" + keys[0])
    check(latest == b"replacement", "overwrite did not take effect")
    print(f"KV_OK blocks={len(blocks)} tokens={len(TOKENS)} bytes={sum(map(len, blocks))}", flush=True)


def interrupt(conn, secret, process):
    _, raw = request(conn, secret, "GET", BUCKET + "/manifest")
    block = json.loads(raw)["blocks"][0]
    path = BUCKET + "/" + block["key"]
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


def client():
    signer.ACCESS, secret = json.loads(Path("/lab/member").read_bytes())
    local, relay = socket.socketpair()
    with local, relay:
        with subprocess.Popen(["/lab/relay", "client"], stdin=relay) as process:
            relay.close()
            try:
                with closing(connection(local)) as conn:
                    if INTERRUPT:
                        interrupt(conn, secret, process)
                        return
                    decode(conn, secret)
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


if __name__ == "__main__":
    {"server": server, "client": client}[sys.argv[1]]()
