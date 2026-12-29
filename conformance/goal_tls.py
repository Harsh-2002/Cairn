"""Exercise certificate reload and interrupted downloads on a disposable TLS listener.

Run with a Linux fast-io binary: python3 conformance/goal_tls.py --bin PATH --require-ktls
Omit --require-ktls to allow a host that can only exercise the rustls path.
"""

import argparse
from collections import Counter
from contextlib import contextmanager
import hashlib
import http.client
import os
from pathlib import Path
import signal
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import time

from sendfile_probe import (
    KTLS, MIB, READ_FLOOR, SENDS, STREAMS, TLS12_CHACHA, PooledConnection,
    counter_delta, require, running_node, sendfile_delta, signed_headers,
    terminate, tls_client_context, verify_get,
)

FIXTURES = Path(__file__).resolve().parents[1] / "crates/cairn-server/testdata"
AES_CIPHER = "ECDHE-RSA-AES128-GCM-SHA256"
KEY = "large"
SIZE = 16 * MIB


def sample(delta, metric, **labels):
    return delta.get((metric, tuple(sorted(labels.items()))), 0)


def install_fixture(cert, key, suffix):
    for destination, extension in ((cert, "crt"), (key, "key")):
        pending = destination.with_suffix(".new")
        pending.write_bytes((FIXTURES / f"tls_{suffix}.{extension}").read_bytes())
        pending.replace(destination)


def wait_for_rotation(port, context, old_der, new_der):
    deadline = time.monotonic() + 5
    while True:
        with PooledConnection(port, context) as conn:
            conn.connect()
            presented = conn.sock.getpeercert(binary_form=True)
        if presented == new_der:
            return
        require(presented == old_der, "listener presented an unexpected certificate")
        require(time.monotonic() < deadline, "listener did not reload the new certificate")
        time.sleep(0.02)


def connect(conn, expected_der, ciphers):
    conn.connect()
    require(conn.sock.getpeercert(binary_form=True) == expected_der, "wrong TLS certificate")
    require(conn.sock.version() == "TLSv1.2" and conn.sock.cipher()[0] in ciphers,
            "unexpected TLS 1.2 cipher negotiation")


@contextmanager
def held_download(node, conn, body):
    # Keep the receive window small enough that the full fixture cannot be queued.
    conn.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 128 * 1024)
    path = f"{node.bucket_path}/{KEY}"
    headers, _ = signed_headers(conn, node.secret, "GET", path)
    conn.request("GET", path, headers=headers)
    with conn.getresponse() as response:
        require(response.status == 200 and response.version == 11, "held GET did not return HTTP/1.1 200")
        require(response.getheader("content-length") == str(len(body)), "wrong held GET length")
        require(response.peek(1)[:1] == body[:1], "held GET did not deliver the first body byte")
        yield response


def get_range(node, conn, body, length):
    first = 17
    digest = hashlib.sha256(body[first:first + length]).digest()
    node.request(conn, "GET", KEY, 206, size=length, digest=digest,
                 byte_range=(first, first + length - 1, len(body)))


def abort_clients(node, context, new_der, body, offloaded):
    before = node.measure()
    # Leave an incomplete TLS header. The peer must close without sending an HTTP response.
    with socket.create_connection(("127.0.0.1", node.port), timeout=5) as incomplete:
        incomplete.sendall(b"\x16\x03")
        incomplete.shutdown(socket.SHUT_WR)
        require(incomplete.recv(1) == b"", "incomplete handshake returned data")

    with PooledConnection(node.port, context) as conn:
        connect(conn, new_der, TLS12_CHACHA)
        with held_download(node, conn, body):
            conn.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        # Close both HTTPResponse and connection references so the unread GET ends in TCP RST.

    delta = node.reconcile(before, Counter({("GET", 200): 1}))
    require(sample(delta, KTLS, result="error") == int(offloaded),
            "unexpected handshake-error count after the incomplete handshake")
    require(sample(delta, KTLS, result="ok") == int(offloaded),
            "unexpected offload count for the reset client")
    if offloaded:
        sends = {(metric, labels): count for (metric, labels), count in delta.items()
                 if metric == SENDS and count}
        require(sends == {(SENDS, (("result", "error"), ("transport", "ktls"))): 1},
                f"reset did not cancel exactly one kTLS file send: {sends}")
    else:
        sendfile_delta(delta, 0, exact=0, transport="ktls")

    before = node.measure()
    with PooledConnection(node.port, context) as conn:
        connect(conn, new_der, TLS12_CHACHA)
        get_range(node, conn, body, 4096)
        get_range(node, conn, body, 2 * READ_FLOOR)
        require(conn.opened == 1, "streamed range prevented reuse for the next GET")
    delta = node.reconcile(before, Counter({("GET", 206): 2}))
    require(sample(delta, KTLS, result="error") == 0, "healthy client failed after abort")
    require(sample(delta, KTLS, result="ok") == int(offloaded), "unexpected recovery offload count")
    require(sample(delta, STREAMS, result="ok") == int(offloaded), "short range missed streaming")
    sendfile_delta(delta, 1, exact=int(offloaded), transport="ktls")
    print("PASS: interrupted handshake and reset download; next connection streamed and stayed reusable")


def qualify(binary, port, require_ktls):
    cert_a, cert_b = (FIXTURES / f"tls_{suffix}.crt" for suffix in ("a", "b"))
    old_der, new_der = (ssl.PEM_cert_to_DER_cert(cert.read_text()) for cert in (cert_a, cert_b))
    tls13 = tls_client_context(cert_a, ssl.TLSVersion.TLSv1_3)
    tls13.load_verify_locations(cafile=str(cert_b))
    old_tls = tls_client_context(cert_a, ssl.TLSVersion.TLSv1_2)
    new_tls = tls_client_context(cert_b, ssl.TLSVersion.TLSv1_2)
    aes_tls = tls_client_context(cert_b, ssl.TLSVersion.TLSv1_2)
    aes_tls.set_ciphers(AES_CIPHER)
    # PooledConnection uses the A hostname. Trust only the fixture certs and compare exact
    # DER on the rotation probe and data connections that can present B.
    for context in (tls13, new_tls, aes_tls):
        context.check_hostname = False

    body = os.urandom(SIZE)
    digest = hashlib.sha256(body).digest()
    with tempfile.TemporaryDirectory(prefix="cairn-tls-fixtures-") as directory:
        cert, key = Path(directory) / "server.crt", Path(directory) / "server.key"
        install_fixture(cert, key, "a")
        with running_node(binary, port, "goal-tls", READ_FLOOR, tls_cert=cert, tls_key=key,
                          tls_context=tls13) as node:
            with PooledConnection(port, tls13) as setup:
                node.request(setup, "PUT", "", 200)
                node.request(setup, "PUT", KEY, 200, body=body)

            before = node.measure()
            with PooledConnection(port, old_tls) as old:
                connect(old, old_der, TLS12_CHACHA)
                with held_download(node, old, body) as response:
                    pending = counter_delta(before, node.measure())
                    require(sample(pending, SENDS, transport="ktls", result="ok") == 0,
                            "held send finished before reload")
                    install_fixture(cert, key, "b")
                    node.process.send_signal(signal.SIGHUP)
                    wait_for_rotation(port, tls13, old_der, new_der)
                    with PooledConnection(port, new_tls) as new:
                        connect(new, new_der, TLS12_CHACHA)
                        get_range(node, new, body, 4096)
                    verify_get(response, len(body), digest, None)
                get_range(node, old, body, 4096)
                require(old.opened == 1, "reload closed the established TLS connection")
            delta = node.reconcile(before, Counter({("GET", 200): 1, ("GET", 206): 2}))
            offloads = sample(delta, KTLS, result="ok")
            require(offloads in (0, 2), f"expected both ChaCha20 connections to agree, got {offloads} offloads")
            offloaded = offloads == 2
            require(not require_ktls or offloaded, "required kTLS did not engage")
            require(sample(delta, KTLS, result="error") == 0, "TLS reload caused a handshake error")
            require(sample(delta, STREAMS, result="ok") == offloads, "short ranges missed streaming")
            sendfile_delta(delta, 1, exact=int(offloaded), transport="ktls")
            transport = "kTLS" if offloaded else "rustls (kTLS not engaged)"
            print(f"PASS: certificate rotated with a live {transport} download; old and new sockets served exact bytes")

            abort_clients(node, new_tls, new_der, body, offloaded)

            before = node.measure()
            with PooledConnection(port, aes_tls) as conn:
                connect(conn, new_der, (AES_CIPHER,))
                get_range(node, conn, body, 2 * READ_FLOOR)
            delta = node.reconcile(before, Counter({("GET", 206): 1}))
            require(sample(delta, KTLS, result="ok") == sample(delta, KTLS, result="error") == 0,
                    "TLS 1.2 AES did not stay in rustls")
            sendfile_delta(delta, 0, exact=0, transport="ktls")
            print("PASS: TLS 1.2 AES stayed in rustls and streamed an eligible-size range byte-exactly")
            if not offloaded:
                print("SKIP: kernel-only file-send and cancellation assertions; this listener did not engage kTLS")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True, type=Path, help="prebuilt Cairn binary")
    parser.add_argument("--require-ktls", action="store_true", help="fail if kTLS does not engage")
    args = parser.parse_args()
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    qualify(args.bin.resolve(), port, args.require_ktls)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    try:
        main()
    except (RuntimeError, OSError, ValueError, http.client.HTTPException, subprocess.SubprocessError) as error:
        print(f"FAIL: {error}", file=sys.stderr)
        sys.exit(1)
