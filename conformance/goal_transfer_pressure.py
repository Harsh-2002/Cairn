"""Prove slow file transfers retain bounded admission and release permits after resets."""

import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import signal
import socket
import ssl
import struct
import time

from goal_tls import FIXTURES, KEY, get_range, held_download, sample
import sendfile_probe as probe


LIMIT = 4


def pressure(binary, secure):
    cert = FIXTURES / "tls_a.crt"
    setup_tls = transfer_tls = None
    settings = {}
    if secure:
        setup_tls = probe.tls_client_context(cert, ssl.TLSVersion.TLSv1_3)
        transfer_tls = probe.tls_client_context(cert, ssl.TLSVersion.TLSv1_2)
        settings.update(tls_cert=cert, tls_key=FIXTURES / "tls_a.key", tls_context=setup_tls)
    transport = "ktls" if secure else "plain"
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port = free.getsockname()[1]
    # Kernel TLS may buffer an entire 8 MiB transfer before the reset. Use
    # the 16 MiB rotation fixture and check again immediately before aborting.
    payload = os.urandom(16 * probe.MIB)

    def prepare(node):
        with probe.PooledConnection(port, setup_tls) as setup:
            node.request(setup, "PUT", "", 200)
        with probe.PooledConnection(port, setup_tls) as setup:
            node.request(setup, "PUT", KEY, 200, body=payload)

    with probe.running_node(binary, port, "transfer-pressure", probe.READ_FLOOR,
                            read_slots=LIMIT, prepare=prepare, **settings) as node:
        before = node.measure()
        for wave in range(1, 4):
            with ExitStack() as slow:
                for _ in range(LIMIT):
                    client = slow.enter_context(probe.PooledConnection(port, transfer_tls))
                    client.connect()
                    slow.enter_context(held_download(node, client, payload))
                    client.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                probe.require(node.infra("/readyz")[0] == 200, "held downloads starved readiness")
                delta = probe.counter_delta(before, node.measure())
                probe.require(sample(delta, probe.SENDS, transport=transport, result="ok") == wave - 1,
                              "a held transfer was incorrectly reported complete")
                if secure:
                    probe.require(sample(delta, probe.KTLS, result="ok") == wave * LIMIT + wave - 1,
                                  "the pressure test requires a verified kernel TLS handoff")
                with probe.PooledConnection(port, setup_tls) as extra:
                    path = f"{node.bucket_path}/{KEY}"
                    headers, _ = probe.signed_headers(extra, node.secret, "GET", path)
                    extra.request("GET", path, headers=headers)
                    with extra.getresponse() as response:
                        probe.require(response.status == 503 and response.read(256) == b"RequestTimeout",
                                      f"expected read-slot timeout, got HTTP {response.status}")
                held = probe.counter_delta(before, node.measure())
                probe.require(sample(held, probe.SENDS, transport=transport, result="ok") == wave - 1
                              and sample(held, probe.SENDS, transport=transport, result="error") == (wave-1) * LIMIT,
                              "fixture did not hold every send through the overload response")
            deadline = time.monotonic() + 10
            while True:
                delta = probe.counter_delta(before, node.measure())
                failures = sample(delta, probe.SENDS, transport=transport, result="error")
                if failures == wave * LIMIT:
                    break
                probe.require(failures < wave * LIMIT and time.monotonic() < deadline,
                              f"wave {wave}: expected {wave * LIMIT} resets, observed {failures}; "
                              f"successful sends={sample(delta, probe.SENDS, transport=transport, result='ok')}")
                time.sleep(0.02)
            with probe.PooledConnection(port, transfer_tls) as healthy:
                get_range(node, healthy, payload, 4096)
                get_range(node, healthy, payload, probe.MIB)
                probe.require(healthy.opened == 1, "recovery lost the pooled connection")
        delta = probe.counter_delta(before, node.measure())
        probe.require(sample(delta, probe.SENDS, transport=transport, result="ok") == 3,
                      "recovery file transfers did not complete")
        probe.require(sample(delta, probe.STREAMS, result="ok") == 3,
                      "recovery short ranges did not stream")
        probe.require(sample(delta, probe.SENDS, transport=transport, result="shutdown") == 0,
                      "unexpected shutdown during pressure")
        print(f"PASS: {transport}, 12 resets, 3 read-slot timeouts, 6 verified recovery ranges")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True, type=Path)
    parser.add_argument("--require-ktls", action="store_true")
    options = parser.parse_args()
    signal.signal(signal.SIGTERM, probe.terminate)
    pressure(options.bin.resolve(), False)
    if options.require_ktls:
        pressure(options.bin.resolve(), True)
