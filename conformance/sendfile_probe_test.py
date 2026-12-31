"""Offline tests for sendfile benchmark accounting and HTTP framing."""

from collections import Counter
import hashlib
import http.client
import io
import unittest
from unittest.mock import Mock

from sendfile_probe import (
    Node, PooledConnection, counter_delta, parse_counters, sendfile_delta, verify_get, verify_tls_metrics,
)


def metrics(gets=2, sends=1, more=""):
    return (f'cairn_requests_total{{route="s3",method="GET",status="200"}} {gets}\n'
            f'cairn_sendfile_get_total{{transport="plain",result="ok"}} {sends}\n{more}')


class OfflineSocket:
    def __init__(self, response):
        self.response = response
        self.sent = bytearray()

    def makefile(self, _mode):
        return io.BytesIO(self.response)

    def sendall(self, data):
        self.sent.extend(data)

    def close(self):
        pass


class SendfileProbeTest(unittest.TestCase):
    def test_stream_shutdown_is_not_a_successful_fallback(self):
        shutdown = 'cairn_fastio_stream_get_total{result="shutdown"} 1\n'
        before = parse_counters(metrics())
        after = parse_counters(metrics(3, 1, shutdown))
        with self.assertRaisesRegex(RuntimeError, "interrupted by shutdown"):
            sendfile_delta(counter_delta(before, after), 1)

    def test_fallback_is_not_a_get_and_errors_do_not_count_as_success(self):
        before = parse_counters(metrics())
        fallback = 'cairn_sendfile_fallback_total{reason="method"} 7\n'
        after = parse_counters(metrics(5, 3, fallback))
        self.assertEqual(sendfile_delta(counter_delta(before, after), 3), 2)
        for result in ("error", "shutdown"):
            with self.subTest(result=result):
                failed = f'cairn_sendfile_get_total{{transport="plain",result="{result}"}} 1\n'
                with self.assertRaisesRegex(RuntimeError, f"{result}=1"):
                    sendfile_delta(counter_delta(before, parse_counters(metrics(5, 3, failed))), 3)

    def test_missing_invalid_or_duplicate_samples_fail(self):
        with self.assertRaisesRegex(RuntimeError, "missing Cairn request counters"):
            parse_counters("<html>not metrics</html>")
        for value in ("NaN", "-1", "1.2", "bogus"):
            with self.subTest(value=value), self.assertRaisesRegex(RuntimeError, "malformed metrics"):
                parse_counters(metrics(sends=value))
        with self.assertRaisesRegex(RuntimeError, "duplicate metrics"):
            parse_counters(metrics(more='cairn_sendfile_get_total{result="ok",transport="plain"} 1\n'))
        with self.assertRaisesRegex(RuntimeError, "unexpected sendfile series"):
            parse_counters(metrics(more='cairn_sendfile_get_total{result="ok",transport="tls"} 1\n'))

    def test_rejects_reset_disappearance_and_more_sends_than_client_gets(self):
        before = parse_counters(metrics())
        for after in (parse_counters(metrics(1, 1)), parse_counters(metrics().splitlines()[0])):
            with self.subTest(after=after), self.assertRaisesRegex(RuntimeError, "disappeared or decreased"):
                counter_delta(before, after)
        with self.assertRaisesRegex(RuntimeError, "for 1 eligible GETs"):
            sendfile_delta(counter_delta(before, parse_counters(metrics(3, 3))), 1)
        with self.assertRaisesRegex(RuntimeError, "expected 1 successful"):
            sendfile_delta(counter_delta(before, before), 1, exact=1)

    def test_reconcile_rejects_extra_or_wrong_status_get(self):
        before = parse_counters(metrics())
        node = Node(1, None, "offline", "fixture")
        for after in (metrics(4, 2), metrics(3, 2).replace('status="200"', 'status="206"') + metrics(2, 2).splitlines()[0]):
            with self.subTest(after=after):
                node.measure = Mock(return_value=parse_counters(after))
                with self.assertRaisesRegex(RuntimeError, "did not reconcile"):
                    node.reconcile(before, Counter({("GET", 200): 1}))

    def test_get_is_signed_without_a_request_body_or_length(self):
        conn = PooledConnection(1)
        sock = OfflineSocket(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 3\r\n"
                             b"Content-Range: bytes 1-3/5\r\n\r\nabc")
        conn.sock = sock
        node = Node(1, None, "offline", "fixture")
        received = node.request(conn, "GET", "object", 206, size=3,
                                digest=hashlib.sha256(b"abc").digest(), byte_range=(1, 3, 5))
        self.assertEqual(received, 3)
        head, body = bytes(sock.sent).lower().split(b"\r\n\r\n")
        self.assertEqual(body, b"")
        self.assertNotIn(b"content-length:", head)
        self.assertIn(b"authorization: aws4-hmac-sha256 ", head)
        self.assertIn(b"range: bytes=1-3", head)

    def test_short_corrupt_and_wrong_range_bodies_fail(self):
        digest = hashlib.sha256(b"abc").digest()
        cases = ((b"", b"ab", "incomplete GET"),
                 (b"", b"abd", "body differs"),
                 (b"Content-Range: bytes 2-4/5\r\n", b"abc", "wrong GET Content-Range"))
        for headers, body, error in cases:
            with self.subTest(error=error):
                response = http.client.HTTPResponse(OfflineSocket(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n" + headers + b"\r\n" + body))
                response.begin()
                with self.assertRaisesRegex(RuntimeError, error):
                    verify_get(response, 3, digest, None)

    def test_ktls_requires_both_offload_and_completed_sends(self):
        before = parse_counters(metrics())
        offload = 'cairn_ktls_offload_total{result="ok"} 1\n'
        sends = 'cairn_sendfile_get_total{transport="ktls",result="ok"} 2\n'
        for samples, error in ((offload, "expected 2 successful"), (sends, "expected 0 successful"),
                               (offload + sends.replace('"ktls"', '"tls"'), "unexpected sendfile series")):
            with self.subTest(samples=samples), self.assertRaisesRegex(RuntimeError, error):
                verify_tls_metrics(counter_delta(before, parse_counters(metrics(5, 1, samples))), tls12=True)
        delta = counter_delta(before, parse_counters(metrics(5, 1, offload + sends)))
        self.assertTrue(verify_tls_metrics(delta, tls12=True, require_ktls=True))
        with self.assertRaisesRegex(RuntimeError, "TLS 1.3 unexpectedly"):
            verify_tls_metrics(delta, tls12=False)
        with self.assertRaisesRegex(RuntimeError, "unexpected sendfile transport"):
            sendfile_delta(delta, 2)

    def test_no_ktls_engagement_is_a_skip_only_when_optional(self):
        before = parse_counters(metrics())
        after = parse_counters(metrics(5, 1, 'cairn_ktls_offload_total{result="fallback"} 2\n'))
        delta = counter_delta(before, after)
        self.assertFalse(verify_tls_metrics(delta, tls12=False))
        self.assertFalse(verify_tls_metrics(delta, tls12=True))
        with self.assertRaisesRegex(RuntimeError, "REQUIRE_KTLS=1"):
            verify_tls_metrics(delta, tls12=True, require_ktls=True)
        errors = parse_counters(metrics(5, 1, 'cairn_ktls_offload_total{result="error"} 1\n'))
        with self.assertRaisesRegex(RuntimeError, "TLS handshake or kTLS handoff failed"):
            verify_tls_metrics(counter_delta(before, errors), tls12=True)


if __name__ == "__main__":
    unittest.main()
