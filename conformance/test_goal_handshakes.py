"""Offline checks for the fresh HTTPS benchmark's acceptance rules."""

import ssl
import unittest
from unittest.mock import Mock

import goal_handshakes as handshakes
import sendfile_probe as probe


def delta(count, *, candidate):
    counters = {(probe.REQUESTS, (("method", "GET"), ("route", "s3"), ("status", "200"))): count}
    if candidate:
        counters.update({
            (probe.KTLS, (("result", "ok"),)): count,
            (probe.KTLS, (("result", "fallback"),)): 2,
            (probe.STREAMS, (("result", "ok"),)): count,
        })
    return counters


class HandshakeChecks(unittest.TestCase):
    def test_context_keeps_verification_and_disables_tickets(self):
        cert = handshakes.reads.ROOT / "crates/cairn-server/testdata/tls_a.crt"
        context = handshakes.client_context(cert)
        self.assertEqual(context.minimum_version, ssl.TLSVersion.TLSv1_2)
        self.assertEqual(context.maximum_version, ssl.TLSVersion.TLSv1_2)
        self.assertTrue(context.check_hostname)
        self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
        self.assertTrue(context.options & ssl.OP_NO_TICKET)

    def test_tls_checks_resumption_and_requires_alpn_by_default(self):
        sock = Mock(session_reused=False)
        sock.version.return_value = "TLSv1.2"
        sock.cipher.return_value = ("ECDHE-ECDSA-CHACHA20-POLY1305",)
        sock.selected_alpn_protocol.return_value = None
        with self.assertRaisesRegex(handshakes.InvalidRun, "^http11_alpn_not_negotiated$"):
            handshakes.verify_tls(sock, False, {})
        row = {}
        handshakes.verify_tls(sock, True, row)
        self.assertIsNone(row["tls"]["alpn"])
        sock.selected_alpn_protocol.return_value = "h2"
        with self.assertRaisesRegex(handshakes.InvalidRun, "^unexpected_alpn$"):
            handshakes.verify_tls(sock, True, {})
        sock.selected_alpn_protocol.return_value = "http/1.1"
        handshakes.verify_tls(sock, False, {})
        sock.session_reused = True
        with self.assertRaisesRegex(handshakes.InvalidRun, "^resumed_tls_session$"):
            handshakes.verify_tls(sock, False, {})

    def test_exact_baseline_and_candidate_counts(self):
        handshakes.verify_counters(delta(100, candidate=False), 100, False, 2, {})
        row = {}
        handshakes.verify_counters(delta(100, candidate=True), 100, True, 2, row)
        self.assertEqual(row["ktls_offloads"], 100)
        self.assertEqual(row["fast_stream_gets"], 100)

    def test_rejects_missing_offload_extra_fallback_and_transfer_errors(self):
        cases = (
            (probe.KTLS, "ok", 99, "ktls_offload_count_mismatch"),
            (probe.KTLS, "fallback", 3, "unexpected_ktls_fallback"),
            (probe.STREAMS, "error", 1, "tls_or_transfer_error"),
            (probe.STREAMS, "shutdown", 1, "tls_or_transfer_error"),
            (probe.STREAMS, "ok", 99, "fast_stream_count_mismatch"),
            (probe.FALLBACK, "not_object", 1, "unexpected_get_path"),
        )
        for metric, label, count, error in cases:
            with self.subTest(metric=metric, label=label):
                counters = delta(100, candidate=True)
                key = "reason" if metric == probe.FALLBACK else "result"
                counters[(metric, ((key, label),))] = count
                with self.assertRaisesRegex(handshakes.InvalidRun, f"^{error}$"):
                    handshakes.verify_counters(counters, 100, True, 2, {})

    def test_rejects_extra_requests(self):
        counters = delta(100, candidate=True)
        counters[(probe.REQUESTS, (("method", "PUT"), ("route", "s3"), ("status", "200")))] = 1
        with self.assertRaisesRegex(handshakes.InvalidRun, "^s3_request_count_mismatch$"):
            handshakes.verify_counters(counters, 100, True, 2, {})


if __name__ == "__main__":
    unittest.main()
