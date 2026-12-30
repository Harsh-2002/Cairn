"""Offline checks for the manual matched-rate GET driver."""

import unittest
from unittest.mock import Mock, patch

import goal_reads as reads


class GoalReadsTest(unittest.TestCase):
    def test_cpu_breakdown_preserves_identity_and_checks_each_counter(self):
        with patch.object(reads.Path, "read_text", return_value=(
                "87 (worker) part) S " + "0 " * 10 + "13 29 " + "0 " * 6 + "9401")):
            start = reads.cpu_snapshot(87)
        self.assertEqual(reads.cpu_delta(start, (9401, 17, 50)), {"user": 4, "system": 21})
        for end in [(9402, 17, 50), (9401, 12, 50), (9401, 17, 28)]:
            with self.subTest(end=end), self.assertRaises(RuntimeError):
                reads.cpu_delta(start, end)

    def test_native_alpn_is_recorded_and_required_only_when_requested(self):
        peer = Mock()
        peer.version.return_value = "TLSv1.2"
        peer.cipher.return_value = (reads.probe.TLS12_CHACHA[0],)
        for alpn in (None, "h2", "http/1.1"):
            with self.subTest(alpn=alpn):
                peer.selected_alpn_protocol.return_value = alpn
                record = {}
                reads.record_tls_peer(peer, record, native=True, require_http11_alpn=False)
                self.assertEqual(record["tls_alpn"], alpn)
                if alpn == "http/1.1":
                    reads.record_tls_peer(peer, record, native=True, require_http11_alpn=True)
                else:
                    with self.assertRaisesRegex(RuntimeError, "did not negotiate http/1.1 ALPN"):
                        reads.record_tls_peer(peer, record, native=True, require_http11_alpn=True)

    def test_http11_alpn_does_not_replace_native_tls_version_or_cipher_checks(self):
        peer = Mock()
        peer.selected_alpn_protocol.return_value = "http/1.1"
        peer.version.return_value = "TLSv1.3"
        peer.cipher.return_value = ("ECDHE-RSA-AES128-GCM-SHA256",)
        with self.assertRaisesRegex(RuntimeError, "unexpected TLS version"):
            reads.record_tls_peer(peer, {}, native=True, require_http11_alpn=True)
        peer.version.return_value = "TLSv1.2"
        with self.assertRaisesRegex(RuntimeError, "unexpected native TLS cipher"):
            reads.record_tls_peer(peer, {}, native=True, require_http11_alpn=True)

    def test_native_arms_need_the_exact_handoff_and_body_path(self):
        probe = reads.probe
        ktls_ok = (probe.KTLS, (("result", "ok"),))
        stream_ok = (probe.STREAMS, (("result", "ok"),))
        send_ok = (probe.SENDS, (("result", "ok"), ("transport", "ktls")))
        reads.validate_path({ktls_ok: 1, stream_ok: 8}, 8, reads.STREAM, True, 1)
        reads.validate_path({ktls_ok: 1, send_ok: 8}, 8, reads.SEND, True, 1)
        with self.assertRaisesRegex(RuntimeError, "kTLS handoffs"):
            reads.validate_path({send_ok: 8}, 8, reads.SEND, True, 1)
        with self.assertRaisesRegex(RuntimeError, "sendfile GETs"):
            reads.validate_path({ktls_ok: 1, stream_ok: 8}, 8, reads.SEND, True, 1)
        with self.assertRaisesRegex(RuntimeError, "fast-stream completions"):
            reads.validate_path({ktls_ok: 1, stream_ok: 7}, 8, reads.STREAM, True, 1)

    def test_unexpected_fallback_and_transfer_errors_fail(self):
        probe = reads.probe
        reads.validate_path({(probe.FALLBACK, (("reason", "not_object"),)): 2},
                            4, reads.BARE, False, 0)
        with self.assertRaisesRegex(RuntimeError, "GET fallback"):
            reads.validate_path({(probe.FALLBACK, (("reason", "ineligible"),)): 1},
                                4, reads.BARE, False, 0)
        with self.assertRaisesRegex(RuntimeError, "handoff failed"):
            reads.validate_path({(probe.KTLS, (("result", "error"),)): 1},
                                4, reads.BARE, True, 0)

    def test_pace_skips_expired_slots_and_counts_verified_bytes(self):
        now = 0
        issued = []

        def wait_until(deadline):
            nonlocal now
            now = max(deadline, now)

        def get():
            nonlocal now
            issued.append(now)
            now += 2_500_000_000 if len(issued) == 1 else 100_000_000
            return 4096

        tally = {"verified_gets": 0, "verified_bytes": 0, "scored_request_errors": 0}
        with patch.object(reads.time, "monotonic_ns", lambda: now), patch.object(reads, "wait_until", wait_until):
            samples = reads.paced_reads(get, 4, 1, tally)
        self.assertEqual(issued, [0, 2_500_000_000, 3_000_000_000])
        self.assertEqual(len(samples), 3)
        self.assertEqual(tally["verified_bytes"], 3 * 4096)
        self.assertEqual(tally["missed_slots"], 1)
        self.assertEqual(tally["elapsed_s"], 4)

    def test_latency_floors_apply_per_arm_and_require_matched_rate(self):
        samples = [1_000_000] * 9999
        self.assertIsNone(reads.latency_percentiles(samples[:29], True)["p50"]["ms"])
        self.assertEqual(reads.latency_percentiles(samples[:30], True)["p50"]["ms"], 1)
        self.assertIsNone(reads.latency_percentiles(samples, True)["p99"]["ms"])
        self.assertEqual(reads.latency_percentiles(samples + [2_000_000], True)["p99"]["ms"], 1)
        self.assertIsNone(reads.latency_percentiles(samples + [2_000_000], False)["p99"]["ms"])


if __name__ == "__main__":
    unittest.main()
