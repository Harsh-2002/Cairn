"""Adverse evidence cases for the offline readiness decision record."""

from contextlib import redirect_stdout
import io
import unittest

import check_readiness as gate


class ReadinessTests(unittest.TestCase):
    def test_clean_summary_does_not_excuse_missing_cleanup_verification(self):
        report = gate.evidence("soak-load-idle")
        report["terminal_cleanup"]["registered"] -= 1
        report["terminal_cleanup"]["verified"] -= 1
        with self.assertRaisesRegex(ValueError, "cleanup counts"):
            gate.check_endurance(report)

    def test_consistent_components_do_not_excuse_wrong_workload_windows(self):
        report = gate.evidence("soak-load-idle")
        report["load_windows"][-1]["rss_kib"] -= 4096
        report["load_windows"][-1]["anonymous_kib"] -= 4096
        with self.assertRaisesRegex(ValueError, "measured thirds"):
            gate.check_endurance(report)

    def test_shortened_idle_period_cannot_be_reported_as_two_minutes(self):
        report = gate.evidence("soak-load-idle")
        report["post_load"].pop()
        with self.assertRaisesRegex(ValueError, "incomplete idle"):
            gate.check_endurance(report)

    def test_a_missing_memory_component_cannot_be_reported_as_a_plateau(self):
        report = gate.evidence("soak-rss-components")
        report["rss_anon_late_kib"] = 0
        with self.assertRaisesRegex(ValueError, "RSS components"):
            gate.check_memory(report)

    def test_no_alpn_diagnostics_cannot_replace_negotiated_measurements(self):
        with self.assertRaisesRegex(ValueError, "engagement mismatch"):
            gate.check_handshakes(gate.evidence("handshakes-diagnostic")["arms"])

    def test_unsubstantiated_promotion_is_not_a_report_pass(self):
        text = gate.TRACKER.read_text(encoding="utf-8")
        verdicts = gate.verdicts()
        with redirect_stdout(io.StringIO()):
            for wrong in ("Production-ready", "Externally blocked"):
                with self.subTest(wrong=wrong), self.assertRaisesRegex(ValueError, "conflicts"):
                    gate.check_matrix(text.replace("**Failed acceptance**", f"**{wrong}**", 1), verdicts)

    def test_missing_and_duplicate_comparator_are_rejected(self):
        report = gate.evidence("slate-comparison")
        arms = report["arms"]
        for incomplete in (arms[1:], [arms[1], *arms[1:]]):
            with self.assertRaises(ValueError):
                gate.check_scoreboard({"arms": incomplete})

    def test_insufficient_samples_cannot_become_a_tail_claim(self):
        report = gate.evidence("slate-comparison")
        first = next(iter(report["arms"][0]["operations"].values()))
        first["requests"] = 9999
        first["p99_ms"] = 1
        with self.assertRaisesRegex(ValueError, "undersampled"):
            gate.check_scoreboard(report)

    def test_missing_partner_is_distinct_from_recorded_rate_miss(self):
        rows = gate.evidence("matched-reads")["arms"]
        matched, _ = gate.read_ratio(rows, "proxy", "baseline", "sendfile")
        self.assertEqual(matched, 4)
        rows.remove(next(row for row in rows if row["case"] == "proxy" and not row["rate_valid"]))
        with self.assertRaisesRegex(ValueError, "missing or duplicate"):
            gate.read_ratio(rows, "proxy", "baseline", "sendfile")

    def test_a_rate_miss_does_not_hide_a_failed_read(self):
        rows = gate.evidence("matched-reads")["arms"]
        missed = next(row for row in rows if row["case"] == "proxy" and not row["rate_valid"])
        missed["scored_request_errors"] = 1
        with self.assertRaisesRegex(ValueError, "incomplete scored read"):
            gate.read_ratio(rows, "proxy", "baseline", "sendfile")

    def test_inclusive_finalize_cannot_be_used_as_a_sync_measurement(self):
        report = gate.evidence("put-stages")
        with self.assertRaisesRegex(ValueError, "incomplete stage timing"):
            gate.check_attribution(report, detailed=True)

    def test_ring_fallback_is_not_valid_write_evidence(self):
        rows = gate.evidence("writes-full")["arms"]
        candidate = next(row for row in rows if row["arm"]["build"] == "candidate")
        candidate["ring_fds_after"] = 0
        with self.assertRaisesRegex(ValueError, "unverified ring"):
            gate.write_ratio(rows, candidate["arm"]["workload"])

    def test_mixed_connection_reuse_does_not_prove_engagement(self):
        rows = gate.evidence("mixed-pooling", "jsonl")
        self.assertEqual(gate.mixed_evidence(rows), (0, 20_000))
        candidate = next(row for row in rows if row["fast"])
        candidate["sendfile"] = candidate["eligible_gets"]
        with self.assertRaisesRegex(ValueError, "accounting failed"):
            gate.mixed_evidence(rows)
