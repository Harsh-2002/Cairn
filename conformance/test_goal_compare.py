"""Offline checks for the exact campaign plan, Warp scoring, and resume rules."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import goal_compare as goal


START = "2026-12-30T12:00:00Z"


def operation(requests=10, objects=10, errors=0, seconds=10):
    return {"total_requests": requests, "total_objects": objects, "total_errors": errors,
            "start_time": START, "end_time": "2026-12-30T12:00:01Z",
            "throughput": {"measure_duration_millis": seconds * 1000, "start_time": START,
                           "objects": objects, "bytes": 10 * 1048576, "errors": errors}}


def aggregate(**operations):
    return {"v": 2, "final": True, "total": operation(), "by_op_type": operations}


class GoalCompareTest(unittest.TestCase):
    def setUp(self):
        self.cases = {case.name: case for case in goal.CASES}

    def test_matrix_and_destructive_operations_stay_on_owned_loopback_bucket(self):
        self.assertEqual(
            list(self.cases),
            ["put_4k", "put_1m", "get_4k", "get_1m", "head_4k", "list_4k", "mixed_1m",
             "multipart_5m", "multipart_put_5m", "delete_4k"],
        )
        self.assertEqual([case.workers for case in self.cases.values()],
                         [8, 4, 8, 4, 8, 4, 4, 4, 2, 4])
        for case in self.cases.values():
            command = goal.warp_command("warp", case, 14, 18000, "<owned-dir>/warp")
            self.assertEqual(command[2:12], ["--host", "127.0.0.1:18000", "--region", "us-east-1",
                                             "--lookup", "path", "--bucket", "cairn-benchmark",
                                             "--concurrent", str(case.workers)])
            self.assertIn("--noclear", command)
            self.assertIn("14s", command)
        self.assertIn(("--max-keys", "1000"), list(zip(
            self.cases["list_4k"].flags, self.cases["list_4k"].flags[1:])))
        self.assertEqual(self.cases["multipart_put_5m"].flags[-2:], ("--part.concurrent", "2"))
        self.assertEqual(self.cases["delete_4k"].flags,
                         ("--objects", "6000", "--batch", "100", "--list-existing"))

    def test_selected_get_does_not_score_prepare_put(self):
        payload = aggregate(PUT=operation(objects=500), GET=operation(requests=12000))
        result = goal.score(payload, self.cases["get_1m"], "")
        self.assertEqual((result["score"], result["unit"]), (1, "MiB/s"))
        self.assertEqual(result["p99_min_requests_met"], {"GET": True})
        self.assertEqual(result["requests_by_operation"]["GET"], 12000)

    def test_rejects_errors_empty_window_and_wrong_list_cardinality(self):
        for payload, text, expression in (
                (aggregate(GET=operation(errors=1)), "", "operation errors"),
                (aggregate(GET=operation()), "warp: <ERROR> bad request", "operation errors"),
                (aggregate(GET=operation(seconds=0)), "", "too few clean"),
                (aggregate(PUT=operation()), "", "missing successful requests")):
            with self.subTest(expression=expression):
                with self.assertRaisesRegex(ValueError, expression):
                    goal.score(payload, self.cases["get_4k"], text)
        case = self.cases["list_4k"]
        with self.assertRaisesRegex(ValueError, "exactly 1,000"):
            goal.score(aggregate(LIST=operation(objects=2500)), case, "")
        self.assertEqual(goal.score(aggregate(LIST=operation(objects=10000)), case, "")["score"],
                         1000)

    def test_mixed_requires_all_four_operations(self):
        payload = aggregate(GET=operation(), PUT=operation(), DELETE=operation())
        with self.assertRaisesRegex(ValueError, "missing successful requests"):
            goal.score(payload, self.cases["mixed_1m"], "")
        payload["by_op_type"]["STAT"] = operation()
        self.assertEqual(goal.score(payload, self.cases["mixed_1m"], "")["unit"], "ops/s")

    def test_finite_delete_always_uses_untrimmed_delete_envelope(self):
        case = self.cases["delete_4k"]
        for trimmed_seconds in (0, 10):
            payload = aggregate(DELETE=operation(requests=60, objects=6000,
                                                 seconds=trimmed_seconds))
            result = goal.score(payload, case, "")
            self.assertEqual((result["score"], result["scored_seconds"]), (6000, 1))
            self.assertFalse(result["p99_min_requests_met"]["DELETE"])
        with self.assertRaisesRegex(ValueError, "batch/key count"):
            goal.score(aggregate(DELETE=operation(requests=60, objects=5999)), case, "")

    def test_sample_alignment_excludes_prep_and_partial_intervals(self):
        samples = [{"at": n, "server": n, "warp": 2 * n} for n in range(6)]
        self.assertEqual(goal.scored_cpu_samples(samples, 1.5, 2.7),
                         {"seconds_covered": 2, "server": 2, "warp": 4})
        self.assertIsNone(goal.scored_cpu_samples(samples, 1.5, 0.6))

    def test_resume_keeps_complete_pair_but_restarts_interrupted_pair(self):
        def arm(pair, attempt, engine, status="PASS"):
            return {"case": "put_4k", "pair": pair, "attempt": attempt, "engine": engine,
                    "status": status, "score": 2 if engine == "cairn" else 1, "unit": "obj/s"}

        records = [arm(1, 1, "cairn"), arm(1, 1, "rustfs"), arm(2, 1, "rustfs"),
                   arm(2, 1, "cairn", "INCONCLUSIVE")]
        self.assertIsNone(goal.next_attempt(records, "put_4k", 1))
        self.assertEqual(goal.next_attempt(records, "put_4k", 2), 2)
        self.assertEqual(goal.pair_order(2), ("rustfs", "cairn"))
        records.extend([arm(2, 2, "rustfs"), arm(2, 2, "cairn")])
        self.assertIsNone(goal.next_attempt(records, "put_4k", 2))
        self.assertEqual([(pair["attempt"], pair["cairn_over_rustfs"])
                          for pair in goal.pair_results(records, "put_4k")], [(1, 2), (2, 2)])

    def test_record_is_atomic_and_private(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "state.json"
            goal.write_record(path, {"state": "pending"})
            self.assertEqual(path.stat().st_mode & 0o077, 0)
            with patch.object(goal.os, "replace", side_effect=OSError("injected")):
                with self.assertRaises(OSError):
                    goal.write_record(path, {"state": "pass"})
            self.assertEqual(json.loads(path.read_text()), {"state": "pending"})

    def test_root_symlink_and_non_benchmark_location_are_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(ValueError, "/var/tmp/cairn-performance-"):
                goal.private_root(tmp)
            with tempfile.TemporaryDirectory(prefix="cairn-performance-test-", dir="/var/tmp") as root:
                self.assertEqual(goal.private_root(root), Path(root))
                link = Path(root).with_name(Path(root).name + "-link")
                link.symlink_to(root, target_is_directory=True)
                try:
                    with self.assertRaisesRegex(ValueError, "real /var/tmp"):
                        goal.private_root(link)
                finally:
                    link.unlink()


if __name__ == "__main__":
    unittest.main()
