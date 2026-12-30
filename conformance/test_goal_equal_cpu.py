"""Equal-CPU goal coverage; no sockets, daemons, CPU quotas or wall-clock sleeps."""

from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import goal_reads as reads
from equal_cpu import IsolatedCpu, LAUNCH_NS, WINDOW_NS, pace, process_cpu_reader
from goal_reads import cpu_budget_valid, equal_cpu_results, latency_percentiles
from sendfile_probe import MIB


MS = 1_000_000
HZ = 100


class Simulation:
    def __init__(self, shape, *, start_ticks=0, background_percent=0):
        self.shape = shape
        self.now = 0
        self.spent = start_ticks * 10 * MS
        self.background_percent = background_percent
        self.launches = []

    def clock(self):
        return self.now

    def ticks(self):
        return self.spent // (10 * MS)

    def cpu(self):
        return self.spent

    def wait(self, until):
        if until > self.now:
            self.spent += (until - self.now) * self.background_percent // 100
            self.now = until

    def get(self):
        self.launches.append(self.now)
        wall, cpu = self.shape(self.now, len(self.launches))
        self.spent += cpu
        self.now += wall
        return MIB

    def run(self, warm_wall=9 * MS):
        self.tally = {"schema_version": 3, "verified_bytes": 0, "verified_gets": 0}
        self.boundaries = []
        start = self.ticks()
        self.samples = pace(self.get, self.ticks, self.cpu, self.wait, [warm_wall] * 8,
                            self.tally, lambda: self.boundaries.append(self.now), clock=self.clock)
        self.total = self.ticks() - start
        return self.tally


def historical_windows(sim):
    """§44.1 controller at 100 Hz, retaining its original boundary sampling."""
    next_launch = previous = 0
    windows = []
    for index in range(1, 7):
        end = index * WINDOW_NS
        spent = previous
        while True:
            due = max(next_launch, 100 * MS * spent)
            sim.wait(min(due, end))
            if sim.now >= end:
                break
            next_launch = sim.now + LAUNCH_NS
            sim.get()
            spent = sim.ticks()
        spent = sim.ticks()
        windows.append(spent - previous)
        previous = spent
    return windows


class ControllerTests(unittest.TestCase):
    def test_interleaved_pairs_use_measured_cpu_and_keep_tails_unscored(self):
        rows = []
        for pair in range(6):
            names = ("rustls", "ktls-stream", "ktls-sendfile")
            arms = ("rustls", "rustls") if pair == 0 else names if pair % 2 else names[::-1]
            for name in arms:
                # Different spending per GET, with deterministic cost changes.
                cost = {"rustls": 4_000_000, "ktls-stream": 4_600_000, "ktls-sendfile": 3_550_000}[name]
                sim = Simulation(lambda now, index: (9 * MS, cost + 80_000 * (index % 5 - 2)),
                                 start_ticks=7)
                tally = sim.run()
                self.assertTrue(cpu_budget_valid(tally, sim.total, HZ), tally)
                self.assertEqual(sim.total, tally["observed_server_ticks"])
                self.assertEqual(len(sim.boundaries), 6)
                self.assertTrue(all(b - a >= LAUNCH_NS for a, b in zip(sim.launches, sim.launches[1:])))
                self.assertFalse(latency_percentiles(sim.samples, True)["p99"]["valid"])
                rows.append(dict(tally, pair=pair, arm=name, case="native", status="ok",
                                 cpu_ticks_hz=HZ, cpu_ticks={"cairn": sim.total},
                                 cpu_budget_valid=True, object_bytes=MIB, scored_request_errors=0,
                                 scored_netns_active_opens=0, tls_alpn="http/1.1"))
        aa, ratios = equal_cpu_results(rows)
        self.assertEqual(aa, 1)
        self.assertTrue(all(ratio >= 1.10 for ratio in ratios["ktls-sendfile"]))
        self.assertTrue(all(ratio < 1 for ratio in ratios["ktls-stream"]))
        rows[3]["cpu_windows"][0]["min_ticks"] = 94
        with self.assertRaisesRegex(RuntimeError, "unmatched server CPU"):
            equal_cpu_results(rows)
        with self.assertRaisesRegex(RuntimeError, "missing or reordered"):
            equal_cpu_results(rows[:3] + rows[4:])

    def test_boundary_overrun_is_retained_and_does_not_starve_next_window(self):
        def shape(now, _index):
            # Unexpected slow request spanning the first deadline, with a
            # possible scheduling delay and server-side CPU burst.
            if 9_900 * MS <= now < 10_000 * MS:
                return 600 * MS, 80 * MS
            return 9 * MS, 4 * MS

        old = historical_windows(Simulation(shape))
        self.assertGreater(old[0], 105, old)
        self.assertLess(old[1], 95, old)
        sim = Simulation(shape)
        tally = sim.run()
        first, second, third, *_ = tally["cpu_windows"]
        self.assertEqual(first["crossing_gets"], 1, tally)
        self.assertIsNone(first["min_ticks"])
        self.assertIsNone(second["max_ticks"])
        self.assertGreaterEqual(second["ticks"], 95)
        self.assertTrue(95 <= third["min_ticks"] <= third["max_ticks"] <= 105)
        self.assertFalse(cpu_budget_valid(tally, sim.total, HZ))
        self.assertEqual(len(sim.launches), tally["verified_gets"])

    def test_high_client_wall_time_does_not_turn_into_server_cpu(self):
        sim = Simulation(lambda *_: (140 * MS, 4 * MS))
        tally = sim.run(warm_wall=140 * MS)
        self.assertTrue(all(w["ticks"] < 95 for w in tally["cpu_windows"]))
        self.assertFalse(cpu_budget_valid(tally, sim.total, HZ))
        self.assertEqual(tally["verified_bytes"], len(sim.launches) * MIB)

    def test_short_boundary_sample_gap_cannot_repair_a_bad_minute(self):
        windows = [{"gets": 250, "ticks": 103, "min_ticks": 102, "max_ticks": 104,
                    "ends_before_ns": -MS, "ends_after_ns": MS, "crossing_gets": 0}
                   for _ in range(6)]
        tally = {"schema_version": 3, "verified_gets": 1500, "elapsed_s": 60, "cpu_windows": windows}
        self.assertFalse(cpu_budget_valid(tally, 618, HZ))
        for window in windows:
            window.update(ticks=100, min_ticks=99, max_ticks=101)
        self.assertTrue(cpu_budget_valid(tally, 600, HZ))
        tally["elapsed_s"] = 60.601
        self.assertFalse(cpu_budget_valid(tally, 600, HZ))
        tally["elapsed_s"] = 60
        windows[1]["ends_before_ns"] = 1
        self.assertFalse(cpu_budget_valid(tally, 600, HZ))

    def test_actual_spending_while_waiting_is_charged(self):
        shape = lambda *_: (9 * MS, 4 * MS)
        idle = Simulation(shape)
        idle.run()
        busy = Simulation(shape, background_percent=2)
        tally = busy.run()
        self.assertTrue(cpu_budget_valid(tally, busy.total, HZ), tally)
        self.assertLess(len(busy.launches), len(idle.launches) * 0.9)

    def test_10k_tail_floor_is_per_arm(self):
        self.assertFalse(latency_percentiles([1] * 9_999, True)["p99"]["valid"])
        self.assertFalse(latency_percentiles([1] * 10_000, False)["p99"]["valid"])
        self.assertTrue(latency_percentiles([1] * 10_000, True)["p99"]["valid"])

    def test_process_clock_agrees_with_process_time(self):
        read = process_cpu_reader(os.getpid())
        before, sampled, after = time.process_time_ns(), read(), time.process_time_ns()
        self.assertLessEqual(before, sampled)
        self.assertLessEqual(sampled, after)


class DriverTests(unittest.TestCase):
    def test_preserves_all_attempts_and_enforces_ten_percent_on_matched_runs(self):
        for missed in (False, True):
            with self.subTest(missed=missed):
                with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
                    output = Path(directory) / "run.jsonl"
                    argv = ["goal_reads.py", "--baseline", "base", "--experimental", "fast",
                            "--output", str(output), "--equal-cpu", "--suite", "native",
                            "--netns-accounting", "--require-http11-alpn",
                            "--equal-cpu-client-cgroup", "client", "--equal-cpu-server-cgroup", "server"]

                    def arm(_args, row, _payload, _digest, _slots, _rate, name, _path, _work):
                        sim = Simulation(lambda *_: (9 * MS, 3_800_000 if name == "ktls-sendfile" else 4 * MS))
                        row.update(sim.run(), cpu_ticks_hz=HZ, cpu_ticks={"cairn": sim.total},
                                   tls_alpn="http/1.1", scored_netns_active_opens=0)
                        if missed and len(attempts) == 4:
                            row["cpu_windows"][0]["min_ticks"] = 94
                        row["cpu_budget_valid"] = cpu_budget_valid(row, sim.total, HZ)
                        attempts.append(row)

                    attempts = []
                    failure = "missed the requested load gate" if missed else "gain is below 10%"
                    with (patch.object(sys, "argv", argv + ["--work-dir", directory]),
                          patch.object(reads, "IsolatedCpu"),
                          patch.object(reads, "binary_hash", side_effect=("base", "fast")),
                          patch.object(reads, "run_arm", side_effect=arm),
                          redirect_stdout(io.StringIO()),
                          self.assertRaisesRegex(RuntimeError, failure)):
                        reads.main()
                    persisted = [json.loads(line) for line in output.read_text().splitlines()]
                    self.assertEqual(len(persisted), 17)
                    self.assertEqual([row["arm"] for row in persisted], [row["arm"] for row in attempts])
                    self.assertEqual(sum(row["status"] == "cpu_unmatched" for row in persisted), int(missed))


class IsolationTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent)
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name) / "cg"
        parent = self.root / "bench"
        self.client = parent / "client"
        self.server = parent / "server"
        self.topology = Path(scratch.name) / "cpu"
        self.pid = 8000
        for group in (self.root, parent, self.client, self.server):
            group.mkdir()
            (group / "cpu.stat").write_text("usage_usec 10\nnr_throttled 0\n")
            (group / "cgroup.procs").write_text("")
            (group / "memory.events").write_text("oom 0\n")
        for group in (parent, self.client, self.server):
            (group / "cpu.max").write_text("max 100000\n")
        (self.client / "cgroup.procs").write_text(f"{os.getpid()}\n")
        (self.client / "cpuset.cpus.effective").write_text("0\n")
        (self.server / "cpuset.cpus.effective").write_text("2-3\n")
        topo = self.topology / "cpu0/topology"
        topo.mkdir(parents=True)
        (topo / "thread_siblings_list").write_text("0-1\n")

    def isolation(self):
        return IsolatedCpu(self.client, self.server, self.root, self.topology)

    def test_reports_each_leaf_and_ancestors_and_refuses_contamination(self):
        isolation = self.isolation()
        (self.server / "cgroup.procs").write_text(f"{self.pid}\n")
        (self.server / "cpu.stat").write_text("usage_usec 1000000\nnr_throttled 2\n")
        sample = isolation.sample(self.pid)
        self.assertEqual(sample[str(self.server)]["cpu_stat"]["nr_throttled"], 2)
        self.assertEqual(sample[str(self.client)]["cpu_stat"]["nr_throttled"], 0)
        self.assertIn(str(self.root), sample)
        (self.server / "cgroup.procs").write_text(f"{self.pid}\n{self.pid + 1}\n")
        with self.assertRaisesRegex(ValueError, "unexpected process"):
            isolation.sample(self.pid)

    def test_rejects_shared_quota_even_with_unlimited_leaf_limits(self):
        (self.client.parent / "cpu.max").write_text("125000 100000\n")
        with self.assertRaisesRegex(ValueError, "uncapped visible ancestry"):
            self.isolation()

    def test_rejects_smt_siblings_and_sub_cgroups(self):
        cpus = self.server / "cpuset.cpus.effective"
        cpus.write_text("1\n")
        with self.assertRaisesRegex(ValueError, "disjoint physical CPUs"):
            self.isolation()
        cpus.write_text("2\n")
        (self.server / "child").mkdir()
        with self.assertRaisesRegex(ValueError, "sub-cgroup"):
            self.isolation()


if __name__ == "__main__":
    unittest.main()
