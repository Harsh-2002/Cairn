"""Clock-controlled FD pressure, leaks and missing observations."""

import statistics
import unittest

from soak_fds import measure_fds


class FdWindowTests(unittest.TestCase):
    def measure(self, depth, *, delay=0):
        now = 0

        def advance(seconds):
            nonlocal now
            now += seconds + delay

        return measure_fds(1, 0, 180, clock=lambda: now, sleep=advance,
                           listdir=lambda _: range(depth(now)))

    def test_periodic_bursts_have_a_stable_mean_and_keep_the_peak(self):
        # A sweep every 1.01s moves in and out of phase with a one-second scrape.
        def burst(t):
            return 265 if (t + 0.5) % 1.01 < 0.12 else 69

        sparse = [statistics.mean(burst(t) for t in range(s, s + 60)) for s in (60, 120)]
        self.assertGreater(sparse[1] - sparse[0], 32)
        result = self.measure(burst)
        self.assertLessEqual(abs(result["fd_late"] - result["fd_mid"]), 2)
        self.assertEqual(result["fd_peak"], 265)
        self.assertEqual(result["fd_window_counts"], [3000] * 3)

    def test_steady_increase_still_crosses_both_limits(self):
        result = self.measure(lambda t: 104 if t >= 120 else 69)
        self.assertGreater(result["fd_late"] - result["fd_mid"], 32)
        self.assertGreater(result["fd_climb_pct"], 25)

    def test_missing_time_cannot_be_replaced_with_catch_up_samples(self):
        with self.assertRaisesRegex(RuntimeError, "incomplete FD samples"):
            self.measure(lambda _: 42, delay=0.050)

    def test_single_long_gap_fails_even_with_high_overall_coverage(self):
        now = 0

        def advance(seconds):
            nonlocal now
            now += seconds
            if 70 <= now < 71.5:
                now = 71.5

        with self.assertRaisesRegex(RuntimeError, "longest gap"):
            measure_fds(1, 0, 180, clock=lambda: now, sleep=advance, listdir=lambda _: range(42))

    def test_empty_fd_directory_is_not_zero_pressure(self):
        with self.assertRaisesRegex(RuntimeError, "empty server FD"):
            self.measure(lambda _: 0)


if __name__ == "__main__":
    unittest.main()
