"""Measure the server's FD count on a fixed clock independent of the slow resource scrape."""

import os
import time


PERIOD = 0.020


def measure_fds(pid, start, deadline, *, clock=time.monotonic, sleep=time.sleep, listdir=os.listdir):
    """Keep bounded aggregates for the three load windows; never backfill missed observations."""
    directory = f"/proc/{pid}/fd"
    third = (deadline - start) / 3
    counts = [0, 0, 0]
    totals = [0, 0, 0]
    previous = due = start
    slot = peak = max_gap = 0
    while True:
        now = clock()
        if now >= deadline:
            break
        if now < due:
            sleep(due - now)
            continue
        depth = len(listdir(directory))
        if not depth:
            raise RuntimeError("empty server FD observation")
        window = min(2, int((now - start) / third))
        totals[window] += depth
        counts[window] += 1
        peak = max(peak, depth)
        max_gap = max(max_gap, now - previous)
        previous = now
        slot = max(slot + 1, int((now - start) / PERIOD) + 1)
        due = start + slot * PERIOD
    max_gap = max(max_gap, deadline - previous)
    if min(counts) < 0.8 * third / PERIOD or max_gap > 1:
        raise RuntimeError(f"incomplete FD samples: counts={counts}, longest gap={max_gap:.3f}s")
    mid, late = (totals[i] / counts[i] for i in (1, 2))
    return {
        "fd_observations": sum(counts),
        "fd_window_counts": counts,
        "fd_max_gap_ms": round(max_gap * 1000, 2),
        "fd_mid": round(mid),
        "fd_late": round(late),
        "fd_climb_pct": round((late - mid) * 100 / mid, 1),
        "fd_peak": peak,
    }
