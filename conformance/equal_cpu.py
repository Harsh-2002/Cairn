"""Linux equal-CPU pacing, isolated cgroup accounting and boundary evidence."""

from collections import deque
import ctypes
import os
from pathlib import Path
import sys
import time


WINDOW_NS = 10_000_000_000
LAUNCH_NS = 12_500_000  # 80 GET/s, even across adjacent windows.


def process_cpu_reader(pid):
    """Get the Linux process CPU clock once; keep polling off procfs."""
    get_id = ctypes.CDLL(None).clock_getcpuclockid
    get_id.argtypes = (ctypes.c_int, ctypes.POINTER(ctypes.c_int))
    get_id.restype = ctypes.c_int
    clock_id = ctypes.c_int()
    error = get_id(pid, ctypes.byref(clock_id))
    if error:
        raise OSError(error, os.strerror(error))
    return lambda: time.clock_gettime_ns(clock_id.value)


def pace(get, read_ticks, read_server_ns, wait_until, warm_wall_ns, tally, on_boundary,
         *, clock=time.monotonic_ns):
    """Spend each window's own CPU budget; score the original process ticks."""
    recent_wall = deque(warm_wall_ns, maxlen=8)
    usage_at_start = read_server_ns()
    initial_ticks = upper = read_ticks()
    start = next_launch = clock()
    feedback_start = start
    lower = upper
    samples = []
    windows = tally["cpu_windows"] = []

    for index in range(6):
        end = start + (index + 1) * WINDOW_NS
        previous_lower, previous_upper = lower, upper
        lower = None
        first = len(samples)
        max_wake_lag = 0
        crossed = 0

        while True:
            spent = read_server_ns() - usage_at_start
            # No inherited CPU debt or credit. After sleeping, re-read spending
            # before issuing work: the server may have done work while idle.
            due = max(next_launch, feedback_start + 10 * spent)
            now = clock()
            cutoff = end - max(recent_wall)
            if max(due, now) >= cutoff:
                candidate = read_ticks()
                before = clock()
                if before <= end:
                    lower = candidate
                break
            if now < due:
                wait_until(due)
                max_wake_lag = max(max_wake_lag, clock() - due)
                continue

            next_launch = now + LAUNCH_NS
            tally["verified_bytes"] += get()
            tally["verified_gets"] += 1
            finished = clock()
            duration = finished - now
            samples.append(duration)
            recent_wall.append(duration)
            crossed += int(finished > end)

        wait_until(end)
        after = clock()
        upper = read_ticks()
        observed = clock()
        # No work is launched between the two reads. Quantized CPU is monotone,
        # so these bounds include the CPU at the nominal wall-clock boundary.
        usage = read_server_ns()
        feedback_start = clock()
        windows.append({
            "gets": len(samples) - first,
            "ticks": upper - previous_upper,
            "ends_before_ns": before - end if lower is not None else None,
            "ends_after_ns": after - end,
            "crossing_gets": crossed,
            "min_ticks": lower - previous_upper if lower is not None else None,
            "max_ticks": upper - previous_lower if previous_lower is not None else None,
            "server_process_cpu_ns": usage - usage_at_start,
            "get_wall_ns": sum(samples[first:]),
            "max_wake_lag_ns": max_wake_lag,
        })
        usage_at_start = usage
        on_boundary()

    tally["elapsed_s"] = (observed - start) / 1e9
    tally["observed_server_ticks"] = upper - initial_ticks
    return samples


def boundaries_valid(windows, hz):
    """Require the entire observed boundary range to satisfy the original gate."""
    return all(w["crossing_gets"] == 0 and w["min_ticks"] is not None
               and w["max_ticks"] is not None
               and w["ends_before_ns"] <= 0 <= w["ends_after_ns"]
               and hz * 0.95 <= w["min_ticks"] <= w["ticks"] <= w["max_ticks"] <= hz * 1.05
               for w in windows)


def cpu_stat(group):
    return {k: int(v) for k, v in
            (line.split() for line in (group / "cpu.stat").read_text().splitlines())}


def cpu_ids(text):
    ids = set()
    for item in text.strip().split(","):
        start, _, end = item.partition("-")
        ids.update(range(int(start), int(end or start) + 1))
    return ids


class IsolatedCpu:
    """Use operator-provisioned, uncapped cgroup-v2 leaves; never change limits."""

    def __init__(self, client, server, root=Path("/sys/fs/cgroup"),
                 topology=Path("/sys/devices/system/cpu")):
        self.client, self.server, self.root = client.resolve(), server.resolve(), root.resolve()
        self.topology = topology
        if (self.client == self.server or self.client.parent != self.server.parent
                or not self.client.is_relative_to(self.root) or self.client == self.root):
            raise ValueError("client and server must be separate sibling cgroup-v2 leaves")
        self.groups = (self.client, self.server, *(p for p in self.client.parents
                                                  if p.is_relative_to(self.root)))
        self.layout = self.read_layout()
        self.check_members(self.client, {os.getpid()})
        self.check_members(self.server, set())

    def read_layout(self):
        snapshot = {}
        for group in self.groups:
            quota_file = group / "cpu.max"
            # The cgroup-v2 root has no cpu.max.
            if group == self.root and not quota_file.is_file():
                continue
            quota = quota_file.read_text().strip()
            if quota.split()[0] != "max":
                raise ValueError(f"equal-CPU leaves need uncapped visible ancestry: {group}")
            snapshot[str(group)] = quota
        client_cpus, server_cpus = (
            cpu_ids((group / "cpuset.cpus.effective").read_text())
            for group in (self.client, self.server)
        )
        client_siblings = set().union(*(cpu_ids(
            (self.topology / f"cpu{cpu}" / "topology/thread_siblings_list").read_text())
            for cpu in client_cpus))
        if client_siblings & server_cpus or client_cpus & server_cpus:
            raise ValueError("client and server require disjoint physical CPUs")
        return {"cpu_max": snapshot, "client_cgroup": str(self.client),
                "server_cgroup": str(self.server), "client_cpus": sorted(client_cpus),
                "server_cpus": sorted(server_cpus)}

    @staticmethod
    def check_members(group, expected):
        actual = {int(pid) for pid in (group / "cgroup.procs").read_text().split()}
        if actual != expected or any(child.is_dir() for child in group.iterdir()):
            raise ValueError(f"unexpected process or sub-cgroup in benchmark leaf: {group}")

    def command(self, command):
        return [sys.executable, "-B", str(Path(__file__).resolve()), str(self.server), *command]

    def sample(self, server_pid):
        self.check_members(self.client, {os.getpid()})
        self.check_members(self.server, {server_pid})
        if self.read_layout() != self.layout:
            raise ValueError("benchmark cgroup CPU layout changed")
        snapshot = {}
        for group in self.groups:
            pressure = group / "cpu.pressure"
            events = group / "memory.events"
            memory_limit = group / "memory.max"
            memory_usage = group / "memory.current"
            snapshot[str(group)] = {
                "cpu_stat": cpu_stat(group),
                "cpu_pressure": pressure.read_text().strip() if pressure.is_file() else None,
                "memory_max": memory_limit.read_text().strip() if memory_limit.is_file() else None,
                "memory_current": int(memory_usage.read_text()) if memory_usage.is_file() else None,
                "memory_events": ({k: int(v) for k, v in (line.split() for line in
                                    events.read_text().splitlines())} if events.is_file() else None),
            }
        return snapshot


if __name__ == "__main__":
    # The spawned child places only itself in the prepared leaf before exec.
    # The existing serving() process handle owns the server PID end to end.
    group, program, *arguments = sys.argv[1:]
    (Path(group) / "cgroup.procs").write_text(str(os.getpid()))
    os.execv(program, [program, *arguments])
