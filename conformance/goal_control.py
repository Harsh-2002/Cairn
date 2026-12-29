"""Run the matched Cairn A/A, A/B, B/A control for the ten Warp workloads.

Use the same constrained Linux namespace, host lock, binaries and settings as
goal_compare.py. Never substitute a control for a missing competitor arm.
"""

import argparse
import hashlib
from pathlib import Path
import signal
import time

import goal_compare as compare


def control(args):
    root = compare.private_root(args.root)
    paths = [args.baseline.resolve(strict=True), args.candidate.resolve(strict=True)]
    args.warp = str(args.warp.resolve(strict=True))
    identities = [compare.common.sha256(path) for path in paths]
    if identities != [args.baseline_sha256, args.candidate_sha256] or paths[0].samefile(paths[1]):
        raise ValueError("unmatched Cairn binaries")
    if identities[0] == identities[1] or compare.common.sha256(args.warp) != compare.PINS["warp"][1]:
        raise ValueError("need distinct builds and the pinned Warp driver")
    args.duration, args.port, args.arm_timeout, args.max_gib = 14, 18000, 520, 8
    deadline = time.monotonic() + 7200
    with compare.benchmark_lock() as lock:
        output = root / "control.json"
        if output.exists() or output.is_symlink():
            raise ValueError("control requires a new output file")
        data = {
            "builds": identities, "warp_sha256": compare.PINS["warp"][1],
            "driver_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "limits": compare.host_limits()[0]["limits"], "arms": [],
        }
        for case in compare.CASES:
            for pair, order in enumerate(((0, 0), (0, 1), (1, 0))):
                for build in order:
                    if deadline - time.monotonic() < args.arm_timeout + 15:
                        raise RuntimeError("control time budget reached")
                    args.cairn = str(paths[build])
                    row = {"case": case.name, "pair": pair, "build": build, "status": "incomplete"}
                    data["arms"].append(row)
                    compare.write_record(output, data)
                    measured = {}
                    compare.run_arm(args, root, case, "cairn", measured, deadline, lock)
                    if measured["host_limits"]["limits"] != data["limits"]:
                        raise RuntimeError("changed resource limits")
                    if measured["durability_before"]["mode"] != "full-metadata":
                        raise RuntimeError("unmatched durability")
                    for key in ("score", "unit", "scored_seconds", "requests_by_operation",
                                "total_operation_errors", "scored_cpu_sample", "peak_rss_bytes",
                                "load_average_before", "load_average_after", "payload_canary_after",
                                "warp_benchdata_sha256", "cgroup_before", "cgroup_after"):
                        row[key] = measured[key]
                    row["latency_ms"] = {
                        op: {k: v for k, v in report["request_latency_ms"].items()
                             if k != "p99" or row["requests_by_operation"].get(op, 0) >= 10000}
                        for op, report in measured["warp_text_report"]["reports"].items()
                        if op in row["requests_by_operation"]
                    }
                    row["status"] = "PASS"
                    compare.write_record(output, data)
                    print(case.name, pair, build, round(row["score"], 3), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("baseline", "candidate", "root", "warp"):
        parser.add_argument("--" + option, required=True, type=Path)
    for option in ("baseline", "candidate"):
        parser.add_argument(f"--{option}-sha256", required=True)
    signal.signal(signal.SIGTERM, lambda *_: signal.raise_signal(signal.SIGINT))
    control(parser.parse_args())
