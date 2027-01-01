"""Reconcile the six promotion decisions with retained evidence, without running load.

Passing this check means the report is supported, NOT that any path is approved.
Changing a verdict requires new evidence and an explicit review of the gates.
"""

import hashlib
import json
import math
from pathlib import Path
import re
from statistics import median
import sys


ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "docs/performance-evidence"
TRACKER = ROOT / "docs/io-archive-goal.md"
CASES = ("put_4k", "put_1m", "get_4k", "get_1m", "head_4k", "list_4k",
         "mixed_1m", "multipart_5m", "multipart_put_5m", "delete_4k")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def evidence(name, extension="json", *, date="2026-12-30"):
    path = EVIDENCE / date[:7] / f"{name}-{date}.{extension}"
    data = path.read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    doc = ROOT / "docs" / ("rdma-research.md" if name.startswith("rdma-") else "benchmarks.md")
    text = doc.read_text(encoding="utf-8")
    require(f"(performance-evidence/{path.relative_to(EVIDENCE).as_posix()})" in text and digest in text,
            f"{name}: missing link or evidence digest mismatch")
    if extension == "txt":
        return data.decode()
    if extension == "jsonl":
        return [json.loads(line) for line in data.splitlines()]
    return json.loads(data)


def check_matrix(text, verdicts):
    require(text.count("### Final readiness matrix\n") == 1, "expected one final readiness matrix")
    matrix = text.split("### Final readiness matrix\n", 1)[1].split("### Milestone log", 1)[0]
    rows = re.findall(r"^\| (\d+)\. ([^|]+) \| \*\*([^*]+)\*\* \|", matrix, re.MULTILINE)
    require([n for n, _, _ in rows] == list("123456") and len(verdicts) == 6,
            "missing, duplicate or unordered matrix row")
    for (number, title, status), (expected, reason) in zip(rows, verdicts, strict=True):
        require(status == expected, f"{title}: verdict {status!r} conflicts with {reason}")
        print(f"{number}. {title}: {status} — {reason}")


def read_ratio(arms, case, control, candidate):
    ratios = []
    for pair in range(1, 6):
        rows = [r for r in arms if r["case"] == case and r["pair"] == pair
                and r["arm"] in (control, candidate)]
        require(len(rows) == 2 and {r["arm"] for r in rows} == {control, candidate},
                f"{case} pair {pair}: missing or duplicate arm")
        for row in rows:
            require(0 < row["verified_gets"] <= row["scheduled_gets"]
                    and row["verified_gets"] + row["missed_slots"] == row["scheduled_gets"]
                    and (not row["rate_valid"] or row["missed_slots"] == 0)
                    and row["verified_bytes"] == row["object_bytes"] * row["verified_gets"]
                    and row["scored_request_errors"] == 0, "incomplete scored read arm")
        if not all(r["rate_valid"] and r["cpu_resolution_ok"] for r in rows):
            continue
        values = {r["arm"]: r["server_plus_proxy_cpu_seconds_per_verified_gib"] for r in rows}
        require(all(math.isfinite(v) and v > 0 for v in values.values()), "invalid CPU/GiB")
        ratios.append(values[candidate] / values[control])
    require(ratios, f"{case}: no matched pairs")
    return len(ratios), median(ratios)


def check_small_guard(arms, rate):
    """A complete candidate arm cannot make an undersampled baseline comparable."""
    rows = [r for r in arms if r["case"] == "guard-4k"]
    require([r["arm"] for r in rows] == ["baseline", "fast-small-read"], "missing small GET control")
    for row in rows:
        count = row["verified_gets"]
        require(row["offered_rps"] == rate and row["object_bytes"] == 4096
                and 0 < count <= 10_000 and count + row["missed_slots"] == row["scheduled_gets"] == 10_000
                and row["verified_bytes"] == count * 4096 and row["scored_request_errors"] == 0,
                "incorrect small GET accounting")
        expected = [] if row["arm"] == "baseline" else [
            {"metric": "cairn_fastio_stream_get_total", "labels": {"result": "ok"}, "delta": count}]
        require(row["transfers"] == expected, "wrong small GET path")
        p99 = row["latency"]["p99"]
        valid = count == 10_000 and abs(count / row["elapsed_s"] / rate - 1) <= 0.02
        require(p99["minimum_samples"] == 10_000 and p99["valid"] == row["rate_valid"] == valid
                and (p99["ms"] > 0 if valid else p99["ms"] is None), "unearned small GET p99")
    if not all(row["rate_valid"] for row in rows):
        return None
    return rows[1]["latency"]["p99"]["ms"] / rows[0]["latency"]["p99"]["ms"]


def check_cpu_split(arms, builds, *, mib=1):
    require(len(arms) == 30, "missing CPU attribution arm")
    count = 240 // mib
    for row in arms:
        ticks = row["cpu_ticks_by_mode"]["cairn"]
        total = row["cpu_ticks"]["cairn"]
        require(min(ticks["user"], ticks["system"]) >= 0
                and ticks["user"] + ticks["system"] == total > 0
                and row["cpu_resolution_ok"] == (total >= 20)
                and row["cpu_ticks_hz"] == 100 and row["cpu_ticks"]["caddy"] == 0
                and row["verified_gets"] == row["scheduled_gets"] == count
                and row["object_bytes"] == mib * 1048576 and row["verified_bytes"] == 240 * 1048576
                and row["offered_rps"] == count // 30 and row["rate_valid"]
                and row["missed_slots"] == row["scored_request_errors"] == row["scored_netns_active_opens"] == 0
                and row["cairn_process_io"]["read_bytes"] >= 0, "invalid CPU attribution counters")
        cost = total / row["cpu_ticks_hz"] * 1024**3 / row["verified_bytes"]
        require(math.isclose(cost, row["server_plus_proxy_cpu_seconds_per_verified_gib"]),
                "CPU/GiB does not reconcile with ticks")
        native = row["case"] == "native"
        portable = row["arm"] in ("baseline", "rustls")
        require(row["binary_sha256"] == builds["rustls" if portable else "ktls"]
                and row["offloads"] == int(native and not portable)
                and (not native or row["tls_alpn"] == "http/1.1"), "wrong transport build or handoff")
        transfers = row["transfers"]
        if portable:
            require(not transfers, "unexpected fast-path control")
        else:
            file_send = row["arm"].endswith("sendfile")
            metric = "cairn_sendfile_get_total" if file_send else "cairn_fastio_stream_get_total"
            labels = {"result": "ok"}
            if file_send:
                labels["transport"] = "ktls" if native else "plain"
            require(transfers == [{"metric": metric, "labels": labels, "delta": count}],
                    "missing attribution path witness")
    ratios = []
    for case, base, fast, send in (("plain-stages", "baseline", "fast-stream", "sendfile"),
                                   ("native", "rustls", "ktls-stream", "ktls-sendfile")):
        for path in (fast, send):
            if mib == 8 and path == "sendfile":
                # These five arms completed, but 9–10 ticks each is too
                # coarse to score. Never convert that into a zero-cost path.
                low = [r for r in arms if r["case"] == case and r["arm"] == path]
                require(sorted(r["pair"] for r in low) == list(range(1, 6))
                        and not any(r["cpu_resolution_ok"] for r in low), "reassess CPU resolution")
                ratios.append(None)
                continue
            pairs, ratio = read_ratio(arms, case, base, path)
            require(pairs == 5, "unmatched CPU attribution pair")
            ratios.append(ratio)
    _, plain, stream, native = ratios
    require((plain is None or plain <= 0.85) and native > 0.85 and stream > 1,
            "reassess attributed read decisions")
    return plain, stream, native


def check_equal_cpu_attempt(rows):
    from goal_reads import cpu_budget_valid

    require(len(rows) == 17 and sum(r["verified_gets"] for r in rows) == 10421,
            "incomplete equal-CPU campaign")
    order = ["rustls", "ktls-stream", "ktls-sendfile"]
    expected = [(0, "rustls")] * 2 + [(i, name) for i in range(1, 6)
                                      for name in (order if i % 2 else order[::-1])]
    require([(r["pair"], r["arm"]) for r in rows] == expected, "equal-CPU trial order changed")
    for r in rows:
        control = r["pair"] == 0
        valid = cpu_budget_valid(r, r["cpu_ticks"]["cairn"], r["cpu_ticks_hz"])
        require(valid == r["cpu_budget_valid"] == control and r["status"] == ("ok" if control else "cpu_unmatched")
                and r["tls_alpn"] == "http/1.1" and r["scored_request_errors"] == r["scored_netns_active_opens"] == 0
                and r["object_bytes"] == 1048576 and r["verified_bytes"] == r["verified_gets"] * 1048576,
                "unsubstantiated equal-CPU verdict")
        require(r["unit_cpu_max"] == "125000 100000" and not any(r["unit_memory_events"].values())
                and (r["unit_cpu_delta"]["nr_throttled"] == 0) == control,
                "equal-CPU resource controls changed")
    require(sum(r["unit_cpu_delta"]["nr_throttled"] for r in rows) == 820
            and sum(abs(w["ticks"] - 100) > 5 for r in rows[2:] for w in r["cpu_windows"]) == 54,
            "reassess equal-CPU window evidence")


def check_shared_pacing(arms, builds):
    expected = [(0, "rustls")] * 2
    for pair in range(1, 6):
        paths = ["rustls", "ktls-stream", "ktls-sendfile"]
        expected.extend((pair, p) for p in (paths if pair % 2 else paths[::-1]))
    require([(a["pair"], a["arm"]) for a in arms] == expected, "missing shared pacing arm")
    misses = crossings = throttles = 0
    for arm in arms:
        require(arm["diagnostic_only"] is True and arm["dedicated_cpu_eligible"] is False
                and arm["accounting_mode"] == "shared-unit-diagnostic",
                "shared unit cannot qualify dedicated CPU")
        native = arm["arm"] != "rustls"
        windows, bounds = arm["cpu_windows"], arm["cpu_boundaries"]
        require(len(windows) == 6 and len(bounds) == 7 and arm["cpu_ticks_hz"] == 100
                and arm["binary_sha256"] == builds["ktls" if native else "rustls"]
                and arm["offloads"] == int(native) and arm["tls_alpn"] == "http/1.1"
                and arm["scored_request_errors"] == arm["scored_netns_active_opens"] == 0
                and sum(w["gets"] for w in windows) == arm["verified_gets"] > 0
                and arm["verified_bytes"] == 1048576 * arm["verified_gets"], "incomplete shared pacing arm")
        failed = sum(not (0 < w["gets"] < 800 and not w["crossing_gets"]
                         and w["min_ticks"] is not None and w["max_ticks"] is not None
                         and w["ends_before_ns"] <= 0 <= w["ends_after_ns"]
                         and 95 <= w["min_ticks"] <= w["ticks"] <= w["max_ticks"] <= 105)
                     for w in windows)
        delta = bounds[-1]["throttles"] - bounds[0]["throttles"]
        require((failed == 0) == (delta == 0) == arm["cpu_budget_valid"] == (arm["pair"] == 0)
                and delta >= 0, "reassess shared pacing window results")
        misses += failed
        crossings += sum(w["crossing_gets"] for w in windows)
        throttles += delta
    require((misses, crossings, throttles) == (45, 6, 753)
            and sum(a["verified_gets"] for a in arms) == 10437, "incorrect shared diagnostic counts")


def check_private_counters(counters, count, name, *, warmup):
    from collections import Counter
    from goal_reads import SUITES, probe, validate_path

    path = dict(SUITES["native"])[name]
    delta = {(c["metric"], tuple(sorted(c["labels"].items()))): c["delta"] for c in counters}
    require(len(delta) == len(counters) and all(n >= 0 for n in delta.values())
            and probe.s3_delta(delta) == Counter({("GET", 200): count}),
            "private client and server counts disagree")
    try:
        validate_path(delta, count, path, True, int(warmup and name != "rustls"))
    except RuntimeError as error:
        raise ValueError("incorrect private transport counters") from error


def check_private_socket(row, builds):
    from goal_reads import probe

    name = row["arm"]
    require(row["private_peer_verified"] is True and row["one_socket"] is True
            and row["binary_sha256"] == builds["rustls" if name == "rustls" else "ktls"]
            and row["tls_alpn"] == "http/1.1" and row["tls_version"] == "TLSv1.2"
            and row["tls_cipher"] in probe.TLS12_CHACHA, "invalid private transfer path")


def private_arm_cost(row, builds):
    from goal_reads import WALL_RATE_TOLERANCE

    name = row["arm"]
    check_private_socket(row, builds)
    require(row["verified_gets"] == 240 and row["verified_bytes"] == 240 * 1048576
            and row["warmup_gets"] == 8 and row["scored_request_errors"] == row["missed_slots"] == 0
            and row["rate_valid"] is True and row["elapsed_s"] > 0
            and abs(30 / row["elapsed_s"] - 1) <= WALL_RATE_TOLERANCE
            and row["latency"]["p99"]["ms"] is None and not row["latency"]["p99"]["valid"],
            "invalid private transfer evidence")
    check_private_counters(row["warmup_counters"], 8, name, warmup=True)
    check_private_counters(row["scored_counters"], 240, name, warmup=False)
    ticks = row["cpu_ticks_by_mode"]
    usage = row["server_cpu_ns"] / 1e9
    require(row["hz"] == 100 and usage > 0 and min(ticks["user"], ticks["system"]) >= 0
            and abs(ticks["user"] + ticks["system"] - usage * row["hz"]) <= 2
            and 0 <= row["server_wall_ns"] / 1e9 - row["elapsed_s"] <= 1.5,
            "private measurement clocks disagree")
    return usage * 1024**3 / row["verified_bytes"]


def private_read_tails(rows, builds, *, file_send):
    """A/A, A/B and B/A, without combining observations from separate sockets."""
    from goal_reads import WALL_RATE_TOLERANCE

    candidate, size, rate = ("ktls-sendfile", 1048576, 80) if file_send else ("ktls-stream", 4096, 100)
    duration = 10_000 / rate
    expected = [(0, "rustls"), (0, "rustls"), (1, "rustls"), (1, candidate),
                (2, candidate), (2, "rustls")]
    require([(r["pair"], r["arm"]) for r in rows] == expected, "incomplete private latency order")
    tails = []
    for i, row in enumerate(rows):
        check_private_socket(row, builds)
        count = row["verified_gets"]
        samples = row["latency_ns"]
        require(row["index"] == i and row["warmup_gets"] == 8
                and row["verified_bytes"] == count * size and count + row["missed_slots"] == 10_000
                and len(samples) == count <= 10_000 and all(type(t) is int and t > 0 for t in samples),
                "incomplete private latency samples")
        check_private_counters(row["warmup_counters"], 8, row["arm"], warmup=True)
        check_private_counters(row["scored_counters"], count, row["arm"], warmup=False)
        valid = (count == 10_000 and row["scored_request_errors"] == 0 and row["elapsed_s"] >= duration
                 and abs(duration / row["elapsed_s"] - 1) <= WALL_RATE_TOLERANCE)
        require(row["rate_valid"] is valid, "incorrect private latency rate verdict")
        tails.append(sorted(samples)[9899] if valid else None)
    if None in tails:
        return tails, "unmatched"
    a, b, base1, fast1, fast2, base2 = tails
    if 100 * abs(b - a) > 5 * a:
        return tails, "unstable-controls"
    if 100 * fast1 > 105 * base1 or 100 * fast2 > 105 * base2:
        return tails, "tail-regression"
    return tails, "passed"


def check_private_control(report, builds):
    arms, failure = report["arms"], report["failure"]
    require(report["eligible"] is False and failure["arm"] == "ktls-stream"
            and failure["phase"] == "warmup" and failure["expected_streams"] == 8
            and failure["observed_streams"] is None, "incomplete private run cannot qualify")
    require([(a["pair"], a["arm"]) for a in arms] == [(0, "rustls"), (0, "rustls"), (1, "rustls")],
            "missing private control")
    costs = [private_arm_cost(row, builds) for row in arms]
    require(all(row["retransmits"] == 0 for row in arms) and 0.95 <= costs[1] / costs[0] <= 1.05,
            "unstable private controls")


def check_private_preflight(preflight, path="ktls-stream"):
    from goal_reads import probe

    client = preflight["client"]
    require(preflight["warmup_gets"] == 8 and client["private_peer_verified"] and client["one_socket"]
            and client["tls_alpn"] == "http/1.1" and client["tls_version"] == "TLSv1.2"
            and client["tls_cipher"] in probe.TLS12_CHACHA, "missing private kTLS preflight")
    check_private_counters(preflight["warmup_counters"], 8, path, warmup=True)


def check_private_small(report, builds):
    require(report["zone"] == "asia-south1-c" and report["object_bytes"] == 4096
            and report["slots"] == 10_000 and report["rate"] == 100, "wrong private small-read profile")
    check_private_preflight(report["preflight"])
    tails, verdict = private_read_tails(report["arms"], builds, file_send=False)
    require(verdict == report["verdict"] == "passed" and tails == report["p99_ns"]
            and all(r["retransmits"] == 0 for r in report["arms"]), "reassess private small-read p99")
    return tails[3] / tails[2], tails[4] / tails[5]


def check_private_dispatch(row):
    """Replay serial launches against absolute slots and a rolling 80-start limit."""
    slots, offsets = row["dispatch_slot_indices"], row["dispatch_offsets_ns"]
    skipped, samples = row["skipped_slots"], row["latency_ns"]
    require(len(slots) == len(offsets) == len(samples) == row["verified_gets"]
            and len(skipped) == row["missed_slots"] == 10_000 - len(slots)
            and row["scored_request_errors"] == 0, "missing dispatch evidence")
    launch = miss = finished = max_lag = 0
    late_dispatches = long_gets = 0
    for slot in range(10_000):
        due = slot * 12_500_000
        expires = due + 12_500_000
        fence = offsets[launch - 80] + 1_000_000_000 if launch >= 80 else 0
        if launch < len(slots) and slots[launch] == slot:
            stamp = offsets[launch]
            earliest = max(due, finished, fence)
            require(earliest <= stamp < expires, "overlap, expired launch or rolling cap breach")
            # Count only new delay. A late request can move the rolling fence for later slots.
            late_dispatches += stamp - earliest > 1_000_000
            long_gets += samples[launch] > 12_500_000
            finished = stamp + samples[launch]
            max_lag = max(max_lag, stamp - due)
            launch += 1
        else:
            require(miss < len(skipped) and skipped[miss][0] == slot, "unaccounted launch slot")
            _, reason, stamp = skipped[miss]
            if finished >= expires:
                require(reason == 2 and stamp == finished, "incorrect GET overrun witness")
            elif fence >= expires:
                require(reason == 3 and stamp == fence, "incorrect rolling-cap witness")
            else:
                require(reason == 1 and stamp >= expires, "incorrect late-wake witness")
            miss += 1
    require(launch == len(slots) and miss == len(skipped)
            and max_lag / 1e6 == row["max_dispatch_lag_ms"]
            and finished <= round(row["elapsed_s"] * 1e9), "dispatch window does not reconcile")
    return late_dispatches, long_gets


def check_private_file_misses(report, builds):
    require(report["zone"] == "asia-south1-c" and report["object_bytes"] == 1048576
            and report["slots"] == 10_000 and report["rate"] == 80, "wrong private file-send profile")
    check_private_preflight(report["preflight"], "ktls-sendfile")
    rows = report["arms"]
    tails, verdict = private_read_tails(rows, builds, file_send=True)
    require(verdict == report["verdict"] == "unmatched" and tails == report["p99_ns"] == [None] * 6
            and all(r["missed_slots"] == 1 and r["scored_request_errors"] == r["retransmits"] == 0 for r in rows),
            "undersampled file-send arms cannot qualify p99")
    return sum(r["verified_gets"] for r in rows)


def check_timed_file_guard(report, builds):
    require(report["zone"] == "asia-south1-c" and report["object_bytes"] == 1048576
            and report["slots"] == 10_000 and report["rate"] == 80, "wrong timed file-send profile")
    check_private_preflight(report["preflight"], "ktls-sendfile")
    rows = report["arms"]
    tails, verdict = private_read_tails(rows, builds, file_send=True)
    delays = [check_private_dispatch(row) for row in rows]
    require(delays == [(17, 4), (48, 6), (0, 0), (0, 0), (2, 0), (0, 0)],
            "reassess control versus paired dispatch delays")
    require(verdict == report["verdict"] == "unmatched" and tails == report["p99_ns"]
            and [r["missed_slots"] for r in rows] == [0, 1, 0, 0, 0, 0]
            and all(r["retransmits"] == 0 for r in rows), "missing timed control cannot qualify p99")
    control = rows[1]
    require(control["skipped_slots"] == [[8954, 2, 111940419501]]
            and control["dispatch_offsets_ns"][8953] - 8953 * 12_500_000 == 11_441_013
            and control["latency_ns"][8953] == 16_478_488, "reassess timed control overrun")
    return sum(r["verified_gets"] for r in rows)


def check_private_campaign(report, builds):
    from goal_reads import SUITES

    arms, summary = report["arms"], report["summary"]
    require(report["scope"] == "private_network_fixed_rate" and report["zone"] == "asia-south1-c"
            and report["server"] == "c3-highcpu-4" and report["client"] == "custom-1-1024"
            and summary["verdict"] == "network_screen_only", "wrong private screen scope")
    check_private_preflight(report["preflight"])
    paths = [name for name, _ in SUITES["native"]]
    expected = [(0, "rustls")] * 2
    for pair in range(1, 6):
        expected.extend((pair, name) for name in (paths if pair % 2 else paths[::-1]))
    require([(a["pair"], a["arm"]) for a in arms] == expected
            and [a["index"] for a in arms] == list(range(17)), "missing or reordered private arm")
    costs = [private_arm_cost(a, builds) for a in arms]
    control = costs[1] / costs[0]
    require(0.95 <= control <= 1.05 and math.isclose(summary["control"], control)
            and all(a["retransmits"] == 0 and min(a["rtt_start_us"], a["rtt_end_us"]) > 0 for a in arms),
            "unstable private controls or changed TCP evidence")
    medians = []
    for name in paths[1:]:
        ratios = []
        for pair in range(1, 6):
            group = {a["arm"]: cost for a, cost in zip(arms, costs, strict=True) if a["pair"] == pair}
            ratios.append(group[name] / group["rustls"])
        require(len(summary[name]["ratios"]) == 5
                and all(math.isclose(actual, saved) for actual, saved in zip(ratios, summary[name]["ratios"]))
                and math.isclose(median(ratios), summary[name]["median"]), "private CPU ratio mismatch")
        if name == "ktls-sendfile":
            require(max(ratios) <= 0.85, "reassess private file-send CPU result")
        medians.append(median(ratios))
    return medians


def check_write_qualification(report):
    """Reconcile the controls and protected workloads, not just the 1 MiB medians."""
    from dataclasses import asdict
    from goal_writes import arm_plan, summarize, workloads

    plan, arms = report["plan"], report["arms"]
    shapes = {s.name: s for s in workloads("qualification")}
    require(plan["pairs"] == 5 and plan["profile"] == "qualification"
            and [r["arm"] for r in arms] == [asdict(a) for a in arm_plan(shapes.values(), 5)],
            "missing or reordered write arm")
    completion = []
    for row in arms:
        arm = row["arm"]
        shape = shapes[arm["workload"]]
        n = shape.objects
        expected = shape.expected(n)
        requests = {"GET 200": n, "PUT 200": n}
        if shape.multipart:
            requests.update({"POST 200": 2 * n, "PUT 200": expected["upload_part"]})
        require(row["shape"] == dict(asdict(shape), sizes=list(shape.sizes))
                and row["status"] == "ok" and not row["operation_errors"]
                and row["verified_objects"] == row["completed_objects"] == row["verification_attempts"] == n
                and row["verified_bytes"] == row["completed_payload_bytes"] == sum(shape.sizes) * n
                and row["attempted_writes"] == row["successful_writes"] == row["expected_writes"] == expected
                and row["reconciled_s3_requests"] == requests, "invalid PUT evidence")
        require(row["ring_fds_before"] == row["ring_fds_after"] == int(arm["build"] == "candidate"),
                "unverified ring or fallback")
        require(row["elapsed_s"] > 0
                and math.isclose(row["mib_s"], row["verified_bytes"] / 1048576 / row["elapsed_s"]),
                "invalid write throughput")
        seconds = row["resources_after"]["server_cpu_s"] - row["resources_before"]["server_cpu_s"]
        require(seconds > 0 and math.isclose(row["server_cpu_s"], seconds)
                and row["server_cpu_ticks"] == round(seconds * 100)
                and math.isclose(row["server_cpu_s_per_gib"], seconds * 1024**3 / row["verified_bytes"]),
                "write CPU does not reconcile with process clocks")
        for operation, count in dict(expected, object_cycle=n).items():
            latency = row["latency"][operation]
            require(latency["count"] == count and latency["p50_ms"] > 0 and latency["p99_ms"] is None,
                    "incorrect write sample count or undersampled p99")
    for first, second in zip(arms[::2], arms[1::2], strict=True):
        require(first["fixture_sha256"] == second["fixture_sha256"], "unequal PUT fixtures")
        if first["arm"]["workload"] == "multipart-c16" and first["arm"]["pair"]:
            values = {r["arm"]["build"]: r["latency"]["complete_upload"]["p50_ms"] for r in (first, second)}
            completion.append(values["candidate"] / values["baseline"])
    summary = summarize(arms)
    require(summary == report["summary"], "write summary does not match observations")
    for shape in ("put-4k-c1", "put-4k-c16"):
        control, *comparisons = (p["server_cpu_per_gib_ratio"] for p in summary[shape]["pairs"])
        require(control is not None and abs(control - 1) < 0.02
                and all(v is not None and v > 1 for v in comparisons), "reassess small-write CPU cost")
    ratios = [summary[name]["ab_medians"]["throughput_ratio"]["median"]
              for name in ("put-1m-c1", "put-1m-c16", "put-8m-c16")]
    require(max(ratios[:2]) < 1.20 and ratios[2] < 0.90 and median(completion) > 1.10,
            "reassess the PUT and multipart rejections")
    return ratios


def check_ring_handoff(report, qualification):
    rows = report["arms"]
    require(report["filesystem"] == "xfs" and report["cpu_ticks_per_s"] == 100
            and report["settings"]["CAIRN_META_SYNCHRONOUS"] == "full"
            and report["source_identity"]["source_changes"] == ["crates/cairn-blob/src/uring.rs"]
            and report["builds"]["baseline"]["sha256"] != report["builds"]["candidate"]["sha256"]
            and len(rows) == 24, "invalid ring handoff study")
    previous_end = 0
    for row, reference in zip(rows, qualification["arms"][:24], strict=True):
        shape, arm = reference["shape"], reference["arm"]
        require(row["workers"] == shape["workers"] and shape["sizes"] == [4096]
                and all(row[k] == arm[k] for k in ("pair", "order", "build"))
                and row["fixture_sha256"] == reference["fixture_sha256"], "handoff workload mismatch")
        require(row["ring_before_after"] == [1, 1] and row["error_count"] == 0
                and row["objects"] == row["put_200"] == row["get_200"] == shape["objects"]
                and row["bytes"] == row["objects"] * 4096, "unverified ring handoff arm")
        require(row["start_offset_s"] >= previous_end and 0 < row["score_elapsed_s"] <= row["total_elapsed_s"]
                and math.isclose(row["objects_s"] * row["score_elapsed_s"], row["objects"])
                and row["server_cpu_ticks"] >= 20
                and math.isclose(row["cpu_s_gib"], row["server_cpu_ticks"] / 100 * 1024**3 / row["bytes"]),
                "invalid ring handoff timing")
        previous_end = row["start_offset_s"] + row["total_elapsed_s"]
    for group in (rows[:12], rows[12:]):
        control = group[1]["cpu_s_gib"] / group[0]["cpu_s_gib"]
        ratios = []
        for a, b in zip(group[2::2], group[3::2], strict=True):
            base, draft = sorted((a, b), key=lambda r: r["build"])
            ratios.append(draft["cpu_s_gib"] / base["cpu_s_gib"])
        require(abs(control - 1) <= 0.05 and median(ratios) > 0.95, "reassess ring handoff rejection")


def check_scoreboard(data):
    rows = data["arms"]
    require(len(rows) == 40, "expected exactly two pairs per workload")
    for case in CASES:
        group = [row for row in rows if row["case"] == case]
        require([(r["pair"], r["engine"]) for r in group] ==
                [(1, "cairn"), (1, "rustfs"), (2, "rustfs"), (2, "cairn")],
                f"{case}: wrong pairing")
        for row in group:
            require(row["status"] == "PASS" and row["total_operation_errors"] == 0
                    and row["scored_seconds"] > 0 and row["score"] > 0,
                    f"{case}: incomplete competitor arm")
            if row["engine"] == "rustfs":
                require(row["durability"] == row["postcheck"] == "strict", "missing strict readback")
            else:
                require(row["durability"] == "full-metadata", "unmatched metadata durability")
            for op in row["operations"].values():
                require(op["p99_ms"] is None or op["requests"] >= 10000, "undersampled p99")
        require(group[0]["score"] > group[1]["score"] and group[3]["score"] > group[2]["score"],
                f"{case}: frozen two-order win not supported")


def check_unchanged_controls(report, local):
    """A competitor win cannot stand in for the unchanged-Cairn comparison."""
    rows, builds = report["arms"], report["builds"]
    require(len(rows) == 60 and len(set(builds)) == 2, "incomplete unchanged control")
    order = [(0, 0), (0, 0), (1, 0), (1, 1), (2, 1), (2, 0)]
    losses = set()
    for name in CASES:
        group = [r for r in rows if r["case"] == name]
        require([(r["pair"], r["build"]) for r in group] == order
                and len({r["unit"] for r in group}) == 1, f"{name}: incorrect control order or units")
        for row in group:
            require(row["status"] == "PASS" and row["total_operation_errors"] == 0
                    and row["memory.events"]["oom_kill"] == 0
                    and row["payload_canary_after"] == rows[0]["payload_canary_after"]
                    and row["payload_canary_after"]["bytes"] == 4096
                    and 0 < row["scored_cpu_sample"]["seconds_covered"] <= row["scored_seconds"]
                    and math.isfinite(row["score"]) and row["score"] > 0, f"{name}: invalid control arm")
            require(all("p99" not in latency or row["requests_by_operation"][op] >= 10_000
                        for op, latency in row["latency_ms"].items()), "undersampled unchanged-control p99")
        if group[3]["score"] < group[2]["score"] and group[4]["score"] < group[5]["score"]:
            losses.add(name)
    require(sum(sum(r["requests_by_operation"].values()) for r in rows) == 61855
            and losses == {"put_4k", "multipart_put_5m", "delete_4k"}, "reassess unchanged-Cairn losses")
    require([(r["pair"], r["build"]) for r in local] == order + [(3, 0), (3, 1), (4, 1), (4, 0), (5, 0), (5, 1)],
            "incomplete XFS controls")
    for row in local:
        require(row["filesystem"] == "xfs" and not row["smoke"] and row["verified"] == 2000
                and row["sha256"] == builds[row["build"]], "XFS control does not match frozen builds")
        for phase, requests in (("put", 2000), ("delete", 20)):
            data = row[phase]
            require(data["requests"] == requests and data["dropped"] == 0 and data["seconds"] > 0
                    and math.isclose(data["objects_s"] * data["seconds"], row["verified"]),
                    "XFS request, object or timing mismatch")
    for phase, expected in (("put", 0.964), ("delete", 0.947)):
        ratios = []
        for first, second in zip(local[2::2], local[3::2], strict=True):
            base, candidate = sorted((first, second), key=lambda r: r["build"])
            ratios.append(candidate[phase]["objects_s"] / base[phase]["objects_s"])
        require(round(median(ratios), 3) == expected and (all(r < 1 for r in ratios) == (phase == "put")),
                "reassess XFS control losses")
    return sorted(losses)


def mixed_evidence(rows, *, finite=False):
    require([(r["pair"], r["fast"]) for r in rows] ==
            [(0, False), (0, False), (1, False), (1, True), (2, True), (2, False)],
            "incomplete or reordered mixed-pool replay")
    for row in rows:
        require(row["verified_gets"] == row["cycles"] * 2 and not row["errors"]
                and row["connections"] == row["response_closes"] == row["ceded"] == 0
                and row["verified_gets"] == row["portable_gets"] + row["fast_stream_gets"] + row["sendfile"],
                "mixed pool accounting failed")
    candidates = [r for r in rows if r["fast"]]
    eligible = sum(r["eligible_gets"] for r in candidates)
    sends = sum(r["sendfile"] for r in candidates)
    for row in rows[2:]:
        require(row["cycles"] >= 10000 and row["eligible_gets"] == row["cycles"]
                and all(t["valid"] and t["ms"] > 0 and math.isfinite(t["ms"])
                        for t in (row["latency"][op]["p99"] for op in ("small", "large", "head", "put"))),
                "undersampled mixed-pool replay")
    require(all(r["eligible_sendfile_misses"] == r["eligible_gets"] - r["sendfile"]
                for r in candidates), "mixed pool misses do not reconcile")
    if finite:
        for row in rows:
            expected = row["cycles"] if row["fast"] else 0
            require(row["handbacks"] == {"HEAD": expected, "PUT": expected}
                    and row["fast_stream_gets"] == row["sendfile"] == expected
                    and row["method_handoffs"] == 2 * expected, "incomplete mixed handback evidence")
        require(sends == eligible == 20000, "unexpected prototype coverage")
        return sends, eligible
    head_ratio = rows[4]["latency"]["head"]["p99"]["ms"] / rows[5]["latency"]["head"]["p99"]["ms"]
    require(head_ratio > 1.05, "reassess mixed-pool HEAD tail rejection")
    require(0 <= sends < eligible, "reassess mixed-pool engagement rejection")
    return sends, eligible


def check_attribution(report, *, detailed=False):
    """Timing runs explain costs but cannot replace the five-pair throughput gate."""
    plan = report["plan"]
    rows = report["arms"]
    require(plan["profile"] == "attribution" and plan["pairs"] == 2 and len(rows) == 12,
            "incomplete attribution campaign")
    stages = {"permit_wait", "namespace", "staging_create", "body", "body_input_wait",
              "body_hash", "body_sink", "finalize", "directory_sync"}
    if detailed:
        stages.update(("finalize_flush", "finalize_queue", "finalize_sync", "finalize_rename"))
    for workload in ("put-1m-c1", "put-1m-c16"):
        group = [row for row in rows if row["arm"]["workload"] == workload]
        builds = ("baseline", "baseline", "baseline", "candidate", "candidate", "baseline")
        require(len(group) == 6 and len({r["fixture_sha256"] for r in group}) == 1,
                "missing attribution arm or unequal fixture")
        for i, (row, build) in enumerate(zip(group, builds, strict=True)):
            arm = row["arm"]
            require(arm["pair"] == i // 2 and arm["order"] == i % 2 + 1 and arm["build"] == build
                    and arm["comparison"] == ("aa" if i < 2 else "ab"), "wrong attribution order")
            require(row["status"] == "ok" and row["verified_objects"] == 224
                    and row["verified_bytes"] == 224 * 1024**2
                    and row["ring_fds_before"] == row["ring_fds_after"] == int(build == "candidate"),
                    "incomplete attribution arm")
            times = row["blob_stage_delta"]
            require(stages <= times.keys() and all(t["samples"] == 7 and t["mean_ms"] >= 0
                    and math.isfinite(t["mean_ms"]) for t in times.values()), "incomplete stage timing")
            if detailed:
                total = times["finalize"]["mean_ms"]
                components = sum(t["mean_ms"] for k, t in times.items() if k.startswith("finalize_"))
                require(total > 0 and components <= total + 1e-6, "finalization exceeds inclusive timing")
        if detailed:
            for build in ("baseline", "candidate"):
                samples = [r["blob_stage_delta"] for r in group[2:] if r["arm"]["build"] == build]
                sync = sum(t["finalize_sync"]["mean_ms"] for t in samples)
                total = sum(t["finalize"]["mean_ms"] for t in samples)
                require(sync / total > 0.96, "reassess sampled file sync attribution")


def check_put_observer(report):
    blocks, timings = report["blocks"], report["put_ns_by_block"]
    require(len(timings) == len(blocks) == 200 and blocks.count(0) == blocks.count(1) == 100
            and sum(blocks[::2]) == 50 and all(a != b for a, b in zip(blocks[::2], blocks[1::2]))
            and all(len(block) == 100 and min(block) > 0 for block in timings),
            "incomplete or unbalanced observer control")
    tails = [sorted(t for flag, group in zip(blocks, timings, strict=True) if flag == arm
                    for t in group)[9899] for arm in (0, 1)]
    result = report["result"]
    require(tails == [result["p99_ns"]["off"], result["p99_ns"]["on"]]
            and 100 * abs(tails[1] - tails[0]) > 5 * tails[0] and not result["overhead_gate_passed"]
            and result["verdict"] == "inconclusive", "reassess PUT observer overhead")
    parts = result["tail_mean_excess_ns"]
    require(result["tail_puts"] == 100 and parts["total"] > 0
            and math.isclose(sum(v for k, v in parts.items() if k != "total"), parts["total"])
            and math.isclose((parts["blob_stage"] + parts["publication"]) / parts["total"],
                             result["excess_fraction"]["server_stages"]),
            "PUT wall attribution does not reconcile")


def check_put_boundary(report, *, trailer=False):
    modes, blocks = report["blocks"], report["put_ns_by_block"]
    require(report["schema"] == (3 if trailer else 2) and report["scored_puts_per_mode"] == 10000
            and report["verified_gets"] == 60000 and report["verified_heads"] == report["scored_puts"] == 30000
            and len(modes) == len(blocks) == 300 and all(len(b) == 100 and min(b) > 0 for b in blocks),
            "incomplete PUT boundary trial")
    groups = [modes[i:i+3] for i in range(0, 300, 3)]
    require(all(sorted(g) == [0, 1, 2] for g in groups)
            and all(32 <= modes[pos::3].count(m) <= 34 for pos in range(3) for m in range(3))
            and all(sum(g.index(i) < g.index(j) for g in groups) == 50
                    for i, j in ((0, 1), (0, 2), (1, 2))), "unbalanced PUT capture order")
    result = report["result"]
    tails = []
    for mode, name in enumerate(("off_a", "off_b", "capture")):
        samples = sorted(v for m, block in zip(modes, blocks, strict=True) if m == mode for v in block)
        require(result["latency_ns"][name] == {"p50": samples[4999], "p99": samples[9899]},
                "incorrect PUT boundary percentiles")
        tails.append(samples[9899])
    gates = {name: 100 * abs(tails[j] - tails[i]) <= 5 * tails[i]
             for name, i, j in (("off_b_vs_off_a", 0, 1), ("capture_vs_off_a", 0, 2), ("capture_vs_off_b", 1, 2))}
    require(gates == result["p99_gates_passed"] and all(gates.values()) == result["all_p99_gates_passed"],
            "incorrect PUT observer verdict")
    if trailer:
        require(not gates["off_b_vs_off_a"] and result["verdict"] == result["trailer_verdict"] == "inconclusive",
                "failed null control cannot support trailer attribution")
    else:
        require(all(gates.values()), "PUT boundary control missed 5% guard")
    totals = [v for b in blocks for v in b]
    rows = report["joined"]
    require([r[0] for r in rows] == [i for i in range(30000) if modes[i // 100] == 2],
            "missing or duplicate PUT trace ordinal")
    parts = {}
    for row in rows:
        require(len(row) == (7 if trailer else 4), "wrong PUT trace width")
        i, handler, *job, pre, received = row
        require(0 < pre < received <= totals[i] and 0 < handler <= received - pre,
                "handler outside PUT interval")
        components = (handler,)
        if trailer:
            queued, started, finished = job
            require(0 < queued <= started < finished <= handler, "invalid trailer job interval")
            components = (started - queued, finished - started, handler - (finished - queued))
        parts[i] = (totals[i], *components, pre + totals[i] - received, received - pre - handler)
    slow = sorted(parts, key=lambda i: (-totals[i], i))[:100]
    centers = {b: sorted(range(b*100, (b+1)*100), key=lambda i: (totals[i], i))[25:75]
               for b in {i // 100 for i in slow}}
    require(result["tail_blocks"] == len(centers) and result["tail_puts"] == len(slow),
            "incorrect PUT tail population")
    excess = result["tail_mean_excess_ns"]
    stages = ("trailer_queue", "trailer_job", "other_handler") if trailer else ("handler",)
    for n, name in enumerate(("total", *stages, "client_edges", "unassigned")):
        diff = sum(50 * parts[i][n] - sum(parts[j][n] for j in centers[i // 100]) for i in slow)
        require(math.isclose(diff / 5000, excess[name]), "incorrect joined PUT wall time")
    if trailer:
        require(result["trailer_span_counts"]["validated"] == len(rows), "missing trailer span")
        return None
    share = excess["handler"] / excess["total"]
    require(excess["total"] > 0 and share >= 0.70 and excess["client_edges"] < 0.70 * excess["total"]
            and math.isclose(share, result["excess_fraction"]["handler"])
            and result["verdict"] == "handler_wall", "reassess PUT boundary attribution")
    return share


def check_schedule_control(report):
    names = ["null_a", "null_b", "observer_off", "observer_on"]
    order, blocks, result = report["block_order"], report["put_ns_by_block"], report["result"]
    require(report["arms"] == names and len(order) == len(blocks) == 400
            and all(len(b) == 100 and min(b) > 0 for b in blocks)
            and report["verified"] == {"puts": 40000, "heads": 40000, "gets": 80000, "workload_sockets": 1},
            "incomplete scheduler controls")
    for i in (0, 2):
        pairs = [order[j:j+2] for j in range(100*i, 100*i+200, 2)]
        require(pairs.count([i, i+1]) == pairs.count([i+1, i]) == 50, "unbalanced scheduler phases")
    tails = {name: sorted(t for m, b in zip(order, blocks, strict=True) if m == i for t in b)[9899]
             for i, name in enumerate(names)}
    require(tails == result["p99_ns"] and all(100 * abs(tails[a] - tails[b]) > 5 * tails[a]
            for i, a in enumerate(names) for b in names[i+1:]), "reassess scheduler control tails")
    durations = report["snapshot_ns"]
    require(len(durations) == 100 and all(len(pair) == 2 and min(pair) >= 0 for pair in durations)
            and sum(map(sum, durations)) == result["snapshot_wall_ns"]
            and 99 * result["snapshot_wall_ns"] > result["observer_wall_ns"]
            and max(map(max, durations)) > 5_000_000 and not result["timing_gate"]
            and result["verdict"] == "inconclusive", "scheduler observer overhead disallows attribution")


def check_headers(records):
    plan, *rows, result = records
    require(plan["kind"] == "plan" and plan["fixture"]["wide_extra_headers"] == 24
            and plan["sha256"]["A"] != plan["sha256"]["B"] and len(rows) == 18,
            "invalid header comparison plan")
    comparisons = set()
    failures = []
    for i in range(0, len(rows), 3):
        a, b, pair = rows[i:i+3]
        shape, order = pair["shape"], pair["order"]
        require(pair["kind"] == "pair" and a["build"] + b["build"] == order
                and shape in ("minimal", "wide") and order in ("AA", "AB", "BA"),
                "incorrect header pair")
        comparisons.add((shape, order))
        for arm in (a, b):
            paths = arm["paths"]
            require(arm["kind"] == "arm" and arm["shape"] == shape and arm["order"] == order
                    and arm["pair"] == pair["pair"] and arm["server_lifetime"]["returncode"] == arm["reconnects"] == 0
                    and arm["heads_verified"] == paths["head_handbacks"] == paths["method_handoffs"] == 10000
                    and paths["get_control_sendfile"] == 1 and paths["get_control_verified_bytes"] == 1048576
                    and arm["latency"]["p99"]["valid"] and arm["cpu_active"]["ticks"] >= 20,
                    "incomplete header handback or control GET")
        if order == "BA":
            a, b = b, a
        ratio = b["latency"]["p99"]["ms"] / a["latency"]["p99"]["ms"]
        require(math.isclose(pair["head_p99_ratio"], ratio), "incorrect header p99 ratio")
        if order != "AA" and ratio > 1.05:
            failures.append((shape, order))
    require(len(comparisons) == 6 and failures == [("wide", "BA")]
            and result["kind"] == "complete" and result["all_head_p99_guards_pass"] is False,
            "reassess wide header rejection")


def check_metadata_screen(rows):
    order = [(0, 0), (0, 0)] + [(pair, b) for pair in range(1, 6)
                              for b in ((0, 1) if pair % 2 else (1, 0))]
    require([(r["pair"], r["build"]) for r in rows] == order, "wrong metadata control order")
    builds = [rows[0]["sha256"], rows[3]["sha256"]]
    require(builds[0] != builds[1] and len({r["fixture"] for r in rows}) == 1,
            "invalid metadata build or payload control")
    for r in rows:
        require(r["sha256"] == builds[r["build"]] and r["server_cpu_ticks"] >= 20
                and r["verified_objects"] == r["latency"]["put"]["count"] == 10000
                and r["verified_bytes"] == 40960000
                and r["reconciled_s3_requests"] == {"PUT 200": 10000, "GET 200": 10000},
                "incomplete metadata CPU arm")
    pairs = [sorted(rows[i:i+2], key=lambda r: r["build"]) for i in range(2, 12, 2)]
    cpu = median(b["server_cpu_s"] / a["server_cpu_s"] for a, b in pairs)
    throughput = median(b["objects_s"] / a["objects_s"] for a, b in pairs)
    tails = [b["latency"]["put"]["p99_ms"] / a["latency"]["put"]["p99_ms"] for a, b in pairs]
    require(0.95 < cpu < 1 and throughput < 1 and sum(t > 1.05 for t in tails) == 3,
            "reassess metadata screening rejection")


def check_writer_replay(rows, baseline):
    expected = [(0, 0), (0, 0)] + [(pair, b) for pair in range(1, 6)
                                 for b in ((0, 1) if pair % 2 else (1, 0))]
    require([(r["pair"], r["build"]) for r in rows] == expected, "invalid Writer control order")
    builds = [baseline, rows[3]["sha256"]]
    require(builds[0] != builds[1], "duplicate Writer build")
    for row in rows:
        require(row["sha256"] == builds[row["build"]] and row["filesystem"] == "xfs"
                and not row["smoke"] and row["verified"] == row["put"]["requests"] == 2000
                and row["delete"]["requests"] == 20 and row["put"]["dropped"] == row["delete"]["dropped"] == 0,
                "incomplete Writer replay")
    for op, recorded in (("put", 0.980), ("delete", 0.998)):
        ratios = []
        for i in range(2, len(rows), 2):
            base, candidate = sorted(rows[i:i+2], key=lambda r: r["build"])
            ratios.append(candidate[op]["objects_s"] / base[op]["objects_s"])
        require(round(median(ratios), 3) == recorded, "reassess Writer classification decision")


def check_soak(report):
    require(report["driver_rc"] == report["http_5xx"] == report["declared_5xx"] == 0
            and report["gates"] == "none" and report["workers"] == 14
            and report["elapsed_secs"] >= 1080 and report["healthz_probes"] > 0
            and report["sweeper"] == "ok" and report["sts_expiry"].startswith("ok")
            and not report["failures"] and not report["mismatches"] and not report["errors_sample"],
            "missing or incomplete soak evidence")
    cleanup = report["terminal_cleanup"]
    require(cleanup["pending"] == cleanup["failed"] == 0 and
            cleanup["registered"] == cleanup["verified"] == report["mp_completes"] + report["mp_aborts"]
            and report["mp_completes"] == report["mp_composite_ok"] > 0 and report["mp_aborts"] > 0,
            "multipart cleanup counts do not reconcile")
    operations = sum(v for k, v in report.items() if k.endswith(
        ("_puts", "_deletes", "_completes", "_aborts", "_verified", "_delete_markers")))
    require(report["total_ops"] == operations > 0 and report["lc_expirations_observed"] > 0
            and report["worm_delete_attempts"] == report["worm_delete_refused"] > 0,
            "mixed workload counts do not reconcile")


def check_memory(report):
    check_soak(report)
    for window in ("mid", "late"):
        parts = [report[f"rss_{part}_{window}_kib"] for part in ("anon", "file", "shmem")]
        # Component and total averages are rounded separately to whole KiB.
        require(parts[0] > 0 and min(parts) >= 0 and
                abs(report[f"rss_{window}_kib"] - sum(parts)) <= 2, "inconsistent RSS components")


def check_endurance(report):
    check_memory(report)
    require(report["elapsed_secs"] >= 2400, "incomplete load interval")
    return check_load_windows(report)


def check_load_windows(report):
    windows, idle = report["load_windows"], report["post_load"]
    require(len(windows) == 6 and report["samples"] >= 12, "incomplete load interval")
    require(len(idle) == 13 and idle[0]["elapsed_s"] == 0 and idle[-1]["elapsed_s"] >= 120,
            "incomplete idle interval")
    for i, sample in enumerate(idle):
        require(0 <= sample["elapsed_s"] - 10 * i < 10, "missing idle sampling interval")
        require(sample["VmRSS"] == sample["RssAnon"] + sample["RssFile"] + sample["RssShmem"]
                and sample["RssAnon"] > 0 and min(sample["RssFile"], sample["RssShmem"]) >= 0,
                "invalid idle RSS")
    for sample in windows:
        parts = [sample[k] for k in ("anonymous_kib", "file_kib", "shared_kib")]
        require(abs(sum(parts) - sample["rss_kib"]) <= 2 and parts[0] > 0 and min(parts) >= 0,
                "invalid load RSS")
    # Each third combines two slices, potentially of different lengths. The
    # independent roundings of the slice and third means can differ by one KiB.
    for start, window in ((2, "mid"), (4, "late")):
        a, b, c = (i * report["samples"] // 6 for i in range(start, start + 3))
        for field, prefix in (("rss_kib", "rss"), ("anonymous_kib", "rss_anon"),
                              ("file_kib", "rss_file"), ("shared_kib", "rss_shmem")):
            weighted = (b - a) * windows[start][field] + (c - b) * windows[start + 1][field]
            require(abs(weighted - (c - a) * report[f"{prefix}_{window}_kib"]) <= c - a,
                    "load windows disagree with measured thirds")
    return all(a["anonymous_kib"] < b["anonymous_kib"] for a, b in zip(windows, windows[1:]))


def check_sync_overlap(report):
    rows = report["intervals"]
    require(report["columns"] == ["request_us", "sync_union_us", "root_us", "staged_us",
                                  "namespace_us", "sqlite_us", "namespace_calls", "sqlite_calls"]
            and len(rows) == report["scored_cycles"] == 1024 and report["verified_gets"] == 2048,
            "incomplete sync trace")
    for row in rows:
        require(len(row) == 8 and all(type(v) is int and v >= 0 for v in row)
                and 0 < row[1] <= row[0] and row[1] <= sum(row[2:6]) + 2
                and row[6] > 0, "invalid or double-counted sync interval")
    ordered = sorted(rows, key=lambda row: row[0])
    for label, group in (("all", ordered), ("central_50_pct", ordered[256:768]), ("slowest_52", ordered[-52:])):
        measured = report[label]
        elapsed = sum(row[0] for row in group)
        covered = sum(row[1] for row in group)
        require(measured["count"] == len(group) and measured["covered_pct"] == round(100 * covered / elapsed, 2)
                and measured["mean_put_us"] == round(elapsed / len(group), 1)
                and measured["mean_nonoverlap_us"] == round((elapsed - covered) / len(group), 1),
                "sync attribution disagrees with intervals")
        for name, col in (("namespace", 6), ("sqlite", 7)):
            require(measured["classes"][name]["calls"] == sum(row[col] for row in group),
                    "sync call counts do not reconcile")


def check_disk_activity(report, *, pilot=False):
    """Require work at each layer. A directory name or one final sync is not a disk witness."""
    backing = report["backing"]
    require(backing["filesystem"] == "ext4" and backing["vm_disk"] == "virtio"
            and backing["uuid_match"] is True and backing["capacity_bytes"] == 6 * 1024**3
            and backing["written_sectors"] > 0 and backing["flushes"] > 0,
            "unverified disk backing")
    if pilot:
        require(180 <= report["elapsed_secs"] < 900 and report["sts_expiry"].startswith("SKIPPED:")
                and report["sweeper"] == "ok" and report["gates"] == "none"
                and report["driver_rc"] == report["http_5xx"] == 0 and not report["failures"]
                and not report["mismatches"] and not report["errors_sample"]
                and report["terminal_cleanup"]["verified"] == report["terminal_cleanup"]["registered"] > 0
                and report["terminal_cleanup"]["pending"] == report["terminal_cleanup"]["failed"] == 0,
                "invalid disk pilot")
    else:
        check_endurance(report)
    points = report["disk_observations"]
    require(len(points) == 6, "incomplete disk observations")
    for i, point in enumerate(points):
        require(i <= 6 * point["elapsed_s"] / report["elapsed_secs"] < i + 1
                and 0 < point["activity_bytes"] <= point["btree_bytes"] <= point["logical_bytes"],
                "missing disk interval or inconsistent database allocation")
    for a, b in zip(points, points[1:]):
        for layer, counter in (("loop", "written_sectors"), ("guest_disk", "written_sectors"),
                               ("guest_disk", "flushes"), ("process_io", "write_bytes")):
            require(0 < a[layer][counter] < b[layer][counter], f"missing disk progress: {layer}/{counter}")


def check_sync_split(report, binary_sha):
    require(report["binary_sha256"] == binary_sha and report["cycle_order"] ==
            ["fresh", "overwrite", "overwrite", "fresh"], "wrong sync control build or workload")
    names = ("root", "staged", "object", "bucket", "sqlite", "namespace", "other")
    columns = ["request_us", "sync_union_us"] + [f"{name}_{suffix}" for suffix in ("us", "calls")
                                                for name in names]
    rows = report["intervals"]
    require(report["columns"] == columns and len(rows) == 1024, "incomplete sync split")
    buckets = []
    for row in rows:
        require(len(row) == len(columns) and all(type(v) is int and v >= 0 for v in row),
                "invalid split interval")
        point = dict(zip(columns, row, strict=True))
        require(0 < point["sync_union_us"] <= point["request_us"]
                and point["sync_union_us"] <= sum(point[f"{k}_us"] for k in names) + 4
                and point["root_calls"] == point["staged_calls"] == point["object_calls"] == 1
                and point["namespace_calls"] == point["other_calls"] == 0,
                "missing file barrier or unclassified sync")
        buckets.append(point["bucket_calls"])
    require([buckets.count(k) for k in (1, 2, 3)] == [825, 119, 80]
            and sum(v > 1 for i, v in enumerate(buckets) if i % 4 in (0, 3)) == 110,
            "bucket synchronization counts changed")


def check_cleanup_batches(report, baseline):
    rows = report["arms"]
    require([(r["pair"], r["position"], r["build"]) for r in rows] ==
            [(0, 1, "control"), (0, 2, "control"), (1, 1, "control"), (1, 2, "candidate"),
             (2, 1, "candidate"), (2, 2, "control")], "wrong grouped cleanup order")
    builds = {"control": baseline, "candidate": rows[3]["binary_sha256"]}
    require(builds["candidate"] != baseline, "duplicate cleanup binaries")
    for row in rows:
        calls = row["sync_counts"]
        samples = row["put_us"]
        require(row["binary_sha256"] == builds[row["build"]] and row["verified_puts"] == len(samples) == 512
                and row["verified_gets"] == 1024 and row["unlinks"] == 265 and row["debt_after_drain"] == 0,
                "incomplete cleanup trial or outstanding debt")
        require(calls["staged"] == calls["object"] == 534 and calls["root"] == 537
                and calls["fresh"] == 267 and calls["hot"] + calls["fresh"] == row["total_dir_syncs"]
                and calls["hot"] - calls["fresh"] == row["excess_hot_all"] >= 0,
                "missing or inconsistent cleanup barriers")
        require(min(samples) > 0 and median(samples) == row["median_us"]
                and abs(sum(samples) / len(samples) - row["mean_us"]) <= 0.0051,
                "cleanup timings do not reconcile")
    for control, draft in ((rows[2], rows[3]), (rows[5], rows[4])):
        require(draft["total_dir_syncs"] < control["total_dir_syncs"]
                and draft["median_us"] > control["median_us"], "reassess grouped cleanup rejection")


def check_disk_cache_control(default, limited):
    check_disk_activity(limited)
    require(limited["backing"]["binary_sha256"] == default["backing"]["binary_sha256"]
            and limited["cache_bytes_per_conn"] == 4 * 1024**2 and "cache_bytes_per_conn" not in default,
            "unmatched disk cache fixtures")
    require(limited["rss_anon_late_kib"] < default["rss_anon_late_kib"]
            and limited["rss_peak_kib"] > default["rss_peak_kib"]
            and limited["post_load"][-1]["VmRSS"] > default["post_load"][-1]["VmRSS"],
            "reassess disk cache peak and idle memory")
    for report, expected in ((default, 3512), (limited, 4352)):
        points = report["disk_observations"]
        mid, late = (sum(p["activity_bytes"] for p in points[i:i+2]) for i in (2, 4))
        require(late - mid == 2 * 1024 * expected, "activity allocation comparison changed")
    return limited["rss_anon_late_kib"] / limited["rss_anon_mid_kib"] - 1


def check_bucket_isolation(report, binary_sha):
    require(report["binary_sha256"] == binary_sha and report["columns"] ==
            ["overwrite", "request_us", "fresh_dir_calls", "overwrite_dir_calls", "dir_us", "hot_unlinks"]
            and len(report["intervals"]) == 1024, "incomplete bucket isolation")
    totals = [0, 0]
    for i, row in enumerate(report["intervals"]):
        require(len(row) == 6 and all(type(v) is int and v >= 0 for v in row),
                "invalid directory observation")
        hot, elapsed, fresh_calls, hot_calls, _, _ = row
        require(hot == int(i % 4 in (1, 2)) and elapsed > 0
                and fresh_calls == 1 - hot and hot_calls >= hot, "missing foreground bucket barrier")
        totals[hot] += hot_calls
    require(totals == [106, 625] and report["observed_hot_bucket_unlinks"] == 521
            and sum(row[-1] for row in report["intervals"]) == 500, "reassess deferred cleanup attribution")


def check_memory_reuse(report, binary):
    backing = report["backing"]
    require(report["original_gates_passed"] is True and report["exits"] == [0, 0, 0]
            and report["inputs_sha256"]["cairn"] == binary and backing["uuid_match"] is True
            and backing["filesystem"] == "ext4" and backing["guest_ext4_loop_image_bytes"] == 6 * 1024**3
            and [p["phase"] for p in report["phases"]] == [1, 2], "invalid memory reuse fixture")
    process = [report["process"]["pid"], report["process"]["start_ticks"]]
    buckets = {"soak-lc", "soak-lock", "soak-mp", "soak-sse", "soak-ver"}
    growth = []
    previous = None
    last_request = 0
    for phase in report["phases"]:
        run, windows = phase["original_gates_report"], phase["wall_windows"]
        check_memory(run)
        require(run["elapsed_secs"] >= 1200 and len(windows) == 6
                and phase["load_disk_delta"]["flushes"] > 0
                and phase["load_disk_delta"]["sectors_written"] > 0,
                "incomplete memory reuse phase")
        require(phase["requests_before"] >= last_request
                and run["requests"] - phase["requests_before"] == phase["request_count_delta"] > 0,
                "cumulative request count used as phase count")
        last_request = run["requests"]
        idle = run["post_load"]
        require(phase["server_before"] == phase["server_after"] == process
                and all([r["pid"], r["start_ticks"]] == process for r in idle),
                "server restarted during memory reuse trial")
        require([round(r["elapsed_s"]) for r in idle] == list(range(0, 121, 10))
                and all(r["VmRSS"] == r["RssAnon"] + r["RssFile"] + r["RssShmem"] for r in idle),
                "incomplete reuse idle evidence")
        if phase["phase"] == 2:
            buckets |= {name + "-p2" for name in buckets}
        for i, window in enumerate(windows):
            point = window["disk_sample"]
            require(window["elapsed_s"] == [200*i, 200*(i+1)] and window["samples"] >= 100
                    and abs(point["elapsed_s"] - (200*i + 100)) <= 5
                    and point["start_ticks"] == process[1] and set(point["buckets"]) == buckets,
                    "missing load window or fresh bucket set")
            if previous:
                require(previous["activity_rows"] < point["activity_rows"]
                        and previous["process_io"]["write_bytes"] < point["process_io"]["write_bytes"]
                        and previous["guest_disk"]["written_sectors"] < point["guest_disk"]["written_sectors"],
                        "missing same-process disk progress")
            previous = point
        means = [w["mean"] for w in windows]
        delta = (means[-1]["rss_kib"] - means[0]["rss_kib"]) / 1024
        anon = (means[-1]["anonymous_kib"] - means[0]["anonymous_kib"]) / 1024
        require(round(delta, 2) == phase["rss_first_to_last_mib"]
                and round(anon, 2) == phase["anon_first_to_last_mib"]
                and anon > delta > 0 and all(a["rss_kib"] < b["rss_kib"] for a, b in zip(means, means[1:])),
                "reassess repeat-load RSS growth")
        growth.append(delta)
    return growth


def check_fixed_memory(report, binary):
    from collections import Counter

    require(report["binary_sha256"] == binary and report["filesystem"] == "ext4"
            and report["uuid_match"] and report["exit_status"] == report["errors"] == 0,
            "invalid fixed-cardinality run")
    boundaries, stages = report["boundaries"], report["stages"]
    require(len(boundaries) == 7 and len({b["keyset_sha256"] for b in boundaries}) == 1
            and all(b["keys"] == b["versions"] == 64 and b["markers"] == 0 for b in boundaries),
            "key or version cardinality changed")
    require([s["mode"] for s in stages] == ["get", "overwrite+get", "get"]
            and len(report["samples"]) == 39, "missing fixed-cardinality phase")
    deltas = []
    for i, stage in enumerate(stages, 1):
        counts = stage["counts"]
        expected = {f"{op}:200": n for op, n in counts.items()}
        require(stage["stage"] == i and stage["elapsed_s"] >= 300 and stage["max_starts_in_1s"] <= 40
                and len(stage["workers"]) == 14 and 11500 <= sum(counts.values()) <= 12000
                and all(w["GET"] > 0 and w.get("PUT", 0) == (w["GET"] if i == 2 else 0) for w in stage["workers"])
                and all(sum(map(Counter, stage[k]), Counter()) == counts for k in ("workers", "minute_start_counts"))
                and stage["server_delta"] == expected
                and Counter(stage["server_after"]) - Counter(stage["server_baseline"]) == expected,
                "unreconciled fixed-cardinality requests")
        rows = [s for s in report["samples"] if s["stage"] == i]
        schedule = [("load", t) for t in range(0, 301, 60)] + [("idle", t) for t in range(0, 61, 10)]
        require([(s["period"], s["target_s"]) for s in rows] == schedule
                and all(s["identity"] == report["process"] and abs(s["target_s"] - s["elapsed_s"]) < 2
                        and s["VmRSS"] == s["RssAnon"] + s["RssFile"] + s["RssShmem"] for s in rows),
                "invalid fixed-cardinality observations")
        start, drained, idle = boundaries[2*i-2:2*i+1]
        points = [*rows[:7], rows[-1]]
        require(all(s["db_version_rows"] == s["db_distinct_keys"] == 64 for s in points)
                and start["activity_rows"] + counts.get("PUT", 0) == drained["activity_rows"] == idle["activity_rows"],
                "unmatched fixed-cardinality activity")
        if i != 2:
            require(all(s["activity_rows"] == start["activity_rows"] and s["logical_bytes"] == start["logical_bytes"]
                        for s in points), "database growth during read-only phase")
        deltas.append(round((rows[5]["VmRSS"] - rows[0]["VmRSS"]) / 1024, 2))
    require(deltas == [1.82, 10.02, 0.67], "reassess fixed-cardinality memory growth")
    return deltas


def check_retention(report):
    """Partial mixed load and fixed-key allocation probes cannot qualify endurance."""
    partial = report["partial"]
    require(partial["status"] == "owner_requested_early_stop" and partial["driver_verdict"] is None
            and partial["stop_epoch"] - partial["start_epoch"] == partial["seconds"] == 47_187
            and partial["server_exit"] == 0 and partial["supervisor_exit"] == 1
            and partial["filesystem"] == "ext4" and partial["unmounted"],
            "incomplete mixed run is not an endurance pass")
    thirds = partial["thirds"]
    require(len(thirds) == 3 and sum(t["samples"] for t in thirds) == partial["sample_count"] == 44_923
            and all(t["rss_kib_sum"] == t["anon_kib_sum"] + t["file_kib_sum"] and t["samples"] > 0
                    for t in thirds), "invalid partial RSS windows")
    middle, late = (t["rss_kib_sum"] / t["samples"] for t in thirds[1:])
    require(late > middle * 1.10 and late - middle > 64 * 1024, "reassess partial RSS growth")

    trials = report["allocation_trials"]
    require(len(trials) == 2 and set(trials[0]["arms"]) == {"large", "fresh", "nomap", "smallcache", "original"}
            and set(trials[1]["arms"]) == {"both"}, "incomplete allocation controls")
    pairs = 0
    for trial in trials:
        binaries = trial["inputs_sha256"]
        require(trial["filesystem"] == "ext4" and trial["unmounted"] and trial["exit_status"] == 0
                and binaries["original"] == partial["binary_sha256"] != binaries["cairn"]
                and binaries["cairn"] == trials[0]["inputs_sha256"]["cairn"]
                and trial["seed"]["rows"] == 1_382_400, "allocation fixture or binary mismatch")
        for name, arm in trial["arms"].items():
            phases = arm["phases"]
            rows = 64 if name == "fresh" else trial["seed"]["rows"] + 64
            require(arm["binary"] == ("original" if name == "original" else "cairn")
                    and arm["cache_mib_per_connection"] == (4 if name in ("both", "smallcache") else 64)
                    and arm["mmap_mib"] == (0 if name in ("both", "nomap") else 256)
                    and arm["server_processes"] == 1 and arm["server_exit"] == 0
                    and min(arm["written_sectors"][k] for k in ("loop", "guest")) > 0
                    and len(phases) == {"both": 14, "large": 3}.get(name, 2)
                    and arm["initial"]["rows"] == rows and arm["initial"]["keys"] == [64, 64],
                    f"{name}: allocation control changed")
            for phase in phases:
                pairs += phase["pairs"]
                rows += phase["pairs"]
                require(phase["pairs"] == 3072 and phase["rows"] == rows and phase["keys"] == [64, 64]
                        and 0 <= phase["late"] <= phase["pairs"], f"{name}: missing fixed-key operations")
                sample = phase["after"]
                require(sample["rss"] >= sample["anon"] > 0 and sample["file"] >= sample["db_rss"] >= 0
                        and (arm["mmap_mib"] or sample["db_rss"] == 0)
                        and (name == "original" or min(sample["rust"], sample["sqlite"]) > 0),
                        f"{name}: invalid residency or allocation sample")

    controls = trials[0]["arms"]
    large = controls["large"]["phases"][1]
    mapped = large["after"]["db_rss"]
    require(mapped > 190 and controls["original"]["phases"][1]["after"]["db_rss"] > 190
            and large["long_idle"]["900"]["db_rss"] > 190
            and controls["nomap"]["phases"][1]["after"]["rss"] < 100, "reassess mapping control")
    combined = trials[1]["arms"]["both"]
    cycles = combined["phases"]
    checkpoints = combined["anon_mapping_checkpoints"]
    require([(p["phase"], p["idle_seconds"]) for p in checkpoints]
            == [(i, 30) for i in range(1, 15)] + [(14, 300)]
            and all(p["anon_kib"] == p["small_anon_kib"] + p["large_anon_kib"] for p in checkpoints),
            "missing or inconsistent mapping checkpoints")
    start, end = checkpoints[0], checkpoints[-2]
    require(start["threads"] == end["threads"] and end["small_vmas"] > start["small_vmas"]
            and end["small_anon_kib"] - start["small_anon_kib"] > .95 * (end["anon_kib"] - start["anon_kib"]),
            "reassess small mapping growth")
    first, last = cycles[0]["after"], cycles[-1]["after"]
    require(cycles[-1]["long_idle"]["300"]["anon"] > first["anon"] + 15
            and last["anon"] > first["anon"] + 20
            and all(abs(last[k] - first[k]) < 1 for k in ("rust", "sqlite")),
            "reassess residual anonymous growth")
    return late / middle - 1, 2 * pairs, last["anon"] - first["anon"]


def check_build_memory(report, retention):
    """Reconcile allocation coverage separately from the two uninstrumented build comparisons."""
    probe = report["census"]
    baseline = retention["allocation_trials"][1]
    require(report["scope"] == "fixed_key_memory_only" and probe["scope"] == "link_interposed_requests_only"
            and probe["control"] == baseline["results_sha256"] and probe["exit"] == 0 and probe["unmounted"]
            and probe["revision"] == retention["partial"]["revision"]
            and probe["rejected_preflight"]["eligible"] is False, "invalid allocation probe scope")
    for key in ("calibration_bytes", "native_calibration_bytes"):
        samples = probe[key]
        require(len(samples) == 6 and [n - samples[0] for n in samples] == [0, 2**20, 2**21, 0, 4096, 0],
                "allocation calibration failed")
    counts = probe["final_counts"]
    phases = probe["phases"]
    require(len(phases) == 14 and probe["sample_count"] == 1026
            and counts["missing"] == counts["duplicates"] == counts["failed"] == 0
            and 0 < counts["added"] - counts["removed"] <= probe["peak_blocks"]
            and all(p["pairs"] == 3072 and p["keys"] == [64, 64]
                    and p["after"]["spanned"] >= p["after"]["requested"] > 0 for p in phases)
            and sum(p["pairs"] * 2 for p in phases) == probe["sum_operations"] == 86_016,
            "incomplete allocation census")

    limited, defaults = report["build_trials"]
    require(limited["commit"] == defaults["commit"] != probe["revision"]
            and all(limited["inputs"][k] == defaults["inputs"][k]
                    for k in ("original", "cairn", "lab_seed", "driver.tar"))
            and len({limited["inputs"]["original"], limited["inputs"]["cairn"], probe["executable"]}) == 3,
            "different builds or probe substituted for uninstrumented executable")
    symbols = report["symbol_rebuilds"]
    ranges = report["release_allocator_ranges"]
    for role in ("original", "cairn"):
        build = symbols[role]
        require(build["measured_sha256"] == limited["inputs"][role]
                and build["same_text"] == (build["measured_text"] == build["unstripped_text"]),
                "symbol rebuild does not match the reported comparison")
    spans = {s["symbol"]: s for s in ranges["spans"]}
    require(not symbols["original"]["same_text"] and symbols["cairn"]["same_text"]
            and ranges["different_bytes"] > 0 and ranges["same_layout"]
            and {"malloc", "c.malloc.malloc", "free", "heap.SmpAllocator.alloc"} <= spans.keys()
            and spans["malloc"]["text_offset"] == spans["c.malloc.malloc"]["text_offset"]
            and len({s["text_offset"] for s in spans.values()}) == 7
            and all(s["length"] > 0 and s["measured"] == s["with_symbols"]
                    and ranges["last_difference"] < s["text_offset"]
                    and s["text_offset"] + s["length"] <= symbols["original"]["measured_text"]["size"]
                    for s in spans.values()), "invalid allocator range evidence")
    for trial, order, mapping, cache in (
        (limited, ["zig1", "lld1", "lld2", "zig2"], 0, 4),
        (defaults, ["lld1", "zig1", "zig2", "lld2"], 256, 64),
    ):
        require(trial["order"] == order and set(trial["arms"]) == set(order)
                and trial["server_settings"] == {"mmap_bytes": mapping * 2**20, "cache_per_conn": cache * 2**20}
                and trial["seed"]["rows"] == 1_382_400 and trial["seed"]["keys"] == [0, 0]
                and trial["filesystem"] == "ext4" and trial["unmounted"] and trial["exit"] == 0,
                "wrong memory control order, history or cache profile")
        growth = {}
        for name, arm in trial["arms"].items():
            cycles = arm["cycles"]
            require(arm["binary"] == ("original" if name.startswith("zig") else "cairn")
                    and arm["server_processes"] == 1 and arm["server_exit"] == 0
                    and min(arm["written_sectors"][k] for k in ("loop", "disk")) > 0
                    and len(cycles) == 5 and all(
                        c["keys"] == [64, 64] and c["pairs"] == 3072 and 0 <= c["late"] <= c["pairs"]
                        and c["rows"] == trial["seed"]["rows"] + 64 + i * 3072
                        and c["rss_kib"] >= c["anon_kib"] > 0 for i, c in enumerate(cycles, 1)),
                    f"{name}: incomplete uninstrumented memory arm")
            growth[name] = cycles[-1]["anon_kib"] - cycles[0]["anon_kib"]
            require(growth[name] == arm["delta_kib"], "wrong anonymous memory delta")
        contrasts = [growth["zig" + i] - growth["lld" + i] for i in ("1", "2")]
        require(contrasts == trial["contrasts_kib"] and min(contrasts) > 0
                and trial["direction_repeated"] and trial["requests"] == 122_880,
                "reassess build memory comparison in each order")
    return defaults["contrasts_kib"]


def check_seeded_arm(arm, binary):
    """A short mixed-load screen is not an endurance pass, even if its own gates are green."""
    run = arm["result"]
    require(arm["binary_sha256"] == binary and arm["status"] == arm["server_exit"] == 0
            and arm["activity_rows"] > 1_382_400 and min(arm["write_sector_delta"][k] for k in ("guest", "loop")) > 0
            and run["elapsed_secs"] >= 1110 and run["samples"] >= 900, "invalid seeded workload arm")
    check_memory(run)
    require(check_load_windows(run), "reassess monotonic anonymous growth in the seeded screen")
    maps = arm["maps"]
    require([m["tick"] for m in maps] == list(range(1, run["samples"] + 1, 30))
            and all(m["rss"] >= m["anon"] >= m["small"] >= 0
                    and m["rss"] >= m["db_rss"] >= m["db_pss"] >= 0 for m in maps),
            "incomplete mapping observations")
    require(run["gib_moved"] > 0 and abs(run["cpu_secs"] / run["gib_moved"] - run["cpu_secs_per_gib"]) <= .051,
            "inconsistent CPU per declared GiB")


def check_seeded_builds(report, builds):
    trials = report["runs"]
    require(report["scope"] == "seeded_mixed_screen_only"
            and [t["order"] for t in trials] == [["original", "cairn"], ["cairn", "original"]]
            and all(len({t[k] for t in trials}) == 1 for k in ("driver_sha256", "observer_sha256", "harness_sha256")),
            "missing reverse order or mismatched mixed workload")
    default = builds["build_trials"][1]
    receipts = set()
    requests = cleanups = 0
    for trial in trials:
        require(trial["source"] == default["commit"] and trial["seed_activity_rows"] == default["seed"]["rows"]
                and trial["filesystem"] == "ext4" and trial["unmounted"] and trial["exit"] == 0
                and set(trial["arms"]) == set(trial["order"]), "invalid seeded comparison")
        for name, arm in trial["arms"].items():
            check_seeded_arm(arm, default["inputs"][name])
            receipts.add(arm["sample_sha256"])
            requests += arm["result"]["requests"]
            cleanups += arm["result"]["terminal_cleanup"]["verified"]
        a, b = (trial["arms"][k]["result"] for k in ("original", "cairn"))
        require(b["rss_peak_kib"] < a["rss_peak_kib"] and b["rss_anon_late_kib"] < a["rss_anon_late_kib"]
                and b["cpu_secs_per_gib"] > a["cpu_secs_per_gib"], "reassess mixed CPU and memory tradeoff")
    require(len(receipts) == 4 and (requests, cleanups) == (205_006, 4493),
            "reused samples or inconsistent seeded totals")
    return requests, cleanups


def check_fd_sampling(report, retention):
    """Keep the original failure visible; the independent observer cannot reclassify that run."""
    failure, history, observer = report["failed_ci"], report["historic"], report["observer"]
    require(failure["fd_late"] - failure["fd_mid"] > 32
            and failure["fd_late"] > 1.25 * failure["fd_mid"]
            and history["sha256"] == retention["partial"]["sha256"]["samples.tsv"],
            "missing original FD growth failure or history")
    example = history["example"]
    require(len(example) == failure["sample_count"] == 165
            and sum(v > 200 for v in example[55:110]) == 1 and sum(v > 200 for v in example[110:]) == 10,
            "missing sparse FD comparison")
    peak, idle = observer["peak"], observer["last_idle_five_seconds"]
    require(observer["unmounted"] and all(code == 0 for code in observer["exit_status"].values())
            and sum(x["count"] for x in observer["thirds"]) == observer["samples"]
            and sum(peak["classes"].values()) == peak["n"] > 200 and not peak["done"]
            and idle["count"] > 0 and 0 < idle["sum"] <= idle["max"] * idle["count"]
            and idle["max"] < 100 and len(observer["burst_seconds"]) == 99, "invalid FD burst evidence")
    for arm in report["validation"]:
        counts = arm["fd_window_counts"]
        require(len(counts) == 3 and sum(counts) == arm["fd_observations"]
                and min(counts) >= 2400 and 0 < arm["fd_max_gap_ms"] <= 1000
                and 0 < arm["fd_scrape_peak"] <= arm["fd_peak"] <= 4096
                and not (arm["fd_late"] - arm["fd_mid"] > 32 and arm["fd_climb_pct"] > 25)
                and arm["driver_rc"] == arm["http_5xx"] == 0 and arm["gates"] == "none",
                "incomplete FD coverage, missing peak or failed soak")
    require([r["profile"] for r in report["validation"]] == ["debug", "release"],
            "missing FD validation profile")


def check_allocator_isolation(report):
    """Reject a lower RSS result if the allocator costs CPU or the A/A tail is unstable."""
    arms = report["arms"]
    order = ["ctrl-Z0", "ctrl-Z1", "ab-Z", "ab-M", "ba-M", "ba-Z"]
    require(report["order"] == [a["arm"] for a in arms] == order
            and report["binary"] == report["input_sha256"]["cairn"]
            and report["filesystem"] == "ext4" and report["unmounted"] and report["guest_exit"] == 0
            and report["bytes_per_op"] == 4096 and report["rate_pairs_per_second"] == 32
            and report["workers"] == 8 and report["warmup_pairs"] == 1280,
            "invalid allocator isolation fixture")
    for arm, mode in zip(arms, "ZZZMMZ", strict=True):
        require(arm["heap"] == mode and arm["selection"] == {
            "binary": report["binary"], "layout": report["executable_layout_hash"],
            "seed": report["seed_sha256"], "server_exit": 0,
        }, "allocator selection, layout or seed changed")
        n = arm["ops_each"]
        require(n == 10_240 and arm["counters"] == {"PUT": n, "GET": n}
                and arm["state"]["keys"] == [64, 64] and arm["state"]["rows"] == 1_393_984
                and arm["idle_growth_kib"] == arm["anonymous_idle_kib"] - arm["warm_idle_kib"]
                and min(arm["written_sectors"][k] for k in ("guest", "loop")) > 0
                and math.isclose(n / arm["seconds"], arm["pairs_per_sec"])
                and math.isclose((arm["user_ticks"] + arm["system_ticks"]) / arm["hz"]
                                 / (n * 2 * 4096 / 2**30), arm["cpu_per_gib"]),
                "inconsistent allocator workload or resource counters")
        for op in ("put", "get"):
            left, rank, right = arm[f"{op}_p99_bracket_ns"]
            require(0 < arm[f"{op}_p50_ns"] <= left <= rank == arm[f"{op}_p99_ns"] <= right,
                    "invalid allocator latency bracket")
    pairs = [(arms[2], arms[3]), (arms[5], arms[4])]
    tails = ("put_p99_ns", "get_p99_ns")
    gates = {
        "matched_rate": all(abs(a["pairs_per_sec"] / 32 - 1) <= .02 for a in arms),
        "stable_control": all(abs(arms[1][k] / arms[0][k] - 1) <= .05 for k in (*tails, "cpu_per_gib")),
        "paired_tail_limit": all(m[k] <= z[k] * 1.05 for z, m in pairs for k in tails),
        "lower_anonymous_and_growth": all(m[k] < z[k] for z, m in pairs
                                         for k in ("anonymous_idle_kib", "idle_growth_kib")),
        "no_cpu_increase": all(m["cpu_per_gib"] <= z["cpu_per_gib"] for z, m in pairs),
    }
    require(report["gates"] == gates and report["passed_screen"] == all(gates.values())
            and not gates["stable_control"] and arms[1]["get_p99_ns"] > arms[0]["get_p99_ns"] * 1.05
            and all(m["cpu_per_gib"] > z["cpu_per_gib"] for z, m in pairs),
            "reassess allocator rejection")
    return [round(100 * (m["cpu_per_gib"] / z["cpu_per_gib"] - 1), 2) for z, m in pairs]


def check_owned_allocations(report):
    """Allocation calls and cumulative heap bytes are distinct from live memory."""
    arms = report["arms"]
    require(report["scope"] == "whole_process_glibc_debug_call_counts_only"
            and report["base_sha256"] != report["candidate_sha256"]
            and [(a["case"], a["role"]) for a in arms]
            == [(case, role) for case in ("short", "long", "cleanup") for role in "ABBA"],
            "missing or reordered allocation comparison")
    calls = []
    for arm in arms:
        counters = arm["calls"]
        require(arm["checked"] == 1024 and set(counters) == {"malloc", "calloc", "realloc"}
                and all(n > 0 and size > 0 and errors == 0 for n, size, errors in counters.values())
                and sum(c[1] for c in counters.values()) == arm["heap_total"],
                "incomplete allocation counters")
        if arm["case"] != "cleanup":
            require(arm["requests"] == arm["checked"] and (arm["key_bytes"], arm["query_bytes"])
                    == ((5, 0) if arm["case"] == "short" else (900, 2055)), "changed GET workload")
        calls.append(sum(c[0] for c in counters.values()))
    require(len({a["seed"] for a in arms[8:]}) == 1, "cleanup snapshots differ")
    savings = []
    for offset in (0, 4, 8):
        for old, new in ((offset, offset + 1), (offset + 3, offset + 2)):
            require(calls[old] > calls[new], "reassess allocation count reduction")
            saved = arms[old]["heap_total"] - arms[new]["heap_total"]
            require(saved < 0 if offset == 0 else saved > 0, "reassess cumulative heap bytes")
            savings.append(calls[old] - calls[new])
    return savings


def check_ownership_control(report):
    """Never credit an incomplete comparison or erase its original readback failure."""
    rows = report["arms"]
    require(report["qualification"] == "rejected" and report["supervisor_exit"] != 0 and report["vm_removed"]
            and [r["name"] for r in rows] == ["ctrl-A0", "ctrl-A1", "ab-A", "ab-B", "ba-B", "ba-A"]
            and len({r["seed_sha256"] for r in rows}) == 1
            and all(r["binary_sha256"] == report["inputs"][name] for r, name in zip(
                rows, ("original", "original", "original", "cairn", "cairn", "original"), strict=True)),
            "incomplete ownership control history")
    require(all(r["completed"] and r["counts"] == {"GET": 10240, "PUT": 10240}
                and math.isclose(r["rate"], 10240 / r["seconds"]) for r in rows[:-1]),
            "missing ownership control observations")
    failure = rows[-1]
    require(not failure["completed"] and failure["counts"] is None and failure["sample_sha256"] is None
            and failure["get_status"] == 200 and failure["failure"] == "GET byte mismatch after acknowledged PUT",
            "lost failed readback or substituted reverse arm")
    ratio = rows[3]["put_p99_ns"] / rows[2]["put_p99_ns"]
    require(rows[1]["rate"] < 32 * .98 and ratio > 1.05
            and all(rows[1][k] > rows[0][k] * 1.05 for k in ("put_p99_ns", "get_p99_ns")),
            "reassess ownership latency control")
    return ratio - 1


def check_overlay_visibility(report, control):
    """A new correctness run cannot replace the failed performance arm."""
    release = report["release"]
    require(release["scope"] == "read_after_write_only" and release["unmounted"]
            and release["guest_written_sectors"] > 0 and release["inputs"]["cairn"] not in {
                control["inputs"]["original"], control["inputs"]["cairn"]}
            and report["before"] == "missing acknowledged row"
            and report["after"] == "acknowledged row and tags visible", "invalid overlay regression evidence")
    require(set(report["debug"]) == {"default", "fast"} and all(
        run["concurrency_cases"] == 11 and run["independent_overwrites"] == 512
        and run["signed_sequences"] == 2048 and run["after_restart"] == 64
        for run in report["debug"].values()), "incomplete debug visibility checks")
    warm, load, restart = release["stages"]
    for stage, offset, n in ((warm, 0, 1280), (load, 1280, 10240)):
        require(stage["stage"] == "load" and stage["offset"] == offset and stage["verified"] == n
                and stage["delta"] == {"PUT": n, "GET": n, "HEAD": n}
                and stage["state"]["rows"] == 1_382_400 + 64 + offset + n
                and stage["state"]["keys"] == [64, 64], "incomplete signed read-after-write evidence")
    require(restart["stage"] == "restart" and restart["server_exit"] == 0 and restart["keys"] == 64
            and restart["state"]["rows"] == load["state"]["rows"]
            and restart["state"]["keys"] == [64, 64], "incomplete post-restart readback")
    return warm["verified"] + load["verified"]


def check_visibility_soak(report, visibility):
    soak, archive = report["soak"], report["archive"]
    binary = visibility["release"]["inputs"]["cairn"]
    require(soak["source"] == visibility["commit"] and soak["scope"] == "seeded_40min_only"
            and soak["filesystem"] == "ext4" and soak["unmounted"] and soak["exit"] == 0
            and soak["seed_activity_rows"] == 1_382_400, "invalid corrected soak scope")
    arm = soak["arms"]["cairn"]
    check_seeded_arm(arm, binary)
    run = arm["result"]
    require(check_endurance(run) and len(run["fd_window_counts"]) == 3
            and min(run["fd_window_counts"]) >= 32_000 and 0 < run["fd_max_gap_ms"] <= 1000
            and sum(run["fd_window_counts"]) == run["fd_observations"]
            and 0 < run["fd_scrape_peak"] <= run["fd_peak"] <= 4096,
            "incomplete corrected soak or changed growth trend")
    events = archive["events"]
    require(archive["scope"] == "forced_guest_shutdown_only" and archive["binary_sha256"] == binary
            and [(e["phase"], e["forced"], e["exec_status"]) for e in events]
            == [("cold", True, 1), ("restored", True, 1), ("expired", True, 1), ("final", False, 0)]
            and len({e["boot_sha256"] for e in events}) == 4
            and len({e["disk_sha256"] for e in events}) == 1, "invalid guest-only archive recovery")
    return run["requests"], run["terminal_cleanup"]["verified"]


def check_recorder_upkeep(report):
    arms = report["arms"]
    require(report["exporter"] == "0.16.2" and report["ticks_per_second"] == 100
            and [a["mode"] for a in arms] == ["control", "upkeep", "upkeep", "control"],
            "incomplete recorder comparison")
    schedule = [("baseline", 0)] + [(kind, t) for t in (5, 10, 15, 20)
                                   for kind in ("before_tick", "after_tick")]
    schedule.extend([("before_render", 21), ("after_render", 21)])
    for arm in arms:
        samples = arm["samples"]
        require([(s["phase"], s["second"]) for s in samples] == schedule
                and all(s["records"] == s["second"] * 90_000 for s in samples)
                and arm["fixture_requests_total"] == arm["fixture_duration_seconds_count"] == 1_890_000
                and arm["fixture_duration_seconds_sum"] == 885_937.5, "lost recorder observations")
        require(all((s["operation_us"] > 0) == (arm["mode"] == "upkeep")
                    for s in samples if s["phase"] == "after_tick"), "missing or unexpected histogram drain")
    savings = []
    for control, upkeep in ((arms[0], arms[1]), (arms[3], arms[2])):
        before, after = control["samples"][-2], upkeep["samples"][-2]
        savings.append(1 - after["rss_kib"] / before["rss_kib"])
        require(after["anonymous_kib"] < before["anonymous_kib"]
                and round(100 * savings[-1]) == 69, "reassess isolated recorder RSS")
    return min(savings)


def check_server_recorder(report):
    arms = report["arms"]
    require([a["variant"] for a in arms] == ["a", "b", "b", "a"]
            and not report["paired_memory_eligible"] and not report["paired_latency_eligible"],
            "incomplete server trial cannot qualify")
    for arm in arms[:3]:
        metrics = arm["final_metrics"]
        require(arm["verified"] == arm["attempted"] == arm["responses"] == 60_000
                and arm["bytes_verified"] == 60_000 * 4096 and arm["statuses"] == {"200": 60_000}
                and arm["mismatches"] == arm["retries"] == arm["server_exit"] == 0
                and arm["metrics_calls"] == arm["workload_socket_count"] == 1 and arm["identity_verified"]
                and arm["disqualified_windows"] > 0, "incomplete recorder workload")
        require(metrics["histogram"] == metrics["body_histogram"] == {"GET": 60_001, "PUT": 2}
                and metrics["method_status"] == {"GET:200": 60_001, "PUT:200": 2}
                and metrics["body_outcomes"] == {"GET:dropped": 60_001, "PUT:dropped": 2},
                "missing pre-fix outcome evidence")
    require(arms[3]["fixture_ready_age_ns"] > report["protocol"]["startup_ns"] == 2_000_000_000
            and arms[3]["attempted"] == 0 and not arms[3]["qualified"]
            and arms[1]["post_load_pre_scrape"]["rss_kib"] - arms[0]["post_load_pre_scrape"]["rss_kib"] == 3128,
            "reassess server recorder result")


def check_body_accounting(report):
    from statistics import linear_regression

    arms, protocol = report["arms"], report["protocol"]
    require([a["variant"] for a in arms] == ["a", "b", "b", "a"]
            and report["builds"]["a"] != report["builds"]["b"]
            and protocol["payload_bytes"] == 4096 and protocol["requests_per_arm"] == 240_000
            and protocol["warmup_per_arm"] == 1, "invalid body accounting comparison")
    slopes = []
    for arm in arms:
        count = arm["verified"] + 1
        metrics = arm["metrics"]
        require(arm["phase"] == "verified" and arm["verified"] == arm["attempted"] == 240_000
                and arm["bytes_verified"] == 240_000 * 4096 and arm["scrape_status"] == 200
                and arm["scrapes"] == arm["load_sockets"] == 1
                and arm["server_exit"] == arm["retries"] == arm["mismatches"] == 0,
                "unverified body accounting workload")
        require(metrics["requests"] == metrics["bodies"] == {"GET": count, "PUT": 2}
                and metrics["statuses"] == {"GET:200": count, "PUT:200": 2}
                and metrics["outcomes"] == {"GET:complete": count, "PUT:complete": 2}
                and metrics["bytes"] == {"GET": count * 4096, "PUT": 0},
                "body counters do not match verified responses")
        samples = arm["samples"]
        require(samples[0]["verified"] == 0 and samples[-1]["verified"] == arm["verified"]
                and all(s["identity"] == samples[0]["identity"] and s["swap_kib"] == 0 for s in samples)
                and all(a["elapsed_s"] < b["elapsed_s"] and a["verified"] <= b["verified"]
                        for a, b in zip(samples, samples[1:])), "broken server memory timeline")
        mature = [s for s in samples if s["elapsed_s"] >= 60]
        require(len(mature) >= 3 and mature[-1]["elapsed_s"] - mature[0]["elapsed_s"] >= 60,
                "insufficient mature samples")
        slopes.append(linear_regression([s["elapsed_s"] / 60 for s in mature],
                                        [s["rss_kib"] for s in mature]).slope)
    require(slopes[1] < slopes[0] and slopes[2] > slopes[3], "reassess recorder memory order reversal")
    return sum(a["verified"] + 1 for a in arms)


def check_live_pager_timeout(report):
    check_disk_activity(report)
    require(report["probe_eligible"] is False and report["server_exit_code"] == 0
            and report["lab_build"]["sqlite_providers"] == 1
            and report["lab_build"]["binary_sha256"] == report["backing"]["binary_sha256"],
            "unverified live pager trial")
    rows = report["observations"]
    plan = [tuple(map(int, step.split(":"))) for step in report["probe_schedule"].split(",")]
    require([mode for _, mode in plan] == [1] * 19 + [2]
            and [(r["target_us"], r["mode"]) for r in rows] == [*plan, (0, 3)],
            "missing scheduled pager observation")
    require([(i, r["status"]) for i, r in enumerate(rows) if r["status"]] == [(13, 3)]
            and [i for i, r in enumerate(rows) if r["sample"] is None] == [13]
            and rows[13]["epoch_us"] - rows[13]["target_us"] == 1417,
            "missing pager timeout or fabricated sample")


def check_live_pager_v2(report):
    check_disk_activity(report)
    build, smoke = report["lab_build"], report["preflight"]
    require(build["binary_sha256"] == report["backing"]["binary_sha256"]
            and build["target"] == "x86_64-unknown-linux-musl"
            and not build["elf_interpreter"] and not build["elf_needed"]
            and build["sqlite_providers"] == 1 and smoke["distinct_handles"] == 9
            and smoke["verified_gets"] == 96 and smoke["calibration_passed"] and smoke["clean_shutdown"]
            and report["server_exit_code"] == 0, "missing v2 observer preflight")
    plan = [tuple(map(int, step.split(":"))) for step in report["probe_schedule"].split(",")]
    rows, windows, anchors = report["observations"], report["probe_windows"], report["probe_anchors"]
    require(len(rows) == len(windows) == 21 and [mode for _, mode in plan] == [1] * 19 + [2]
            and [(r["target_us"], r["mode"]) for r in rows] == [*plan, (0, 3)], "missing v2 observation")
    for i, (row, window) in enumerate(zip(rows, windows, strict=True)):
        stage, epoch = row["stages"], row["epoch_us"]
        require(row["probe"] == 2 and row["version"] == 3054001 and row["status"] == 0
                and 0 <= stage["dispatch_us"] <= stage["execute_begin_us"] <= stage["execute_end_us"]
                <= stage["observed_us"] < (250_000 if i < 20 else 2_000_000)
                and (i == 20 or 0 <= epoch - row["target_us"] <= 100_000), "late or invalid v2 observation")
        if i < 18:
            third = 3 * (epoch - anchors["load-start"]) // (anchors["load-end"] - anchors["load-start"])
            require(third == i // 6, "missing load third")
        elif i < 20:
            require(anchors["idle-start"] <= epoch < anchors["idle-end"], "missing idle observation")
        else:
            require(epoch >= anchors["idle-end"], "premature release")
        if i < 19:
            sample = row["sample"]
            rss = [sample[k] for k in ("rss_before", "rss_after")]
            require(all(m["swap_kib"] == 0 for m in rss)
                    and sorted(m["anon_kib"] for m in rss) == window["anonymous_rss_kib_bracket"]
                    and sorted(sample["global"]["values"][:2]) == window["sqlite_live_bytes_bracket"],
                    "incorrect v2 measurement bracket")
    for start, expected_live, expected_anon in ((6, 9.69, 58.59), (12, 13.34, 67.27)):
        group = windows[start:start + 6]
        for bound in (0, 1):
            live = sum(w["sqlite_live_bytes_bracket"][bound] for w in group) / (6 * 1024**2)
            anon = sum(w["anonymous_rss_kib_bracket"][bound] for w in group) / (6 * 1024)
            require((round(live, 2), round(anon, 2)) == (expected_live, expected_anon),
                    "reassess live allocation trend")
    terminal = rows[-1]["sample"]
    releases = terminal["releases"]
    require(len(releases) == 9 and releases[0]["role"] == 0
            and len({r["id"] for r in releases if r["role"] == 1}) == 8,
            "incomplete v2 release census")
    identities = {(r["role"], r["id"]) for r in releases}
    for phase in ("before", "after"):
        handles = terminal[phase]["handles"]
        require(len(handles) == 9 and {(h["role"], h["id"]) for h in handles} == identities,
                "changed v2 release census")
    initial = current = terminal["before"]["handles"][0]["native"]["values"][0]
    for release in releases:
        require(release["before"]["values"][:2] == [current, current], "discontinuous release")
        current = release["after"]["values"][0]
    resident_drop = terminal["before"]["rss_before"]["anon_kib"] - terminal["after"]["rss_after"]["anon_kib"]
    require(terminal["calibration"]["values"][:4] == [current, current, 16384, current + 16384]
            and initial - current == 13_348_608 and resident_drop == 788,
            "reassess live allocation versus anonymous RSS")
    return initial - current, resident_drop


def check_terminal_release(report):
    check_disk_activity(report)
    require(report["lab_build"]["binary_sha256"] == report["backing"]["binary_sha256"]
            and report["dependency_check"]["only_r2d2_path_source_changed"]
            and report["server_exit_code"] == 0 and report["terminal"]["complete"],
            "invalid terminal probe build or shutdown")
    sample = report["terminal"]["sample"]
    rows = sample["releases"]
    require(len(rows) == 9 and sample["readers"] == 8 and rows[0]["role"] == "writer"
            and rows[0]["reader_id"] is None and all(r["role"] == "reader" for r in rows[1:])
            and len({r["reader_id"] for r in rows[1:]}) == 8,
            "incomplete SQLite handle inventory")
    start, end = sample["before_control"], sample["after_control"]
    require(start["anonymous_kib"] == rows[0]["before"]["anonymous_kib"]
            and end["anonymous_kib"] == rows[-1]["after"]["anonymous_kib"],
            "nonzero terminal control drift")
    times = [sample["queue_and_pool_us"], start["sample_start_us"], start["sample_end_us"]]
    for row in rows:
        before, after = row["before"], row["after"]
        times.extend((before["sample_start_us"], before["sample_end_us"],
                      row["pragma_start_us"], row["pragma_end_us"],
                      after["sample_start_us"], after["sample_end_us"]))
        require(before["swap_kib"] == after["swap_kib"] == 0, "swap affected terminal RSS")
    times.extend((end["sample_start_us"], end["sample_end_us"]))
    require(0 <= min(times) and times == sorted(times) and max(times) < 2_000_000,
            "invalid terminal sample timing")
    return start["anonymous_kib"] - end["anonymous_kib"]


def check_heap(report):
    require(check_endurance(report), "reassess default heap trend")
    heap = report["glibc_heap"]
    phases = [r["phase"] for r in heap]
    require(phases == ["load"] * 81 + ["idle"] * 4 + ["before", "after"]
            and all(a["at_ms"] < b["at_ms"] for a, b in zip(heap, heap[1:])),
            "missing or reordered heap observation")
    for r in heap:
        require(r["arena_bytes"] == r["used_bytes"] + r["free_bytes"] and
                min(r["used_bytes"], r["free_bytes"], r["anon_kib"]) > 0,
                "inconsistent allocator counters")
    before, after = heap[-2:]
    require(before["anon_kib"] == report["post_load"][-1]["RssAnon"]
            and all(r["trim_result"] == -1 for r in heap[:-1]) and after["trim_result"] == 1
            and after["db_bytes"] == before["db_bytes"], "trim contaminated the idle window")
    sizes = report["database_samples"]
    require(len(sizes) == 5 and all(0 < s["activity_bytes"] <= s["btree_bytes"] <= s["logical_bytes"]
                                    and s["rss_kib"]["db"] < 2048 for s in sizes),
            "invalid database measurements")
    delta = sizes[-1]["btree_bytes"] - sizes[0]["btree_bytes"]
    activity = sizes[-1]["activity_bytes"] - sizes[0]["activity_bytes"]
    require(delta > 0 and 0.99 < activity / delta <= 1, "reassess database growth")
    return before["anon_kib"] - after["anon_kib"]


def check_handshakes(arms):
    require([row["arm"] for row in arms] ==
            ["rustls", "rustls", "rustls", "ktls", "ktls", "rustls", "rustls", "ktls"],
            "incorrect fresh-connection arm order")
    for arm in arms:
        scored = arm["scored"]
        expected = 100 if arm["arm"] == "ktls" else 0
        require(arm["status"] == "ok" and not arm["diagnostic_allow_no_alpn"]
                and scored["fresh_connections"] == scored["netns_tcp_active_opens"] ==
                scored["verified_gets"] == scored["server_gets"] == 100
                and scored["verified_bytes"] == 100 * 4096
                and scored["fast_stream_gets"] == scored["ktls_offloads"] == expected
                and scored["ktls_errors"] == scored["fast_stream_errors"] == 0,
                "fresh-connection count or engagement mismatch")


def check_archive_publication(report):
    builds = report["builds"]
    require(report["scope"] == "process_exit_only" and report["filesystem"] == "ext4"
            and report["unmounted"] and set(builds) == {"diagnostic", "standard"}
            and all(b["exit"] == 0 for b in builds.values())
            and len({b["binary_sha256"] for b in builds.values()}) == 2,
            "invalid archive process-exit scope or builds")
    for role, checks in (
        ("diagnostic", ("SIGKILL before rename on eviction and restore",
                        "SIGKILL after rename on eviction and restore",
                        "sync alone denied reads; committed grant survived restart and offline full/range GET",
                        "durable expiry stayed cold offline; exact second restore after lifecycle rule removal")),
        ("standard", ("SIGKILL after Writer expiry claim with old inode held",
                      "exact version count, logical quota and owner charge through rebuild and delete",
                      "disconnected fresh-node restore from pre-restore cold snapshot")),
    ):
        require(all(any(line.startswith(check) for line in builds[role]["passed"]) for check in checks),
                f"{role}: missing archive recovery witness")


def check_archive_accounting(report):
    provider = report["provider"]
    recovery = report["archive_file_space_and_drain"]
    payload = report["bytes_each"]
    restored = report["archived_versions"]
    retained = restored + report["late_reservations"]
    requests = provider["requests"]
    replies = provider["completed_replies"]
    require(not provider["interrupted_replies"] and all(
        requests.get(name) == sum(replies.get(f"{name} {status}", 0) for status in (200, 503))
        for name in requests) and sum(requests.values()) == sum(replies.values()),
        "archive replies do not reconcile")
    counts = {op: sum(n for key, n in requests.items() if key.endswith(f" {op}"))
              for op in ("PUT", "GET", "HEAD")}
    require(counts == {"PUT": 280, "GET": 1229, "HEAD": 16}
            and sum(n for key, n in replies.items() if key.endswith(" 503")) == 693,
            "archive cost inputs changed")
    require(sum(provider["put_bodies_consumed_bytes"].values()) ==
            provider["retained_payload_bytes"] == retained * payload == 36700440
            and recovery["recovery_restore_metrics"]["verified_bytes"] == restored * payload
            and sum(provider["get_bodies_written_bytes"].values()) ==
            (retained + restored) * payload == 72352296, "archive readback or restore bytes missing")
    require(recovery["before_eviction"]["allocated_bytes"] - recovery["initial_cold"]["allocated_bytes"]
            == recovery["observed_blob_allocation_reduction_bytes"] > 0
            and recovery["before_eviction"] == recovery["restored"],
            "archive allocation does not reconcile")


def check_archive_sizes(report):
    cases = report["cases"]
    require(report["passed"] == report["binary_identity_verified"] == 1
            and report["lifecycle_interval_ms"] == 1000
            and [r["payload_bytes"] for r in cases] == [4096, 1048576, 16777216, 4096],
            "incomplete archive size matrix")
    for i, row in enumerate(cases):
        size = row["payload_bytes"]
        require(row["passed"] == row["transitions"] == row["evictions"] == 1
                and row["transition_verified_bytes"] == size and row["archive_operation_errors"] == 0
                and row["listeners_closed"] == 2, "incomplete archive size transition")
        quota = row["quota_before_eviction"]
        objects = 2 if i == 3 else 1
        require(quota == row["quota_after_eviction"] and quota["current_objects"] == quota["versions"] == objects
                and quota["logical_bytes"] == quota["owner_logical_bytes"] == size + (16777217 if i == 3 else 0),
                "archive size quota mismatch")
        if i == 3:
            require(row["oversize_hot_verified_bytes"] == row["oversize_payload_bytes"] == 16777217
                    and row["peer_versions"] == 1, "oversized object not verified locally")
        else:
            require(row["peer_versions_before_decoy"] == row["peer_decoy_current_verified"] ==
                    row["verified_peer_archive_copies"] == row["restores"] == 1
                    and row["peer_versions_after_restore"] == 2 and row["quota_after_restore"] == quota
                    and row["peer_pinned_readback_bytes"] == row["restore_verified_bytes"] ==
                    row["restored_client_bytes"] == size and row["first_verified_range_bytes"] == 1024
                    and 0 < row["restore_accept_elapsed_ns"] <= row["restore_first_verified_range_elapsed_ns"]
                    <= row["restore_full_digest_elapsed_ns"], "incomplete pinned restore or timing")
        for key in ("original", "evicted", "oversize_local" if i == 3 else "restored"):
            file = row[key]
            require(file["allocated_bytes"] == file["st_blocks"] * 512 >= file["file_bytes"] > 0,
                    "inconsistent archive allocation")


def check_archive_peer(report, builds):
    rows = report["arms"]
    require([row["build"] for row in rows] == ["default", "fast"]
            and len(builds) == 2 and {row["binary_sha256"] for row in rows} == builds,
            "unmatched real archive peer builds")
    for row in rows:
        counts = row["observations"]
        require(counts["distinct_nodes"] == counts["destination_versions"] == 2
                and counts["cold_source_checks"] == 3 and counts["rejected_archive_configs"] == 2
                and counts["transition_verified_bytes"] == counts["restore_verified_bytes"] == 262144
                and counts["exact_read_range_bytes"] == 5533
                and 0 < counts["source_stub_bytes"] < 262144 < counts["source_inline_file_bytes"],
                "incomplete peer transition, version history or range")
        required = ("passed", "binary_identity_verified", "transitions", "evictions", "pinned_receipts",
                    "pending_restores_verified", "archive_restores_verified", "cold_backups_verified",
                    "outage_backups_rejected", "offline_snapshot_restores_verified",
                    "conditional_put_rejections", "hostname_mismatch_rejections",
                    "invalid_signed_requests_rejected", "untrusted_ca_archive_attempt_rejected",
                    "wrong_secret_archive_attempt_rejected")
        require(all(counts[k] == 1 for k in required), "missing peer recovery or rejection evidence")


def check_virtual_rdma(trace, *, teardown=False):
    # (lanes, interrupted). A cancelled single reader must earn zero bytes.
    runs = [(2, True), (2, False)]
    if teardown:
        previous, sep, trace = trace.partition("run=flush ")
        require(sep and previous.count("FAIL: guest exit timeout 45 seconds") == 4
                and "FAIL:" not in trace, "missing teardown failures or incomplete repair")
        runs = [(1, True), (1, True), *runs, (1, False)]
    trials = re.split(r"^PASS: ", trace, flags=re.MULTILINE)
    require(len(trials) == len(runs) + 1, "missing RDMA cancellation or clean replay")
    for i, (count, interrupted) in enumerate(runs):
        lanes = range(int(interrupted), count)
        mib = 24 if count == 2 else 8
        workload = trials[i]
        pattern = (r"^RDMA_OK role=(server|client) lane=(\d+) device=rxe0 tx=(\d+) rx=(\d+) "
                   r"send_cq=(\d+) recv_cq=(\d+) cpu_us=[1-9]\d* rss_kib=[1-9]\d*$")
        rows = re.findall(pattern, workload, re.MULTILINE)
        peers = {(role, int(lane)): tuple(map(int, counts)) for role, lane, *counts in rows}
        require(len(peers) == len(rows) == workload.count("RDMA_OK")
                and set(peers) == {(role, lane) for lane in lanes for role in ("server", "client")},
                "missing, duplicate or unexpected RDMA completion")
        for lane in lanes:
            tx, rx, sent, received = peers["server", lane]
            require(tx > mib * 1024**2 and sent >= mib * 16 and min(rx, received) > 0
                    and peers["client", lane] == (rx, tx, received, sent),
                    "RDMA peer counts disagree")
        require(re.search(rf"^HTTPS probes=[1-9]\d* interrupted={interrupted}$", workload, re.MULTILINE),
                "missing concurrent HTTPS or cancellation evidence")
        size = len(lanes) * mib
        wire = re.fullmatch(rf"{size} MiB verified, (\d+) RoCEv2 packets, 0 guest TCP packets",
                            trials[i + 1].splitlines()[0])
        require(wire and int(wire[1]) >= max(1, size * 16), "invalid virtual wire evidence")
        if teardown:
            # The lab controller prints peer receipts before PASS, and the
            # retained guest markers for that same boot immediately afterwards.
            markers = trials[i + 1]
            require(markers.count("server.log:SERVER_STOP complete") == 1
                    and markers.count("server.log:GUEST_PASS server") == 1
                    and markers.count("client.log:GUEST_PASS client") == 1
                    and markers.count("client.log:CANCEL_OK incomplete=1") == int(interrupted)
                    and markers.count("server.log:RDMA_FAIL role=server stage=transfer lane=0") == int(interrupted),
                    "incomplete virtual teardown")
            phases = re.findall(r"^server.log:RELAY_TIME lane=0 stage=(\w+) ms=(\d+)$",
                                markers, re.MULTILINE)
            expected = ["start", "finish", *(["stop"] if interrupted else []),
                        "qp", "regions", "endpoint", "listener", "done"]
            times = [int(t) for _, t in phases]
            require([p for p, _ in phases] == expected and times == sorted(times),
                    "incomplete queue-pair cleanup")


def verdicts():
    arms = evidence("matched-reads")["arms"]
    require(check_small_guard(arms, 100) is None
            and check_small_guard(evidence("dev-small-guard")["arms"], 100) is None
            and check_small_guard(evidence("dev-guard-50rps")["arms"], 50) <= 1.05,
            "reassess the separate plaintext small GET controls")
    direct_n, direct = read_ratio(arms, "plain", "baseline", "sendfile")
    stream_n, stream = read_ratio(arms, "native", "rustls", "ktls-stream")
    native_n, native = read_ratio(arms, "native", "rustls", "ktls-sendfile")
    proxy_n, proxy = read_ratio(arms, "proxy", "baseline", "sendfile")
    require(direct_n == stream_n == native_n == 5, "incomplete direct transport evidence")
    large_reads = evidence("large-8m")["arms"]
    require(len(large_reads) == 25 and all(r["object_bytes"] == 8 * 1024 * 1024 for r in large_reads),
            "large transfer profile changed")
    k_n, large_stream = read_ratio(large_reads, "native", "rustls", "ktls-stream")
    s_n, large_native = read_ratio(large_reads, "native", "rustls", "ktls-sendfile")
    p_n, large_proxy = read_ratio(large_reads, "proxy", "baseline", "sendfile")
    require(k_n == s_n == p_n == 5, "incomplete large transfer pairs")
    mixed = [r for r in evidence("mixed-guard", "jsonl") if r["pair"]]
    require(len(mixed) == 4, "missing mixed read pair")
    regressions = []
    for pair in (1, 2):
        base, fast = sorted((r for r in mixed if r["pair"] == pair), key=lambda r: r["fast"])
        require(not base["fast"] and fast["fast"] and all(
            r["cycles"] >= 10000 and r["errors"] == 0 and r["verified_gets"] == r["cycles"] * 2
            for r in (base, fast)), "invalid mixed read arm")
        for key in ("large", "small"):
            a, b = (r["latency"][key]["p99"] for r in (base, fast))
            require(a["valid"] and b["valid"], "invalid mixed p99")
            regressions.append(b["ms"] / a["ms"])
    require(max(regressions) > 1.05, "reassess the recorded mixed p99 rejection")
    sends, eligible = mixed_evidence(evidence("mixed-pooling", "jsonl"))
    finite = evidence("mixed-finite", "jsonl")
    recovered, _ = mixed_evidence(finite, finite=True)
    put_tail = finite[3]["latency"]["put"]["p99"]["ms"] / finite[2]["latency"]["put"]["p99"]["ms"]
    require(put_tail > 1.05, "reassess prototype PUT tail")
    memory_backed = evidence("mixed-tmpfs", "jsonl")
    mixed_evidence(memory_backed, finite=True)
    require(all(a["sha256"] == b["sha256"] for a, b in zip(finite, memory_backed, strict=True)),
            "different builds in mixed storage control")
    require(all(memory_backed[4]["latency"][op]["p99"]["ms"] >
                1.05 * memory_backed[5]["latency"][op]["p99"]["ms"]
                for op in ("put", "small", "head")), "reassess tmpfs tail comparison")
    blocks = evidence("mixed-blocks", "jsonl")
    mixed_evidence(blocks, finite=True)
    require(all(r["blocks"] == r["cycles_per_block"] == 100 and r["cycles"] == 10000
                and r["sha256"] == old["sha256"] and r["latency"]["put"]["p99"]["valid"]
                for r, old in zip(blocks, finite, strict=True)), "invalid interleaved controls")
    tails = [r["latency"]["put"]["p99"]["ms"] for r in blocks]
    require(tails[4] > 1.05 * tails[5] and abs(tails[1] / tails[0] - 1) > 0.05,
            "reassess interleaved PUT variance")
    writes = evidence("writes-full")
    check_attribution(evidence("put-stages"))
    stages = evidence("put-finalize")
    check_attribution(stages, detailed=True)
    check_writer_replay(evidence("writer-replay", "jsonl"), stages["plan"]["builds"]["baseline"]["sha256"])
    check_metadata_screen(evidence("metadata-cpu", "jsonl"))
    check_headers(evidence("headers", "jsonl"))
    check_put_observer(evidence("put-wall"))
    serial, concurrent, large = check_write_qualification(writes)
    check_ring_handoff(evidence("ring-handoff", date="2026-12-31"), writes)
    require(stream > 0.85 and large_stream > 0.85 and native > 0.85 and large_native > 0.85,
            "reassess the native TLS rejection")
    require(large_proxy <= 0.85, "large proxy CPU target is not supported")
    fresh = evidence("handshakes-negotiated")["arms"]
    check_handshakes(fresh)
    check_archive_peer(evidence("archive-peer"), {r["binary_sha256"] for r in fresh})
    check_archive_sizes(evidence("archive-sizes"))
    check_archive_publication(evidence("archive-publication", date="2026-12-31"))
    builds = {r["arm"]: r["binary_sha256"] for r in fresh}
    plain_cpu, stream_cpu, file_cpu = check_cpu_split(evidence("transport-attribution")["arms"], builds)
    _, bulk_stream, bulk_file = check_cpu_split(evidence("transport-attribution-8m")["arms"], builds, mib=8)
    check_equal_cpu_attempt(evidence("equal-cpu")["arms"])
    check_shared_pacing(evidence("slate-pacing")["arms"], builds)
    check_private_control(evidence("mumbai-warmup"), builds)
    wire_stream, wire_send = check_private_campaign(evidence("mumbai-fixed"), builds)
    tail_ab, tail_ba = check_private_small(evidence("mumbai-small", date="2026-12-31"), builds)
    missed_run = check_private_file_misses(evidence("mumbai-file", date="2026-12-31"), builds)
    timed_run = check_timed_file_guard(evidence("mumbai-timed", date="2026-12-31"), builds)
    replay = evidence("native-negotiated")["arms"]
    require(len(replay) == 15 and all(r["tls_alpn"] == "http/1.1" and
            r["scored_netns_active_opens"] == 0 and r["object_bytes"] == 1048576 for r in replay),
            "incorrect negotiated transport or reconnect")
    for row in replay:
        if row["arm"] != "rustls":
            expected = ("cairn_sendfile_get_total" if row["arm"] == "ktls-sendfile"
                        else "cairn_fastio_stream_get_total")
            require(sum(t["delta"] for t in row["transfers"] if t["metric"] == expected
                        and t["labels"]["result"] == "ok") == row["verified_gets"],
                    "negotiated transfers did not engage")
    sn, negotiated_stream = read_ratio(replay, "native", "rustls", "ktls-stream")
    fn, negotiated_file = read_ratio(replay, "native", "rustls", "ktls-sendfile")
    require(sn == fn == 5 and min(negotiated_stream, negotiated_file) > 0.85,
            "reassess negotiated transfer decisions")
    archive = evidence("archive-pressure")
    check_archive_accounting(archive)
    require(archive["result"] == "pass" and archive["crossed_archive_scan_page"]
            and archive["outage_attempts_per_restore"]["beyond_first_page_min"] >= 2
            and archive["provider"]["retained_versions"] ==
            archive["archived_versions"] + archive["late_reservations"], "archive recovery evidence missing")
    check_soak(evidence("mixed-soak"))
    check_memory(evidence("soak-rss-components"))
    check_virtual_rdma(evidence("rdma-pressure", "txt"))
    check_virtual_rdma(evidence("rdma-teardown", "txt"), teardown=True)
    return [
        ("Failed acceptance", f"direct CPU/GiB {direct-1:+.1%}, replay {plain_cpu-1:+.1%}; "
                              f"mixed sends {sends} → {recovered}/{eligible}, prototype PUT p99 {put_tail-1:+.1%}"),
        ("Failed acceptance", f"1 MiB serial {serial-1:+.1%}, concurrent {concurrent-1:+.1%}"),
        ("Failed acceptance", f"streaming CPU/GiB: 1 MiB {stream_cpu-1:+.1%}, 8 MiB {bulk_stream-1:+.1%}; "
                              f"private 1 MiB {wire_stream-1:+.2%}; 4 KiB p99 {tail_ab-1:+.2%}/{tail_ba-1:+.2%}"),
        ("Failed acceptance", f"private 1 MiB {wire_send-1:+.2%} (5/5); loopback 1/8 MiB {file_cpu-1:+.1%}/{bulk_file-1:+.1%}; "
                              f"proxy {proxy-1:+.1%} ({proxy_n}/5), {large_proxy-1:+.1%} ({p_n}/5); "
                              f"file p99 unqualified ({missed_run} then {timed_run} of 60000)"),
        ("Externally blocked", f"real peer passed both builds; {archive['archived_versions']} fixture restores; "
                               "process recovery passed; production power-loss and sizing gates open"),
        ("Passed — virtual scope", "Software RoCE: two single cancellations, 24 MiB survivor, 48/8 MiB clean"),
    ]


if __name__ == "__main__":
    try:
        check_scoreboard(evidence("slate-comparison"))
        losses = check_unchanged_controls(evidence("slate-control"), evidence("xfs-stability", "jsonl"))
        print("Both run orders trailed unchanged Cairn:", ", ".join(losses))
        check_matrix(TRACKER.read_text(encoding="utf-8"), verdicts())
        share = check_put_boundary(evidence("put-boundary"))
        print(f"PUT diagnostic: {share:.1%} of tail excess inside handler, including scheduling.")
        check_put_boundary(evidence("put-trailer"), trailer=True)
        check_schedule_control(evidence("scheduler-control"))
        print("Trailer timing: inconclusive; identical controls exceeded the 5% p99 guard.")
        require(check_endurance(evidence("soak-load-idle")), "reassess the recorded memory trend")
        limited = evidence("soak-cache-limit")
        check_endurance(limited)
        require(limited["rss_late_kib"] > evidence("soak-load-idle")["rss_late_kib"]
                and limited["rss_shmem_late_kib"] > limited["rss_shmem_mid_kib"],
                "reassess cache control and shared RSS")
        reclaimed = check_heap(evidence("soak-heap"))
        require(reclaimed == 43776, "reassess allocator retention")
        check_disk_activity(evidence("disk-pilot"), pilot=True)
        check_sync_overlap(evidence("sync-overlap"))
        disk = evidence("disk-release")
        check_disk_activity(disk)
        check_sync_split(evidence("sync-split"), disk["backing"]["binary_sha256"])
        check_bucket_isolation(evidence("bucket-isolation"), disk["backing"]["binary_sha256"])
        check_cleanup_batches(evidence("cleanup-batches"), disk["backing"]["binary_sha256"])
        require(disk["backing"]["binary_sha256"] == evidence("sync-overlap")["binary_sha256"]
                and "cache_bytes_per_conn" not in disk, "disk release build or cache changed")
        growth = disk["rss_anon_late_kib"] / disk["rss_anon_mid_kib"] - 1
        require(growth > 0.10, "reassess disk-backed memory growth")
        print(f"Disk-backed release: {disk['total_ops']} operations, {disk['http_5xx']} HTTP 5xx, "
              f"{disk['terminal_cleanup']['verified']} cleanups, anonymous RSS {growth:+.1%}.")
        disk_control = check_disk_cache_control(disk, evidence("disk-limited"))
        print(f"4 MiB cache: anonymous RSS {disk_control:+.1%}; peak and idle total RSS above default.")
        require(check_terminal_release(evidence("sqlite-release")) == 792, "reassess SQLite resident drop")
        check_live_pager_timeout(evidence("live-pager-timeout"))
        released, resident_drop = check_live_pager_v2(evidence("live-pager-v2"))
        print(f"Static musl: SQLite released {released / 1024**2:.2f} MiB; anonymous RSS fell {resident_drop} KiB.")
        first, second = check_memory_reuse(evidence("reuse-phases"), disk["backing"]["binary_sha256"])
        print(f"Same process, 120 s idle between loads: RSS windows grew {first:+.2f} and {second:+.2f} MiB.")
        fixed = check_fixed_memory(evidence("fixed-memory", date="2026-12-31"), disk["backing"]["binary_sha256"])
        print(f"Fixed 64 keys: RSS change (MiB) GET / overwrite+GET / GET: {fixed}.")
        retention = evidence("retention", date="2026-12-31")
        growth, requests, residual = check_retention(retention)
        check_fd_sampling(evidence("fd-sampling", date="2027-01-01"), retention)
        penalties = check_allocator_isolation(evidence("allocator-isolation", date="2027-01-01"))
        print(f"Allocator switch rejected: CPU/GiB increases (%) {penalties}; unstable GET p99 control.")
        savings = check_owned_allocations(evidence("owned-request-cleanup", date="2027-01-01"))
        print(f"Fewer allocation calls (short GET, long GET, cleanup; both orders): {savings}. "
              "Short GET cumulative bytes increased.")
        control = evidence("ownership-control", date="2027-01-01")
        tail = check_ownership_control(control)
        print(f"Ownership control rejected: unstable A/A, PUT p99 {tail:+.2%}, reverse baseline GET mismatch.")
        visibility = evidence("overlay-visibility", date="2027-01-01")
        verified = check_overlay_visibility(visibility, control)
        print(f"Separate release readback: {verified:,} signed PUT/GET/HEAD sequences and 64 keys after restart.")
        requests, cleanups = check_visibility_soak(evidence("visibility-soak-cuts", date="2027-01-01"), visibility)
        print(f"Corrected 40-minute soak: {requests:,} requests, {cleanups:,} cleanups, anonymous RSS still rising. "
              "Three guest cuts passed; physical power loss untested.")
        print(f"Partial soak only: RSS {growth:+.1%}. Separate probes: {requests:,} requests; "
              f"14-cycle anonymous RSS {residual:+.2f} MiB with mapping disabled and cache limited.")
        builds = evidence("build-memory", date="2026-12-31")
        gaps = check_build_memory(builds, retention)
        print(f"Default-cache build comparison: anonymous growth differences {gaps} KiB; no throughput verdict.")
        requests, cleanups = check_seeded_builds(evidence("seeded-builds", date="2027-01-01"), builds)
        print(f"Seeded mixed screen: {requests:,} requests and {cleanups:,} cleanups; "
              "lower peak RSS but higher CPU per declared GiB in both orders.")
        saving = check_recorder_upkeep(evidence("recorder-upkeep", date="2026-12-31"))
        print(f"Standalone recorder, no scrapes: pre-scrape RSS savings at least {saving:.1%} across two pairs.")
        check_server_recorder(evidence("server-upkeep", date="2026-12-31"))
        corrected = check_body_accounting(evidence("body-accounting", date="2026-12-31"))
        print(f"Real server: {corrected} complete GET bodies including warm-ups; RSS slope changed direction by order.")
        print(f"Memory HOLD: glibc trim reclaimed {reclaimed} KiB in a separate run; sustained plateau unproven.")
        print("PASS: retained evidence supports the matrix. Production promotion remains on hold.")
    except (OSError, KeyError, TypeError, ValueError, ArithmeticError) as error:
        sys.exit(f"Readiness evidence failed: {error}")
