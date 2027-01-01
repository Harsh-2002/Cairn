"""Adverse evidence cases for the offline readiness decision record."""

from contextlib import redirect_stdout
import io
import unittest

import check_readiness as gate


class ReadinessTests(unittest.TestCase):
    def test_guest_shutdown_needs_four_boots_on_one_disk_and_cannot_claim_device_loss(self):
        visibility = gate.evidence("overlay-visibility", date="2027-01-01")
        for fault in ("boot", "disk", "scope"):
            with self.subTest(fault=fault):
                report = gate.evidence("visibility-soak-cuts", date="2027-01-01")
                archive = report["archive"]
                events = archive["events"]
                if fault == "boot":
                    events[2]["boot_sha256"] = events[0]["boot_sha256"]
                elif fault == "disk":
                    events[-1]["disk_sha256"] = "0" * 64
                else:
                    archive["scope"] = "physical_power_loss"
                with self.assertRaisesRegex(ValueError, "guest-only archive"):
                    gate.check_visibility_soak(report, visibility)

    def test_overlay_correctness_requires_matches_before_and_after_restart(self):
        control = gate.evidence("ownership-control", date="2027-01-01")
        for stage in ("load", "restart"):
            with self.subTest(stage=stage):
                report = gate.evidence("overlay-visibility", date="2027-01-01")
                _, load, restart = report["release"]["stages"]
                if stage == "load":
                    load["delta"]["GET"] -= 1
                else:
                    restart["keys"] -= 1
                with self.assertRaisesRegex(ValueError, "incomplete"):
                    gate.check_overlay_visibility(report, control)

    def test_failed_reverse_readback_cannot_be_replaced_by_an_earlier_control(self):
        report = gate.evidence("ownership-control", date="2027-01-01")
        rows = report["arms"]
        rows[-1].update(completed=True, counts=rows[0]["counts"], sample_sha256=rows[0]["sample_sha256"])
        with self.assertRaisesRegex(ValueError, "substituted reverse arm"):
            gate.check_ownership_control(report)

    def test_ownership_comparison_requires_identical_cleanup_snapshot(self):
        report = gate.evidence("owned-request-cleanup", date="2027-01-01")
        report["arms"][-1]["seed"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "cleanup snapshots differ"):
            gate.check_owned_allocations(report)

    def test_cumulative_bytes_cannot_be_inferred_from_allocation_counts(self):
        report = gate.evidence("owned-request-cleanup", date="2027-01-01")
        report["arms"][1]["heap_total"] -= 100_000
        report["arms"][1]["calls"]["malloc"][1] -= 100_000
        with self.assertRaisesRegex(ValueError, "cumulative heap bytes"):
            gate.check_owned_allocations(report)

    def test_allocator_control_must_use_the_same_executable_mapping(self):
        report = gate.evidence("allocator-isolation", date="2027-01-01")
        report["arms"][3]["selection"]["layout"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "layout or seed"):
            gate.check_allocator_isolation(report)

    def test_lower_residency_does_not_override_allocator_cpu_and_control_failures(self):
        report = gate.evidence("allocator-isolation", date="2027-01-01")
        report["passed_screen"] = True
        with self.assertRaisesRegex(ValueError, "allocator rejection"):
            gate.check_allocator_isolation(report)

    def test_fd_samples_in_other_thirds_cannot_fill_a_missing_window(self):
        report = gate.evidence("fd-sampling", date="2027-01-01")
        counts = report["validation"][0]["fd_window_counts"]
        counts[0] += counts[2]
        counts[2] = 0
        with self.assertRaisesRegex(ValueError, "incomplete FD coverage"):
            gate.check_fd_sampling(report, gate.evidence("retention", date="2026-12-31"))

    def test_short_seeded_pass_does_not_qualify_endurance(self):
        report = gate.evidence("seeded-builds", date="2027-01-01")
        with self.assertRaisesRegex(ValueError, "incomplete load interval"):
            gate.check_endurance(report["runs"][0]["arms"]["original"]["result"])

    def test_seeded_comparison_cannot_reuse_the_first_pair(self):
        report = gate.evidence("seeded-builds", date="2027-01-01")
        report["runs"][1]["arms"] = report["runs"][0]["arms"]
        with self.assertRaisesRegex(ValueError, "reused samples"):
            gate.check_seeded_builds(report, gate.evidence("build-memory", date="2026-12-31"))

    def test_seeded_memory_saving_cannot_hide_incorrect_cpu_accounting(self):
        report = gate.evidence("seeded-builds", date="2027-01-01")
        report["runs"][1]["arms"]["cairn"]["result"]["gib_moved"] *= 2
        with self.assertRaisesRegex(ValueError, "CPU per declared GiB"):
            gate.check_seeded_builds(report, gate.evidence("build-memory", date="2026-12-31"))

    def test_matching_allocator_code_does_not_prove_whole_executable_equivalence(self):
        report = gate.evidence("build-memory", date="2026-12-31")
        report["symbol_rebuilds"]["original"]["same_text"] = True
        with self.assertRaisesRegex(ValueError, "symbol rebuild"):
            gate.check_build_memory(report, gate.evidence("retention", date="2026-12-31"))

    def test_duplicate_allocator_events_disqualify_census(self):
        report = gate.evidence("build-memory", date="2026-12-31")
        report["census"]["final_counts"]["duplicates"] = 1
        with self.assertRaisesRegex(ValueError, "incomplete allocation census"):
            gate.check_build_memory(report, gate.evidence("retention", date="2026-12-31"))

    def test_build_comparison_requires_same_executables_at_default_cache_size(self):
        report = gate.evidence("build-memory", date="2026-12-31")
        report["build_trials"][1]["inputs"]["cairn"] = report["census"]["executable"]
        with self.assertRaisesRegex(ValueError, "different builds"):
            gate.check_build_memory(report, gate.evidence("retention", date="2026-12-31"))

    def test_lower_total_rss_cannot_replace_a_missing_anonymous_memory_contrast(self):
        report = gate.evidence("build-memory", date="2026-12-31")
        trial = report["build_trials"][1]
        arm = trial["arms"]["lld2"]
        arm["delta_kib"] = trial["arms"]["zig2"]["delta_kib"]
        arm["cycles"][-1]["anon_kib"] = arm["cycles"][0]["anon_kib"] + arm["delta_kib"]
        trial["contrasts_kib"][1] = 0
        with self.assertRaisesRegex(ValueError, "each order"):
            gate.check_build_memory(report, gate.evidence("retention", date="2026-12-31"))

    def test_early_stop_cannot_be_a_successful_soak(self):
        report = gate.evidence("retention", date="2026-12-31")
        report["partial"]["driver_verdict"] = "pass"
        with self.assertRaisesRegex(ValueError, "not an endurance pass"):
            gate.check_retention(report)

    def test_fixed_key_traffic_cannot_mask_a_server_restart(self):
        report = gate.evidence("retention", date="2026-12-31")
        report["allocation_trials"][1]["arms"]["both"]["server_processes"] = 2
        with self.assertRaisesRegex(ValueError, "allocation control changed"):
            gate.check_retention(report)

    def test_mapping_control_requires_unmapped_pages(self):
        report = gate.evidence("retention", date="2026-12-31")
        report["allocation_trials"][0]["arms"]["nomap"]["phases"][1]["after"]["db_rss"] = 1
        with self.assertRaisesRegex(ValueError, "invalid residency"):
            gate.check_retention(report)

    def test_successful_response_heads_cannot_hide_dropped_bodies(self):
        report = gate.evidence("body-accounting", date="2026-12-31")
        outcomes = report["arms"][0]["metrics"]["outcomes"]
        outcomes["GET:dropped"] = 1
        outcomes["GET:complete"] -= 1
        with self.assertRaisesRegex(ValueError, "body counters"):
            gate.check_body_accounting(report)

    def test_recorder_fixture_saving_cannot_replace_missing_server_control(self):
        report = gate.evidence("server-upkeep", date="2026-12-31")
        report["paired_memory_eligible"] = True
        with self.assertRaisesRegex(ValueError, "incomplete server trial"):
            gate.check_server_recorder(report)

    def test_private_control_miss_must_match_the_preceding_completion(self):
        row = gate.evidence("mumbai-timed", date="2026-12-31")["arms"][1]
        row["skipped_slots"][0][2] += 1
        with self.assertRaisesRegex(ValueError, "overrun witness"):
            gate.check_private_dispatch(row)

    def test_private_rolling_cap_checks_real_launches_not_only_slot_numbers(self):
        row = dict(dispatch_slot_indices=list(range(10_000)), verified_gets=10_000,
                   dispatch_offsets_ns=[i * 12_500_000 for i in range(10_000)],
                   skipped_slots=[], latency_ns=[5_000_000] * 10_000, missed_slots=0,
                   max_dispatch_lag_ms=0, elapsed_s=125, scored_request_errors=0)
        gate.check_private_dispatch(row)
        # All timestamps still lie inside their assigned slots, but 81 launches
        # now fit in the first rolling second.
        row["dispatch_offsets_ns"][0] += 1
        with self.assertRaisesRegex(ValueError, "rolling cap breach"):
            gate.check_private_dispatch(row)

    def test_dispatch_delay_excludes_waiting_for_the_previous_get_and_rolling_cap(self):
        # One late wake, then a long GET. Both offsets persist at the 80-start fence.
        offsets = [i * 12_500_000 + {0: 2_000_000, 1: 3_000_000}.get(i % 80, 0)
                   for i in range(10_000)]
        row = dict(dispatch_slot_indices=list(range(10_000)), verified_gets=10_000,
                   dispatch_offsets_ns=offsets, skipped_slots=[], missed_slots=0,
                   latency_ns=[13_500_000] + [5_000_000] * 9999,
                   max_dispatch_lag_ms=3, elapsed_s=125, scored_request_errors=0)
        self.assertEqual(gate.check_private_dispatch(row), (1, 1))

    def test_one_miss_per_file_arm_cannot_be_rounded_up_to_a_tail(self):
        report = gate.evidence("mumbai-file", date="2026-12-31")
        builds = {a["arm"]: a["binary_sha256"] for a in gate.evidence("handshakes-negotiated")["arms"]}
        report["p99_ns"][0] = sorted(report["arms"][0]["latency_ns"])[9899]
        with self.assertRaisesRegex(ValueError, "undersampled file-send"):
            gate.check_private_file_misses(report, builds)

    def test_lower_recorder_rss_cannot_come_from_dropped_observations(self):
        report = gate.evidence("recorder-upkeep", date="2026-12-31")
        report["arms"][1]["fixture_duration_seconds_count"] -= 90_000
        with self.assertRaisesRegex(ValueError, "lost recorder observations"):
            gate.check_recorder_upkeep(report)

    def test_handoff_control_must_itself_use_the_ring(self):
        report = gate.evidence("ring-handoff", date="2026-12-31")
        report["arms"][0]["ring_before_after"] = [0, 0]
        with self.assertRaisesRegex(ValueError, "unverified ring handoff arm"):
            gate.check_ring_handoff(report, gate.evidence("writes-full"))

    def test_small_stream_cannot_stand_in_for_large_file_send_tail(self):
        rows = gate.evidence("mumbai-small", date="2026-12-31")["arms"]
        with self.assertRaisesRegex(ValueError, "private latency order"):
            gate.private_read_tails(rows, {}, file_send=True)

    def test_constant_key_count_does_not_prove_constant_keyset(self):
        report = gate.evidence("fixed-memory", date="2026-12-31")
        report["boundaries"][3]["keyset_sha256"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "key or version cardinality"):
            gate.check_fixed_memory(report, report["binary_sha256"])

    def test_private_tail_guard_rejects_one_bad_order_and_an_incomplete_control(self):
        rows = gate.evidence("mumbai-small", date="2026-12-31")["arms"]
        builds = {"rustls": rows[0]["binary_sha256"], "ktls": rows[3]["binary_sha256"]}
        for row in rows:
            row["latency_ns"] = [1000] * 10_000
        rows[3]["latency_ns"][-100:] = [9999] * 100
        self.assertEqual(gate.private_read_tails(rows, builds, file_send=False)[1], "passed")
        rows[4]["latency_ns"][:101] = [1051] * 101
        self.assertEqual(gate.private_read_tails(rows, builds, file_send=False)[1], "tail-regression")
        rows[1]["latency_ns"][:101] = [1100] * 101
        self.assertEqual(gate.private_read_tails(rows, builds, file_send=False)[1], "unstable-controls")
        rows[1]["latency_ns"].pop()
        rows[1].update(verified_gets=9999, verified_bytes=9999 * 4096, missed_slots=1, rate_valid=False)
        next(c for c in rows[1]["scored_counters"] if c["labels"].get("route") == "s3")["delta"] -= 1
        tails, verdict = gate.private_read_tails(rows, builds, file_send=False)
        self.assertIsNone(tails[1])
        self.assertEqual(verdict, "unmatched")

    def test_small_get_cannot_borrow_samples_from_another_arm_or_rate(self):
        rows = gate.evidence("dev-small-guard")["arms"]
        self.assertIsNone(gate.check_small_guard(rows, 100))
        rows[-2]["latency"]["p99"] = dict(rows[-1]["latency"]["p99"])
        with self.assertRaisesRegex(ValueError, "unearned small GET p99"):
            gate.check_small_guard(rows, 100)

    def test_competitor_win_cannot_mask_unmatched_unchanged_build(self):
        local = gate.evidence("xfs-stability", "jsonl")
        local[3]["sha256"] = local[2]["sha256"]
        with self.assertRaisesRegex(ValueError, "does not match frozen builds"):
            gate.check_unchanged_controls(gate.evidence("slate-control"), local)

    def test_control_distinguishes_batch_requests_from_deleted_objects(self):
        local = gate.evidence("xfs-stability", "jsonl")
        local[0]["delete"]["requests"] = local[0]["verified"]
        with self.assertRaisesRegex(ValueError, "XFS request"):
            gate.check_unchanged_controls(gate.evidence("slate-control"), local)

    def test_reuse_requires_same_process_not_just_same_pid(self):
        report = gate.evidence("reuse-phases")
        report["phases"][1]["server_before"][1] += 1
        with self.assertRaisesRegex(ValueError, "server restarted"):
            gate.check_memory_reuse(report, report["inputs_sha256"]["cairn"])

    def test_second_phase_cannot_count_first_phase_requests_again(self):
        report = gate.evidence("reuse-phases")
        second = report["phases"][1]
        second["request_count_delta"] = second["original_gates_report"]["requests"]
        with self.assertRaisesRegex(ValueError, "cumulative request"):
            gate.check_memory_reuse(report, report["inputs_sha256"]["cairn"])

    def test_private_file_send_needs_transfer_witness_after_successful_preflight(self):
        report = gate.evidence("mumbai-fixed")
        builds = {a["arm"]: a["binary_sha256"] for a in gate.evidence("handshakes-negotiated")["arms"]}
        row = next(a for a in report["arms"] if a["arm"] == "ktls-sendfile")
        row["scored_counters"] = [c for c in row["scored_counters"] if c["metric"] != "cairn_sendfile_get_total"]
        with self.assertRaisesRegex(ValueError, "incorrect private transport"):
            gate.check_private_campaign(report, builds)

    def test_private_screen_cannot_drop_a_pair_or_claim_general_acceptance(self):
        report = gate.evidence("mumbai-fixed")
        report["summary"]["verdict"] = "accepted"
        with self.assertRaisesRegex(ValueError, "wrong private screen scope"):
            gate.check_private_campaign(report, {})
        report["summary"]["verdict"] = "network_screen_only"
        report["arms"].pop()
        with self.assertRaisesRegex(ValueError, "missing or reordered"):
            gate.check_private_campaign(report, {})

    def test_private_transfer_needs_independent_server_accounting(self):
        row = gate.evidence("mumbai-warmup")["arms"][0]
        counter = next(c for c in row["scored_counters"] if c["labels"].get("route") == "s3")
        counter["delta"] -= 1
        with self.assertRaisesRegex(ValueError, "client and server counts disagree"):
            gate.private_arm_cost(row, {"rustls": row["binary_sha256"]})

    def test_private_transfer_cannot_omit_client_time_from_server_window(self):
        row = gate.evidence("mumbai-warmup")["arms"][0]
        row["server_wall_ns"] = int(row["elapsed_s"] * 1e9) - 1
        with self.assertRaisesRegex(ValueError, "clocks disagree"):
            gate.private_arm_cost(row, {"rustls": row["binary_sha256"]})

    def test_missing_transport_counter_is_not_a_measured_zero(self):
        report = gate.evidence("mumbai-warmup")
        report["failure"]["observed_streams"] = 0
        with self.assertRaisesRegex(ValueError, "incomplete private run"):
            gate.check_private_control(report, {})

    def test_live_observer_rejects_late_delivery_even_if_execution_finished(self):
        trial = gate.evidence("live-pager-v2")
        trial["observations"][13]["stages"]["observed_us"] = 250_001
        with self.assertRaisesRegex(ValueError, "late or invalid v2"):
            gate.check_live_pager_v2(trial)

    def test_shared_diagnostic_cannot_be_reported_as_dedicated_cpu(self):
        rows = gate.evidence("slate-pacing")["arms"]
        rows[0]["dedicated_cpu_eligible"] = True
        with self.assertRaisesRegex(ValueError, "shared unit"):
            gate.check_shared_pacing(rows, {})

    def test_scheduler_coverage_does_not_excuse_excessive_measurement_time(self):
        report = gate.evidence("scheduler-control")
        report["result"]["verdict"] = "gross_runnable_wait_observed"
        with self.assertRaisesRegex(ValueError, "scheduler observer overhead"):
            gate.check_schedule_control(report)

    def test_timed_out_pager_sample_cannot_be_replaced_by_zero(self):
        report = gate.evidence("live-pager-timeout")
        report["observations"][13]["sample"] = 0
        with self.assertRaisesRegex(ValueError, "fabricated sample"):
            gate.check_live_pager_timeout(report)

    def test_trailer_timings_cannot_override_a_failed_null_control(self):
        report = gate.evidence("put-trailer")
        report["result"]["trailer_verdict"] = "trailer_job_wall"
        with self.assertRaisesRegex(ValueError, "failed null control"):
            gate.check_put_boundary(report, trailer=True)

    def test_rejected_capture_still_requires_properly_nested_worker_times(self):
        report = gate.evidence("put-trailer")
        row = report["joined"][0]
        row[4] = row[1] + 1
        with self.assertRaisesRegex(ValueError, "invalid trailer job"):
            gate.check_put_boundary(report, trailer=True)

    def test_equal_trace_count_cannot_hide_a_duplicate_ordinal(self):
        report = gate.evidence("put-boundary")
        report["joined"][1][0] = report["joined"][0][0]
        with self.assertRaisesRegex(ValueError, "duplicate PUT trace ordinal"):
            gate.check_put_boundary(report)

    def test_correct_percentiles_cannot_hide_misattributed_handler_time(self):
        report = gate.evidence("put-boundary")
        report["result"]["tail_mean_excess_ns"]["handler"] += 100_000
        with self.assertRaisesRegex(ValueError, "joined PUT wall time"):
            gate.check_put_boundary(report)

    def test_dominant_server_share_cannot_override_observer_failure(self):
        report = gate.evidence("put-wall")
        report["result"]["verdict"] = "server_stage_wall"
        with self.assertRaisesRegex(ValueError, "observer overhead"):
            gate.check_put_observer(report)

    def test_repeated_reader_cannot_stand_in_for_the_full_pool(self):
        report = gate.evidence("sqlite-release")
        rows = report["terminal"]["sample"]["releases"]
        rows[-1]["reader_id"] = rows[1]["reader_id"]
        with self.assertRaisesRegex(ValueError, "handle inventory"):
            gate.check_terminal_release(report)

    def test_a_deferred_wipe_cannot_count_as_a_cleanup_saving(self):
        report = gate.evidence("cleanup-batches")
        report["arms"][3]["debt_after_drain"] = 1
        with self.assertRaisesRegex(ValueError, "outstanding debt"):
            gate.check_cleanup_batches(report, report["arms"][0]["binary_sha256"])

    def test_header_handbacks_require_a_successful_following_file_send(self):
        rows = gate.evidence("headers", "jsonl")
        rows[1]["paths"]["get_control_sendfile"] = 0
        with self.assertRaisesRegex(ValueError, "control GET"):
            gate.check_headers(rows)

    def test_full_write_counts_do_not_excuse_a_missing_verification_read(self):
        rows = gate.evidence("metadata-cpu", "jsonl")
        rows[3]["reconciled_s3_requests"]["GET 200"] -= 1
        with self.assertRaisesRegex(ValueError, "incomplete metadata CPU"):
            gate.check_metadata_screen(rows)

    def test_large_peer_trial_must_distinguish_limit_from_one_byte_over(self):
        report = gate.evidence("archive-sizes")
        report["cases"][-1]["peer_versions"] = 2
        with self.assertRaisesRegex(ValueError, "oversized object"):
            gate.check_archive_sizes(report)

    def test_overlapping_cleanup_cannot_replace_the_fresh_bucket_barrier(self):
        report = gate.evidence("bucket-isolation")
        row = next(r for r in report["intervals"] if r[0] == 0 and r[3] > 0)
        row[2] = 0
        with self.assertRaisesRegex(ValueError, "foreground bucket barrier"):
            gate.check_bucket_isolation(report, report["binary_sha256"])

    def test_different_binary_cannot_establish_a_cache_only_comparison(self):
        default, limited = gate.evidence("disk-release"), gate.evidence("disk-limited")
        limited["backing"]["binary_sha256"] = gate.evidence("disk-pilot")["backing"]["binary_sha256"]
        with self.assertRaisesRegex(ValueError, "unmatched disk cache"):
            gate.check_disk_cache_control(default, limited)

    def test_rename_drills_cannot_replace_archive_grant_recovery(self):
        report = gate.evidence("archive-publication", date="2026-12-31")
        passed = report["builds"]["diagnostic"]["passed"]
        passed[:] = [line for line in passed if not line.startswith("sync alone")]
        with self.assertRaisesRegex(ValueError, "missing archive recovery witness"):
            gate.check_archive_publication(report)

    def test_archive_process_exit_cannot_be_claimed_as_power_loss(self):
        report = gate.evidence("archive-publication", date="2026-12-31")
        report["scope"] = "power_loss"
        with self.assertRaisesRegex(ValueError, "process-exit scope"):
            gate.check_archive_publication(report)

    def test_archive_download_budget_cannot_omit_mandatory_verification(self):
        report = gate.evidence("archive-pressure")
        report["provider"]["get_bodies_written_bytes"]["initial"] = 0
        with self.assertRaisesRegex(ValueError, "readback or restore"):
            gate.check_archive_accounting(report)

    def test_outage_head_retries_are_not_successful_free_reads(self):
        report = gate.evidence("archive-pressure")
        del report["provider"]["completed_replies"]["outage HEAD 503"]
        with self.assertRaisesRegex(ValueError, "archive replies"):
            gate.check_archive_accounting(report)

    def test_bucket_flush_cannot_substitute_for_the_object_barrier(self):
        report = gate.evidence("sync-split")
        row = report["intervals"][0]
        row[report["columns"].index("object_calls")] -= 1
        row[report["columns"].index("bucket_calls")] += 1
        with self.assertRaisesRegex(ValueError, "missing file barrier"):
            gate.check_sync_split(report, report["binary_sha256"])

    def test_concurrent_sync_time_cannot_exceed_the_client_interval(self):
        report = gate.evidence("sync-overlap")
        row = next(row for row in report["intervals"] if sum(row[2:6]) > row[0])
        row[1] = sum(row[2:6])
        with self.assertRaisesRegex(ValueError, "double-counted"):
            gate.check_sync_overlap(report)

    def test_final_sync_cannot_mask_a_stalled_backing_device(self):
        report = gate.evidence("disk-pilot")
        points = report["disk_observations"]
        points[3]["guest_disk"]["written_sectors"] = points[2]["guest_disk"]["written_sectors"]
        with self.assertRaisesRegex(ValueError, "missing disk progress: guest_disk"):
            gate.check_disk_activity(report, pilot=True)

    def test_disk_pilot_is_not_an_endurance_result(self):
        with self.assertRaisesRegex(ValueError, "soak evidence"):
            gate.check_disk_activity(gate.evidence("disk-pilot"))

    def test_file_send_count_cannot_substitute_for_method_handbacks(self):
        rows = gate.evidence("mixed-finite", "jsonl")
        rows[3]["handbacks"]["PUT"] -= 1
        with self.assertRaisesRegex(ValueError, "incomplete mixed handback"):
            gate.mixed_evidence(rows, finite=True)

    def test_idle_must_end_before_allocator_intervention(self):
        report = gate.evidence("soak-heap")
        report["glibc_heap"][-3]["trim_result"] = 1
        with self.assertRaisesRegex(ValueError, "trim contaminated"):
            gate.check_heap(report)

    def test_low_resolution_control_cannot_be_credited_as_a_cpu_win(self):
        builds = {r["arm"]: r["binary_sha256"] for r in gate.evidence("handshakes-negotiated")["arms"]}
        rows = gate.evidence("transport-attribution-8m")["arms"]
        self.assertIsNone(gate.check_cpu_split(rows, builds, mib=8)[0])
        next(r for r in rows if r["arm"] == "sendfile")["cpu_resolution_ok"] = True
        with self.assertRaisesRegex(ValueError, "attribution counters"):
            gate.check_cpu_split(rows, builds, mib=8)

    def test_attribution_cannot_hide_kernel_ticks_or_use_wrong_path(self):
        builds = {r["arm"]: r["binary_sha256"] for r in gate.evidence("handshakes-negotiated")["arms"]}
        rows = gate.evidence("transport-attribution")["arms"]
        row = next(r for r in rows if r["arm"] == "ktls-sendfile")
        row["cpu_ticks_by_mode"]["cairn"]["system"] -= 1
        with self.assertRaisesRegex(ValueError, "attribution counters"):
            gate.check_cpu_split(rows, builds)
        row["cpu_ticks_by_mode"]["cairn"]["system"] += 1
        row["transfers"][0]["labels"]["transport"] = "plain"
        with self.assertRaisesRegex(ValueError, "path witness"):
            gate.check_cpu_split(rows, builds)

    def test_cancelled_lane_requires_local_stop_and_no_success_credit(self):
        trace = gate.evidence("rdma-teardown", "txt")
        for broken in (trace.replace("stage=stop ", "stage=skip ", 1),
                       trace.replace("PASS: 0 MiB", "PASS: 8 MiB", 1),
                       trace.replace("SERVER_STOP complete", "SERVER_STOP timeout", 1)):
            with self.assertRaises(ValueError):
                gate.check_virtual_rdma(broken, teardown=True)

    def test_live_archive_peer_requires_a_decoy_and_disconnected_recovery(self):
        builds = {r["binary_sha256"] for r in gate.evidence("handshakes-negotiated")["arms"]}
        for field in ("destination_versions", "offline_snapshot_restores_verified"):
            report = gate.evidence("archive-peer")
            report["arms"][1]["observations"][field] -= 1
            with self.subTest(field=field), self.assertRaises(ValueError):
                gate.check_archive_peer(report, builds)

    def test_virtual_pass_requires_wire_and_both_peer_witnesses(self):
        trace = gate.evidence("rdma-pressure", "txt")
        for broken in (trace.replace("0 guest TCP", "1 guest TCP", 1),
                       trace.replace("send_cq=", "send_cq=9", 1),
                       trace.replace("lane=1", "lane=0", 1),
                       trace.replace("interrupted=True", "interrupted=False", 1)):
            with self.assertRaises(ValueError):
                gate.check_virtual_rdma(broken)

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

    def test_substage_must_fit_in_the_measured_finalize_interval(self):
        report = gate.evidence("put-finalize")
        times = report["arms"][-1]["blob_stage_delta"]
        times["finalize_sync"]["mean_ms"] = times["finalize"]["mean_ms"]
        with self.assertRaisesRegex(ValueError, "exceeds inclusive"):
            gate.check_attribution(report, detailed=True)

    def test_ring_fallback_is_not_valid_write_evidence(self):
        report = gate.evidence("writes-full")
        candidate = next(row for row in report["arms"] if row["arm"]["build"] == "candidate")
        candidate["ring_fds_after"] = 0
        with self.assertRaisesRegex(ValueError, "unverified ring"):
            gate.check_write_qualification(report)

    def test_write_rejection_still_requires_unchanged_controls(self):
        report = gate.evidence("writes-full")
        del report["arms"][0]
        with self.assertRaisesRegex(ValueError, "missing or reordered write arm"):
            gate.check_write_qualification(report)

    def test_completed_parts_cannot_substitute_for_verified_assembly(self):
        report = gate.evidence("writes-full")
        report["arms"][-1]["reconciled_s3_requests"]["POST 200"] -= 1
        with self.assertRaisesRegex(ValueError, "invalid PUT evidence"):
            gate.check_write_qualification(report)

    def test_write_cpu_requires_original_clock_delta(self):
        report = gate.evidence("writes-full")
        report["arms"][0]["resources_after"]["server_cpu_s"] += 0.1
        with self.assertRaisesRegex(ValueError, "write CPU does not reconcile"):
            gate.check_write_qualification(report)

    def test_mixed_connection_reuse_does_not_prove_engagement(self):
        rows = gate.evidence("mixed-pooling", "jsonl")
        self.assertEqual(gate.mixed_evidence(rows), (0, 20_000))
        candidate = next(row for row in rows if row["fast"])
        candidate["sendfile"] = candidate["eligible_gets"]
        with self.assertRaisesRegex(ValueError, "accounting failed"):
            gate.mixed_evidence(rows)
