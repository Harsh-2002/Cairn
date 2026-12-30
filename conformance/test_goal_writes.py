"""Offline tests: no sockets, executable launches or benchmark I/O."""

from collections import Counter
from dataclasses import asdict
import hashlib
import io
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import goal_writes as driver


class Response(io.BytesIO):
    version = 11
    will_close = False

    def __init__(self, body=b"", *, status=200, etag=None):
        super().__init__(body)
        self.status = status
        self.headers = {"content-length": str(len(body))}
        if etag:
            self.headers["etag"] = f'"{etag}"'

    def getheader(self, key, default=None):
        return self.headers.get(key, default)


class Wire:
    port = 31494
    opened = 1

    def __init__(self, *responses):
        self.responses = iter(responses)
        self.requests = []

    def request(self, method, path, body, headers):
        self.requests.append((method, path, body, headers))

    def getresponse(self):
        return next(self.responses)


def journal(*rows):
    return io.StringIO("".join(json.dumps(row) + "\n" for row in rows))


class PlanTests(unittest.TestCase):
    def test_matrix_budget_includes_smoke_and_worst_case_multipart_copy(self):
        small = driver.budget(driver.workloads("small"), 1)
        shapes = driver.workloads("qualification")
        full = driver.budget(shapes, 5)
        self.assertEqual(small["arms"], 32)
        self.assertEqual(full["arms"], 96)
        self.assertLess(small["total_payload_write_bytes"] + full["total_payload_write_bytes"],
                        driver.WRITE_LIMIT)
        self.assertEqual(full["peak_arm_payload_bytes"], 204 * driver.MIB)
        for shape in shapes:
            self.assertGreaterEqual(shape.objects, shape.workers)
            self.assertEqual(shape.upload_bytes, (shape.objects + 1) * sum(shape.sizes))
            if shape.multipart:
                self.assertEqual(shape.sizes, (5 * driver.MIB, driver.MIB))
                self.assertEqual(shape.payload_write_budget, 2 * shape.upload_bytes)

    def test_aa_then_interleaved_ab(self):
        shape = driver.workloads("small")[0]
        arms = list(driver.arm_plan([shape], 5))
        self.assertEqual([(arm.comparison, arm.pair, arm.order, arm.build) for arm in arms[:6]], [
            ("aa", 0, 1, "baseline"), ("aa", 0, 2, "baseline"),
            ("ab", 1, 1, "baseline"), ("ab", 1, 2, "candidate"),
            ("ab", 2, 1, "candidate"), ("ab", 2, 2, "baseline"),
        ])
        self.assertEqual([arm.build for arm in arms[2::2]],
                         ["baseline", "candidate", "baseline", "candidate", "baseline"])

    def test_payloads_repeat_but_keys_and_part_contents_are_distinct(self):
        shape = driver.Workload("test", (128, 128), 1, 2)
        items = driver.fixtures(shape)
        self.assertEqual(items, driver.fixtures(shape))
        self.assertEqual(len({item.sha256 for item in items}), len(items))
        for item in items:
            first, second = item.payloads
            self.assertNotEqual(first.sha256, second.sha256)
            self.assertIs(first.tail, items[0].payloads[0].tail)
            self.assertEqual(item.sha256, hashlib.sha256(
                first.prefix + first.tail + second.prefix + second.tail).digest())


class ClientTests(unittest.TestCase):
    def test_put_and_streamed_get(self):
        item = driver.fixtures(driver.Workload("test", (256,), 1, 1))[1]
        payload = item.payloads[0]
        content = payload.prefix + payload.tail
        conn = Wire(Response(etag=item.etag), Response(content, etag=item.etag))
        client = driver.Client(conn, "test")
        client.write(item)
        self.assertEqual(client.readback(item, len(content)), len(content))
        method, path, body, headers = conn.requests[0]
        self.assertEqual((method, path, body),
                         ("PUT", "/goal-writes/object-00000", (payload.prefix, payload.tail)))
        self.assertEqual(headers["x-amz-content-sha256"], hashlib.sha256(content).hexdigest())
        self.assertEqual(headers["content-length"], "256")
        self.assertIn("SignedHeaders=host;x-amz-content-sha256;x-amz-date", headers["authorization"])
        self.assertEqual(client.attempts, Counter(put=1, get=1))
        self.assertEqual(set(client.samples), {"put", "get", "object_cycle"})

    def test_multipart_exchange_signs_queries_and_validates_completion(self):
        item = driver.fixtures(driver.Workload("test", (128, 64), 1, 1))[1]
        conn = Wire(Response(b"<Result><UploadId>i+d</UploadId></Result>"),
                    *(Response(etag=part.md5) for part in item.payloads),
                    Response(f'<Result><ETag>"{item.etag}"</ETag></Result>'.encode()))
        client = driver.Client(conn, "test")
        client.write(item)
        self.assertEqual(client.attempts, Counter(create_upload=1, upload_part=2, complete_upload=1))
        self.assertEqual([(method, path.split("?")[1]) for method, path, _, _ in conn.requests], [
            ("POST", "uploads="), ("PUT", "partNumber=1&uploadId=i%2Bd"),
            ("PUT", "partNumber=2&uploadId=i%2Bd"), ("POST", "uploadId=i%2Bd"),
        ])
        self.assertEqual(conn.requests[-1][2],
                         driver.complete_body([f'"{part.md5}"' for part in item.payloads]))
        self.assertEqual(len(client.samples["object_cycle"]), 1)

    def test_failed_operations_do_not_count_as_success(self):
        item = driver.fixtures(driver.Workload("test", (64, 64), 1, 1))[1]
        conn = Wire(Response(b"<Result><UploadId>id</UploadId></Result>"),
                    *(Response(etag=part.md5) for part in item.payloads),
                    Response(b"<Error><Code>InternalError</Code></Error>"))
        client = driver.Client(conn, "test")
        with self.assertRaisesRegex(RuntimeError, "lacks <ETag>"):
            client.write(item)
        self.assertEqual(client.attempts["complete_upload"], 1)
        self.assertNotIn("complete_upload", client.samples)
        self.assertNotIn("object_cycle", client.samples)
        self.assertEqual(client.errors[0]["operation"], "complete_upload")

    def test_right_size_wrong_bytes_and_http_errors_fail(self):
        item = driver.fixtures(driver.Workload("test", (64,), 1, 1))[1]
        for response, message in ((Response(bytes(64), etag=item.etag), "differs from fixture"),
                                  (Response(status=503), "HTTP 503")):
            with self.subTest(message=message):
                client = driver.Client(Wire(response), "test")
                with self.assertRaisesRegex(RuntimeError, message):
                    client.readback(item, 64)
                self.assertNotIn("get", client.samples)
                self.assertEqual(client.errors[0]["operation"], "get")


class EvidenceTests(unittest.TestCase):
    def test_stage_samples_do_not_silently_hide_missing_data_or_interruption(self):
        key = "cairn_blob_object_write_stage_seconds"
        observations = (f'{key}_sum{{result="ok",stage="body"}} 0.125\n'
                        f'{key}_count{{stage="body",result="ok"}} 1')
        text = observations + "\ncairn_blob_object_write_timing_dropped_total 0"
        self.assertEqual(driver.stage_totals(text), {"body": {"sum": 0.125, "count": 1}})
        with self.assertRaises(RuntimeError):
            driver.stage_delta({}, driver.stage_totals(text), 1)
        for broken in (observations, text.replace('"ok"', '"interrupted"'), text.replace("0.125", "NaN"),
                       text + "\ncairn_blob_object_write_timing_dropped_total 1"):
            with self.assertRaises(RuntimeError):
                driver.stage_totals(broken)

    def test_workers_cover_each_key_once(self):
        shape = driver.Workload("test", (64,), 16, 24)
        items = driver.fixtures(shape)[1:]
        node = SimpleNamespace(process=SimpleNamespace(pid=42), port=31494, secret="unused")
        with patch.object(driver.probe, "PooledConnection"), patch.object(driver, "Client"), patch.object(
                driver, "observation", return_value={}):
            complete, clients, *_ = driver.score_writes(node, shape, items)
        self.assertCountEqual([item.key for item in complete], [item.key for item in items])
        self.assertEqual(len(clients), shape.workers)

    def test_ring_witness_and_fast_transport_rejection(self):
        fd = [Path("ring"), Path("socket"), Path("gone")]
        with patch.object(driver, "Path") as path, patch.object(
                driver.os, "readlink", side_effect=["anon_inode:[io_uring]", "socket:[13]",
                                                   FileNotFoundError()]):
            path.return_value.iterdir.return_value = iter(fd)
            self.assertEqual(driver.ring_fds(42), 1)
        with patch.object(driver, "ring_fds", return_value=0):
            self.assertEqual(driver.require_ring(42, "baseline"), 0)
            with self.assertRaisesRegex(RuntimeError, "found 0"):
                driver.require_ring(42, "candidate")
        with self.assertRaisesRegex(RuntimeError, "fast-io"):
            driver.check_transport({(driver.probe.CEDED, ()): 1})

    def test_p99_is_not_inferred_from_small_arms(self):
        self.assertIsNone(driver.latency_summary([0.001] * 9999)["p99_ms"])
        self.assertEqual(driver.latency_summary([0.001] * 10_000)["p99_ms"], 1)

    def test_resume_accepts_only_matching_successful_prefix(self):
        plan = list(driver.arm_plan(driver.workloads("small")[:1], 1))
        header = {"type": "campaign", "revision": "same"}
        arm = asdict(plan[0])
        start = {"type": "start", "arm": arm}
        good = {"type": "arm", "arm": arm, "status": "ok"}
        self.assertEqual(driver.resume_rows(journal(header, start, good), header, plan), ([good], False))
        for rows, error in (
            ([header, start], "unfinished"),
            ([header, start, dict(good, status="error")], "failed"),
            ([header, dict(start, arm=asdict(plan[1]))], "out of plan order"),
            ([dict(header, revision="different")], "identity"),
        ):
            with self.subTest(rows=rows), self.assertRaisesRegex(RuntimeError, error):
                driver.resume_rows(journal(*rows), header, plan)

    def test_compare_uses_candidate_over_baseline_and_checks_cpu_samples(self):
        def evidence(build, speed, cpu_ticks):
            return {"arm": asdict(driver.Arm("test", "ab", 2, 1, build)), "mib_s": speed,
                    "server_cpu_ticks": cpu_ticks, "server_cpu_s_per_gib": 1,
                    "resources_after": {"server_hwm_bytes": 100},
                    "latency": {"object_cycle": {"p50_ms": 1}}}

        comparison = driver.compare(evidence("candidate", 4, 19), evidence("baseline", 2, 30))
        self.assertEqual(comparison["throughput_ratio"], 2)
        self.assertIsNone(comparison["server_cpu_per_gib_ratio"])

    def test_same_revision_requires_embedded_commit(self):
        revision = "0123456789abcdef" * 2 + "01234567"
        with patch.object(driver, "binary_hash", return_value="sha"), patch.object(
                driver.subprocess, "run", return_value=Mock(stdout="cairn 0.1.0-dev+g01234567\n")):
            self.assertEqual(driver.build_identity(Path("/binary"), revision, Path("/work"))["sha256"], "sha")
            with self.assertRaisesRegex(RuntimeError, "matching --revision"):
                driver.build_identity(Path("/binary"), "f" * 40, Path("/work"))


if __name__ == "__main__":
    unittest.main()
