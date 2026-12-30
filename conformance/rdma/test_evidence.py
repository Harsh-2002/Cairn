"""Only complete, independent, correctly attributed results may pass the virtual lab."""

from contextlib import redirect_stdout
import io
import unittest

from run import validate, validate_fabric


def fixture(role, lanes=2, interrupted=False):
    rows = []
    rounds = 3 if lanes == 2 else 1
    for lane in range(lanes):
        rows.append(f"RDMA_REGISTERED lane={lane} bytes=131072")
        if interrupted and lane == 0:
            rows.append("CANCEL_OK incomplete=1" if role == "client" else
                        "RDMA_FAIL role=server stage=transfer lane=0")
            continue
        if lanes == 2:
            tx, rx, sends, receives = 25227654, 22657, 444 + lane, 43
        else:
            tx, rx, sends, receives = 8410934, 8608, 150, 17
        if role == "client":
            tx, rx, sends, receives = rx, tx, receives, sends
            for _ in range(rounds):
                rows.append(f"AUTH_OK lane={lane} tenant_denied=1 bad_signature=1 miss=1")
                rows.append(f"KV_OK lane={lane} blocks=8 tokens=512 bytes=8388608")
        rows.append(f"RDMA_OK role={role} lane={lane} device=rxe0 tx={tx} rx={rx} "
                    f"send_cq={sends} recv_cq={receives} cpu_us=123 rss_kib=9000")
    if role == "server":
        rows.append("HTTPS_OK probes=9")
    rows.append(f"GUEST_PASS {role}")
    return "\r\n".join(rows) + "\r\n"


def completion(log, role, lane):
    return next(line for line in log.splitlines()
                if line.startswith(f"RDMA_OK role={role} lane={lane} "))


class EvidenceTests(unittest.TestCase):
    def test_verified_volume_counts_only_completed_lanes(self):
        with redirect_stdout(io.StringIO()):
            for lanes, interrupted, verified in [(1, False, 8), (1, True, 0),
                                                 (2, False, 48), (2, True, 24)]:
                with self.subTest(lanes=lanes, interrupted=interrupted):
                    server = fixture("server", lanes, interrupted)
                    client = fixture("client", lanes, interrupted)
                    self.assertEqual(validate(server, client, lanes, interrupted), verified)

    def test_incomplete_or_misattributed_results_fail(self):
        server, client = fixture("server"), fixture("client")
        with redirect_stdout(io.StringIO()):
            for old, new in [
                ("recv_cq=444", "recv_cq=445"),
                ("rx=25227654", "rx=25227653"),
                ("RDMA_REGISTERED lane=0", "RDMA_REGISTERED lane=1"),
                ("bytes=131072", "bytes=131072 extra"),
                ("RDMA_OK role=client lane=1", "RDMA_OK role=client lane=0"),
                ("device=rxe0", "device=eth0"),
                ("rss_kib=9000", "rss_kib=9000extra"),
                ("tenant_denied=1", "tenant_denied=0"),
                ("miss=1", "miss=10"),
                ("KV_OK lane=0", "PARTIAL lane=0"),
                ("bytes=8388608", "bytes=83886080"),
                ("GUEST_PASS client", "NOT_GUEST_PASS client"),
            ]:
                with self.subTest(field=old), self.assertRaises(RuntimeError):
                    validate(server, client.replace(old, new, 1), 2, False)

    def test_conflicting_evidence_fails_even_with_required_records_present(self):
        server, client = fixture("server"), fixture("client")
        with redirect_stdout(io.StringIO()):
            for extra in [
                "GUEST_FAILED",
                "GUEST_PASS client",
                "RDMA_REGISTERED lane=0 bytes=65536",
                completion(client, "client", 0).replace("role=client", "role=server"),
                "CANCEL_OK incomplete=1",
                "KV_OK lane=2 blocks=8 tokens=512 bytes=8388608",
            ]:
                with self.subTest(extra=extra), self.assertRaises(RuntimeError):
                    validate(server, client + extra + "\n", 2, False)

    def test_matching_zero_reverse_completions_do_not_prove_delivery(self):
        server = fixture("server").replace("recv_cq=43", "recv_cq=0", 1)
        client = fixture("client").replace("send_cq=43", "send_cq=0", 1)
        with redirect_stdout(io.StringIO()), self.assertRaises(RuntimeError):
            validate(server, client, 2, False)

    def test_cancelled_transfer_cannot_report_success(self):
        server, client = fixture("server", interrupted=True), fixture("client", interrupted=True)
        with redirect_stdout(io.StringIO()):
            for role in ("server", "client"):
                with self.subTest(role=role), self.assertRaises(RuntimeError):
                    receipt = completion(fixture(role), role, 0) + "\n"
                    validate(server + receipt if role == "server" else server,
                             client + receipt if role == "client" else client, 2, True)
            with self.assertRaises(RuntimeError):
                validate(server, client + "KV_OK lane=0 blocks=8 tokens=512 bytes=8388608\n",
                         2, True)

    def test_cancellation_requires_both_exact_failure_records(self):
        server, client = fixture("server", interrupted=True), fixture("client", interrupted=True)
        with redirect_stdout(io.StringIO()):
            for invalid in ["", "CANCEL_OK incomplete=10", "CANCEL_OK incomplete=1\nCANCEL_OK incomplete=1"]:
                with self.subTest(client_record=invalid), self.assertRaises(RuntimeError):
                    validate(server, client.replace("CANCEL_OK incomplete=1", invalid), 2, True)
            for invalid in ["", "RDMA_FAIL role=server stage=register lane=0",
                            "RDMA_FAIL role=server stage=transfer lane=01"]:
                with self.subTest(server_record=invalid), self.assertRaises(RuntimeError):
                    validate(server.replace("RDMA_FAIL role=server stage=transfer lane=0", invalid),
                             client, 2, True)

    def test_interruption_requires_separate_server_https_proof(self):
        server, client = fixture("server", interrupted=True), fixture("client", interrupted=True)
        with redirect_stdout(io.StringIO()):
            for invalid in ["", "HTTPS_OK probes=0", "HTTPS_OK probes=9extra",
                            "HTTPS_OK probes=9\nHTTPS_OK probes=0"]:
                with self.subTest(server_record=invalid), self.assertRaises(RuntimeError):
                    validate(server.replace("HTTPS_OK probes=9", invalid), client, 2, True)
            with self.assertRaises(RuntimeError):
                validate(server.replace("HTTPS_OK probes=9", ""), client + "HTTPS_OK probes=9\n",
                         2, True)

    def test_wire_capture_requires_roce_and_rejects_tcp_even_during_interruption(self):
        for verified in (0, 8, 24, 48):
            minimum = max(1, verified * 16)
            with self.subTest(verified=verified):
                validate_fabric(minimum, 0, verified)
                with self.assertRaises(RuntimeError):
                    validate_fabric(minimum - 1, 0, verified)
                with self.assertRaises(RuntimeError):
                    validate_fabric(minimum, 1, verified)
