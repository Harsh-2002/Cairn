"""Only complete, independent, correctly attributed results may pass the virtual lab."""

from contextlib import redirect_stdout
import io
import unittest

from run import validate


def fixture(role):
    rows = [f"GUEST_PASS {role}", "HTTPS_OK probes=9"]
    for lane in range(2):
        rows.append(f"RDMA_REGISTERED lane={lane} bytes=131072")
        tx, rx, sends, receives = 25227654, 22657, 444 + lane, 43
        if role == "client":
            tx, rx, sends, receives = rx, tx, receives, sends
            for _ in range(3):
                rows.append(f"KV_OK lane={lane} blocks=8 tokens=512 bytes=8388608")
                rows.append(f"AUTH_OK lane={lane} tenant_denied=1 bad_signature=1 miss=1")
        rows.append(f"RDMA_OK role={role} lane={lane} device=rxe0 tx={tx} rx={rx} "
                    f"send_cq={sends} recv_cq={receives} cpu_us=123 rss_kib=9000")
    return "\n".join(rows)


class EvidenceTests(unittest.TestCase):
    def test_incomplete_or_misattributed_results_fail(self):
        server, client = fixture("server"), fixture("client")
        with redirect_stdout(io.StringIO()):
            self.assertEqual(validate(server, client, 2, False), 48)
            for old, new in [
                ("recv_cq=444", "recv_cq=445"),
                ("rx=25227654", "rx=25227653"),
                ("RDMA_REGISTERED lane=0", "RDMA_REGISTERED lane=1"),
                ("RDMA_OK role=client lane=1", "RDMA_OK role=client lane=0"),
                ("tenant_denied=1", "tenant_denied=0"),
                ("KV_OK lane=0", "PARTIAL lane=0"),
            ]:
                with self.subTest(field=old), self.assertRaises(RuntimeError):
                    validate(server, client.replace(old, new, 1), 2, False)

    def test_cancelled_transfer_cannot_report_success(self):
        server = fixture("server") + "\nRDMA_FAIL role=server stage=transfer lane=0"
        client = fixture("client").replace("KV_OK lane=0", "PARTIAL lane=0") + "\nCANCEL_OK incomplete=1"
        with redirect_stdout(io.StringIO()), self.assertRaises(RuntimeError):
            validate(server, client, 2, True)
