"""Boot two unnetworked QEMU guests with only a point-to-point virtual Ethernet cable."""

from contextlib import ExitStack
import argparse
from pathlib import Path
import os
import re
import socket
import subprocess
import tempfile
import time


def check(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def boot(stack, role, wire, scratch, args):
    server = role == "server"
    overlay = Path("server.gz") if server else scratch / "client.gz"
    image = scratch / (role + ".initrd")
    image.write_bytes(Path("root.gz").read_bytes() + overlay.read_bytes())
    mac = "52:54:00:00:00:01" if server else "52:54:00:00:00:02"
    cmd = ["qemu-system-x86_64", "-machine", "accel=tcg", "-cpu", "max", "-smp", "2",
           "-m", "1048" if server else "768", "-nodefaults", "-no-reboot", "-display", "none",
           "-monitor", "none", "-serial", "stdio", "-netdev", f"socket,id=wire,fd={wire.fileno()}",
           "-device", f"virtio-net-pci,netdev=wire,mac={mac}",
           "-kernel", str(next(Path("linux/boot").glob("vmlinuz-*"))), "-initrd", str(image),
           "-append", "console=ttyS0 panic=1 quiet random.trust_cpu=on"]
    if args.interrupt:
        cmd[-1] += " cairn_interrupt"
    if args.pressure:
        cmd[-1] += " cairn_pressure"
    if server:
        cmd += ["-serial", f"file:{scratch}/reader",
                "-object", f"filter-dump,id=trace,netdev=wire,file={scratch}/fabric.pcap,maxlen=48"]
    output = stack.enter_context(open(role + ".log", "wb"))
    proc = subprocess.Popen(cmd, pass_fds=(wire.fileno(),), stdin=subprocess.DEVNULL,
                            stdout=output, stderr=output)
    stack.callback(stop, proc)
    wire.close()
    return proc


def stop(proc):
    if proc.poll() is None:
        proc.kill()
    proc.wait(timeout=10)


def summary(role, log, lanes, active):
    check(f"GUEST_PASS {role}" in log, f"{role} did not pass; inspect {role}.log")
    registered = re.findall(r"RDMA_REGISTERED lane=(\d+) bytes=131072\b", log)
    check(sorted(map(int, registered)) == list(range(lanes)), "wrong registration count")
    rows = {}
    pattern = (rf"RDMA_OK role={role} lane=(\d+) device=rxe0 tx=(\d+) rx=(\d+) "
               r"send_cq=(\d+) recv_cq=(\d+) cpu_us=(\d+) rss_kib=(\d+)")
    for match in re.finditer(pattern, log):
        lane, tx, rx, sends, receives, cpu, peak = map(int, match.groups())
        check(lane in active and lane not in rows, "unexpected completion receipt")
        check(cpu > 0 and peak > 0, "relay accounting unavailable")
        rows[lane] = (tx, rx, sends, receives)
        print(match[0])
    check(sorted(rows) == list(active), "missing strict completion proof")
    return rows


def validate(server_log, client_log, lanes, interrupted):
    active = range(int(interrupted), lanes)
    rounds = 3 if lanes == 2 else 1
    if interrupted:
        check("CANCEL_OK incomplete=1" in client_log and "KV_OK lane=0" not in client_log,
              "no client cancellation proof")
        check("RDMA_FAIL role=server stage=transfer lane=0" in server_log,
              "missing failed server completion")
    check(server_log.count("RDMA_FAIL") == int(interrupted) and "RDMA_FAIL" not in client_log,
          "unexpected relay error")
    server = summary("server", server_log, lanes, active)
    client = summary("client", client_log, lanes, active)
    for lane in active:
        tx, rx, sends, receives = server[lane]
        check(client[lane] == (rx, tx, receives, sends), "unmatched completion or byte counts")
        check(tx > rounds * 8 * 1024 * 1024 and sends >= rounds * 128 and rx > 0, "missing payload")
        check(client_log.count(f"KV_OK lane={lane} blocks=8 tokens=512 bytes=8388608") == rounds
              and client_log.count(f"AUTH_OK lane={lane} tenant_denied=1 bad_signature=1 miss=1") == rounds,
              "cache or authorization checks missing")
    probes = re.search(r"HTTPS_OK probes=(\d+)", server_log)
    check(probes and int(probes[1]) > 0, "ordinary HTTPS or readiness failed")
    print(f"HTTPS probes={probes[1]} interrupted={interrupted}")
    return len(active) * rounds * 8


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--interrupt", action="store_true", help="kill the peer during a pinned GET")
    parser.add_argument("--pressure", action="store_true", help="two tenants, three passes each")
    args = parser.parse_args()
    os.chdir("/lab")
    os.umask(0o077)
    with tempfile.TemporaryDirectory() as folder, ExitStack() as stack:
        scratch = Path(folder)
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen(1)
            client_wire = stack.enter_context(socket.create_connection(listener.getsockname()))
            server_wire = stack.enter_context(listener.accept()[0])
        lanes = 2 if args.pressure else 1
        server = boot(stack, "server", server_wire, scratch, args)
        deadline = time.monotonic() + 120
        while Path("server.log").read_bytes().count(b"RDMA_LISTEN") < lanes:
            check(server.poll() is None and time.monotonic() < deadline, "server setup failed; see server.log")
            time.sleep(0.2)
        # The temporary second serial port is the provisioning channel. No
        # member credentials or server private keys enter the retained logs.
        member = scratch / "lab/member"
        member.parent.mkdir()
        member.write_bytes((scratch / "reader").read_bytes())
        with (scratch / "client.gz").open("wb") as out:
            subprocess.run(["bash", "-ec", "set -o pipefail; echo lab/member | cpio -o -H newc --quiet | gzip -1"],
                           cwd=scratch, stdout=out, check=True)
        client = boot(stack, "client", client_wire, scratch, args)
        check(client.wait(timeout=150) == 0, "client guest failed")
        check(b"GUEST_PASS client" in Path("client.log").read_bytes(), "client failed; see client.log")
        check(server.wait(timeout=45) == 0, "server guest failed")
        server_log = Path("server.log").read_text(errors="replace")
        client_log = Path("client.log").read_text(errors="replace")
        verified = validate(server_log, client_log, lanes, args.interrupt)
        def packets(expression):
            result = subprocess.run(["tcpdump", "-nn", "-r", str(scratch / "fabric.pcap"), expression],
                                    capture_output=True, check=True, timeout=20)
            return len(result.stdout.splitlines())
        roce, tcp = packets("udp port 4791"), packets("tcp")
        check(roce > 0 and roce >= verified * 16 and tcp == 0, "fabric path was not exclusively RDMA")
        print(f"PASS: {verified} MiB verified, {roce} RoCEv2 packets, {tcp} guest TCP packets")


if __name__ == "__main__":
    main()
