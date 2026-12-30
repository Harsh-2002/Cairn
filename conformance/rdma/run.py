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


def boot(stack, role, wire, scratch, interrupt):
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
    if interrupt:
        cmd[-1] += " cairn_interrupt"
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


def summary(role):
    log = Path(role + ".log").read_text(errors="replace")
    check(f"GUEST_PASS {role}" in log, f"{role} did not pass; inspect {role}.log")
    match = re.search(rf"RDMA_OK role={role} device=rxe0 tx=(\d+) rx=(\d+) send_cq=(\d+) recv_cq=(\d+)", log)
    check(match, "missing strict completion proof")
    print(match[0])
    return tuple(map(int, match.groups()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--interrupt", action="store_true", help="kill the peer during a pinned GET")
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
        server = boot(stack, "server", server_wire, scratch, args.interrupt)
        deadline = time.monotonic() + 120
        while b"RDMA_LISTEN" not in Path("server.log").read_bytes():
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
        client = boot(stack, "client", client_wire, scratch, args.interrupt)
        check(client.wait(timeout=150) == 0, "client guest failed")
        check(b"GUEST_PASS client" in Path("client.log").read_bytes(), "client failed; see client.log")
        check(server.wait(timeout=45) == 0, "server guest failed")
        if args.interrupt:
            server_log = Path("server.log").read_text(errors="replace")
            client_log = Path("client.log").read_text(errors="replace")
            check("CANCEL_OK incomplete=1" in client_log and "KV_OK" not in client_log,
                  "no client cancellation proof")
            check("RDMA_FAIL role=server stage=transfer" in server_log
                  and "HTTPS_OK" in server_log and "GUEST_PASS server" in server_log,
                  "missing failed completion or ordinary HTTPS recovery")
            check("RDMA_OK" not in server_log + client_log, "cancelled transfer reported success")
            print("PASS: cancelled pinned GET, incomplete body rejected, ordinary HTTPS healthy")
            return
        tx, rx, sends, receives = summary("server")
        check(summary("client") == (rx, tx, receives, sends), "unmatched completion or byte counts")
        check(tx > 8 * 1024 * 1024 and sends >= 129 and rx > 0, "missing payload")
        client_log = Path("client.log").read_text(errors="replace")
        check("KV_OK blocks=8 tokens=512 bytes=8388608" in client_log and "AUTH_OK" in client_log,
              "cache or authorization checks missing")
        check("HTTPS_OK" in Path("server.log").read_text(errors="replace"), "ordinary HTTPS failed")
        def packets(expression):
            result = subprocess.run(["tcpdump", "-nn", "-r", str(scratch / "fabric.pcap"), expression],
                                    capture_output=True, check=True, timeout=20)
            return len(result.stdout.splitlines())
        roce, tcp = packets("udp port 4791"), packets("tcp")
        check(roce > 128 and tcp == 0, "fabric path was not exclusively RDMA")
        print(f"PASS: 8 MiB pinned prefix, {roce} RoCEv2 packets, {tcp} guest TCP packets")


if __name__ == "__main__":
    main()
