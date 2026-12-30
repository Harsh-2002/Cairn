#!/bin/bash
# Use the disposable Debian image built by rdma/build.sh; boot one guest with no NIC.
# Usage: bash kernel_tls_guest.sh /path/to/conformance /path/to/crates/cairn-server/testdata
set -euo pipefail
conf=$(realpath "$1")
certs=$(realpath "$2")
cd /lab
test -f root/.prepared
test -x cairn
umask 077
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cp -a root "$work/tls"
guest="$work/tls"
version=$(basename linux/usr/lib/modules/*)
for mod in tls chacha_generic poly1305_generic chacha20poly1305; do
    modprobe -d "$PWD/linux" -S "$version" --show-depends "$mod"
done | awk '$1=="insmod"{print $2}' | sort -u | while read -r module; do
    dest="$guest/${module#"$PWD/linux/"}"
    mkdir -p "$(dirname "$dest")"
    cp "$module" "$dest"
done
depmod -b "$guest" "$version"
mkdir -p "$guest"/{crates/cairn-server/testdata,conformance}
cp "$certs"/tls_{a,b}.{crt,key} "$guest/crates/cairn-server/testdata/"
cp "$conf"/{goal_tls,goal_transfer_pressure,sendfile_probe,delete_single_key,rustfs_compare,sync_probe}.py \
    "$guest/conformance/"
cp cairn "$guest/lab/cairn"
cat > "$guest/init" <<'GUEST'
#!/bin/sh
export PATH=/usr/sbin:/usr/bin:/bin
export PYTHON_COLORS=0
busybox mount -t proc proc /proc
busybox mount -t sysfs sysfs /sys
busybox mount -t devtmpfs devtmpfs /dev
busybox mount -t tmpfs -o size=320m tmpfs /tmp
ip link set lo up
run() {
    for mod in tls chacha_generic poly1305_generic chacha20poly1305; do
        modprobe "$mod" || return 1
    done
    python3 -Bu /conformance/goal_tls.py --bin /lab/cairn --require-ktls || return 1
    python3 -Bu /conformance/goal_transfer_pressure.py --bin /lab/cairn --require-ktls || return 1
    busybox cat /proc/net/tls_stat
    echo TLS_GUEST_PASS
}
run || echo TLS_GUEST_FAILED
busybox poweroff -f
GUEST
chmod 700 "$guest/init"
(cd "$guest" && find . -print0 | cpio --null -o -H newc --quiet | gzip -1 > "$work/tls.gz")
timeout 280 qemu-system-x86_64 -machine accel=tcg -cpu max -smp 2 -m 1280 \
    -nodefaults -no-reboot -display none -serial stdio -nic none -monitor none \
    -kernel linux/boot/vmlinuz-"$version" -initrd "$work/tls.gz" \
    -append 'console=ttyS0 panic=1 quiet random.trust_cpu=on' > "$work/verdict" 2>&1
grep -E '^(FAIL:|PASS:|TLS_GUEST_|TlsTxSw|TlsRxSw|RuntimeError:|Traceback|[a-zA-Z]+Error:|  File )' "$work/verdict"
grep -q '^TLS_GUEST_PASS' "$work/verdict"
