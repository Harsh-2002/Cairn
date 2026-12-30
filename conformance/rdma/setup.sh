#!/bin/bash
# Provision only a disposable Debian 13 x86-64 VM. Never install a host kernel.
set -euo pipefail
test "${CAIRN_DISPOSABLE_RDMA_LAB:-}" = yes
test "$(dpkg --print-architecture)" = amd64
test ! -e /lab
mkdir -m 700 /lab
cd /lab
apt-get update -qq
DEBIAN_FRONTEND=noninteractive apt-get install -yqq --no-install-recommends \
    qemu-system-x86 busybox-static python3 cpio kmod iproute2 libibverbs-dev \
    librdmacm-dev ibverbs-providers gcc libc6-dev tcpdump netbase
pkg=$(apt-cache depends linux-image-amd64 | awk '/Depends: linux-image-[0-9]/ {print $2; exit}')
test -n "$pkg"
apt-get download "$pkg"
dpkg-deb -x linux-image-*.deb linux
grep -q '^CONFIG_RDMA_RXE=m' linux/boot/config-*
dpkg-query -W qemu-system-x86 librdmacm1t64 ibverbs-providers iproute2
