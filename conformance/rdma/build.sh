#!/bin/bash
# Run inside the dedicated Debian test VM only. See README.md.
set -euo pipefail
cd /lab
umask 077
test -d linux/usr/lib/modules
test -x ./cairn
gcc -std=gnu11 -O2 -Wall -Wextra -Werror relay.c -lrdmacm -libverbs -o relay
if [[ ! -e root/.prepared || -z "$(find root -name 'crc32_generic.ko*' -print -quit)" ]]; then
    version=$(basename linux/usr/lib/modules/*)
    mkdir -p root/{dev,sys,proc,data,tmp,run,lab,bin,etc/libibverbs.d,usr/{lib,lib64,bin,sbin}}
    ln -sfn usr/lib root/lib
    ln -sfn usr/lib64 root/lib64
    ln -sfn usr/sbin root/sbin
    if [[ ! -e linux/lib ]]; then ln -s usr/lib linux/lib; fi
    depmod -b "$PWD/linux" "$version"
    for mod in virtio_pci virtio_net rdma_rxe rdma_ucm ib_uverbs crc32_generic; do
        modprobe -d "$PWD/linux" -S "$version" --show-depends "$mod"
    done | awk '$1=="insmod"{print $2}' | sort -u | while read -r module; do
        dest=root/${module#"$PWD/linux/"}
        mkdir -p "$(dirname "$dest")"
        cp "$module" "$dest"
    done
    cp linux/usr/lib/modules/"$version"/modules.{builtin,order,builtin.modinfo} root/usr/lib/modules/"$version"/
    depmod -b "$PWD/root" "$version"
    cp /usr/bin/busybox root/bin/
    ln -sfn busybox root/bin/sh
    cp /usr/bin/{kmod,rdma,python3.13} root/usr/bin/
    ln -sfn python3.13 root/usr/bin/python3
    ln -sfn ../bin/kmod root/usr/sbin/modprobe
    cp /usr/sbin/ip root/usr/sbin/
    cp -a /usr/lib/python3.13 root/usr/lib/
    cp /etc/libibverbs.d/rxe.driver root/etc/libibverbs.d/
    cp --parents /usr/lib/x86_64-linux-gnu/libibverbs/librxe-*.so root/
    cp /etc/{services,protocols} root/etc/
    printf '127.0.0.1 localhost\n' > root/etc/hosts
    printf 'root:x:0:0:root:/:/bin/sh\n' > root/etc/passwd
    for file in /usr/bin/{kmod,python3.13,rdma} /usr/sbin/ip /usr/lib/python3.13/lib-dynload/*.so \
                /usr/lib/x86_64-linux-gnu/libibverbs/librxe-*.so ./relay ./cairn; do
        ldd "$file"
    done | awk '{for(i=1;i<=NF;i++) if ($i ~ /^\//) print $i}' | sort -u |
        while read -r file; do cp -L --parents "$file" root/; done
    touch root/.prepared
fi
cp init root/init
chmod 700 root/init
cp relay kv.py guest.py delete_single_key.py rustfs_compare.py sync_probe.py tls_a.crt root/lab/
mkdir -p server/lab
cp cairn tls_a.key server/lab/
chmod 700 server/lab/cairn
for tree in root server; do
    (cd "$tree" && find . -print0 | cpio --null -o -H newc --quiet | gzip -1 > "../$tree.gz")
done
sha256sum cairn relay
