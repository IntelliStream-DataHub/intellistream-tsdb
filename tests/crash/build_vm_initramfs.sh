#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
#
# Builds a minimal, self-contained, fast-booting (~2 s) Linux initramfs directly from the
# host's kernel modules, system utilities, and built tsdb binaries — no external VM image
# downloads required. Works on AlmaLinux/RHEL/Fedora and Ubuntu/Debian.
#
# Usage:
#   tests/crash/build_vm_initramfs.sh [--build DIR] [--out FILE] [--kver KVER]
set -euo pipefail

TOP=$(cd "$(dirname "$0")/../.." && pwd)
BUILD="${BUILD:-$TOP/build}"
OUT="${OUT:-$BUILD/tsdb-crash-vm.initramfs.gz}"
KVER="${KVER:-$(uname -r)}"

while [ $# -gt 0 ]; do
    case "$1" in
        --build) BUILD="$2"; shift 2 ;;
        --out) OUT="$2"; shift 2 ;;
        --kver) KVER="$2"; shift 2 ;;
        *) echo "build_vm_initramfs: unknown option: $1" >&2; exit 2 ;;
    esac
done

for req in "$BUILD/tsdbd" "$BUILD/tsdb" "$BUILD/libnofsync.so"; do
    if [ ! -e "$req" ]; then
        echo "build_vm_initramfs: missing $req (run 'make crash-tools' first)" >&2
        exit 2
    fi
done

STAGE=$(mktemp -d "${TMPDIR:-/tmp}/tsdb-initramfs.XXXXXX")
trap 'rm -rf "$STAGE"' EXIT

mkdir -p "$STAGE"/{bin,sbin,usr/bin,usr/sbin,lib,lib64,etc,proc,sys,dev,run,tmp,data}
mkdir -p "$STAGE/lib/modules/$KVER"

copy_elf_and_libs() {
    local src=$1 dst_rel=$2
    local real_src
    real_src=$(readlink -f "$src")
    mkdir -p "$STAGE/$(dirname "$dst_rel")"
    cp -L "$real_src" "$STAGE/$dst_rel"
    chmod +x "$STAGE/$dst_rel"

    # Copy all dynamic library dependencies reported by ldd
    ldd "$real_src" 2>/dev/null | awk '
        /=> \// { print $3 }
        /^\t\// { print $1 }
    ' | while read -r lib; do
        [ -f "$lib" ] || continue
        local rlib
        rlib=$(readlink -f "$lib")
        mkdir -p "$STAGE/$(dirname "$lib")"
        if [ ! -e "$STAGE/$lib" ]; then
            cp -L "$rlib" "$STAGE/$lib"
        fi
        # Also ensure the canonical target path exists if lib was a symlink
        mkdir -p "$STAGE/$(dirname "$rlib")"
        if [ ! -e "$STAGE/$rlib" ]; then
            cp -L "$rlib" "$STAGE/$rlib"
        fi
    done
}

# Resolve and copy essential commands
CMDS=(
    sh bash cat echo sleep mkdir rm mv cp ln chmod touch sync uname id
    mount umount ip modprobe insmod mkfs.ext4 mkfs.xfs fsck.ext4 xfs_repair
    base64 grep sed awk tr head tail seq true false
)
for c in "${CMDS[@]}"; do
    p=$(type -P "$c" 2>/dev/null || true)
    [ -n "$p" ] || continue
    # Place in /bin or /sbin matching standard paths
    case "$p" in
        /usr/sbin/*|/sbin/*) copy_elf_and_libs "$p" "sbin/$(basename "$p")" ;;
        *)                   copy_elf_and_libs "$p" "bin/$(basename "$p")" ;;
    esac
done

# Ensure /bin/sh exists
if [ ! -e "$STAGE/bin/sh" ] && [ -e "$STAGE/bin/bash" ]; then
    ln -s bash "$STAGE/bin/sh"
fi

# Copy tsdb binaries and nofsync mutant library
copy_elf_and_libs "$BUILD/tsdbd" "usr/bin/tsdbd"
copy_elf_and_libs "$BUILD/tsdb" "usr/bin/tsdb"
copy_elf_and_libs "$BUILD/libnofsync.so" "lib64/libnofsync.so"

# Copy nss/resolv basics so 127.0.0.1 and numeric hostnames resolve cleanly
printf 'root:x:0:0:root:/root:/bin/sh\n' > "$STAGE/etc/passwd"
printf 'root:x:0:\n' > "$STAGE/etc/group"
printf '127.0.0.1 localhost\n' > "$STAGE/etc/hosts"
printf 'hosts: files\n' > "$STAGE/etc/nsswitch.conf"

# Copy required kernel modules and their dependencies
MODS=(virtio_pci virtio_blk virtio_net ext4 xfs crc32c_generic crc32c-intel libcrc32c af_packet)
if [ -d "/lib/modules/$KVER" ]; then
    for mf in modules.order modules.builtin modules.builtin.modinfo modules.dep modules.dep.bin \
              modules.alias modules.alias.bin modules.symbols modules.symbols.bin modules.softdep; do
        [ -f "/lib/modules/$KVER/$mf" ] && cp "/lib/modules/$KVER/$mf" "$STAGE/lib/modules/$KVER/$mf"
    done
    for m in "${MODS[@]}"; do
        modprobe -S "$KVER" --show-depends "$m" 2>/dev/null | awk '$1 == "insmod" { print $2 }' | while read -r ko; do
            [ -f "$ko" ] || continue
            rel="${ko#/}"
            mkdir -p "$STAGE/$(dirname "$rel")"
            cp -L "$ko" "$STAGE/$rel"
        done
    done
fi

# Write guest /init
cat > "$STAGE/init" <<'EOF'
#!/bin/sh
export PATH=/usr/bin:/usr/sbin:/bin:/sbin

mount -t proc proc /proc
mount -t sysfs sysfs /sys
mount -t devtmpfs devtmpfs /dev 2>/dev/null || true
mkdir -p /dev/pts /run /tmp /data
mount -t devpts devpts /dev/pts 2>/dev/null || true
mount -t tmpfs tmpfs /run
mount -t tmpfs tmpfs /tmp

ulimit -n 65536 2>/dev/null || true
ulimit -l unlimited 2>/dev/null || true
# RHEL/AlmaLinux 10 defaults kernel.io_uring_disabled=2 before sysctl runs; enable io_uring for --io uring tests
echo 0 > /proc/sys/kernel/io_uring_disabled 2>/dev/null || true

# Defaults (overridden via /proc/cmdline)
tsdb_fs="ext4"
tsdb_io="uring"
tsdb_mode="single"
tsdb_port="7070"
tsdb_peer_port="7071"
tsdb_node="1"
tsdb_cluster_ip=""
tsdb_bootstrap="0"
tsdb_format="0"
tsdb_nofsync="0"
tsdb_secret_b64=""
tsdb_peers=""

for arg in $(cat /proc/cmdline); do
    case "$arg" in
        tsdb_fs=*)          tsdb_fs="${arg#tsdb_fs=}" ;;
        tsdb_io=*)          tsdb_io="${arg#tsdb_io=}" ;;
        tsdb_mode=*)        tsdb_mode="${arg#tsdb_mode=}" ;;
        tsdb_port=*)        tsdb_port="${arg#tsdb_port=}" ;;
        tsdb_peer_port=*)   tsdb_peer_port="${arg#tsdb_peer_port=}" ;;
        tsdb_node=*)        tsdb_node="${arg#tsdb_node=}" ;;
        tsdb_cluster_ip=*)  tsdb_cluster_ip="${arg#tsdb_cluster_ip=}" ;;
        tsdb_bootstrap=*)   tsdb_bootstrap="${arg#tsdb_bootstrap=}" ;;
        tsdb_format=*)      tsdb_format="${arg#tsdb_format=}" ;;
        tsdb_nofsync=*)     tsdb_nofsync="${arg#tsdb_nofsync=}" ;;
        tsdb_secret_b64=*)  tsdb_secret_b64="${arg#tsdb_secret_b64=}" ;;
        tsdb_peers=*)       tsdb_peers="${arg#tsdb_peers=}" ;;
    esac
done

echo "[vm-init] boot mode=$tsdb_mode fs=$tsdb_fs io=$tsdb_io node=$tsdb_node format=$tsdb_format nofsync=$tsdb_nofsync"

for m in virtio_pci virtio_blk virtio_net ext4 xfs af_packet; do
    modprobe "$m" 2>/dev/null || true
done

# Configure networking (QEMU user-net on eth0, optional mcast cluster LAN on eth1)
ip link set lo up
ip addr add 127.0.0.1/8 dev lo 2>/dev/null || true

for _ in $(seq 1 50); do
    ip link show eth0 >/dev/null 2>&1 && break
    sleep 0.1
done
if ip link show eth0 >/dev/null 2>&1; then
    ip link set eth0 up
    ip addr add 198.51.100.15/24 dev eth0 2>/dev/null || true
    ip route add default via 198.51.100.2 dev eth0 2>/dev/null || true
fi

if [ -n "$tsdb_cluster_ip" ]; then
    for _ in $(seq 1 50); do
        ip link show eth1 >/dev/null 2>&1 && break
        sleep 0.1
    done
    if ip link show eth1 >/dev/null 2>&1; then
        ip link set eth1 up
        ip addr add "$tsdb_cluster_ip/24" dev eth1 2>/dev/null || true
    else
        echo "[vm-init] ERROR: eth1 not found for cluster IP $tsdb_cluster_ip"
    fi
fi

# Wait for virtual block device /dev/vda
for _ in $(seq 1 100); do
    [ -b /dev/vda ] && break
    sleep 0.1
done
if [ ! -b /dev/vda ]; then
    echo "[vm-init] FATAL: /dev/vda did not appear"
    sleep 5
    exit 1
fi

if [ "$tsdb_format" = "1" ]; then
    echo "[vm-init] formatting /dev/vda as $tsdb_fs"
    if [ "$tsdb_fs" = "xfs" ]; then
        mkfs.xfs -f -q /dev/vda || { echo "[vm-init] mkfs.xfs failed"; sleep 5; exit 1; }
    else
        mkfs.ext4 -F -q /dev/vda || { echo "[vm-init] mkfs.ext4 failed"; sleep 5; exit 1; }
    fi
fi

echo "[vm-init] mounting /dev/vda ($tsdb_fs) at /data"
if [ "$tsdb_fs" = "xfs" ]; then
    mount -t xfs /dev/vda /data || { echo "[vm-init] mount xfs failed"; sleep 5; exit 1; }
else
    if [ "$tsdb_nofsync" = "1" ]; then
        mount -t ext4 -o commit=600 /dev/vda /data || { echo "[vm-init] mount ext4 failed"; sleep 5; exit 1; }
    else
        mount -t ext4 /dev/vda /data || { echo "[vm-init] mount ext4 failed"; sleep 5; exit 1; }
    fi
fi
echo "[vm-init] mounted /data cleanly"

if [ "$tsdb_nofsync" = "1" ]; then
    export LD_PRELOAD=/lib64/libnofsync.so
    echo "[vm-init] MUTANT ACTIVE: LD_PRELOAD=$LD_PRELOAD"
fi

if [ "$tsdb_mode" = "single" ]; then
    mkdir -p /data/db
    /usr/bin/tsdbd \
        --dir /data/db \
        --listen 0.0.0.0 --port "$tsdb_port" --port-file /run/tsdbd.port \
        --io "$tsdb_io" --no-auth \
        --wal-max-batch-rows 512 --partition-ms 60000 --verify-checksums \
        >/run/tsdbd.log 2>&1 &
    TSDBD_PID=$!
else
    mkdir -p /data/state /data/disk0
    printf '%s' "$tsdb_secret_b64" | base64 -d > /etc/cluster.secret
    chmod 600 /etc/cluster.secret
    if [ ! -f /data/disk0/DISK ]; then
        /usr/bin/tsdb disk init /data/disk0:nvme || { echo "[vm-init] disk init failed"; sleep 5; exit 1; }
    fi
    /usr/bin/tsdbd \
        --cluster --role compute,storage,coordinator \
        --cluster-secret-file /etc/cluster.secret \
        --state-dir /data/state \
        --disk /data/disk0:nvme --allow-shared-device \
        --listen 0.0.0.0 --port "$tsdb_port" --advertise 127.0.0.1 \
        --peer-listen 0.0.0.0 --peer-port "$tsdb_peer_port" \
        --peer-advertise "$tsdb_cluster_ip:$tsdb_peer_port" \
        --rack "rack$tsdb_node" \
        --port-file /run/tsdbd.port \
        --io "$tsdb_io" --no-auth \
        --wal-max-batch-rows 512 --partition-ms 60000 --verify-checksums \
        >/run/tsdbd.log 2>&1 &
    TSDBD_PID=$!
fi

for _ in $(seq 1 150); do
    if [ -s /run/tsdbd.port ]; then
        break
    fi
    if ! kill -0 "$TSDBD_PID" 2>/dev/null; then
        echo "[vm-init] FATAL: tsdbd exited early:"
        cat /run/tsdbd.log
        sleep 5
        exit 1
    fi
    sleep 0.1
done

if [ ! -s /run/tsdbd.port ]; then
    echo "[vm-init] FATAL: tsdbd timed out starting:"
    cat /run/tsdbd.log
    sleep 5
    exit 1
fi

if [ "$tsdb_mode" = "cluster" ] && [ "$tsdb_bootstrap" = "1" ] && [ ! -f /data/state/.bootstrapped ]; then
    echo "[vm-init] bootstrapping 3-VM cluster ($tsdb_peers)..."
    PEERS_SPACE=$(echo "$tsdb_peers" | tr ',' ' ')
    ok=0
    for attempt in $(seq 1 40); do
        if /usr/bin/tsdb cluster create --secret-file /etc/cluster.secret --volume v1 replicas3 $PEERS_SPACE >/run/bootstrap.log 2>&1; then
            ok=1
            break
        fi
        sleep 0.5
    done
    if [ "$ok" = "1" ]; then
        touch /data/state/.bootstrapped
        sync
        echo "[vm-init] CLUSTER_BOOTSTRAPPED"
    else
        echo "[vm-init] FATAL: cluster bootstrap failed:"
        cat /run/bootstrap.log
        cat /run/tsdbd.log
    fi
fi

echo "TSDB_VM_READY port=$(cat /run/tsdbd.port)"
# Stream tsdbd log to console and stay alive as PID 1 until power cut
tail -f /run/tsdbd.log &
wait "$TSDBD_PID"
echo "[vm-init] tsdbd exited with status $?"
cat /run/tsdbd.log
sleep 30
EOF
chmod +x "$STAGE/init"

mkdir -p "$(dirname "$OUT")"
(cd "$STAGE" && find . | cpio -o -H newc --quiet | gzip -1 > "$OUT")
sz=$(du -h "$OUT" | awk '{print $1}')
echo "build_vm_initramfs: wrote $OUT ($sz, kver=$KVER)"
