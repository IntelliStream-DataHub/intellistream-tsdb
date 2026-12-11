#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
#
# Real QEMU/KVM Virtual Machine Hard Power-Cut Test Suite for tsdb:
#   - Boots real Linux guest kernel(s) under KVM with virtio-blk (write-cache=on) disks formatted
#     as real ext4 / XFS filesystems running tsdbd (io_uring / epoll).
#   - Runs continuous network client writes from the host (recording a host-fsync'd ACK ledger).
#   - Pulls the plug HARD mid-write via SIGKILL on the QEMU process (instant loss of guest kernel
#     RAM, guest page cache, filesystem journal buffer, and tsdbd — no shutdown, no unmount).
#   - Optional --host-dm-log-writes (requires root): backs the VM's virtual disk with a host
#     dm-log-writes target (cache=none) and rolls the virtual disk back to the last FLUSH/FUA
#     barrier (or a volatile-cache reordered/torn subset!) on every power cut, modeling a
#     physical server with a volatile NVMe/SSD write cache losing power!
#   - Modes:
#       single  : 1 KVM VM, N hard power-cut + cold-reboot cycles across ext4 & xfs, uring & epoll
#       cluster : 3 KVM VMs on a private virtual L2 LAN forming a real Raft + 3-replica cluster,
#                 testing rolling leader/node hard power cuts AND simultaneous all-3-VMs blackout!
#       mutant  : 1 KVM VM with libnofsync.so (requires --host-dm-log-writes) proving the harness
#                 catches missing-fsync data loss!
#
# Usage:
#   tests/crash/test_vm_powercut.sh [--dir SCRATCH] [--fs ext4,xfs] [--io uring,epoll]
#                                   [--cycles 5] [--only all|single|cluster|mutant]
#                                   [--host-dm-log-writes] [--kernel /boot/vmlinuz-...]
set -euo pipefail

TOP=$(cd "$(dirname "$0")/../.." && pwd)
BUILD="${BUILD:-$TOP/build}"
SCRATCH_BASE="${TMPDIR:-/var/tmp}"
FS_LIST="ext4,xfs"
IO_LIST="uring,epoll"
CYCLES=4
ONLY="all"
HOST_DM_LW=0
KERNEL="${KERNEL:-}"
INITRAMFS="${INITRAMFS:-}"
VM_RAM_MB=768
VM_DISK_MB=2048
LOG_MB=1024

while [ $# -gt 0 ]; do
    case "$1" in
        --dir) SCRATCH_BASE="$2"; shift 2 ;;
        --fs) FS_LIST="$2"; shift 2 ;;
        --io) IO_LIST="$2"; shift 2 ;;
        --cycles) CYCLES="$2"; shift 2 ;;
        --only) ONLY="$2"; shift 2 ;;
        --host-dm-log-writes) HOST_DM_LW=1; shift ;;
        --kernel) KERNEL="$2"; shift 2 ;;
        --initramfs) INITRAMFS="$2"; shift 2 ;;
        --build) BUILD="$2"; shift 2 ;;
        -h|--help)
            sed -n '2,24p' "$0"
            exit 0
            ;;
        *) echo "test_vm_powercut: unknown option: $1" >&2; exit 2 ;;
    esac
done

# Auto-detect QEMU binary
QEMU="${QEMU:-}"
if [ -z "$QEMU" ]; then
    if command -v qemu-system-x86_64 >/dev/null 2>&1; then
        QEMU=$(command -v qemu-system-x86_64)
    elif [ -x /usr/libexec/qemu-kvm ]; then
        QEMU=/usr/libexec/qemu-kvm
    else
        echo "test_vm_powercut: SKIPPED (neither qemu-system-x86_64 nor /usr/libexec/qemu-kvm found)"
        exit 0
    fi
fi

KVM_FLAGS="-M q35"
if [ -r /dev/kvm ] && [ -w /dev/kvm ]; then
    KVM_FLAGS="-enable-kvm -M q35 -cpu host"
else
    echo "test_vm_powercut: warning: /dev/kvm not accessible; falling back to TCG (slower)" >&2
    KVM_FLAGS="-M q35 -cpu max"
fi

# Auto-detect host kernel
KVER=$(uname -r)
if [ -z "$KERNEL" ]; then
    for cand in "/boot/vmlinuz-$KVER" "/boot/vmlinuz"; do
        if [ -r "$cand" ]; then
            KERNEL="$cand"
            break
        fi
    done
fi
if [ -z "$KERNEL" ] || [ ! -r "$KERNEL" ]; then
    echo "test_vm_powercut: SKIPPED (no readable Linux kernel image found at /boot/vmlinuz-$KVER; pass --kernel or run as root)"
    exit 0
fi

for bin in "$BUILD/tsdbd" "$BUILD/tsdb" "$BUILD/crash-workload" "$BUILD/log-writes-replay" "$BUILD/libnofsync.so"; do
    if [ ! -e "$bin" ]; then
        echo "test_vm_powercut: missing $bin (run 'make crash-tools' first)" >&2
        exit 2
    fi
done

if [ "$HOST_DM_LW" = "1" ] && [ "$(id -u)" -ne 0 ]; then
    echo "test_vm_powercut: --host-dm-log-writes requires root (run with sudo)" >&2
    exit 2
fi

if [ "$HOST_DM_LW" = "1" ]; then
    modprobe dm-log-writes 2>/dev/null || true
fi

WORK=$(mktemp -d "$SCRATCH_BASE/tsdb-vm-powercut.XXXXXX")
if [ -z "$INITRAMFS" ]; then
    INITRAMFS="$WORK/initramfs.cpio.gz"
    bash "$TOP/tests/crash/build_vm_initramfs.sh" --build "$BUILD" --out "$INITRAMFS" --kver "$KVER"
fi

ACTIVE_PIDS=()
ACTIVE_DMS=()
ACTIVE_LOOPS=()

kill_pid_safe() {
    local p=$1 sig=${2:-KILL}
    case "$p" in ''|*[!0-9]*|0|1) return 0 ;; esac
    kill "-$sig" "$p" 2>/dev/null || true
}

cleanup() {
    set +e
    if [ -f "$WORK/pids" ]; then
        while read -r p; do
            kill_pid_safe "$p" KILL
        done < "$WORK/pids"
    fi
    for p in "${ACTIVE_PIDS[@]}"; do
        kill_pid_safe "$p" KILL
        wait "$p" 2>/dev/null || true
    done
    ACTIVE_PIDS=()
    for ((i=${#ACTIVE_DMS[@]}-1; i>=0; i--)); do
        dmsetup remove --retry "${ACTIVE_DMS[$i]}" 2>/dev/null || dmsetup remove -f "${ACTIVE_DMS[$i]}" 2>/dev/null || true
    done
    ACTIVE_DMS=()
    for ((i=${#ACTIVE_LOOPS[@]}-1; i>=0; i--)); do
        losetup -d "${ACTIVE_LOOPS[$i]}" 2>/dev/null || true
    done
    ACTIVE_LOOPS=()
    rm -rf "$WORK"
}
trap cleanup EXIT

record_pid() {
    local p=$1
    ACTIVE_PIDS+=("$p")
    echo "$p" >> "$WORK/pids"
}

detach_dm() {
    local name=$1
    dmsetup remove --retry "$name" 2>/dev/null || dmsetup remove -f "$name" 2>/dev/null || true
    local next=()
    for x in "${ACTIVE_DMS[@]}"; do [ "$x" = "$name" ] || next+=("$x"); done
    ACTIVE_DMS=("${next[@]}")
}

detach_loop() {
    local dev=$1
    losetup -d "$dev" 2>/dev/null || true
    local next=()
    for x in "${ACTIVE_LOOPS[@]}"; do [ "$x" = "$dev" ] || next+=("$x"); done
    ACTIVE_LOOPS=("${next[@]}")
}

pick_free_port() {
    python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'
}

wait_console_marker() {
    local log=$1 marker=$2 qpid=$3 timeout_s=${4:-45}
    local tries=$((timeout_s * 10))
    for _ in $(seq 1 "$tries"); do
        if grep -q "$marker" "$log" 2>/dev/null; then
            return 0
        fi
        if ! kill -0 "$qpid" 2>/dev/null; then
            echo "FAIL: QEMU (pid=$qpid) exited before '$marker'; console log:" >&2
            tail -n 60 "$log" >&2
            return 1
        fi
        sleep 0.1
    done
    echo "FAIL: timed out waiting for '$marker' in $log; last console lines:" >&2
    tail -n 60 "$log" >&2
    return 1
}

start_single_vm() {
    local drive_path=$1 cache_mode=$2 host_port=$3 console_log=$4 cmdline=$5
    rm -f "$console_log"
    # shellcheck disable=SC2086
    "$QEMU" $KVM_FLAGS -m "$VM_RAM_MB" -smp 2 -nographic -no-reboot \
        -kernel "$KERNEL" -initrd "$INITRAMFS" \
        -append "console=ttyS0 panic=-1 net.ifnames=0 biosdevname=0 quiet $cmdline" \
        -drive "file=$drive_path,format=raw,if=none,id=d0,cache=$cache_mode" \
        -device "virtio-blk-pci,drive=d0,write-cache=on" \
        -netdev "user,id=n0,net=198.51.100.0/24,host=198.51.100.2,hostfwd=tcp:127.0.0.1:${host_port}-:7070" \
        -device "virtio-net-pci,netdev=n0" \
        -serial "file:$console_log" -monitor none \
        </dev/null >/dev/null 2>&1 &
    LAST_VM_PID=$!
    record_pid "$LAST_VM_PID"
}

run_single_vm_case() {
    local fs=$1 io=$2 mutant=$3
    local tag="${fs}_${io}_mut${mutant}"
    local cdir="$WORK/single_$tag"
    mkdir -p "$cdir"
    echo "== [KVM single-VM hard power-cut] fs=$fs io=$io cycles=$CYCLES host_dm_lw=$HOST_DM_LW mutant=$mutant =="

    local disk_img="$cdir/disk.img"
    local ledger="$cdir/ledger.txt"
    truncate -s "${VM_DISK_MB}M" "$disk_img"
    local run_token="vm_${$}_${tag}"

    # First boot: format /dev/vda inside guest VM and start tsdbd
    local base_cmd="tsdb_mode=single tsdb_fs=$fs tsdb_io=$io tsdb_port=7070 tsdb_nofsync=$mutant"

    local qpid
    local use_cycles="$CYCLES"
    [ "$mutant" = "1" ] && use_cycles=1

    for cycle in $(seq 1 "$use_cycles"); do
        local fmt=0
        [ "$cycle" = "1" ] && fmt=1
        local host_port
        host_port=$(pick_free_port)

        local drive_path="$disk_img"
        local cache_mode="writeback"
        local dm_name="" loop_data="" loop_log="" log_img=""

        if [ "$HOST_DM_LW" = "1" ]; then
            # Wrap disk_img in a fresh host dm-log-writes target for this boot cycle!
            # We snapshot disk_img -> base_img BEFORE boot so replay starts from the exact
            # pre-cycle durable state, then QEMU writes via cache=none (O_DIRECT + FUA/FLUSH)
            # straight into dm-log-writes!
            local base_img="$cdir/base_c${cycle}.img"
            cp --sparse=always "$disk_img" "$base_img"
            log_img="$cdir/log_c${cycle}.img"
            truncate -s "${LOG_MB}M" "$log_img"

            loop_data=$(losetup --find --show "$disk_img")
            ACTIVE_LOOPS+=("$loop_data")
            loop_log=$(losetup --find --show "$log_img")
            ACTIVE_LOOPS+=("$loop_log")
            local sectors=$((VM_DISK_MB * 1024 * 2))
            dm_name="tsdb_vmlw_${$}_${tag}_c${cycle}"
            dmsetup create "$dm_name" --table "0 $sectors log-writes $loop_data $loop_log"
            ACTIVE_DMS+=("$dm_name")
            drive_path="/dev/mapper/$dm_name"
            cache_mode="none"
        fi

        local clog="$cdir/console_c${cycle}.log"
        start_single_vm "$drive_path" "$cache_mode" "$host_port" "$clog" "$base_cmd tsdb_format=$fmt"
        qpid=$LAST_VM_PID
        wait_console_marker "$clog" "TSDB_VM_READY" "$qpid" 45

        if [ "$cycle" -eq 1 ]; then
            "$BUILD/crash-workload" --mode init-token --nodes "127.0.0.1:$host_port" --run-token "$run_token"
        else
            # Verify BEFORE starting new writes (checks survival of previous hard power cut!)
            "$BUILD/crash-workload" --mode verify-net --nodes "127.0.0.1:$host_port" \
                --run-token "$run_token" --ledger "$ledger" --wait-ms 20000
        fi

        # Run live continuous host writes against the VM (token-checked on every reconnect)
        local prev_acks
        prev_acks=$(grep -c '^ACK ' "$ledger" 2>/dev/null || true)
        local target_acks=$((prev_acks + 6))

        "$BUILD/crash-workload" --mode continuous --nodes "127.0.0.1:$host_port" \
            --run-token "$run_token" --ledger "$ledger" --timeout-ms 2500 >"$cdir/wl_c${cycle}.log" 2>&1 &
        local wpid=$!
        record_pid "$wpid"

        local cur_acks=0
        for _ in $(seq 1 200); do
            cur_acks=$(grep -c '^ACK ' "$ledger" 2>/dev/null || true)
            [ "$cur_acks" -ge "$target_acks" ] && break
            sleep 0.1
        done
        if [ "$cur_acks" -lt "$target_acks" ]; then
            echo "FAIL: VM workload stalled (acks=$cur_acks < $target_acks); VM console:" >&2
            tail -n 40 "$clog" >&2
            return 1
        fi

        # HARD POWER CUT: SIGKILL QEMU mid-write while client is actively pounding it!
        echo "   cycle $cycle/$use_cycles: ACKs=$cur_acks -> HARD POWER CUT (kill -9 qemu pid=$qpid)"
        kill_pid_safe "$qpid" KILL
        wait "$qpid" 2>/dev/null || true
        kill_pid_safe "$wpid" TERM
        wait "$wpid" 2>/dev/null || true

        if [ "$HOST_DM_LW" = "1" ]; then
            # Emit a 'powercut' mark BEFORE detaching dm-log-writes so the kernel flushes the
            # dm-log-writes superblock (magic + nr_entries) even if no FUA occurred!
            dmsetup message "$dm_name" 0 mark powercut
            detach_dm "$dm_name"
            detach_loop "$loop_data"
            detach_loop "$loop_log"

            local insp
            insp=$("$BUILD/log-writes-replay" --inspect "$log_img" --stop-at-mark powercut 2>&1) || {
                echo "FAIL: host dm-log-writes --inspect failed: $insp" >&2
                return 1
            }
            if echo "$insp" | grep -q "truncated log"; then
                echo "FAIL: host dm-log-writes log truncated (increase LOG_MB)" >&2
                return 1
            fi

            local bfile="$cdir/barriers_c${cycle}.tsv"
            "$BUILD/log-writes-replay" --list-barriers "$log_img" --stop-at-mark powercut > "$bfile"
            local last_b
            last_b=$(awk -F'\t' '$2 != "MARK" { last = $3 } END { if (last != "") print last }' "$bfile")
            cp --sparse=always "$base_img" "$disk_img"
            if [ -n "$last_b" ]; then
                if [ $((cycle % 2)) -eq 0 ] && [ "$mutant" = "0" ]; then
                    "$BUILD/log-writes-replay" --replay "$log_img" "$disk_img" \
                        --stop-at-mark powercut --after-flush "$last_b" \
                        --reorder-seed "$((4242 + cycle))" --keep-pct 50 --tear
                else
                    "$BUILD/log-writes-replay" --replay "$log_img" "$disk_img" \
                        --stop-at-mark powercut --after-flush "$last_b"
                fi
                echo "   host dm-log-writes rolled VM disk back to FLUSH/FUA barrier #$last_b"
            else
                # Zero FLUSH/FUA barriers occurred during this cycle: nothing is durable, so
                # disk_img stays rolled all the way back to pre-cycle base_img!
                echo "   host dm-log-writes: 0 FLUSH/FUA barriers -> rolled VM disk back to pre-cycle base image"
            fi
            rm -f "$base_img" "$log_img"
        fi
    done

    # Final cold reboot and verification after the last hard power cut!
    local final_port
    final_port=$(pick_free_port)
    local flog="$cdir/console_final.log"
    start_single_vm "$disk_img" "writeback" "$final_port" "$flog" "$base_cmd tsdb_format=0"
    qpid=$LAST_VM_PID

    if [ "$mutant" = "1" ]; then
        if ! wait_console_marker "$flog" "TSDB_VM_READY" "$qpid" 45 2>/dev/null; then
            kill_pid_safe "$qpid" KILL
            wait "$qpid" 2>/dev/null || true
            if grep -Eqi 'corrupt|damage|mount .* failed' "$flog"; then
                echo "   mutant PASS: reboot after libnofsync rollback rejected damaged storage"
                return 0
            fi
            echo "FAIL: VM mutant failed to boot for unexpected reason:" >&2
            tail -n 40 "$flog" >&2
            return 1
        fi
        local mut_out="$cdir/mut_verify.log"
        local mrc=0
        "$BUILD/crash-workload" --mode verify-net --nodes "127.0.0.1:$final_port" \
            --run-token "$run_token" --ledger "$ledger" --wait-ms 15000 >"$mut_out" 2>&1 || mrc=$?
        kill_pid_safe "$qpid" KILL
        wait "$qpid" 2>/dev/null || true
        if [ "$mrc" -eq 0 ]; then
            echo "FAIL: VM libnofsync mutant SURVIVED hard power cut + host dm-log-writes rollback!" >&2
            return 1
        fi
        if ! grep -Eq 'VERIFY FAIL: (LOST ACKNOWLEDGED|series .* missing|server token .* check failed|CORRUPT)' "$mut_out"; then
            echo "FAIL: VM mutant failed for unexpected reason (not data loss/corruption):" >&2
            cat "$mut_out" >&2
            return 1
        fi
        echo "   mutant PASS: VM hard power-cut + dm-log-writes rollback caught missing-fsync data loss: $(head -n 1 "$mut_out")"
    else
        wait_console_marker "$flog" "TSDB_VM_READY" "$qpid" 45
        "$BUILD/crash-workload" --mode verify-net --nodes "127.0.0.1:$final_port" \
            --run-token "$run_token" --ledger "$ledger" --wait-ms 20000
        kill_pid_safe "$qpid" KILL
        wait "$qpid" 2>/dev/null || true
        echo "   PASS (single-VM $fs/$io, $use_cycles hard power cuts verified clean!)"
    fi
}

start_cluster_vm() {
    local idx=$1 disk_img=$2 fs=$3 io=$4 cport=$5 pport=$6 mcast_port=$7 secret_b64=$8 fmt=$9 bootstrap=${10} console_log=${11}
    rm -f "$console_log"
    local ip="192.0.2.${idx}"
    local peers="192.0.2.1:7071,192.0.2.2:7071,192.0.2.3:7071"
    local mac
    printf -v mac "52:54:00:12:34:%02x" "$idx"
    local cmd="tsdb_mode=cluster tsdb_fs=$fs tsdb_io=$io tsdb_node=$idx tsdb_port=$cport tsdb_peer_port=7071 tsdb_cluster_ip=$ip tsdb_format=$fmt tsdb_bootstrap=$bootstrap tsdb_peers=$peers tsdb_secret_b64=$secret_b64"
    # shellcheck disable=SC2086
    "$QEMU" $KVM_FLAGS -m "$VM_RAM_MB" -smp 2 -nographic -no-reboot \
        -kernel "$KERNEL" -initrd "$INITRAMFS" \
        -append "console=ttyS0 panic=-1 net.ifnames=0 biosdevname=0 quiet $cmd" \
        -drive "file=$disk_img,format=raw,if=none,id=d0,cache=writeback" \
        -device "virtio-blk-pci,drive=d0,write-cache=on" \
        -netdev "user,id=n0,net=198.51.100.0/24,host=198.51.100.2,hostfwd=tcp:127.0.0.1:${cport}-:${cport},hostfwd=tcp:127.0.0.1:${pport}-:7071" \
        -device "virtio-net-pci,netdev=n0" \
        -netdev "socket,id=lan,mcast=230.0.0.1:${mcast_port},localaddr=127.0.0.1" \
        -device "virtio-net-pci,netdev=lan,mac=$mac" \
        -serial "file:$console_log" -monitor none \
        </dev/null >/dev/null 2>&1 &
    LAST_VM_PID=$!
    record_pid "$LAST_VM_PID"
}

run_cluster_vm_case() {
    local fs=$1 io=$2
    local cdir="$WORK/cluster_${fs}_${io}"
    mkdir -p "$cdir"
    echo "== [KVM 3-VM Cluster hard power-cut] fs=$fs io=$io =="

    local secret="$cdir/cluster.secret"
    "$BUILD/tsdb" cluster secret "$secret" >/dev/null
    local secret_b64
    secret_b64=$(base64 -w0 "$secret")

    local mcast_port
    mcast_port=$(pick_free_port)
    local cports=() pports=() disks=() qpids=()
    for i in 1 2 3; do
        cports+=("$(pick_free_port)")
        pports+=("$(pick_free_port)")
        local d="$cdir/vm${i}.img"
        truncate -s "${VM_DISK_MB}M" "$d"
        disks+=("$d")
    done

    local nodes_csv="127.0.0.1:${cports[0]},127.0.0.1:${cports[1]},127.0.0.1:${cports[2]}"
    local ledger="$cdir/ledger.txt"

    # Boot all 3 VMs (VM1 runs tsdb cluster create --volume v1 replicas3 once peers listen)
    for i in 1 2 3; do
        local bs=0
        [ "$i" = "1" ] && bs=1
        start_cluster_vm "$i" "${disks[$((i-1))]}" "$fs" "$io" \
            "${cports[$((i-1))]}" "${pports[$((i-1))]}" "$mcast_port" \
            "$secret_b64" 1 "$bs" "$cdir/vm${i}_boot1.log"
        qpids+=("$LAST_VM_PID")
    done

    for i in 1 2 3; do
        wait_console_marker "$cdir/vm${i}_boot1.log" "TSDB_VM_READY" "${qpids[$((i-1))]}" 60
    done
    wait_console_marker "$cdir/vm1_boot1.log" "CLUSTER_BOOTSTRAPPED" "${qpids[0]}" 60
    echo "   3-VM cluster bootstrapped (client ports=${cports[*]}, mcast=$mcast_port)"

    wait_cluster_quorum() {
        local want_voters=$1 want_isr=$2
        for _ in $(seq 1 120); do
            for pp in "${pports[@]}"; do
                local st
                st=$("$BUILD/tsdb" cluster status "127.0.0.1:$pp" --secret-file "$secret" 2>/dev/null || true)
                if echo "$st" | grep -q "voters_up ${want_voters}/${want_voters}" && \
                   echo "$st" | grep -q "isr ${want_isr} "; then
                    return 0
                fi
            done
            sleep 0.5
        done
        return 1
    }

    # Wait until all 3 VMs are promoted to Raft voters (voters_up 3/3) and in v1's ISR (1,2,3)
    # before starting rolling hard power cuts!
    wait_cluster_quorum 3 "1,2,3" || {
        echo "FAIL: 3-VM cluster did not reach 3/3 voters and full ISR 1,2,3" >&2
        "$BUILD/tsdb" cluster status "127.0.0.1:${pports[0]}" --secret-file "$secret" >&2 || true
        return 1
    }
    echo "   3-VM cluster healthy: 3/3 Raft voters, v1 ISR=1,2,3"

    local run_token="cvm_${$}_${fs}_${io}"
    "$BUILD/crash-workload" --mode init-token --nodes "$nodes_csv" --volume v1 --run-token "$run_token"

    # Start continuous writes against cluster volume v1 (token-checked on every reconnect)
    "$BUILD/crash-workload" --mode continuous --nodes "$nodes_csv" --volume v1 \
        --run-token "$run_token" --ledger "$ledger" --timeout-ms 3000 >"$cdir/wl.log" 2>&1 &
    local wpid=$!
    record_pid "$wpid"

    wait_acks_advance() {
        local want=$1
        for _ in $(seq 1 250); do
            local got
            got=$(grep -c '^ACK ' "$ledger" 2>/dev/null || true)
            [ "$got" -ge "$want" ] && return 0
            sleep 0.1
        done
        return 1
    }

    wait_acks_advance 5 || { echo "FAIL: cluster initial writes stalled" >&2; cat "$cdir/wl.log" >&2; return 1; }

    # Phase 1: Rolling single-VM hard power cuts (VM 1, then VM 2) while writes continue!
    for victim in 1 2; do
        local cur
        cur=$(grep -c '^ACK ' "$ledger" 2>/dev/null || true)
        echo "   phase 1 (rolling cut): ACKs=$cur -> HARD POWER CUT vm$victim (kill -9 pid=${qpids[$((victim-1))]})"
        kill_pid_safe "${qpids[$((victim-1))]}" KILL
        wait "${qpids[$((victim-1))]}" 2>/dev/null || true

        # Surviving 2 VMs must maintain quorum and accept new writes!
        wait_acks_advance $((cur + 4)) || {
            echo "FAIL: cluster did not continue writing after vm$victim hard power cut" >&2
            echo "--- wl.log ---" >&2
            tail -n 30 "$cdir/wl.log" >&2 || true
            echo "--- cluster status via vm2/vm3 ---" >&2
            "$BUILD/tsdb" cluster status "127.0.0.1:${pports[1]}" --secret-file "$secret" >&2 || true
            "$BUILD/tsdb" cluster status "127.0.0.1:${pports[2]}" --secret-file "$secret" >&2 || true
            echo "--- vm2 console tail ---" >&2
            tail -n 30 "$cdir/vm2_boot1.log" >&2 || true
            echo "--- vm3 console tail ---" >&2
            tail -n 30 "$cdir/vm3_boot1.log" >&2 || true
            return 1
        }
        local post
        post=$(grep -c '^ACK ' "$ledger" 2>/dev/null || true)
        echo "   surviving 2 VMs kept writing (ACKs=$cur -> $post); cold-rebooting vm$victim..."

        start_cluster_vm "$victim" "${disks[$((victim-1))]}" "$fs" "$io" \
            "${cports[$((victim-1))]}" "${pports[$((victim-1))]}" "$mcast_port" \
            "$secret_b64" 0 0 "$cdir/vm${victim}_rejoin.log"
        qpids[$((victim-1))]=$LAST_VM_PID
        wait_console_marker "$cdir/vm${victim}_rejoin.log" "TSDB_VM_READY" "${qpids[$((victim-1))]}" 60
        wait_cluster_quorum 3 "1,2,3" || {
            echo "FAIL: vm$victim did not rejoin 3/3 quorum and ISR 1,2,3 after cold reboot" >&2
            "$BUILD/tsdb" cluster status "127.0.0.1:${pports[0]}" --secret-file "$secret" >&2 || true
            return 1
        }
        echo "   vm$victim rejoined cleanly (3/3 voters, ISR=1,2,3)"
    done

    # Phase 2: Simultaneous ALL-3-VMs datacenter blackout mid-write!
    local pre_blackout
    pre_blackout=$(grep -c '^ACK ' "$ledger" 2>/dev/null || true)
    echo "   phase 2 (ALL-3-VMs BLACKOUT): ACKs=$pre_blackout -> kill -9 ALL 3 VMs simultaneously!"
    for i in 0 1 2; do
        kill_pid_safe "${qpids[$i]}" KILL
    done
    for i in 0 1 2; do
        wait "${qpids[$i]}" 2>/dev/null || true
    done
    kill_pid_safe "$wpid" TERM
    wait "$wpid" 2>/dev/null || true

    # Cold-boot all 3 VMs back from their ext4/XFS virtual disks
    echo "   cold-booting all 3 VMs after datacenter blackout..."
    for i in 1 2 3; do
        start_cluster_vm "$i" "${disks[$((i-1))]}" "$fs" "$io" \
            "${cports[$((i-1))]}" "${pports[$((i-1))]}" "$mcast_port" \
            "$secret_b64" 0 0 "$cdir/vm${i}_blackout_recover.log"
        qpids[$((i-1))]=$LAST_VM_PID
    done
    for i in 1 2 3; do
        wait_console_marker "$cdir/vm${i}_blackout_recover.log" "TSDB_VM_READY" "${qpids[$((i-1))]}" 60
    done

    # Wait for Raft quorum to re-elect a leader and open volume v1 across all 3 VMs before verifying!
    wait_cluster_quorum 3 "1,2,3" || {
        echo "FAIL: 3-VM cluster did not recover 3/3 quorum and ISR 1,2,3 after full blackout" >&2
        for pp in "${pports[@]}"; do
            "$BUILD/tsdb" cluster status "127.0.0.1:$pp" --secret-file "$secret" >&2 || true
        done
        return 1
    }
    echo "   all 3 VMs recovered after datacenter blackout (3/3 voters, ISR=1,2,3)"

    # Verify cluster quorum and 100% of acknowledged writes across the cluster!
    "$BUILD/crash-workload" --mode verify-net --nodes "$nodes_csv" --volume v1 \
        --run-token "$run_token" --ledger "$ledger" --wait-ms 45000

    echo "   cluster status after blackout recovery:"
    "$BUILD/tsdb" cluster status "127.0.0.1:${pports[0]}" --secret-file "$secret" 2>&1 | head -n 25 | sed 's/^/     /' || true

    for i in 0 1 2; do
        kill_pid_safe "${qpids[$i]}" KILL
        wait "${qpids[$i]}" 2>/dev/null || true
    done
    echo "   PASS (3-VM cluster $fs/$io rolling + full blackout recovery verified clean!)"
}

IFS=',' read -ra FSS <<< "$FS_LIST"
IFS=',' read -ra IOS <<< "$IO_LIST"

if [ "$ONLY" = "all" ] || [ "$ONLY" = "single" ]; then
    for fs in "${FSS[@]}"; do
        for io in "${IOS[@]}"; do
            run_single_vm_case "$fs" "$io" 0
        done
    done
fi

if [ "$ONLY" = "all" ] || [ "$ONLY" = "mutant" ]; then
    if [ "$HOST_DM_LW" = "1" ]; then
        run_single_vm_case "${FSS[0]}" "${IOS[0]}" 1
    elif [ "$ONLY" = "mutant" ]; then
        echo "test_vm_powercut: --only mutant requires --host-dm-log-writes (and root)" >&2
        exit 2
    else
        echo "== [KVM VM mutant] skipped (pass --host-dm-log-writes as root to run volatile-cache mutant check) =="
    fi
fi

if [ "$ONLY" = "all" ] || [ "$ONLY" = "cluster" ]; then
    run_cluster_vm_case "${FSS[0]}" "${IOS[0]}"
fi

echo "test_vm_powercut: ALL PASSED"
