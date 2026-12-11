#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
#
# Kernel block-layer crash testing for tsdb using Linux device-mapper:
#   1. dm-log-writes: records every block write, FLUSH, FUA, DISCARD, and ACK mark on real
#      ext4 and XFS filesystems while tsdbd runs (io_uring and epoll), then replays every
#      selected FLUSH/FUA barrier (both strict drop and volatile write-cache subset reordering
#      + 512 B sector tearing), runs real Linux kernel journal recovery + fsck/xfs_repair, and
#      verifies zero lost acknowledged writes, atomic batches, and QUERY_LATEST.
#   2. dm-log-writes mutant self-test: runs tsdbd under build/libnofsync.so (no-op fsync/fdatasync)
#      and asserts the replay checker catches the resulting data loss.
#   3. dm-flakey: injects live kernel block-layer EIO (error_writes) and dropped writeback
#      (drop_writes) under active tsdbd traffic on ext4 and XFS, then heals and verifies zero
#      lost acknowledged writes.
#
# Requires root (or passwordless sudo), dmsetup, losetup, mkfs.ext4, mkfs.xfs, and kernel
# modules dm_log_writes and dm_flakey.
#
# Usage:
#   sudo tests/crash/test_dm_block.sh [--dir SCRATCH] [--fs ext4,xfs] [--io uring,epoll]
#                                     [--steps 10] [--max-barriers 16] [--only all|log-writes|mutant|flakey]
set -euo pipefail

TOP=$(cd "$(dirname "$0")/../.." && pwd)
BUILD="${BUILD:-$TOP/build}"
SCRATCH_BASE="${TMPDIR:-/var/tmp}"
FS_LIST="ext4,xfs"
IO_LIST="uring,epoll"
STEPS=10
MAX_BARRIERS=16
ONLY="all"
DATA_MB=512
LOG_MB=1024

while [ $# -gt 0 ]; do
    case "$1" in
        --dir) SCRATCH_BASE="$2"; shift 2 ;;
        --fs) FS_LIST="$2"; shift 2 ;;
        --io) IO_LIST="$2"; shift 2 ;;
        --steps) STEPS="$2"; shift 2 ;;
        --max-barriers) MAX_BARRIERS="$2"; shift 2 ;;
        --only) ONLY="$2"; shift 2 ;;
        --build) BUILD="$2"; shift 2 ;;
        -h|--help)
            sed -n '2,22p' "$0"
            exit 0
            ;;
        *) echo "test_dm_block: unknown option: $1" >&2; exit 2 ;;
    esac
done

if [ "$(id -u)" -ne 0 ]; then
    echo "test_dm_block: SKIPPED (requires root for dmsetup/losetup/mount; run with sudo)"
    exit 0
fi

for cmd in dmsetup losetup mkfs.ext4 mkfs.xfs fsck.ext4 xfs_repair mount umount; do
    if ! command -v "$cmd" >/dev/null 2>&1; then
        echo "test_dm_block: missing required command: $cmd" >&2
        exit 2
    fi
done

for bin in "$BUILD/tsdbd" "$BUILD/log-writes-replay" "$BUILD/crash-workload" "$BUILD/libnofsync.so"; do
    if [ ! -e "$bin" ]; then
        echo "test_dm_block: missing build artifact: $bin (run 'make crash-tools' first)" >&2
        exit 2
    fi
done

modprobe dm-log-writes 2>/dev/null || true
modprobe dm-flakey 2>/dev/null || true

WORK=$(mktemp -d "$SCRATCH_BASE/tsdb-dm-block.XXXXXX")
ACTIVE_PIDS=()
ACTIVE_MOUNTS=()
ACTIVE_DMS=()
ACTIVE_LOOPS=()

kill_pid_safe() {
    local p=$1 sig=${2:-KILL}
    case "$p" in ''|*[!0-9]*|0|1) return 0 ;; esac
    kill "-$sig" "$p" 2>/dev/null || true
}

cleanup() {
    set +e
    for p in "${ACTIVE_PIDS[@]}"; do
        kill_pid_safe "$p" KILL
        wait "$p" 2>/dev/null || true
    done
    ACTIVE_PIDS=()
    for ((i=${#ACTIVE_MOUNTS[@]}-1; i>=0; i--)); do
        umount -f "${ACTIVE_MOUNTS[$i]}" 2>/dev/null || umount -l "${ACTIVE_MOUNTS[$i]}" 2>/dev/null || true
    done
    ACTIVE_MOUNTS=()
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

detach_resource_dm() {
    local name=$1
    dmsetup remove --retry "$name" 2>/dev/null || dmsetup remove -f "$name" 2>/dev/null || true
    local next=()
    for x in "${ACTIVE_DMS[@]}"; do [ "$x" = "$name" ] || next+=("$x"); done
    ACTIVE_DMS=("${next[@]}")
}

detach_resource_loop() {
    local dev=$1
    losetup -d "$dev" 2>/dev/null || true
    local next=()
    for x in "${ACTIVE_LOOPS[@]}"; do [ "$x" = "$dev" ] || next+=("$x"); done
    ACTIVE_LOOPS=("${next[@]}")
}

unmount_resource() {
    local m=$1
    umount "$m" 2>/dev/null || umount -f "$m" 2>/dev/null || true
    local next=()
    for x in "${ACTIVE_MOUNTS[@]}"; do [ "$x" = "$m" ] || next+=("$x"); done
    ACTIVE_MOUNTS=("${next[@]}")
}

mkfs_dev() {
    local fs=$1 dev=$2
    case "$fs" in
        ext4) mkfs.ext4 -F -q "$dev" ;;
        xfs)  mkfs.xfs -f -q "$dev" ;;
        *)    echo "unsupported fs: $fs" >&2; return 2 ;;
    esac
}

fsck_dev() {
    local fs=$1 dev=$2
    case "$fs" in
        ext4) fsck.ext4 -fn "$dev" >/dev/null ;;
        xfs)  xfs_repair -n "$dev" >/dev/null 2>&1 ;;
    esac
}

mount_fs() {
    local fs=$1 dev=$2 mnt=$3 extra_opts=${4:-}
    mkdir -p "$mnt"
    if [ "$fs" = "xfs" ]; then
        local opts="nouuid"
        [ -n "$extra_opts" ] && opts="$opts,$extra_opts"
        mount -t xfs -o "$opts" "$dev" "$mnt"
    else
        if [ -n "$extra_opts" ]; then
            mount -t ext4 -o "$extra_opts" "$dev" "$mnt"
        else
            mount -t ext4 "$dev" "$mnt"
        fi
    fi
    ACTIVE_MOUNTS+=("$mnt")
}

wait_for_port_file() {
    local pf=$1 want_pid=$2
    for _ in $(seq 1 100); do
        if [ -s "$pf" ]; then
            local p fpid
            read -r p fpid < "$pf" || true
            if [ -n "$p" ] && [ "$fpid" = "$want_pid" ]; then
                echo "$p"
                return 0
            fi
        fi
        sleep 0.1
    done
    return 1
}

run_log_writes_case() {
    local fs=$1 io=$2 mutant=$3
    local tag="${fs}_${io}_mut${mutant}"
    local cdir="$WORK/lw_$tag"
    mkdir -p "$cdir/mnt" "$cdir/replay_mnt"
    echo "== [dm-log-writes] fs=$fs io=$io mutant=$mutant steps=$STEPS =="

    local data_img="$cdir/data.img"
    local log_img="$cdir/log.img"
    local ledger="$cdir/ledger.txt"
    local portfile="$cdir/port"
    local srvlog="$cdir/tsdbd.log"

    truncate -s "${DATA_MB}M" "$data_img"
    truncate -s "${LOG_MB}M" "$log_img"

    local loop_data loop_log
    loop_data=$(losetup --find --show "$data_img")
    ACTIVE_LOOPS+=("$loop_data")
    loop_log=$(losetup --find --show "$log_img")
    ACTIVE_LOOPS+=("$loop_log")

    local sectors=$((DATA_MB * 1024 * 2))
    local dm_name="tsdb_lw_${$}_${tag}"
    dmsetup create "$dm_name" --table "0 $sectors log-writes $loop_data $loop_log"
    ACTIVE_DMS+=("$dm_name")
    local dm_dev="/dev/mapper/$dm_name"

    mkfs_dev "$fs" "$dm_dev"
    dmsetup message "$dm_name" 0 mark mkfs

    local mnt_opts=""
    if [ "$mutant" = "1" ] && [ "$fs" = "ext4" ]; then
        # Prevent ext4's 5 s background journal auto-commit from masking libnofsync.so on slow hosts
        mnt_opts="commit=600"
    fi
    mount_fs "$fs" "$dm_dev" "$cdir/mnt" "$mnt_opts"
    mkdir -p "$cdir/mnt/db"

    local preload=""
    if [ "$mutant" = "1" ]; then
        preload="$BUILD/libnofsync.so"
    fi

    if [ -n "$preload" ]; then
        LD_PRELOAD="$preload" "$BUILD/tsdbd" \
            --dir "$cdir/mnt/db" --port 0 --port-file "$portfile" \
            --exit-with-parent="$$" \
            --io "$io" --no-auth --wal-max-batch-rows 512 --partition-ms 60000 \
            --verify-checksums >"$srvlog" 2>&1 &
    else
        "$BUILD/tsdbd" \
            --dir "$cdir/mnt/db" --port 0 --port-file "$portfile" \
            --exit-with-parent="$$" \
            --io "$io" --no-auth --wal-max-batch-rows 512 --partition-ms 60000 \
            --verify-checksums >"$srvlog" 2>&1 &
    fi
    local spid=$!
    ACTIVE_PIDS+=("$spid")

    local port
    port=$(wait_for_port_file "$portfile" "$spid") || {
        echo "FAIL: tsdbd (pid=$spid) failed to start (log follows):" >&2
        cat "$srvlog" >&2
        return 1
    }

    local run_token="dm_${$}_${tag}"
    "$BUILD/crash-workload" --mode init-token --nodes "127.0.0.1:$port" --run-token "$run_token"

    # Mark database initialization boundary in the kernel write log
    dmsetup message "$dm_name" 0 mark tsdb_init

    "$BUILD/crash-workload" \
        --mode step --nodes "127.0.0.1:$port" --run-token "$run_token" --ledger "$ledger" \
        --steps "$STEPS" --dm-mark "$dm_name"

    # Abrupt power-cut point: SIGKILL tsdbd and record 'powercut' mark BEFORE umount flushes
    # kernel page cache, so anything written by umount is strictly excluded from replay!
    kill_pid_safe "$spid" KILL
    wait "$spid" 2>/dev/null || true
    dmsetup message "$dm_name" 0 mark powercut

    unmount_resource "$cdir/mnt"
    detach_resource_dm "$dm_name"
    detach_resource_loop "$loop_data"
    detach_resource_loop "$loop_log"

    echo "   log summary (strictly before powercut):"
    local insp
    insp=$("$BUILD/log-writes-replay" --inspect "$log_img" --stop-at-mark powercut 2>&1) || {
        echo "FAIL: log-writes-replay --inspect failed: $insp" >&2
        return 1
    }
    echo "$insp" | sed 's/^/     /'
    if echo "$insp" | grep -q "truncated log"; then
        echo "FAIL: dm-log-writes log truncated (log device too small)" >&2
        return 1
    fi

    # Collect barrier indices strictly after tsdb_init and before powercut
    local barriers_file="$cdir/barriers.tsv"
    "$BUILD/log-writes-replay" --list-barriers "$log_img" --stop-at-mark powercut > "$barriers_file"

    # Pick barriers: every first barrier after each ack_<k>, plus evenly sampled intermediates,
    # plus the final barrier before powercut.
    local selected
    selected=$(awk -F'\t' -v maxb="$MAX_BARRIERS" '
        $2 == "MARK" && $4 == "tsdb_init" { seen_init = 1; next }
        !seen_init { next }
        $2 != "MARK" {
            b[++nb] = $3
            m[nb] = $4
            if ($4 ~ /^ack_/ && !seen_ack[$4]) {
                seen_ack[$4] = 1
                pick[$3] = $4
                npick++
            }
        }
        END {
            if (nb == 0) exit 0
            # Always include the final barrier before powercut
            if (!(b[nb] in pick)) { pick[b[nb]] = m[nb]; npick++ }
            # Fill up to maxb with evenly spaced barriers
            if (npick < maxb && nb > 0) {
                step = int(nb / maxb)
                if (step < 1) step = 1
                for (i = 1; i <= nb && npick < maxb; i += step) {
                    if (!(b[i] in pick)) { pick[b[i]] = m[i]; npick++ }
                }
            }
            for (k in pick) print k "\t" pick[k]
        }
    ' "$barriers_file" | sort -n -k1,1)

    if [ "$mutant" = "1" ]; then
        # Honest mutant check: replay ONLY to the LAST FLUSH/FUA barrier strictly before 'powercut'
        # (or to 'tsdb_init' if libnofsync suppressed all barriers). In an honest run, ALL steps
        # 1..STEPS are durable before powercut; under libnofsync.so, unsynced steps must be lost!
        local last_b
        last_b=$(awk -F'\t' '
            $2 == "MARK" && $4 == "tsdb_init" { seen = 1; next }
            seen && $2 != "MARK" { last = $3 }
            END { if (last != "") print last }
        ' "$barriers_file")
        local rimg="$cdir/replay_mut.img"
        truncate -s "${DATA_MB}M" "$rimg"
        if [ -n "$last_b" ]; then
            "$BUILD/log-writes-replay" --replay "$log_img" "$rimg" \
                --stop-at-mark powercut --after-flush "$last_b"
        else
            "$BUILD/log-writes-replay" --replay "$log_img" "$rimg" \
                --stop-at-mark powercut --to-mark tsdb_init
        fi
        local lrep
        lrep=$(losetup --find --show "$rimg")
        ACTIVE_LOOPS+=("$lrep")
        mount_fs "$fs" "$lrep" "$cdir/replay_mnt"
        local mut_out="$cdir/mut_verify.log"
        local mrc=0
        "$BUILD/crash-workload" --mode verify-dir --dir "$cdir/replay_mnt/db" \
            --ledger "$ledger" --at-step "$STEPS" >"$mut_out" 2>&1 || mrc=$?
        unmount_resource "$cdir/replay_mnt"
        detach_resource_loop "$lrep"
        rm -f "$rimg"
        if [ "$mrc" -eq 0 ]; then
            echo "FAIL: libnofsync.so mutant SURVIVED at final pre-powercut barrier (last_b=${last_b:-none})!" >&2
            return 1
        fi
        if ! grep -Eq 'VERIFY FAIL: (LOST ACKNOWLEDGED|series .* missing|tsdb_open.*failed|CORRUPT)' "$mut_out"; then
            echo "FAIL: libnofsync.so mutant failed for unexpected reason (not data loss/corruption):" >&2
            cat "$mut_out" >&2
            return 1
        fi
        echo "   mutant PASS: dm-log-writes caught missing-fsync data loss at final pre-powercut barrier (last_b=${last_b:-none}): $(head -n 1 "$mut_out")"
        return 0
    fi

    if [ -z "$selected" ]; then
        echo "FAIL: no FLUSH/FUA barriers found after tsdb_init for $tag" >&2
        return 1
    fi

    local checked=0
    while IFS=$'\t' read -r bidx bmark; do
        [ -n "$bidx" ] || continue
        local req_step=0
        case "$bmark" in
            ack_*) req_step="${bmark#ack_}" ;;
            *) req_step=0 ;;
        esac

        # Mode A: strict power cut right at barrier bidx; Mode B: volatile write-cache reorder + tear
        for sub in strict reorder; do
            local rimg="$cdir/replay.img"
            rm -f "$rimg"
            truncate -s "${DATA_MB}M" "$rimg"
            if [ "$sub" = "strict" ]; then
                "$BUILD/log-writes-replay" --replay "$log_img" "$rimg" \
                    --stop-at-mark powercut --after-flush "$bidx"
            else
                "$BUILD/log-writes-replay" --replay "$log_img" "$rimg" \
                    --stop-at-mark powercut --after-flush "$bidx" \
                    --reorder-seed "$((1000 + bidx))" --keep-pct 50 --tear 2>/dev/null
            fi

            local lrep
            lrep=$(losetup --find --show "$rimg")
            ACTIVE_LOOPS+=("$lrep")

            # Mount read-write so Linux kernel replays the ext4/XFS journal, then unmount + fsck!
            mount_fs "$fs" "$lrep" "$cdir/replay_mnt"
            unmount_resource "$cdir/replay_mnt"
            fsck_dev "$fs" "$lrep" || {
                detach_resource_loop "$lrep"
                echo "FAIL: $fs fsck failed at barrier=$bidx ($sub)" >&2
                return 1
            }

            mount_fs "$fs" "$lrep" "$cdir/replay_mnt"
            local vrc=0
            "$BUILD/crash-workload" --mode verify-dir --dir "$cdir/replay_mnt/db" \
                --ledger "$ledger" --at-step "$req_step" >/dev/null || vrc=$?
            if [ "$vrc" -ne 0 ]; then
                echo "FAIL: durability violation on $fs/$io at barrier=$bidx ($sub, req_step=$req_step)" >&2
                "$BUILD/crash-workload" --mode verify-dir --dir "$cdir/replay_mnt/db" \
                    --ledger "$ledger" --at-step "$req_step" || true
                unmount_resource "$cdir/replay_mnt"
                detach_resource_loop "$lrep"
                return 1
            fi
            unmount_resource "$cdir/replay_mnt"
            detach_resource_loop "$lrep"
            rm -f "$rimg"
            checked=$((checked + 1))
        done
    done <<< "$selected"

    echo "   PASS ($fs/$io): $checked crash-replay states (strict + volatile reorder/tear) verified clean!"
}

run_flakey_case() {
    local fs=$1 io=$2 flakey_opt=$3
    local tag="${fs}_${io}_${flakey_opt}"
    local cdir="$WORK/fk_$tag"
    mkdir -p "$cdir/mnt"
    echo "== [dm-flakey] fs=$fs io=$io mode=$flakey_opt =="

    local data_img="$cdir/data.img"
    local ledger="$cdir/ledger.txt"
    local portfile="$cdir/port"
    local srvlog="$cdir/tsdbd.log"

    truncate -s "${DATA_MB}M" "$data_img"
    local loop_data
    loop_data=$(losetup --find --show "$data_img")
    ACTIVE_LOOPS+=("$loop_data")

    local sectors=$((DATA_MB * 1024 * 2))
    local dm_name="tsdb_fk_${$}_${tag}"
    # Start healthy: up_interval=3600s, down_interval=0s
    dmsetup create "$dm_name" --table "0 $sectors flakey $loop_data 0 3600 0"
    ACTIVE_DMS+=("$dm_name")
    local dm_dev="/dev/mapper/$dm_name"

    mkfs_dev "$fs" "$dm_dev"
    mount_fs "$fs" "$dm_dev" "$cdir/mnt"
    mkdir -p "$cdir/mnt/db"

    "$BUILD/tsdbd" \
        --dir "$cdir/mnt/db" --port 0 --port-file "$portfile" \
        --exit-with-parent="$$" \
        --io "$io" --no-auth --wal-max-batch-rows 512 --partition-ms 60000 \
        --verify-checksums >"$srvlog" 2>&1 &
    local spid=$!
    ACTIVE_PIDS+=("$spid")

    local port
    port=$(wait_for_port_file "$portfile" "$spid") || {
        echo "FAIL: tsdbd (pid=$spid) failed to start for dm-flakey" >&2
        cat "$srvlog" >&2
        return 1
    }

    local run_token="fk_${$}_${tag}"
    "$BUILD/crash-workload" --mode init-token --nodes "127.0.0.1:$port" --run-token "$run_token"

    # Start continuous client writer (token-checked on every reconnect so it can never write
    # to an unrelated server if tsdbd fail-stops on EIO and releases $port)
    "$BUILD/crash-workload" \
        --mode continuous --nodes "127.0.0.1:$port" --run-token "$run_token" --ledger "$ledger" \
        --timeout-ms 2500 >"$cdir/wl.log" 2>&1 &
    local wpid=$!
    ACTIVE_PIDS+=("$wpid")

    # Wait until at least 6 steps are acknowledged on healthy storage
    local acks=0
    for _ in $(seq 1 100); do
        acks=$(grep -c '^ACK ' "$ledger" 2>/dev/null || true)
        [ "$acks" -ge 6 ] && break
        sleep 0.1
    done
    if [ "$acks" -lt 6 ]; then
        echo "FAIL: workload only reached $acks ACKs before fault injection" >&2
        return 1
    fi
    echo "   pre-fault ACKs=$acks; switching dm-flakey to '$flakey_opt'..."

    # Switch dm-flakey live into fault mode (up=0, down=3600).
    # Capture highest ACKed step number AFTER dmsetup suspend freezes the filesystem so every
    # step committed on healthy storage before fault activation is accounted for.
    dmsetup suspend "$dm_name"
    local pre_ack_step
    pre_ack_step=$(awk '$1 == "ACK" { max = $2 } END { print max + 0 }' "$ledger" 2>/dev/null || echo 0)
    dmsetup load "$dm_name" --table "0 $sectors flakey $loop_data 0 0 3600 1 $flakey_opt"
    dmsetup resume "$dm_name"

    sleep 2.5

    # Stop workload and server, unmount BEFORE healing dm-flakey (after real EIO, ext4 remounts
    # read-only and XFS enters shutdown, which would make freeze_bdev inside dmsetup suspend fail
    # with EROFS/EIO).
    kill_pid_safe "$wpid" TERM
    wait "$wpid" 2>/dev/null || true
    kill_pid_safe "$spid" KILL
    wait "$spid" 2>/dev/null || true

    unmount_resource "$cdir/mnt"
    dmsetup suspend --nolockfs "$dm_name"
    dmsetup load "$dm_name" --table "0 $sectors flakey $loop_data 0 3600 0"
    dmsetup resume "$dm_name"

    # After real block-layer EIO/drop_writes, filesystem journal replay / repair runs on remount
    mount_fs "$fs" "$dm_dev" "$cdir/mnt"
    unmount_resource "$cdir/mnt"
    local repair_rc=0
    if [ "$fs" = "ext4" ]; then
        fsck.ext4 -p "$dm_dev" >/dev/null 2>&1 || repair_rc=$?
        if [ "$repair_rc" -gt 1 ]; then
            echo "   note: fsck.ext4 -p exited rc=$repair_rc after $flakey_opt"
        fi
    else
        xfs_repair "$dm_dev" >/dev/null 2>&1 || repair_rc=$?
        if [ "$repair_rc" -ne 0 ]; then
            echo "   note: xfs_repair exited rc=$repair_rc after $flakey_opt"
        fi
    fi
    mount_fs "$fs" "$dm_dev" "$cdir/mnt"

    rm -f "$portfile"
    "$BUILD/tsdbd" \
        --dir "$cdir/mnt/db" --port 0 --port-file "$portfile" \
        --exit-with-parent="$$" \
        --io "$io" --no-auth --wal-max-batch-rows 512 --partition-ms 60000 \
        --verify-checksums >"$cdir/tsdbd_recover.log" 2>&1 &
    spid=$!
    ACTIVE_PIDS+=("$spid")

    port=$(wait_for_port_file "$portfile" "$spid") || {
        echo "FAIL: tsdbd (pid=$spid) failed to restart after dm-flakey $flakey_opt" >&2
        cat "$cdir/tsdbd_recover.log" >&2
        return 1
    }

    if [ "$flakey_opt" = "error_writes" ]; then
        "$BUILD/crash-workload" --mode verify-net --nodes "127.0.0.1:$port" \
            --run-token "$run_token" --ledger "$ledger"
    else
        # drop_writes simulates a drive that SILENTLY discards writes while returning 0 to the
        # kernel (a lying drive, not EIO): verify tsdbd opens cleanly without corrupting
        # pre-fault data and every step acknowledged up to pre_ack_step survived intact.
        "$BUILD/crash-workload" --mode verify-net --nodes "127.0.0.1:$port" \
            --run-token "$run_token" --ledger "$ledger" --at-step "$pre_ack_step"
    fi

    kill_pid_safe "$spid" TERM
    wait "$spid" 2>/dev/null || true
    unmount_resource "$cdir/mnt"
    detach_resource_dm "$dm_name"
    detach_resource_loop "$loop_data"
    echo "   PASS ($fs/$io/$flakey_opt)"
}

IFS=',' read -ra FSS <<< "$FS_LIST"
IFS=',' read -ra IOS <<< "$IO_LIST"

if [ "$ONLY" = "all" ] || [ "$ONLY" = "log-writes" ]; then
    for fs in "${FSS[@]}"; do
        for io in "${IOS[@]}"; do
            run_log_writes_case "$fs" "$io" 0
        done
    done
fi

if [ "$ONLY" = "all" ] || [ "$ONLY" = "mutant" ]; then
    run_log_writes_case "${FSS[0]}" "${IOS[0]}" 1
fi

if [ "$ONLY" = "all" ] || [ "$ONLY" = "flakey" ]; then
    for fs in "${FSS[@]}"; do
        for io in "${IOS[@]}"; do
            run_flakey_case "$fs" "$io" error_writes
            run_flakey_case "$fs" "$io" drop_writes
        done
    done
fi

echo "test_dm_block: ALL PASSED"
