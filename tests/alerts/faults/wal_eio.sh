#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Fault: outagefs EIO on a server's Raft WAL -> fail-stop -> TsdbMemberDown + TsdbServerNotScraped -> heal & restart -> resolves.

_fault_wal_eio() {
    local rlead target="" other="" n
    rlead=$(raft_leader_of)
    local ec_nodes=""
    if [ "${E2E_HAS_EC:-0}" = "1" ]; then
        ec_nodes="$(vol_stripe_of ec21) $(vol_replicas_of ec21)"
    fi
    for n in 1 2 3 4 5; do
        [ "$n" = "$rlead" ] && continue
        case " $ec_nodes " in
            *" $n "*) ;;
            *) target="$n"; break ;;
        esac
    done
    [ -n "$target" ] || {
        for n in 1 2 3 4 5; do
            [ "$n" != "$rlead" ] && { target="$n"; break; }
        done
    }
    for n in 1 2 3 4 5; do
        [ "$n" != "$target" ] && { other="$n"; break; }
    done

    local sock="${E2E_SCRATCH}/n${target}/outage.sock"
    local sdir="${E2E_SCRATCH}/n${target}/state"
    rm -f "$sock"

    e2e_log "wal_eio: restarting node $target under liboutagefs.so (state WAL)"
    stop_node "$target" TERM
    start_node "$target" \
        "LD_PRELOAD=${E2E_LIBOUTAGEFS}" \
        "OUTAGEFS_ROOTS=${sdir}" \
        "OUTAGEFS_CTL=${sock}" \
        "OUTAGEFS_HOLD_MAX_S=60"
    wait_node_up "$target" 30
    wait_alerts_resolved 20

    local allowed="TsdbMemberDown|TsdbServerNotScraped|TsdbVolumeYoungMarginDegraded|TsdbVolumeYoungMarginZero|TsdbVolumeSettledMarginDegraded|TsdbVolumeSettledMarginZero|TsdbVolumeUnavailable"

    e2e_log "wal_eio: injecting EIO on $sdir and nudging Raft WAL append"
    outagefs_ctl_cmd "$sock" "eio ${sdir}"
    local peer
    peer=$(node_peer "$other")
    cluster_cli node hold "$peer" "$other" --for 5s >/dev/null 2>&1 || true
    cluster_cli node hold "$peer" "$other" --release >/dev/null 2>&1 || true

    # Wait for fail-stop exit of target node
    local pid
    pid=$(cat "${E2E_SCRATCH}/n${target}/pid" 2>/dev/null || true)
    if [ -n "$pid" ]; then
        wait_pid_exit "$pid" 150 || e2e_fail "wal_eio: node $target did not fail-stop on WAL EIO"
        rm -f "${E2E_SCRATCH}/n${target}/pid"
    fi

    wait_alert_firing "TsdbMemberDown" 25 "$allowed"
    wait_alert_firing "TsdbServerNotScraped" 25 "$allowed"

    e2e_log "wal_eio: healing and restarting node $target"
    rm -f "$sock"
    start_node "$target"
    wait_node_up "$target" 30
    wait_vol_isr_count rep3 3 30
    if [ "${E2E_HAS_EC:-0}" = "1" ]; then
        wait_vol_isr_count ec21 2 30
    fi
    wait_alerts_resolved 30
}

_fault_wal_eio
