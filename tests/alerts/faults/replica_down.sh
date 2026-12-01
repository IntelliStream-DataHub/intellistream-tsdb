#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Fault: kill a non-leader replica of rep3 -> TsdbVolumeYoungMarginDegraded + member/scrape alerts -> restart -> resolves.

_fault_replica_down() {
    local rep_lead rep_nodes ec_nodes target1="" target2="" n
    rep_lead=$(vol_leader_of rep3)
    rep_nodes=$(vol_replicas_of rep3)
    ec_nodes=""
    if [ "${E2E_HAS_EC:-0}" = "1" ]; then
        ec_nodes="$(vol_stripe_of ec21) $(vol_replicas_of ec21)"
    fi

    for n in $rep_nodes; do
        [ "$n" = "$rep_lead" ] && continue
        case " $ec_nodes " in
            *" $n "*) ;;
            *) target1="$n"; break ;;
        esac
    done
    if [ -z "$target1" ]; then
        for n in $rep_nodes; do
            [ "$n" != "$rep_lead" ] && { target1="$n"; break; }
        done
    fi
    for n in $rep_nodes; do
        [ "$n" = "$rep_lead" ] || [ "$n" = "$target1" ] && continue
        target2="$n"
        break
    done
    [ -n "$target1" ] && [ -n "$target2" ] \
        || e2e_fail "replica_down: expected 2 non-leader replicas for rep3 ($rep_nodes)"

    local allowed1="TsdbVolumeYoungMarginDegraded|TsdbMemberDown|TsdbServerNotScraped"
    case " $ec_nodes " in
        *" $target1 "*) allowed1="${allowed1}|TsdbVolumeSettledMarginZero|TsdbVolumeYoungMarginZero" ;;
    esac

    e2e_log "replica_down: killing first rep3 replica node $target1 (leader=$rep_lead)"
    stop_node "$target1" KILL

    wait_alert_firing "TsdbVolumeYoungMarginDegraded" 25 "$allowed1"
    wait_alert_firing "TsdbMemberDown" 25 "$allowed1"
    wait_alert_firing "TsdbServerNotScraped" 25 "$allowed1"

    local allowed2="${allowed1}|TsdbVolumeYoungMarginZero|TsdbVolumeUnavailable"
    case " $ec_nodes " in
        *" $target2 "*) allowed2="${allowed2}|TsdbVolumeSettledMarginZero" ;;
    esac

    e2e_log "replica_down: killing second rep3 replica node $target2 (2 of 3 down -> young margin 0)"
    stop_node "$target2" KILL

    wait_alert_firing "TsdbVolumeYoungMarginZero" 25 "$allowed2"

    e2e_log "replica_down: restarting nodes $target1 and $target2"
    start_node "$target1"
    start_node "$target2"
    wait_node_up "$target1" 30
    wait_node_up "$target2" 30
    wait_vol_isr_count rep3 3 30
    if [ "${E2E_HAS_EC:-0}" = "1" ]; then
        wait_vol_isr_count ec21 2 30
    fi
    wait_alerts_resolved 30
}

_fault_replica_down
