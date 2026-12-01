#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Fault: kill EC stripe member -> TsdbVolumeSettledMarginZero -> restart -> resolves.

_fault_ec_margin() {
    if [ "${E2E_HAS_EC:-0}" != "1" ]; then
        e2e_log "ec_margin: skipped (NO_EC=1)"
        return 0
    fi

    local ec_stripe ec_reps rep_nodes target="" n
    ec_stripe=$(vol_stripe_of ec21)
    ec_reps=$(vol_replicas_of ec21)
    rep_nodes=$(vol_replicas_of rep3)

    # Prefer an EC stripe holder that is neither in rep3 nor a log replica of ec21
    for n in $ec_stripe; do
        case " $rep_nodes $ec_reps " in
            *" $n "*) ;;
            *) target="$n"; break ;;
        esac
    done
    if [ -z "$target" ]; then
        for n in $ec_stripe; do
            case " $rep_nodes " in
                *" $n "*) ;;
                *) target="$n"; break ;;
            esac
        done
    fi
    if [ -z "$target" ]; then
        for n in $ec_stripe; do
            target="$n"
            break
        done
    fi
    [ -n "$target" ] || e2e_fail "ec_margin: no stripe holder found for ec21"

    local allowed="TsdbVolumeSettledMarginZero|TsdbMemberDown|TsdbServerNotScraped"
    case " $ec_reps " in
        *" $target "*) allowed="${allowed}|TsdbVolumeYoungMarginZero" ;;
    esac
    case " $rep_nodes " in
        *" $target "*) allowed="${allowed}|TsdbVolumeYoungMarginDegraded" ;;
    esac

    e2e_log "ec_margin: killing ec21 stripe member node $target (stripe=$ec_stripe)"
    stop_node "$target" KILL

    wait_alert_firing "TsdbVolumeSettledMarginZero" 25 "$allowed"
    wait_alert_firing "TsdbMemberDown" 25 "$allowed"
    wait_alert_firing "TsdbServerNotScraped" 25 "$allowed"

    e2e_log "ec_margin: restarting node $target"
    start_node "$target"
    wait_node_up "$target" 30
    wait_vol_isr_count ec21 2 30
    wait_alerts_resolved 30
}

_fault_ec_margin
