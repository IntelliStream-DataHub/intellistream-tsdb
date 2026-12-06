#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# The planned leader transfer's mutants (server/rtransfer.c, TSDB_REPLD_MUTANT; server/ctransfer.c, TSDB_CLUSTER_MUTANT):
# transfernodrain (READY at once, without the drain: a stopped target is promoted when it returns, or the transfer
# falls back to failover, where the drain would have timed out and left the leader alone) must fail transferslow;
# transferadmit (the old leader admits writes during the drain), transferanycand (the targeted promotion takes any
# candidate, not the target) and transferfewreplies (the grant counts the target's fence answer only: the other members
# are left `unanswered`) must fail test_cluster transfer; transferresume (the old leader admits again on its own timer after READY, with
# no answer from the metadata leader: records admitted blind) transferhold; balanceflap (the leader balance without its
# hold and backoff) balancecut; nocancel (a new Raft leader sends no CANCEL for the transfers of the old term: a drain
# runs on to its own timeout) transferraftdrain; readynocancel (a READY of a transfer the Raft leader does not hold goes
# unanswered: the volume leader holds its writes until the hard cap) transferstale; readypinned (READY resent to the
# Raft leader that asked, not the current one) with nocancel planted beside it transferraftkill (with READY to the
# current Raft leader, its CANCEL of a READY it does not hold is the rescue that nocancel alone leaves); dropproposed
# (a transfer's promotion dropped at PROMO_MOVE_NS though its grant is proposed and may still commit) transfergrant;
# adminself, adminbusy, adminup, adminisr (the admin accepts the current leader, a second transfer of a volume, a member
# that is not up, one outside the ISR) transferadmin; transfernotarget (the drain ends on the commit point alone, which
# moves on without a target that left the ISR) transferlag; transferredrain (a TRANSFER resent after its drain timed out
# drains again) transferslow; balancenobusy (two balance transfers of one server at once: the first one's drain held
# 1.5 s) and balancenogap (balance starts less than 1 s apart, with BT_NOHOLD=1) balancetwo; balanceupbreak (the hold
# counted from the preferred leader's ISR join alone, blind to the rounds it is not up: the volume follows a member whose
# heartbeats flap) balancehb.
# Usage: tests/transfer_mutants.sh SCRATCH [MUTANT...]
# (from the top of the tree, after make build/tsdbd build/test_cluster build/tsdb).
set -u
export TSDBD=${TSDBD:-build/tsdbd} TSDB_CLI=${TSDB_CLI:-build/tsdb}
export TEST_CLUSTER=${TEST_CLUSTER:-$(dirname "$TSDBD")/test_cluster} # the same build as tsdbd (make tsan: build-tsan)
scenario() {
    v=TSDB_CLUSTER_MUTANT x=
    case $1 in
    transfernodrain | transferredrain) s=transferslow v=TSDB_REPLD_MUTANT ;;
    transfernotarget) s=transferlag v=TSDB_REPLD_MUTANT ;;
    transferadmit) s=transfer v=TSDB_REPLD_MUTANT ;;
    transferresume) s=transferhold v=TSDB_REPLD_MUTANT ;;
    balanceflap) s=balancecut ;;
    balancenobusy) s=balancetwo ;;
    balancenogap) s=balancetwo x=BT_NOHOLD=1 ;;
    balanceupbreak) s=balancehb ;;
    nocancel) s=transferraftdrain ;;
    readypinned) s=transferraftkill v=TSDB_REPLD_MUTANT x=TSDB_CLUSTER_MUTANT=nocancel ;;
    readynocancel) s=transferstale ;;
    dropproposed) s=transfergrant ;;
    adminself | adminbusy | adminup | adminisr) s=transferadmin ;;
    *) s=transfer ;;
    esac
}
# one mutant (tools/mutants.sh runs them in parallel, each in a scratch directory of its own)
if [ "${1:-}" = --mutant-run ]; then
    scenario "$2"
    export TR_TRANSFERS=${TR_TRANSFERS:-5}
    env "$v=$2" ${x:+"$x"} "$TEST_CLUSTER" "$3" "$s"
    exit
fi
dir=${1:-/tmp}; shift || true
muts=${*:-transfernodrain transferadmit transferresume transferanycand transferfewreplies balanceflap nocancel readynocancel readypinned dropproposed adminself adminbusy adminup adminisr transfernotarget transferredrain balancenobusy balancenogap balanceupbreak}
# a mutant is caught by any failure of its scenario; MUTANT_JOBS, MUTANT_URING_JOBS (tsdbd on io_uring), MUTANT_TIMEOUT
exec "$(dirname "$0")/../tools/mutants.sh" --name transfer --tmp "$dir" --uring --timeout "${MUTANT_TIMEOUT:-600}" \
    --detail FAIL --list "$muts" -- "$0" --mutant-run @M@ @D@
