#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# The replica move's mutants (server/cmove.c, TSDB_CLUSTER_MUTANT): moveshrinkfirst (A shrunk out of the ISR before B
# joined) and moveremovebeforeshrink (REMOVE of A while it is in the ISR: meta refuses it, the move never ends) must fail
# test_cluster move; movenominisr (DROP_MEMBER with min_isr 0: A leaves while another member lags out) movelag;
# movenoreplaces (a move this Raft leader did not start is forgotten after an election: it never ends) moveraft;
# moveleaderfirst (REMOVE of the leader's replica without a transfer: refused by meta) moveleader; movekeepleave (a move
# resumed after an election does not take back the cancel's order to drop the new copy) moveforget; movekeepcancel (a cancel
# goes on although the old copy is lost) movecanceldead; movekeeplost (the shrink waits for a third
# copy that is lost for good) movethirddead. With their scenario's own line: movelastgood (a good copy leaves the volume
# although the one that replaces it is damaged) movelastgood; transferuponly (ctransfer.c: a move's transfer does not take
# a server that is being drained) movelastdrain; healuponly (cheal.c: nor do the healing's good copies count one there)
# movedrainmin; moveoutlost (the last good copy counts as lost once its server, which is OUT, is stopped) movelastout;
# movecancelsmall (a cancel gives up a good copy although the ISR falls below min_isr) movecancelmin; movetargetfixed
# (transfer_target ignores ISR membership and never picks a third member) moveresumeleave; movetransferkeepleave (a
# transfer wait with no target in the ISR does not clear r->leave) moveresume1; movecancelkeepleave (a cancel does not
# immediately send DROP_MEMBER(0) to clear an earlier leave order) movecancelleave; movetransferdamaged (transfer_target
# ignores copy health) moveprefflap; healpickout (cheal.c ignores cmove_leaving and hands lead to the leaving member)
# moveleadflap; moveresetkeepleave (resetting B keeps m->mine = 1 so ST_CATCHUP leaves r->leave = A on the leader)
# moveresetleave.
# Usage: tests/move_mutants.sh SCRATCH [MUTANT...]
# (from the top of the tree, after make build/tsdbd build/test_cluster build/tsdb).
set -u
export TSDBD=${TSDBD:-build/tsdbd} TSDB_CLI=${TSDB_CLI:-build/tsdb}
export TEST_CLUSTER=${TEST_CLUSTER:-$(dirname "$TSDBD")/test_cluster} # the same build as tsdbd (make tsan: build-tsan)
scenario() { # the scenario of mutant $1 (s), and the FAIL line that it must give (want)
    want=
    case $1 in
    movenominisr) s=movelag ;;
    movenoreplaces) s=moveraft ;;
    moveleaderfirst) s=moveleader ;;
    movekeepleave) s=moveforget ;;
    movekeepcancel) s=movecanceldead ;;
    movekeeplost) s=movethirddead ;;
    movelastgood) s=movelastgood want='the only one with a good copy, was removed for the damaged copy' ;;
    transferuponly) s=movelastdrain want='60 s after the damage the move away from server . has not ended' ;;
    healuponly) s=movedrainmin want='60 s after the damage the move away from server . has not ended' ;;
    moveoutlost) s=movelastout want='the only good one, was removed .* after its server stopped' ;;
    movecancelsmall) s=movecancelmin want='the cancel left an ISR of 1, below min_isr 2' ;;
    movetargetfixed) s=moveresumeleave want='30 s after server . left the ISR the resumed move has not ended' ;;
    movetransferkeepleave) s=moveresume1 want='30 s after server . left the ISR the resumed move has not ended' ;;
    movecancelkeepleave) s=movecancelleave want='the cancel did not take back the volume leader'\''s order to leave' ;;
    movetransferdamaged) s=moveprefflap want='the move handed the lead to the damaged preferred leader on server ' ;;
    healpickout) s=moveleadflap want='the healing handed the lead to the leaving member on server ' ;;
    moveresetkeepleave) s=moveresetleave want='resetting the new copy did not clear the volume leader'\''s leave order' ;;
    *) s=move ;;
    esac
}
# one mutant (tools/mutants.sh runs them in parallel, each in a scratch directory of its own)
if [ "${1:-}" = --mutant-run ]; then
    scenario "$2"
    TSDB_CLUSTER_MUTANT=$2 exec "$TEST_CLUSTER" "$3" "$s"
fi
if [ "${1:-}" = --mutant-verify ]; then
    scenario "$2"
    fail=$(grep -m1 FAIL "$4")
    if [ "$3" -ne 0 ] && grep -m1 FAIL "$4" | grep -qE "${want:-FAIL}"; then
        echo "caught by $s ($fail)"
        exit 0
    fi
    echo "$s ended with rc $3, not with its line /${want:-FAIL}/: ${fail:-no FAIL line}"
    exit 1
fi
dir=${1:-/tmp}; shift || true
muts=${*:-moveshrinkfirst moveremovebeforeshrink movenominisr movenoreplaces moveleaderfirst \
movekeepleave movekeepcancel movekeeplost movelastgood transferuponly healuponly moveoutlost movecancelsmall \
movetargetfixed movetransferkeepleave movecancelkeepleave movetransferdamaged healpickout moveresetkeepleave}
# a mutant is caught by a failure of its scenario (with the line of its row, if it has one); MUTANT_JOBS, MUTANT_URING_JOBS (tsdbd on io_uring), MUTANT_TIMEOUT
exec "$(dirname "$0")/../tools/mutants.sh" --name move --tmp "$dir" --uring --timeout "${MUTANT_TIMEOUT:-600}" \
    --verify "$0" --list "$muts" -- "$0" --mutant-run @M@ @D@
