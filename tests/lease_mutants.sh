#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# The lease and liveness mutants (server/cluster.c, TSDB_CLUSTER_MUTANT): leaseanyvoter (any voter's HB_ACK extends the
# lease) and nodrift (lease_ms without the drift margin) must fail test_cluster lease, stampignored (heartbeats whatever
# the serving loop's stamp says) must fail hungloop; nocoreclock (the grant judged on the core's clock as it stood, the
# code before the review's F1) must fail lease, noquorum (grants without the core's lease) leasequorum, nopromotewait
# (members down after node_timeout alone) leasedown, shrinknocond (an ISR change proposed on the record's current epoch
# and version instead of the request's) isr, upwaits (a new Raft leader records a restarted member's incarnation only
# after node_timeout, so a restarted volume leader's RESIGN waits for detection) resign, cutshrinks (a leader cut from
# its replicas on the data links shrinks the ISR to itself instead of stepping aside) cut, probelate (a core restarted
# at another peer address learns the others' addresses only after NOLEADER_PROBE_NS, 10 s) resign, leasestale (a node
# that reports itself the writer of a volume another leads still gets a lease) leasestale, fencelease (an old leader
# whose fence answer a promotion waits for keeps its lease: no promotion) and oldpass (a promotion without the old
# leader's answer or the end of its lease: it answers reads after the new leader's first write) and movegiveup (a move
# with a replica's answer gives up waiting for the old leader's lease: the ISR shrinks to it, no new leader) oneway,
# anyepoch (a late fence answer of an earlier epoch counts as the old leader's: it answers reads after the new leader's
# first write) oneway2, nocuthold (a shrink below 2 goes ahead before the member it drops reported the cut: an ISR of
# the cut leader alone, so no replica can be promoted) cuthold, forceup (force-leader goes ahead while an ISR member is
# up) noowner; dropnotcommitted (a user op answered OK when proposed), caughtupearly (cluster_users_caught_up true from
# the start) and floornoapplied (true once a leader's commit is heard, before the copy applied it) users; stopsilence (the
# time the cluster loop did not run counts as the members' silence: a stalled Raft leader proposes them down) loopstall;
# deposedstuck (a leader that follows and never says RESIGN is waited for for ever) cutstuck, silentlead (the same for one
# whose report does not name the volume at all) silentlead; ownfence (the Raft leader renews its own lease while a
# promotion waits for its answer) ownlease, ownstale (and while it reports itself the writer of a volume that another
# leads) staleraft; openspin (the only possible leader, back and DOWN until its volumes are open, is elected again at
# every round) openspin; downpass (a promotion takes DOWN for the end of the old leader's lease, one given after DOWN was
# proposed too) downlease; leasenocand (the old leader of a promotion that has nobody to promote gets no lease, for any
# of its volumes) openlease; namedopen (openspin, with a second ISR member that is up and still opening the volume: it
# is taken for one that could lead) openspin2; damagedopen (the same for one that says DAMAGED before it is open)
# openspin3; oldfault (a report of a failed copy counts however old it is) oldfault;
# grantgiveup (a promotion is forgotten 5 s after its grant was proposed, although the grant is in the Raft log: the old
# leader gets a lease again, then the grant commits) grantlate; leaseunapplied (a new Raft leader gives leases before it
# has applied an entry of its own term, so before a grant that its predecessor committed) leaseterm; leaseanybeat (a lease
# counts for a volume that the server began to lead after the heartbeat that earned it) leadlate; faultlease (a promotion
# for a failed copy never looks whether that copy leads again, under a lease) faultback; faultearly (nor does a new Raft
# leader wait for the leases that its predecessor may have given to such a copy) faultraft.
# Usage: tests/lease_mutants.sh SCRATCH [MUTANT...]
# (from the top of the tree, after make build/tsdbd build/test_cluster build/tsdb).
set -u
export TSDBD=${TSDBD:-build/tsdbd} TSDB_CLI=${TSDB_CLI:-build/tsdb}
export TEST_CLUSTER=${TEST_CLUSTER:-$(dirname "$TSDBD")/test_cluster} # the same build as tsdbd (make tsan: build-tsan)
scenario() {
    case $1 in stampignored) s=hungloop ;; noquorum) s=leasequorum ;; nopromotewait) s=leasedown ;; shrinknocond) s=isr ;; upwaits|probelate) s=resign ;; cutshrinks) s=cut ;; deadshrink) s=deadshrink ;; leasestale) s=leasestale ;; deposedstuck) s=cutstuck ;; silentlead) s=silentlead ;; ownfence) s=ownlease ;; ownstale) s=staleraft ;; openspin) s=openspin ;; namedopen) s=openspin2 ;; damagedopen) s=openspin3 ;; downpass) s=downlease ;; oldfault) s=oldfault ;; leasenocand) s=openlease ;; fencelease|oldpass|movegiveup) s=oneway ;; anyepoch) s=oneway2 ;; grantgiveup) s=grantlate ;; leaseunapplied) s=leaseterm ;; leaseanybeat) s=leadlate ;; faultlease) s=faultback ;; faultearly) s=faultraft ;; nocuthold) s=cuthold ;; forceup) s=noowner ;; forceepoch) s=forcedepoch ;; stopsilence) s=loopstall ;; unheardold|promooutpick) s=failoverhb ;; dropnotcommitted|caughtupearly|floornoapplied) s=users ;; *) s=lease ;; esac
}
# one mutant (tools/mutants.sh runs them in parallel, each in a scratch directory of its own)
if [ "${1:-}" = --mutant-run ]; then
    scenario "$2"
    TSDB_CLUSTER_MUTANT=$2 exec "$TEST_CLUSTER" "$3" "$s"
fi
dir=${1:-/tmp}; shift || true
muts=${*:-leaseanyvoter nodrift stampignored nocoreclock noquorum nopromotewait shrinknocond upwaits cutshrinks deadshrink probelate leasestale deposedstuck silentlead ownfence ownstale openspin downpass oldfault leasenocand namedopen damagedopen fencelease oldpass movegiveup anyepoch grantgiveup leaseunapplied leaseanybeat faultlease faultearly nocuthold forceup forceepoch dropnotcommitted caughtupearly floornoapplied stopsilence unheardold promooutpick}
# a mutant is caught by any failure of its scenario; MUTANT_JOBS, MUTANT_URING_JOBS (tsdbd on io_uring), MUTANT_TIMEOUT
exec "$(dirname "$0")/../tools/mutants.sh" --name lease --tmp "$dir" --uring --timeout "${MUTANT_TIMEOUT:-600}" --detail FAIL \
    --list "$muts" -- "$0" --mutant-run @M@ @D@
