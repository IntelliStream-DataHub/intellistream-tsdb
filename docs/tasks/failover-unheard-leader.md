# An UNHEARD failover must not re-elect a leader nobody hears

**Done.** The initial `META_GR_UNHEARD` filter, `failoverhb` scenario, and `unheardold` mutant landed in `9da3a001`
(2026-12-06). On 2026-12-17, `promo_step` was tightened to exclude `META_OUT` candidates when a routable (`META_UP`
or `META_DRAINING`) member replies (matching `cluster_copy_vol_owner` and `no_owner`), `failoverhb` gained the
`META_DRAINING` and `META_OUT` cases with mutant `promooutpick` in `tests/lease_mutants.sh`, and `docs/design-cluster.md`
§6.2 was updated.

Planned on 2026-12-06 (found by the balancehb investigation, a67f49d1). Availability and churn, never data: no
acknowledged write is lost or resurrected, before or after.

## What happens now

A replicated volume's leader P whose heartbeats stop reaching the Raft leader while its data links work (a
heartbeat-only cut; `TSDB_CLUSTER_TEST drop_hb_file`, the `drophb` file, makes one in tests) is marked DOWN after
`node_timeout` and its lease runs out. The Raft leader then starts an UNHEARD promotion (`META_GR_UNHEARD`,
`promo_start`, `promo_step` in `server/cluster.c`):

1. It sends `FENCE(v, e+1)` to every ISR member, P included. P still answers: its data links work and the fence is
   sent on the peer connection, which the cut does not drop.
2. `promo_step` proposes once every member it hears has answered (`waiting` counts only `heard_fresh` members), so
   the grant does not wait for P, but when P's answer is already in, it is a candidate. The reply filter in
   `promo_step` (the loop that fills `g.reply`) leaves out the old leader only for `META_GR_FENCED`,
   `META_GR_PLANNED`, or an old leader that is OUT or DESTROYED while another member answered. A DOWN old leader
   stays in.
3. `repl_meta_promote_to` (`src/repl.c`, the rule `meta_promote_pick` and the apply share) picks the highest durable
   end, ties to the lowest replica index: design-cluster.md §6.2 "ties: the preferred leader". P is usually rep[0]
   and its log end is at least the others', so P wins.
4. P is now the leader at epoch e+1, but it is DOWN and gets no lease, so it cannot serve. The next promotion
   round starts at once, and the cycle repeats about every 200 ms (two 100 ms duty ticks of the Raft leader: fence,
   then propose) for as long as the cut lasts.

Each round is a Raft entry, a fence fdatasync of REPL on every member and a new epoch in the volume's history. The
volume answers nothing meanwhile: a heartbeat cut of a leading member stops the volume until the cut heals,
although the other ISR members are up and could lead. The balancehb investigation saw grants such as "proposes
volume 2 leader 1 at epoch 54 (2 of 3 fenced members answered, 504 ms)", with every other grant of the run going
back to P.

## What to build

In `promo_step`'s reply filter, leave out the reply of any member that cannot take a lease, while another answer
comes from a member that can. A member can take a lease when it is `META_UP` or `META_DRAINING` (a draining member
still leads and is granted leases: `on_hb`, `cluster_copy_vol_owner`, `no_owner` and `promote_duty` accept both) and is
`heard_fresh`. The old leader of an UNHEARD promotion is the case seen, but the rule is about any candidate: a grant
to a member the Raft leader does not hear gives a leader without a lease, which is the same outage one round later.
Keep the fallback the OUT/DESTROYED rule has: when only members that cannot take a lease answered, keep their replies
so that a sole-ISR volume never wedges (`NO_OWNER` stays the answer when nobody answers at all).

Two limits on where it applies:
- Only in the branch without `p->target`. A planned transfer (`ctr_reply_passes`, D14) passes every reply so that no
  member is left `unanswered`; leave it as it is.
- The scan for "another answer from a member that can take a lease" counts only replies the existing filter keeps.
  Under `META_GR_FENCED` and `META_GR_PLANNED` the old leader's reply is always left out, even when it is UP and heard;
  it must not count as the lease-capable answer that lets the new filter drop everyone else, or the grant is left
  with no reply and `meta_promote_pick` fails.

This is a proposer-side filter only, like the OUT/DESTROYED rule: the grant carries just the replies to consider,
and `meta_promote_pick` / `promote` (`server/meta.c`) apply the same rule to whatever the grant holds. No change to
`meta.c`'s ops, the grant's encoding, the snapshot, `PL_CL_VERSION` or `src/repl.c`.

Check, and say in the commit, why leaving a reply out cannot lose an acknowledged write: a member whose reply is
left out stays in the new ISR as `unanswered` (`keep = from & ~answered` in `repl_meta_promote_to`), and every ISR
member holds every committed position (§6.2), so the new leader holds everything acknowledged. What the left-out
member holds beyond that is a tail never acknowledged, which a new epoch cuts as on any failover. The commit
point's rule is `advance()` in `src/repl.c`: the minimum of the durable ends of every ISR member (and of an ISR change
in flight and a joining learner), not a `min_isr` quorum; `min_isr` (in `src/repl.c` `advance()` and `repl_write()`, and in
`server/repld.c`) only refuses writes, holds commits or holds an ISR leave while the ISR is short; it is never a
quorum for the commit point. Cite it in the commit.

Update design-cluster.md §6.2 (the pick and its "ties" rule, an "as built" note) and the CHANGELOG 0.11.0 Fixed
section.

## Tests

- A new `test_cluster` scenario (registered in one of `CLUSTER_SCEN_1..4` in the Makefile, which
  `tests/check_ci_groups.sh` checks): cut the heartbeats of a volume's LEADER for 10 s with `TSDB_CLUSTER_TEST
  drop_hb_file` (the `drophb` file; `scen_balancehb` shows its use, but it cuts a member that does not lead: it moves the
  lead away first), its data links up, under writes. Before the fix: tens of epochs, every grant back to the cut member,
  and writes refused for the whole cut. After: one failover to another ISR member (two at most if the first grant raced
  the cut), writes acknowledged again within the documented failover time, and no grant to the cut member while it is
  DOWN. Count epochs from `vol_rec` and the grants from the server logs. A second case on a 3-node cluster with a 3-replica volume, with
  BOTH other ISR members `META_DRAINING` (`node drain`; no spare node to evacuate to, and no `META_UP` member left
  to hide a filter that accepts only `META_UP`): one of them must still be picked over the cut leader.
- A planted bug (`TSDB_CLUSTER_MUTANT`, `cl_mutant()`, e.g. `promodownpick`) that removes the filter, caught by that
  scenario, added to `tests/lease_mutants.sh` (`make lease-mutants`), which runs the promotion and lease mutants of
  `server/cluster.c` (`fencelease`, `oldpass`, `nopromotewait` and the others).
- The existing failover scenarios still pass: `test_cluster failover failoverkeep failgasp promotecrash promoteslow
  replfail loopstall jointpause transfer transferkill balance balancehb balancecut`, and `make meta-soak` / `make sim-repl-soak` are untouched (no rule change
  in `src/repl.c` or `server/meta.c`).

## Not in this task

The balancer's own damping (fixed in a67f49d1: the leader-balance hold restarts whenever rep[0] is not up and in the
ISR), and the placement hold-back of docs/tasks/place-whole-holdback.md.
