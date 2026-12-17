# Hold back STRIPE_WHOLE while the new holder is not heard (0.12.0)

**Done (2026-12-17).** Decided on 2026-12-06: planned for 0.12.0, not 0.11.0. It is about availability, never data.

## What happens now

`place_plan` (`server/place.c`, step 2, "Propose STRIPE_WHOLE for every FILLING position whose fill report says whole
at the current version") proposes `STRIPE_WHOLE` for a `FILLING` stripe position once the new holder's fill report
says `whole == 1` at the current `stripe_version` (D10). It does not ask whether that holder is still heard, and the
report can be old: `build_place_members` (`server/cluster.c`, called by the Raft leader's `place_duty`) passes the
last `HBS_FILL` reports of every member it has heard, without checking that they are fresh. Once `WHOLE` commits,
readers stop falling back to the previous holder `prev`, whose chunks are still on its disks (they go only through a
committed `MK_GC_RELEASE`, D12). The position is then unreadable until the new holder returns, and with more than m
positions down the object is below k: UNAVAILABLE, never lost (E15, design-cluster-data.md §5.8).

Two windows lead there:

1. **A stale report.** The holder went silent (or fail-stopped) after reporting `whole == 1`, and the planner still
   proposes `WHOLE` from its cached report. This is what the change closes.
2. **The commit race.** The holder was heard and UP when the proposal was made and went down before it committed.
   No check in the planner can close this one. `tests/sim_place.c` models it since cb5c9e60: a `STRIPE_WHOLE`
   delivered onto a holder that an m+1 fault took down raises `allow_below_k` (counted as `wdead`; regression seeds
   1241, 1694, 2729 and 2932 in `tests/sim_place.sh quick`).

`tests/sim_place.c` does not model window 1: `build_place_in` drops the fill reports of nodes that are not alive, and
every alive node is heard on every tick.

## What to build

- In `place_plan` step 2, propose `STRIPE_WHOLE` only when the new holder is live for the planner: `META_UP`, heard
  fresh (`member_heard_fresh`), and not being proposed down in the same tick (`pend_gone`, which `plan_member_live`
  already checks together with the freshness); otherwise wait for a later report.
- A unit case in `tests/test_place.c`: a `whole == 1` report from a member that is not heard fresh, and one from a
  member `pout_plan` proposes DOWN in the same tick (a fail-stop beat), give no proposal; a heard UP member does. A
  mutant that removes the check, caught by it.
- `tests/sim_place.c`: let `build_place_in` keep passing a silent node's last fill reports as tsdbd does (window 1),
  so the soak exercises the check, and let `check_place_output` (Rule 5) refuse a `STRIPE_WHOLE` proposed for a holder
  that is not `META_UP`, not heard fresh or in `pend_gone`: otherwise the `allow_below_k` rule of `deliver_inflight`
  excuses what the mutant causes during an m+1 fault, and it survives. Register the mutant in `tests/sim_place.sh`.
  The `allow_below_k` rule for window 2 stays.
