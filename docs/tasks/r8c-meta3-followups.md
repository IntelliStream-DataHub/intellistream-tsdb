# Erasure-coded volumes in the metadata (server/meta.c, server/cluster.c): what r8c-meta3 left open

**Closed (2026-12-02).** All items from the 2026-11-24 r8c-meta3 review are resolved:

## An ec=K+1 volume of two replicas flapped its leadership — Done

Root cause in `cut_move()` (`server/cluster.c`): `cut_move` checked `v->nisr >= 2` and moved leadership whenever a
leader asked to shrink to 1 while a dropped ISR member reported the leader unreachable. On a 2-replica volume
(`v->nisr == 2`, `ec=K+1`, `min_isr=1`), a broken data link between the two replicas cannot yield an ISR of 2 on either
side, so moving leadership ping-ponged `A -> B -> A -> ...` indefinitely.

Fixed by requiring `v->nrep >= 3` and at least two non-leader full replicas (`!learner`) to be `heard_fresh` in
`cut_move()` so leadership moves only when the remaining replicas can form a 2+ member ISR (still handling 3-replica
volumes that shrink `3 -> 2 -> 1` in two steps, as in `oneway`). Regression test added in `tests/test_cluster.c`
`scen_ecadd` (creates an `ec=1+1` 2-replica volume, cuts the data link between its two replicas, verifies ISR shrinks
`2 -> 1` and heals `1 -> 2` with an unchanged epoch).

## The stripe group's rack preference — Done

`place_stripe` (`server/place.c`) spreads stripe positions across racks as a soft preference (documented in
`docs/design-cluster-data.md` / R9 placement, covered by `tests/sim_place.c` and `make place-mutants`).

## Who proposes the rest — Done

`META_OP_STRIPE_SET` (healer/balancer/reconciler in `server/cluster.c`, `server/sfill.c`, `server/place.c`),
`META_OP_GC_SUSPEND` / `META_OP_RESTORE` (P3 restore in `server/restore.c`, `server/cluster.c`), and
`cluster_copy_caught_up_at` (`server/chunksrv_cluster.c`, `server/chunkpeer_cluster.c`) are all wired and tested.
