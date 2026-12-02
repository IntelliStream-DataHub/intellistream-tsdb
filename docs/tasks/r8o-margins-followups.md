# The margins of cluster volumes (server/margins.c): what r8o-margins left open

**Closed (2026-12-02).** All items from the 2026-11-25 r8o-margins review are now built in `server/margins.c`,
`server/tsdbd.c`, and `server/chunkpeer_cluster.c`:

## The settled margin counts members, not stores — Done

`margins_of` (`server/margins.c`, `member_chunk_disk_health`) now inspects each UP/DRAINING member's committed
chunk disks (`mem->disks[]` with `META_DISK_USE_CHUNK`, R13 E52): a member with all chunk stores
`META_STORE_DESTROYED` counts as destroyed, and a member with zero UP chunk stores or an active `META_STORE_DOWN`
chunk store counts as away (while an `OUT` disk beside an UP sibling stays present). Covered in `tests/test_margins.c`.

## The group's margin is the objects' minimum only while every object has all k + m positions — Done

`margins_of` takes the minimum margin across active, converting (`conv.orig_*`), and cancelled-conversion
(`mixed_*`) EC geometries (R10 D29), accounts for `FILLING` spares whose `prev` is `META_DESTROYED` (R14), and
`vol_settled_margin` in `server/chunkpeer_cluster.c` discounts `FILLING` targets whose `prev` is not UP.

## The corrupt state and the LOST answer wait for real settled reads — Done

`eccache_set_corrupt_hook(on_ec_corrupt)` in `server/tsdbd.c` records settled `TSDB_ERR_CORRUPT` in `vol_corrupt[]`
without marking young-part corruption, and `unav_cold` / `MARGIN_TIER_LOST` surfaces `TSDB_WHY_LOST` vs
`TSDB_WHY_UNREACHABLE`.

## Nothing declares a member destroyed before R9 — Done

`tsdb cluster node destroyed` (`META_DESTROYED`) and `META_STORE_DESTROYED` are wired through `margins_of`.

## TOPOLOGY — Done

Margins and `TSDB_WHY_LOST` / `TSDB_WHY_UNREACHABLE` are wired in `server/tsdbd.c` (`STATUS`, `/metrics`, and
`TOPOLOGY` protocol 16).
