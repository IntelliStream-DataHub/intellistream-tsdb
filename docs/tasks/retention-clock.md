# Retention clock: what CLOCK does not cover yet

`CLOCK` (src/retention.c, docs/design.md "Retention") keeps a volume's retention "now" from going back across
restarts and power loss: a writer never hands out a "now" past what CLOCK holds durably. Left open (review of the
cov-retnow track, findings F4, F5, F6):

## Cluster failover (F4)
A replica's CLOCK holds log time (the last MK_NOW it applied). After a failover the new leader's "now" is
max(that, its own wall clock). The old leader handed out nows up to `NOW_EVERY_MS` (1 s, server/repld_int.h) past its
last committed MK_NOW, plus whatever its clock ran ahead of the new leader's host. Nothing carries those, so after a
failover the cutoff can go back by that much and rows the old leader had stopped returning are visible again until
the new leader's clock passes them. A fix: the leader clamps the now it hands out to the last committed MK_NOW plus a
margin (as eng_now_ms clamps to clk_durable), and the margin is what a promoted replica adds at promotion.

## Backup and restore (F5)
A backup cut (src/bkcut.c `bk_kind_name_ok`), `server/restore.c` and `tools/bkexport.c` do not carry CLOCK. A
restored volume starts "now" at its newest part's mtime and the restore host's clock; if that clock is behind the
source's, rows the source had hidden (still in parts, not yet merged away) are visible again. Carry CLOCK in the cut
and install max(its value, the target's).

## Steady cost (F6)
Every writer engine stores CLOCK (one 4 KiB pwrite + fdatasync) about every 5 s while it is open, idle or not:
17,280 a day per volume, on NFS each a server round trip and a ZIL commit. Measure an idle tsdbd with hundreds of
volumes on NFS. Skipping the ticks while a volume has no retention limit is not free: settles and keep deadlines read
the same now, which the clamp holds at CLOCK, so the clamp would have to be off too until the first
`tsdb_set_retention` stores CLOCK.

## Read-only opens after a crash (agy review round 5)
A read-only open or a follower takes CLOCK less the lead (`CLK_F_LEAD`), so its cutoffs do not run ahead of a live
writer's. After a writer crash, or a clean close whose CLOCK store failed, the writer may have used a "now" up to the
lead (10 s) past that, and with the clock stepped back a read-only open then shows rows the writer had stopped
returning. A fix: the clean close's store also records the exact newest now (a second field in the slot), and a
reader takes the higher of that and value - lead.
