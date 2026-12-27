# tsdb cluster: replicated volumes on servers with their own disks

Status: implemented on main (metadata group, replicated volumes R1–R4 with failover, transfer, move, and snapshot
rebuild; `node drain`/`out` and shared mode remain unbuilt). Design written on branch `cluster-design` on 2026-11-05 from main at 9b00186. Code references
are `file:line` at that commit. Builds after the 0.9.0 tag; what must be in 1.0 so that the cluster is an addition and
not a break is §11. Revised on 2026-11-06 with the user's answers to its open questions (D1-D6 below), and again on
2026-11-06 when the user kept the NFS failover as a second HA mode (D3 replaced; [design-ha-modes.md](design-ha-modes.md)).
This design is the *replicated mode* of tsdb's two HA modes; ha.md is the *shared mode*. Corrected on 2026-11-06 with
the fifteen gaps that build step 2's replication simulator found (branch `cluster-s2`, 44b352b, 13081cc and 9f2cf49;
"Corrections from step 2's simulator" below, each with its mutant or seed, and marked *Corrected 2026-11-06 (gap N)*
in the section it changes).
Tutorial: [cluster-preview.md](cluster-preview.md) runs what is built (the metadata group, replicated volumes with failover,
transfer, move and rebuild by snapshot) on one machine.
Update 2026-11-08: step 1 is built (branch ha-s1 on top of cluster-s1) with the amendments of design-ha-modes.md §7.1:
the metadata format is snapshot version 2, the peer protocol version 2, the state lives in `--state-dir`, and a
cluster of an earlier build is initialised again (no mixed versions). Where this document says §2.3 puts hard saves
on a worker, the hard save is still on the cluster thread (see design-ha-modes.md §7.1, Status).
*Update 2026-11-09*: the cluster's data path is **production** in 0.11.0 (the user; [design-cluster-data.md](design-cluster-data.md)
E36): from 0.11.0 on, servers of versions N and N + 1 run together during a rolling upgrade, the metadata and every
file are upgraded in place, and "initialised again" holds only for 0.10.0's preview group (E37-E41 there).
*Update 2026-11-24 (R4)*: until the first release that promises it (P1), clusters of the 0.11 development builds are
initialised again across the metadata and peer-protocol bumps of R4 and R8 (the owner, 2026-11-22: metadata snapshot version
5, then 6; peer protocol 6, 7, 8): a server refuses a state directory or a peer of another version and names both versions.

Decided by the user on 2026-11-05 and not reopened here:
1. A cluster (for example 8 servers) stays up, and keeps almost all of its performance, when one or two servers go
   down **with their disks**. Failover is automatic.
2. Hot data lives on replicas. Cold, old parts move to a separate tier (erasure coded; §9 is only the boundary,
   the cold tier gets its own design).
3. Raft stays **off the insert path** (the stance of 2026-10-24: Raft-replicated inserts were called a nightmare).

Decided by the user on 2026-11-06 (the open questions of the first draft):
- **D1. Minimum ISR 1 by default**, with an alert and rebuild priority for volumes down to one in-sync copy;
  `min_isr = 2`, or replication 4, as per-volume options for data that must survive a third loss (C11, §6.6, §8.4).
- **D2. The Raft core is copied into tsdb under Apache 2.0.** The user, as owner of intellistream-objects, grants
  copying its `src/raft` (core, log, wire, simulator) into tsdb under Apache 2.0, with Apache headers and a sync
  script (C3, §2.3). intellistream-objects should get a LICENSE (or a grant file naming Apache 2.0) as well, and
  tsdb's [licenses.md](licenses.md) lists the copied files when they land (build plan step 1).
  **Superseded 2026-11-09:** both repositories are AGPL-3.0-only now (the relicense of 0.11.0), so the copy carries AGPL-3.0-only
  headers and needs no grant; releases up to 0.10.0 still carry it under Apache 2.0.
- **D3. Replaced on 2026-11-06.** It read: "The cluster replaces ha.md for new work; its NFS lock, ledger and SUSPECT
  state are dropped." The user then decided: "I have been thinking, I still want to keep the NFS implementation."
  So ha.md's NFS failover stays **as a second HA mode** (shared mode) beside this one (replicated mode), for
  production's nodes without local data disks on NFS/ZFS. [design-ha-modes.md](design-ha-modes.md) is the overview:
  both modes run on this design's metadata group (§2), which in shared mode names each volume's owner and epoch; the
  NFS lock, the chained fds, the ledger and the ack gate stay there as the fence on the storage; the client rules,
  streams, forwarding, drop watermark, users and name slots are shared. Everything else here (D1, D2, D4-D6, C1-C25)
  stands for replicated mode.
- **D4. Name slots**: names stay unique in the whole cluster, which keeps the decision of 2026-11-02 (C18, §3.3).
- **D5. Reads from leaders by default**; `REPLICA_OK` per query or per client (C15, §7). The user did not answer this
  one: the recommendation is the default, and the user may change it.
- **D6. The 1.0 room of §11** (format 9 shared with the change feed, the position range in part headers, META
  `requires=`, clients retrying MOVED and UNAVAILABLE, connect strings with several servers) lands in a 0.9.x before
  the 1.0 freeze (build plan step 0). Not answered either; the recommendation is the default, as for D5.

Scope: the replicated hot tier. The metadata group, placement, the write path to in-sync replicas, failover and
fencing, reads, rebuild, the two-servers-down case, room in the 1.0 format and protocol, tests and a build plan.
~~**Not here**: erasure coding, shard placement, ISA-L, degraded reads.~~ *Reversed on 2026-11-09* by the user
("cluster should support data replication, preferably using erasure code ... Also support replication with 3
replicas", for v0.11.0): erasure coding is a per-volume redundancy mode of this replicated mode,
[design-cluster-data.md](design-cluster-data.md) E1-E23. An EC volume is a volume of this design with m + 1 replicas
of its young data (its log group) plus an erasure-coded tier for its settled partitions, built on §9's boundary; a
`replicas=3` volume is this design exactly. §9 says what the hot tier hands to a settled or cold tier.

Related designs: [design-ha-modes.md](design-ha-modes.md) (the two HA modes, what they share, one control plane, the
combined build plan), [ha.md](ha.md) (shared mode: failover over shared NFS storage, the other HA mode (D3); its
client rules, streams, forwarding and drop watermark are shared with this design, its NFS lock and ledger are shared
mode's fence, its lock arbitration is replaced by this design's metadata group), [design-series64.md](design-series64.md) (ids
`(volume + 1) << 32 | local`; names unique in the whole database), design-cdc.md on branch `cdc-design` (WAL record
version 2 with a per-volume number for every row: the cluster uses the same number), [design-auth.md](design-auth.md)
(users and grants; in a cluster they move into the metadata group).

## Summary

- **Volumes are the unit.** A cluster has many volumes (about 16 led per server). Each volume has 3 replicas on 3
  different servers (and racks, when racks are configured). One replica is the volume's **leader**: it takes the
  volume's writes and is the default for its reads. A series id already names its volume, so routing stays a shift.
- **A small Raft group keeps the map.** 5 servers (3 in a cluster of 3 or 4) run the user's sans-IO Raft core
  (intellistream-objects `src/raft`, copied into tsdb). It stores members, volumes, replicas, leaders, epochs, the
  in-sync sets, name slots and users: kilobytes, written only when something changes. No row ever goes through it.
- **Inserts are replicated by the leader, Kafka style.** The leader sends its WAL bytes, unchanged, to the volume's
  in-sync replicas while it writes them itself. A write is acknowledged when every in-sync replica, the leader
  included, has it on disk. Large inserts, deletes and replaces: the leader writes the part files once and sends the
  files; every replica commits them under its own block numbers.
- **Nothing is visible before it is committed**, on any replica. So a crashed leader never leaves data behind that
  the others lack in their parts; an unacknowledged tail of its WAL is cut when it comes back.
- **The in-sync set shrinks on failure** through the Raft group, which only accepts a change from the volume's current
  epoch. A deposed leader can therefore never acknowledge again: it needs either every in-sync replica (the new
  leader refuses it) or a smaller set (the Raft group refuses it). Clocks play no part in that.
- **Failover**: a server that misses heartbeats for 3 s is down; for each volume it led, the Raft group picks the
  in-sync replica with the longest log, raises the epoch, and clients follow TOPOLOGY and MOVED as in ha.md §9.
  Writes to those volumes pause for about 4 s; every other volume does not notice.
- **Two servers down**: every volume keeps at least one in-sync replica, so writes go on. A volume that lost two of its
  three replicas is acknowledged on one disk until a new replica has caught up (D1).
- **Rebuild** copies a replica's parts by hard-linked snapshot from the volume's leader (R4: §8.1), throttled, then
  catches up from the leader's WAL. A server back after a short outage only catches up.
- **Cold tier boundary**: a settled, idle, old partition is handed to a cold tier through four calls (put, read
  range, delete, list); every replica keeps the partition's granule index on local disk, so statistics-only queries
  stay as fast as today.
- **For 1.0**: the WAL record with a position number (shared with the change feed), a position range in part
  headers, a `requires=` line in META that refuses unknown features, and clients that retry on the two reserved
  failover statuses. The embedded library and a single tsdbd stay as they are.

## Assumptions (decisions the user may change)

| # | Assumption | What changes if it does not hold |
|---|---|---|
| A1 | **Shared-nothing.** Each server has its own disks; the cluster does not use the NFS/ZFS servers. | With shared storage, ha.md (one copy, failover by lock) is cheaper. Since 2026-11-06 both are kept as the two HA modes, one per deployment, on the same metadata group design (D3, [design-ha-modes.md](design-ha-modes.md)). |
| A2 | **Writes go on with two servers down, and no acknowledged write is lost** when up to two servers and their disks are lost. Hence: replication factor 3, acknowledge only after every in-sync replica has the write durable, and an in-sync set that shrinks on failure (Kafka's ISR). | A minimum in-sync size of 2 (a per-volume option, D1) or a replication factor of 4 trades availability or disk for safety against a third loss. |
| A3 | **Design now, build after the 0.9.0 tag**; the 1.0 format and protocol leave room (§11), so the cluster arrives in a 1.x without a break. | If the cluster must be in 1.0, the build plan (§14) moves before the freeze. |
| A4 | The servers are in one data center, 25 GbE or faster between them, round trip below 100 µs, NVMe with `fdatasync` around 0.7 ms (the README's drive). | Across sites, every small insert pays a WAN round trip. |
| A5 | Clocks are disciplined by chrony or ntpd with a bounded slew rate (500 ppm, chrony `maxslewrate 500`). Only read leases depend on it (§7); write safety does not. | Leader reads must confirm leadership per read (one round trip) instead of a lease. |

## Decisions

| # | Decision | Rejected | Why |
|---|---|---|---|
| C1 | **The volume is the unit** of replication, leadership and placement, as in ha.md D1. A cluster has many: by default 16 led per server (128 on 8 servers), so a lost server's work and its rebuild spread over all the others. | One volume per server; per series; per partition | A series id names its volume (series64), so routing needs no table beyond volume to replicas. One volume per server would put a dead server's whole load on its two replica holders, and rebuild from two sources. Finer units would need a map the size of the data. |
| C2 | **Metadata in a Raft group of 5 voters** (3 below 5 servers; at most 5 at any size; *amended 2026-11-09*: 2m + 1, at most 9, when a volume is erasure coded with m > 2, [design-cluster-data.md](design-cluster-data.md) E8). Other servers are not Raft members: they follow the applied state through a watch stream from any voter. | etcd or ZooKeeper; every server a voter; the NFS lock of ha.md | The user ruled out an external coordinator (ha.md D2). More voters only slow commits. A shared-nothing cluster has no shared lock. 5 voters survive 2 losses, which is the requirement. |
| C3 | **The user's Raft core**, copied into `src/raft/` from intellistream-objects at a recorded commit, under Apache 2.0 by the owner's grant (D2, 2026-11-06; §2.3). | Writing a new Raft; linking the other repository | It is sans-IO, tested by a seeded simulator with crashes, torn disks and partitions, has pre-vote, check-quorum, learners, leader transfer and a durable floor. A copy keeps tsdb's build self-contained; a script re-syncs it. |
| C4 | **Raft is not on the insert path.** Each volume leader replicates to its in-sync set directly (§4, §5). | Raft per volume; majority quorum writes | The user's decision. A majority of 3 cannot write with 2 replicas down; an in-sync set can. |
| C5 | **The replicated log is the leader's WAL, byte for byte**, in the same segments, plus marker records for everything that is not rows (§4). | Each replica re-framing rows into its own WAL; shipping client frames; a separate control log | Identical bytes need no re-encoding, the existing record checks hold unchanged (they bind a record to its segment and offset), and a replica's memtables match the leader's, so "flush through segment S" means the same everywhere. |
| C6 | **One position counter per volume**: the feed number `fno` of design-cdc.md (WAL record version 2). Commit points, catch-up, read tokens and the change feed all use it. | A separate replication sequence number | One number, one WAL format (format 9), and the feed and replication agree on order by construction. |
| C7 | **Durable on receipt, applied only up to the commit point**, on every replica including the leader. Applying means: rows visible to queries, a memtable flushed, parts listed, a dictionary appended. | The leader applying at once, as today | Parts never hold uncommitted rows, so a returning ex-leader only cuts a WAL tail. The engine already has the mechanism: in sync mode a row is visible only once the WAL is synced up to it (`mt_collect` with `visible`). |
| C8 | **Large inserts, deletes and replaces: the leader writes the parts and ships the files**; the replicas store them pending, a marker commits them, and each replica commits them under its own block numbers (§5.2). | Replicas encoding the rows themselves | Encoded parts are about 1.2 bytes a row against 20 in a WAL row: 15 times less network and no encoding CPU on replicas. Block numbers live only in file names (part.c:21, 782), so the file bytes do not depend on where they are committed. |
| C9 | **Each replica flushes and merges on its own.** Replicas are logically equal (same rows, same answers), not byte equal (§5.6). | The leader shipping merged parts; merges as log commands | Shipping merges costs the network several times the compressed ingest per replica. Merges as commands would stall a replica's apply behind a merge of minutes, or need out-of-order apply. |
| C10 | **Only the leader decides** anything that depends on a clock or on local state: class switches, the retention clock (`NOW` markers), retention limits, drops, series and state creation. Replicas apply the markers (§5.4, §5.5). | Replicas deciding on their own clocks and histories | Two replicas deciding a class switch or a cutoff differently would answer differently. |
| C11 | **Commit = every in-sync replica has it durable.** The in-sync set (ISR) changes only by a Raft commit that names the volume's current epoch. The minimum ISR is 1 by default, 2 per volume as an option (D1, 2026-11-06). | Majority quorum; the leader changing the ISR on its own | With the ISR in Raft and conditional on the epoch, a deposed leader can never shrink its way to an acknowledgement (§6.3). |
| C12 | **Failover by the Raft leader**: a server is down after 3 s without a heartbeat; the new volume leader is the reachable ISR member with the longest log, after it has been fenced; the epoch rises. No unclean election: a volume whose ISR is all down waits. | Electing any live replica; client votes | Only an ISR member is known to hold every acknowledged write. |
| C13 | **Write safety uses no clock.** Clocks bound only how long a deposed leader may still answer reads (a lease, §7.1). | A time-based write fence | ha.md D11, and the Raft core's own rule: a wrong drift bound must cost at most a stale read. |
| C14 | **A returning replica cuts its divergent tail** by the epoch history (Kafka's leader epochs, KIP-101), then catches up (§8.2). | Rebuilding every returning replica | A server back after minutes would otherwise copy its whole data again. |
| C15 | **Reads go to the leader by default** (D5); any in-sync replica serves them on request, with a position token for read-your-writes (§7). | Any replica by default | A stale read by default surprises; leaders are spread evenly, so reads are spread too. |
| C16 | **QUERY_MULTI over several servers**: the client splits it per leader in direct mode and merges the replies by index; the entry server does it in simple mode. Each volume answers from its own cut (§7.3). | One snapshot across volumes | There is no cluster-wide instant without a global clock or a round of coordination per query. |
| C17 | **Clients, streams and forwarding as in ha.md** §9 and §9.1: a node list, TOPOLOGY, direct mode by default (D39), streams `(session, vol)` with `seq` and `attempt` (D13, D31), one hop of forwarding (D29, D30), MOVED and UNAVAILABLE, resends in order by time budget. | New client rules | They were designed for exactly this: a volume whose writer moves. Only TOPOLOGY's content changes. |
| C18 | **Names stay unique in the whole database** (decided 2026-11-02, confirmed with D4 on 2026-11-06) through **name slots**: a name hashes to one of 65,536 slots; each slot has a home volume, whose leader serialises creation of the slot's names and records every one of them (§3.3). | A name index in Raft; names unique per volume; asking every leader | A billion names do not fit a Raft state machine. Per-volume names reverse the user's decision. Asking every leader cannot stop two concurrent creations. |
| C19 | **Placement is explicit** in the metadata: replica lists per volume, chosen by a balancing rule (distinct servers, distinct racks, even leaders, even pairs) and changed only by moves (§3.2). | Placement computed from the member list (CRUSH, rendezvous hashing) | A computed placement moves data whenever membership changes, even briefly. Explicit lists move it only when the operator or a permanent loss says so. |
| C20 | **Rebuild from a hard-linked snapshot** of any ISR member, throttled per server, then catch-up from the leader's retained WAL segments (§8). | Copying only from the leader; replaying a log from the beginning | Spreading sources spreads the load; the WAL is not kept forever. *As built in R4 (D2): the source is the volume's leader; leaders are spread by §3.2 rule 2, so the sources are spread as well.* |
| C21 | ~~**Cold tier: only the boundary here** (§9). A whole partition, settled and idle, is handed over; every replica keeps its granule index locally.~~ **Replaced on 2026-11-09** by [design-cluster-data.md](design-cluster-data.md) E3, E5-E7 and E22: the boundary is now first the volume's own erasure-coded settled tier (a settled partition key's parts, one object per part, by a replace at a cut that needs no idleness), and later an external tier (isod, S3) behind the same calls. | Designing erasure coding inside tsdb now (the rejection of 2026-11-05, reversed by the user on 2026-11-09) | The user moved the cold tier to its own design; isod may serve it over S3 (see Later). Since 2026-11-09 the cluster codes its own settled data (E1). |
| C22 | **Users and grants live in the metadata group** in a cluster; peer links prove the cluster secret (ha.md D35), and a forwarded request carries the user it was logged in as. | A USERS file per server | Login must work on every server, and a password change must reach all of them. |
| C23 | **The replication logic is a sans-IO core** (`src/repl.c`) with its own simulator, as the Raft core is (§13.1). | Testing it only end to end | Truncation, epochs and ISR changes are where replicated logs lose data; a simulator explores millions of interleavings that a test cluster never reaches. |
| C24 | **The cluster is a tsdbd mode** (`--cluster`). The embedded library, a standalone tsdbd and NFS followers stay as they are; a cluster volume refuses a non-cluster open (§12). | A cluster mode in the embedded library | Replication needs peer links, an event loop and timers, which tsdbd has and an application embedding tsdb should not get. |
| C25 | **Two kinds of peer link per pair of servers**: log streams (small, latency bound, zstd-1 compressed) and bulk transfers (part files, snapshots; throttled). | One link for both | A 100 MB part on the same link would hold up every small insert behind it (ha.md D37 for the same reason). |

## Corrections from step 2's simulator (2026-11-06)

Build step 2 (`src/repl.c` and `tests/sim_repl.c`, branch `cluster-s2`) runs the replication rules of this design
against a fake disk that loses unsynced writes, a network that delays, drops, duplicates, reorders and partitions,
and a fake metadata group. Each rule below was found missing or wrong there; the evidence is a mutant (bit n of
`MUT(n)` in repl.c, `build/sim_repl_mut --mutant N`) that plants the old rule and the seed that first kills it, or a
seed of the clean simulator that failed. `build/sim_repl --seed S --trace` replays a seed. At this revision the core
is at 9f2cf49, which kills every planted mutant; its 1,000,000-seed soak found gap 15. The sections named carry the
change.

| Gap | Section | Correction | Evidence |
|---|---|---|---|
| 1 | §8.1 step 5 | While an ISR expansion is in flight, the leader counts the joining replica from the moment it asks the metadata group ("maximal ISR"), so the ISR never lists a member that lacks a position committed in between. | mutant 6, seed 1 |
| 2 | §8.1 step 5 | A learner joins only when its log has reached the commit point **and** the start of the leader's current epoch (its `EPOCH` marker; Kafka's leaderEpochStartOffset rule), not only the commit point right after a failover. | mutant 12, seed 18 |
| 3 | §2.1, §4.3, §6.2, §8.5 | **Replica instances.** Every fresh replica directory gets a new instance id (`rid`); the ISR names each member's rid; fence replies and ACKs carry it; only a member whose rid matches is promoted or counted, and a server never leads an epoch the record gave another instance of it. Otherwise a wiped disk answering a fence (log end 0) could be promoted, or take over its predecessor's epoch. | mutants 13 and 11+13, seed 1 |
| 4 | §6.1, §6.2, §4.3 | **A restarted leader never resumes the epoch it led**: REPL records `led`, and a replica that led epoch e before a restart resigns (`REPL_M_RESIGN`); the metadata group promotes again at e+1. Its sends of e may have outlived its own unsynced log, so a second incarnation would write other records at the same (position, epoch). | mutant 5, seed 1 (seed 2 in the 20,000-seed run) |
| 5 | §6.2 step 2 | The ISR after a promotion is not "the members that answered": slow replies would shrink it to one copy. Superseded by gap 11's rule. | seed 183 (an earlier configuration); mutant 14, the old rule, killed at seed 25 since 9f2cf49 |
| 6 | §6.3 | Reworded: what makes acknowledged writes safe is that the new leader keeps every durable record it has and was in the old leader's ISR. The fence (refusing epoch e's records once fenced) keeps the followers of e+1 from mixing in the deposed leader's records; it is not what makes acks safe. | mutant 2 (no epoch check at all), caught only at seed 1905, through a cut below the applied end |
| 7 | §2.1, §4.3 | The epoch history reaches back to the oldest epoch a returning replica may still hold, bounded by the retained segments, not "the last 64 epochs". | the core's QUERY/ANSWER needs it; no mutant (the core keeps the whole history, 16 bytes per epoch) |
| 8 | §6.2, §6.3 | The promotion's metadata commit is conditional on the **ISR version** as well as the epoch (the basis the fences were sent for); else an ISR change the deposed leader got committed after the fences went out is undone by the promotion. | mutant 10, seed 1103 (seed 2092 in the final simulator) |
| 9 | §4.2 | Driver contracts: `repl_synced` reports what is durable now; a cut, and a SAVE of the REPL state (a fence, `led`, the commit floor), are durable before the next action. | mutant 22 (a raised fence not saved), seed 1, caught by the simulator's check that nothing is sent before an outstanding SAVE |
| 10 | §8.2, §13.1 | What a cut may remove: a replica that has not heard of epoch e+1 and still follows e's deposed leader may cut records that e+1 committed (its leader came from e's ISR without the old leader's tail). Harmless, since it is not in e+1's ISR and cuts again by e+1's history; the property is "a cut never removes an acknowledged record, nor one committed in the cutter's epoch or earlier". | 8 seeds of the 1M-seed soak on 44b352b (43308, 200636, 294653, 478816, 570201, 653518, 756115, 903046), all "node X cuts committed record"; the checker was too strict, fixed in 13081cc (repl.c unchanged), and the 8 seeds run in `sim_repl.sh quick` |
| 11 | §6.2 step 2 | The promoted ISR keeps **every fenced member that did not answer, the old leader included** (it holds every committed position), marked `unanswered`; the new leader drops one that has not acknowledged within a few round trips (`unanswered_ms`), not after `isr_lag_ms`. Dropping the old leader stranded the volume when the promoted member then lost its disk although the old leader held every acknowledged write. D1's operator wait is then reached only after a leader's own shrink. | review of cluster-s2, seed 76; mutant 34 (the old promotion), seed 35; mutant 37 (no drop) in `test_repl unanswered`; stranded in 1.1% of runs, about 4% with slow syncs |
| 12 | §4.2 | The core does not trust the driver's sync end: a sync issued before a cut that finishes after the replica wrote those positions again (from a new leader) does not cover them. The core keeps the written end at issue, lowered by cuts; durable = min(end, sync end, written). | mutant 35, seed 10 (naive driver); `test_repl sync_cut` |
| 13 | §8.1 steps 3-4, §8.3 | **The snapshot path is part of the core**: the log is [start, end]; a position below start is "not retained" (never an error); the leader tells such a replica to install a snapshot (repeated until it catches up; a replica that already has the position answers with an ACK); a replica installs the leader's applied state P only if P is above its log end and reopens with start P+1. Segments are deleted only at or below the saved commit floor. Without it one returning replica fail-stopped every leader in turn. | mutant 36, seed 1; seeds 75881, 3865, 25133 (a stale notice that stalled); `test_repl trim`, `cut_applied` |
| 14 | §4.3, §8.5 | **Restored directories.** A replica directory restored from a backup or a ZFS snapshot keeps its rid but rolls back `led`, its log and its fence: it could lead an epoch a second time, be promoted with fewer records, or have the leader count ACKs it no longer holds. Decided: a restore is a lost disk (the operator rule), enforced where the system can see it by an open generation registered with the metadata group (§8.5). | review of cluster-s2, seed 6 (the double lead); the rest is reasoning, not yet simulated; the core now fails a follower that sees two records of one epoch at a position |
| 15 | §6.2, D1 | The wait for an operator after a leader's own shrink: the metadata group cannot tell whether the lone leader acknowledged anything after the shrink, so promoting the dropped member is an unclean election (D1 holds). Stated in §6.2, with the safe case (nothing acknowledged after the last shrink); a shrink's `ISR_CHANGE` carries the leader's commit point so `force-leader` can show which replicas hold everything up to it. | 1M-seed soak of 9f2cf49, seeds 299557 and 436347; about 0.5% of simulated runs end in this wait, all after a shrink |

What these ask of build step 1's metadata state machine (rids in the ISR, `unanswered`, promotions conditional on the
ISR version, an uncapped epoch history, replica open generations, resignations, the commit point in a shrink) is
listed with the other amendments of the running cluster-s1 track in [design-ha-modes.md](design-ha-modes.md) §7.1,
items 15-22.

## 1. Words and roles

- **Server** (node): one `tsdbd --cluster` with its own disks, a node id and an advertised address.
- **Volume**: as today, one engine directory (an `eng`), identified by its number, which is part of every series id.
  In a cluster a volume has a name and a number given by the metadata group, and 3 **replicas**, each a directory on
  one disk of one server (`<data>/v<number>/`).
- **Leader** of a volume: the replica that takes its writes and decides its clock-dependent questions. **Epoch**: a
  number the metadata group raises each time a volume gets a new leader.
- **ISR** (in-sync replicas): the replicas that have every committed record of the volume, leader included. A write
  is acknowledged when every ISR member has it durable.
- **Learner**: a replica being built or catching up; not in the ISR.
- **Metadata group**: the 5 voters of the Raft group, and its **Raft leader** (not to be confused with volume leaders;
  any server can be both).
- **Position**: the per-volume number of a row or marker (`fno`, C6). **Commit point**: the highest position every
  ISR member has durable. **Log end**: the highest position a replica has durable.

## 2. The metadata group

### 2.1 What it stores

| Item | Content | Size |
|---|---|---|
| Cluster | uuid, format version, settings (replication factor, minimum ISR, timeouts, throttles) | < 1 KB |
| Members | node id, advertised address, peer address, rack, power feed (M20 of design-ha-modes.md), disks, state (up, down, draining, out), incarnation | about 200 bytes a server |
| Volumes | number, name, uuid, replicas (node, disk, instance id `rid`, open generation, state: learner or member), preferred leader, current leader, epoch, ISR as (node, rid) pairs with an `unanswered` mark per member, ISR version, epoch history (epoch → first position, every epoch back to the oldest a replica may still hold; *corrected 2026-11-06, gaps 3, 7, 11, 14*) | about 150 bytes plus 16 per epoch; 128 volumes: about 25 KB |
| Name slots | 65,536 entries: home volume, and the earlier homes of a slot that moved | 128 KB plus history |
| Users | design-auth.md's records (verifiers, grants) | about 200 bytes a user |
| Cold tier | its kind and settings (§9) | < 1 KB |

Everything fits in memory many times over; a snapshot is written as one file.

**Write rate.** Nothing in steady state: heartbeats are not entries. A server failure is one entry for the member
and one entry with every affected volume's new leader and ISR. An ISR change, a replica move, a volume or user added:
one entry each. Tens of entries a minute at worst, against a core that commits thousands a second.

**What it does not store**: rows, positions, commit points, part lists, series. Those change a million times a second
and stay with the volumes. (Two positions do go in, each written only with a rare entry: an epoch's first position
in the epoch history, and the leader's commit point in a shrink of the ISR, gap 15, §6.2.)

### 2.2 How it runs

- Voters: the first 5 servers by default, on 5 different racks and power feeds when there are 5 (power feeds since
  2026-11-06, design-ha-modes.md M20; a member records both, `--rack` and `--power-feed`). If a voter is down for
  `voter_replace_s` (10 min), the Raft leader replaces it with a healthy server: added as a Raft learner, promoted
  when caught up, then the old voter removed (the core's `raft_change`). So the group survives losses one after
  another, not just two at once.
- Every other server holds a **watch stream** from a voter: the applied entries in index order, from a given index,
  or a snapshot first if that index is compacted. A server's copy is therefore at most one message behind; it answers
  TOPOLOGY from it. Staleness is safe because every request a volume leader receives carries the epoch, and every
  replica checks epochs (§6.3).
- **Heartbeats** go from every server to the Raft leader every 500 ms (in memory, not entries): node id, incarnation,
  the volumes it leads with their epochs, and a summary of what it cannot reach. The answer carries the lease (§7.1).
  A heartbeat also names the server's advertised and peer addresses: when a restart moved them (another port or
  host), the Raft leader records the new ones (MEMBER_ADDR, with the up of the new incarnation; never another live
  member's peer address, never an earlier run's). Every server keeps the voters' peer addresses in its `meta/NODE`
  as seeds, rewritten when they change, so that a restarted server can find the group before anyone reaches it.
  A learner whose core a leader's message started has no configuration until its first image arrives; it sends its
  heartbeats to that leader meanwhile, or a slow install would get it marked down and removed, never to be heard again.
- **Peer links** (`server/cluster.c`, step 1) prove the cluster secret both ways in a handshake whose MACs cover
  everything either side claims (HELLO's body with the node id, uuid, identity, nonce and peer address, and
  HELLO_ACK's fields): a relay that changes a claim fails. Every frame after it carries an HMAC tag under a key per
  direction, derived from the secret and that transcript, over a sequence number per direction: someone who relays
  a handshake (say, an operator's `tsdb cluster status` sent to the wrong address) can read what follows but not
  write, reorder or replay into it. Before the handshake a frame is at most 512 bytes, so a stranger cannot make a
  server buffer more than that per connection. The secret file must be a regular file readable by its owner only;
  `tsdb cluster secret FILE` makes one (32 random bytes, mode 0600).
- **Identity.** Each server makes a random identity (`meta/IDENT`) at its first start, and the member record keeps
  it. A server that claims a member id whose record names another identity is refused at the handshake, so two
  servers can never run as one member (a copied `meta/NODE` included). `node add` asks the new server for its
  identity (PROBE), commits MEMBER_ADD with the next id and that identity, and only then sends JOIN, on which the
  new server writes `meta/NODE`: an id exists in the log before any server holds it, and a leader change in the
  middle cannot hand it out twice. A repeated `node add` of the same server answers with the same id.
- **Crash during a snapshot install.** The core resets the log to the image's index before the image is applied.
  So a server first writes the image it was sent, durably, to `meta/snapshot.install` (checked: its applied index
  and term are the message's), and only then hands the message to the core; a failed write drops the message (the
  leader sends it again). A server that boots takes a kept image that is ahead of its snapshot before it opens
  the log (a leader's image is committed state), then makes the log fit it: a log that ends below the image, or holds
  another entry than the image's at its index, is dropped and started again on the image (every entry in it is
  covered by the image, or can never commit). So a crash anywhere in the core's reset (the floor lowered, the
  segments deleted newest first, the new segment made) boots the same way: a prefix of the old log that ends below
  the snapshot, a lone new segment whose header is not durable, and no segment at all are all the same install cut
  short, never a refused start and never a voter that forgot entries it had acknowledged (the simulator checks
  both, and that the log covers the store at every boot). Without a kept image that fits a log based past the
  snapshot (damage) it fences its vote at the log's last entry, drops the log and the snapshot, and
  waits for a new image from the leader (the reseed). The reseed is only the fallback: a fenced voter counts as
  missing until a leader sends it an image, so a group that needs its vote to elect that leader stays without one.
  A snapshot whose directory fsync fails after the rename is fail-stop. Snapshots are
  taken only over a synced log (the syncs run inline, before the snapshot): an image past the synced log would boot
  a core whose commit is above its last entry, which the core cannot fill.
- **Watchers** rotate to another voter when the commit index they hear in heartbeat answers stays ahead of what
  their stream has applied for a node timeout, so a hung or cut-off voter cannot keep one stale.
- **Failure detection** is the Raft leader's job (§6.1). A new Raft leader first waits one lease length before it
  declares anyone down, since it does not know when leases were last granted.

### 2.3 Using the user's Raft core

The core (intellistream-objects `src/raft`, read at c9c938e9) is a fit:

- **Sans-IO.** `raft_step`, `raft_tick`, `raft_propose` go in; `raft_next_action` hands out what to do, in a safe
  order: save the hard state, sync the log, send, apply, restore a snapshot. tsdbd's peer event loop drives it; the
  log syncs run on a worker, as isod does (`raft_log_sync_prepare` / `raft_log_sync_run`), so heartbeats and the
  watch never wait for a disk; a leader whose own sync is outstanding for 2 s hands leadership on. In shared mode
  (design-ha-modes.md M11) the log is on a local disk only, never NFS, and a log fault ends only the voter role.
- **The log store** (`raft_log.c`): 64 MiB segments in `<data>/meta/raft/`, checksummed records, a two-slot hard
  state, and the durable floor that tells a torn tail from rot in an acknowledged record. That matches tsdb's own rule
  "damage is never silent" (AGENTS.md).
- **What it offers that we use**: pre-vote and check-quorum (a flapping server does not depose the leader), learners
  (voter replacement), leader transfer (draining a voter), `raft_read_index` (a Raft-leader read confirmed by a
  quorum, used for the rare decisions that must see the latest state), snapshots (`raft_compact`, RESTORE).
- **The core's leader lease** (`lease_reads` on, `max_clock_drift_ppm` = the cluster's `drift_ppm`): metadata reads
  still come from the applied copy and are fenced by epochs, but `raft_read_lease` tells the Raft leader that no other
  Raft leader can exist yet, and it grants the volume leaders' leases (§7.1) only while that holds, asked on the clock
  read as the heartbeat is handled (the core answers against the last time it was given, from before any stall of the
  cluster thread). A node that joins boots its core before INIT's settings are applied, with 500 ppm; its lease is
  shortened to the cluster's `drift_ppm` when it grants (`core_lease_until`). The clock is `CLOCK_BOOTTIME` (a suspend
  counts). The core then keeps a restarted voter quiet (no votes) for one election timeout.
- **The simulator** (`raft_sim.c`) runs the real core against a fake disk, clock and network. tsdb's metadata state
  machine is plugged into it (§13.1).
- **Limits**: `RAFT_MEMBERS_MAX` is 16, which is why non-voters follow a watch stream rather than join as learners.

How to bring it in: copy `raft.[ch]`, `raft_log.[ch]`, `raft_wire.[ch]`, `raft_sim.[ch]` to `src/raft/` unchanged
(their own style, tabs, so a re-sync is a clean diff), with a small `src/raft/compat.h` for what they include from
isod: `common/util.h`, `common/rng.h`, `common/clock.h`, `common/crc32c.h`, `common/log.h` and `proto/frame.h`.
`tools/sync-raft.sh <commit>` re-copies and records the commit in `src/raft/UPSTREAM`. The intellistream-objects
repository has no LICENSE file; its owner granted copying these files into tsdb under Apache 2.0 (D2, 2026-11-06).
So: each copied file gets the Apache 2.0 header of tsdb's own files, `src/raft/UPSTREAM` names the source repository,
its commit and the grant, [licenses.md](licenses.md) lists the files under "Copied code and data", and
intellistream-objects should get a LICENSE (or a grant file naming Apache 2.0) of its own, so the grant is written
down at the source too.

## 3. Volumes, placement and routing

### 3.1 Volumes

- `tsdb cluster volume add NAME [--count N]` (or the VOLUME_ADD op, superuser) asks the Raft leader, which assigns
  the next free number (below 65,535, as series64 allows), a uuid and 3 replicas, and commits it. Each replica's
  server then makes `<data>/v<number>/` with META holding `volume=N`, `volume_uuid=`, `cluster=<uuid>` and
  `requires=cluster` (§11.1), and opens it as a replica.
- Volumes are still added only by an operator (AGENTS.md "Volumes"). The default at `cluster init` is 16 volumes per
  server.
- There is no root directory in a cluster. VOLUMES, the root SERIES (volume 0) and USERS are replaced by the
  metadata group and by name slots.

### 3.2 Placement

Rules, in order:
1. The replicas of a volume are on 3 different servers; on 3 different racks when racks are configured and there are
   at least 3.
2. Each server leads about V/N volumes (the preferred leader is the first replica in the list).
3. Each server holds about 3V/N replicas, spread over its disks by free space.
4. Each pair of servers shares about the same number of volumes, so the volumes of a lost server are rebuilt from, and
   onto, all the others rather than a few.

The Raft leader computes changes with a deterministic greedy pass over these rules and carries each out as a **move**:
add a learner on the target, let it catch up (§8), add it to the ISR, then drop the old replica from the list. A
move never lowers the number of in-sync copies. Moves happen when a server is added (`tsdb cluster node add`), drained
(`node drain`), or declared lost (`node out`, or down for `out_after_s`, 30 min by default; *renamed
`rebuild_after_s` on 2026-11-09, with operator holds and a mass-OUT guard*, [design-cluster-data.md](design-cluster-data.md)
E12; an EC volume moves its log replicas this way and its stripe positions by §6 there).

*Built in R4 (2026-11-24) and completed in R9 (2026-11-27).* R4 built the moves as an operator's verb (`tsdb cluster volume move PEER V --log
--from A --to B`) and `tsdb cluster replica reset` (§8.5). R9 built the pure greedy placement, timeout and balancer
modules (`server/pout.c`, `server/place.c`, `server/balance.c`, driven once a second on the Raft leader by `place_duty`
and deterministically by `tests/sim_place.c`): automatic DOWN-to-OUT timers (`rebuild_after_s`, `opening_hold_s`,
`failstop_out_s`, bounded operator holds <= 24 h, computed mass-OUT guard `out_guard_pct` / `out_guard_hold_s`),
per-replica `LOCAL_FAULT` replacement (D6), automatic re-placement after `node out`, `node drain`, `node replace` and
OUT in endangered-first margin order with E9 rack survivability, stripe position moves (`volume move PEER V --pos P --to
B`, `server/cnode.c`), and the greedy balancer (`server/balance.c`, live setting `balance` on by default, `tsdb cluster
balance [--apply]`, 5% concurrent / 25% automatic plan cap, paced by `balance_mb_s`, yielding to any active rebuild and
leaving R4's `leader_balance_s` untouched when non-zero). No verb changes a volume's copy count directly except online
redundancy conversion (R10 `volume redundancy`).

**Leader balance.** When a server comes back and its replicas are in sync again, leadership moves back to the preferred
leader with a planned transfer: the old leader stops admitting writes to that volume, waits until the target's log end
equals its own, and the Raft leader commits the new leader and epoch. Nothing is cut.

*As built (r4-transfer, 2026-11-24; server/rtransfer.c the volume leader's side, server/ctransfer.c the Raft leader's):*
TRANSFER{volume, epoch, target} goes to the volume leader, which refuses every record from then on (client rows and the
engine's own markers, as the lease refusal does: UNAVAILABLE PROMOTING, retry after about 50 ms, a definite refusal) until
the commit point is its written end and the target acknowledged that end durable; READY{end} then goes to the current Raft
leader (resent), and the one that holds the transfer promotes the target with that end as the grant's floor (`target`, `min_end`: the target or nobody, every member's
fence answer counted). A drain longer than `transfer_wait_ms` admits again; after READY only a CANCEL, a lost epoch or a
hard cap of 10 x `transfer_wait_ms` (counted as "admitted blind") do. TRANSFER, CANCEL and READY carry a transfer id that
increases across Raft leaders (term << 32 and up): a CANCEL ends only the transfer it names or an earlier one, a new Raft
leader cancels every earlier term's at its first round, and a READY of a transfer the Raft leader does not hold is answered
with a CANCEL of that id. The write pause measured under 4 writers is p50 about 700 ms, p99 about 1 s (100 transfers,
mean 310 ms per transfer, 0 refused writes lost or applied, 0 cuts): the drain's 50 ms refusals, the target's 200 ms
FENCED-to-PROMOTING window and the clients' MOVED delay, not the drain itself. The balance (`leader_balance_s`) moves a
volume back to rep[0] once the Raft leader has seen it up and in the ISR without a break for the hold (a round that sees
it not UP, or not heard within `node_timeout`, starts the hold again: a member whose heartbeats flap stays in the ISR,
and a hold from its ISR join alone sent the volume back to it after every failover a cut made; `test_cluster
balancehb`, mutant `balanceupbreak`), one transfer a second cluster-wide and one per server,
with a backoff per target after a failure (from `leader_balance_s`, doubling up to 600 s). `leader_balance_s` is 0, off,
by default (D15, the default taken on 2026-11-22), until the pause above has been measured on real servers: the figures are from
one machine's loopback, and a promotion that reads a gigabyte of kept segments is not among them.

*As built (r4-move, 2026-11-24; server/cmove.c on the Raft leader, the DROP_MEMBER command in server/rset.c):* `tsdb
cluster volume move PEER V --log --from A --to B` proposes REPLICA_ADD(V, B, fresh rid, `replaces` = A) and answers at
once; the duty then drives every volume whose record has a learner with `replaces`, so a new Raft leader resumes the move
from the record. Steps, each retried every second while its condition holds: wait until B is in the ISR, noting the ISR's
size before B joined (`min_isr`; from the records the duty saw, or the replication factor when it resumes without them);
if A leads, a planned transfer first (to a good ISR member: rep[0] when that is neither side of the move, else B,
else any other good ISR member, preferring UP over DRAINING; if none is in the ISR, the move waits and takes back any
earlier leave order); then VOLCMD DROP_MEMBER{V, epoch, A, min_isr} to the volume leader, whose core asks for the
ISR without A (`repl_leave`) only while that keeps at least `min_isr` members and never asks for A again; once that ISR
is committed, REPLICA_REMOVE A, conditional on the epoch, which puts B in A's slot. `--cancel` removes the learner and
sends `repl_leave(-1)`; the volume leader also clears a leaving member itself once its record names no member moving
in (a cancel's DROP_MEMBER(0) is not resent after the REMOVE applied). A move a Raft leader resumes after B joined
waits for the ISR without A to reach the replication factor (the original leader's smaller pre-join size is not in
the record), so with another member down it waits until that member is back or lost for good (below). Crash points
`move-added` and `move-shrunk`; STATUS lists the moves running with step and age.

*A cancel that its Raft leader did not live to finish* (Specular's D-36). The cancel is in that Raft leader's memory
only, and the next one resumes the move forwards. The volume leader does remember: after the cancel's DROP_MEMBER{B}
it counts B as leaving, never asks it back into the ISR, and forgets that by itself only once the record has no B. A
resumed move whose B is not in the ISR therefore sends DROP_MEMBER{0}, nobody leaves, every second until B has joined;
0.13.0 did not, and the volume kept its extra copy and its move for ever, with no other move or balancing of it.
`test_cluster moveforget`, mutant `movekeepleave`.

*A cancel whose old member dies* (Specular's D-38). A cancel after B joined takes B out of the ISR again, and like
every shrink of a move only while that keeps `min_isr` members, the size before B joined. When A dies meanwhile, it
falls out of the ISR and does not come back, so the ISR without B never has that size again. Once A's copy is lost for
good (its server is OUT or DESTROYED, or the copy has reported `LOCAL_FAULT` for `failstop_out_s`) and B is in the ISR,
the cancel is dropped, with a line in the log, and the move finishes: B is as good a copy as any, and A's slot is what
it was to fill. While A is only DOWN the cancel waits: it may come back. The two rules must judge A alike: a shrink
does not wait for a lost copy (below), so a cancel that went on would give B up for a copy that is gone.
`test_cluster movecanceldead movecancelfault`, mutant `movekeepcancel`.

*A move that loses its third copy* (Specular's D-18 and the first case of D-38). Once B has joined, the move waits until
the ISR without A has `min_isr` members. When another copy C of the volume is lost at that point, or a Raft leader
that resumes the move takes the replication factor for `min_isr` while C is away, the ISR never has that size again:
C on a server that is out of the cluster, or C failed on a server that is up, is given a new home by another move, and
a volume has one move at a time; C damaged is reset by the healing, which left a volume with a move alone. Each waited
for the other, a cancel waited the same way, and an operator could end it only where C's server was still there. Two
rules end it:

- A shrink does not wait for a copy that is lost for good (`shrink_min` in `cmove.c`): one that is not in the ISR and
  whose server is OUT or DESTROYED, or that has reported `LOCAL_FAULT` for `failstop_out_s`, which is when the planner
  gives it a new home (not while an operator holds its server). The ISR keeps the size it had before B joined, less
  such copies, and never fewer than the volume's `min_isr`, with one exception: a cancel whose B is itself damaged or
  lost ends all the same, for C gets its new home only after it. The move still takes no copy away: without it the ISR
  would be as small, for it is C that was lost. C's new copy is started as soon as the move has ended. While C's
  server is only DOWN the move waits, for it may come back.
- A move, or a cancel, whose A and B are both good then stays with both where the ISR without one of them would be
  below `min_isr`: writes go on with the two, and they would be refused without. STATUS and the log say so (`...,
  waits: node 3's copy stays, without it the ISR has 1 member and it must keep 2`). It ends when C's server comes back
  (`test_cluster movecancelmin`, mutant `movecancelsmall`). When it never does, nothing in the cluster can end it, for
  a volume has one move at a time: STATUS names the way out, `volume move ... --cancel --force`. B leaves then, no write
  is taken until C's copy has its new home, and that is started at once (`test_cluster movecancelforce`).
- A damaged C out of the ISR is reset as soon as B is in the ISR (`any_other_learner_or_move` in `cheal.c`): B's copy is
  complete then, and no two copies of a volume are ever filled at once. C joins again, and the move ends as planned.

`test_cluster movethirddead movethirdfault movethirddamaged`, mutants `movekeeplost healwaitsmove`.

*A move whose new copy is damaged* (Specular's D-43). That the ISR has enough members without A says nothing about
them: a copy whose scrub found a bad granule stays in the ISR until the leader takes it out. The move removed A, the only
good copy, for a damaged B, and handed B the lead before that. Now no step takes a good copy out of the volume, nor the
lead from a good copy to a damaged one, unless enough good ones stay in the ISR without it (`keep_out` in `cmove.c`): at
least one, and `min_isr` of them where the volume has as many copies that are not lost for good. *Good* is a member of the
ISR on a server that is UP or DRAINING, heard now, whose report of this very instance (rid) says OK: not heard yet, as
right after an election, is not good. The move, its transfer and the healing ask this one rule (`cl_copy_good` in
`cluster.c`): a copy that is good enough to wait for and not good enough to lead or to heal from is a wait without an
end. It is asked again at every step up to the REMOVE itself, for a cancel (which takes B out) as for a move:

- The transfer goes to the preferred member, B, or any other one with a good copy, first to one whose server is UP;
  with none, A keeps the lead.
- A server that is being drained keeps its duties until its copies are gone: its copy may lead again and the damaged
  one is made anew from it, and then the drain goes on. (An operator's `volume transfer` and the leader balance still
  take only a server that is UP.)
- A server that is OUT but runs (`node out` of a live one) counts for the healing, never as a leader: no client is
  sent to it, so its lead would be an outage as long as the refill of the damaged copy. Where another good copy is
  there to lead, the volume heals by itself. Where the OUT server has the last good one, the move waits and B leads
  on: a query that meets the damage fails (with `verify_checksums` off it may answer wrong values, as from any damaged
  copy). STATUS adds `node 1 is out of the cluster: start its server again and the others are made anew from it`. A
  cancel, which would leave the volume on A, is dropped, and the log says so. While A's server is stopped for that
  start, its copy still counts for `rebuild_after_s`, and a new Raft leader takes no copy for lost before it has heard
  everybody once.
- While the move waits, its DROP_MEMBER names the damaged copy instead of A, if the ISR without that one still has
  `min_isr` members, all of them good, and else nobody. The order has to come from the move: the volume leader's own
  removal of a damaged follower uses the same slot of the core (`repl_leave`) and stands back while a move runs
  (`damaged_leader_sync_locked`). Out of the ISR the copy is reset by the healing, B joins again, and the move goes on.
- If A had left the ISR already, the order that names nobody lets it back in, and the lead goes back to it.
- With too few good copies for a reset, the move waits with A in place: STATUS names the copies that are missing
  (`..., waits: node 0's copy stays, without it the ISR has 1 good copy of 2 (node 3 is damaged)`), the log says it
  once, and `--cancel` ends the move with A as the copy that stays.

A itself is not kept when it is damaged, lost for good or a learner, so a move that gets a volume off a bad copy
goes on as before. `test_cluster movelastgood movelastmin movelastdrain movecanceldrain movelastout movedrainmin
movedrainthird moveoutmin`, mutants `movelastgood transferuponly healuponly moveoutlost`.

*A stale leave order left behind by a cancel* (Specular's D-47). When a cancel (or a move before its cancel) had already
told the volume leader to drop a member, that `DROP_MEMBER` order could still be in flight when a new Raft leader resumed
the move forwards (after seeing B in the ISR) or when the operator cancelled while A was leaving. Once the target left
the ISR on that order, the old transfer rule only ever tried the other side of the move and never cleared the leave, so
the move hung for ever. Now:

- A cancel (`cmove_admin` and `cmove_cancel_auto`) immediately sends `DROP_MEMBER{0}` to the volume leader so any earlier
  order to leave is cleared at once. A repeat `--cancel` (or `--cancel --force`) while a cancel is already running is
  accepted even if the old member temporarily left the ISR on an in-flight shrink.
- When a move's transfer finds the preferred target outside the ISR, `transfer_target` falls back to any other good ISR
  member (whose fresh leadership clears `r->leave`), and if no other good ISR member exists (e.g. a 1-copy or degraded
  2-copy volume), `wait_with_out` sends `DROP_MEMBER{0}` every second so the target rejoins.
- When B's copy is reset while a move runs (`cmove_duty`), `m->mine` is cleared so `ST_CATCHUP` sends `DROP_MEMBER{0}`
  and removes any stale `DROP_MEMBER(A)` sent before the reset.

`test_cluster moveresumeleave moveresume1 movecancelleave moveresetleave`, mutants `movetargetfixed
movetransferkeepleave movecancelkeepleave moveresetkeepleave`.

*A move and the healing passing leadership of a damaged copy back and forth* (Specular's D-48). While a third copy is
down so the leaving member cannot yet be shrunk out, a damaged leader (either the new copy B, or the preferred leader
`rep[0]` during another member's move) and the move could fight over leadership: `cheal.c` handed leadership to the first
good member in `rep[]` (which could be the leaving member), and `cmove.c` handed leadership from the leaving member right
back to the damaged copy. Now `transfer_target` never hands leadership from a good copy to a damaged one, and `cheal.c`
asks `cmove_leaving` so it prefers a healthy non-leaving ISR member over the leaving member (falling back to the leaving
member only when it is the only healthy ISR copy).

`test_cluster moveleadflap moveprefflap`, mutants `movetransferdamaged healpickout`.

### 3.3 Routing and names

- **By id**: the volume number is `TSDB_SID_VOLUME(id)`; TOPOLOGY says who leads it. Nothing else is needed.
- **By name**: names are unique in the whole database (series64 decision of 2026-11-02). A name's **slot** is
  `xxh64(name) mod 65536`; the slot's **home volume** comes from the metadata.
  - **Create without a volume** (the Pulsar sink, most clients): the series is created in its home volume. This also
    spreads series over volumes without the client choosing.
  - **Create in a named volume V**: the request still goes to the home volume's leader, which holds the slot's
    creation lock, checks its slot index, creates the series in V through V's leader, and records the name with V's
    id in the slot index.
  - **Slot index**: each volume keeps, for the slots it is home of, `name → id` for every series of those slots,
    wherever it lives, as a dictionary like SERIES (markers in its own volume log, §5.5). For series that live in their
    home volume it holds no extra copy of the name: SERIES is the index.
  - **Lookup by name**: one request to the home volume's leader; it answers from SERIES or the slot index, and asks the
    earlier homes of a slot only if the slot moved.
  - **Slot moves**: when volumes are added, the Raft leader moves some slots to them so new series spread there too.
    Existing series stay where they are, and the new home asks the old one for names it does not know. A move is
    two-phase (design-ha-modes.md M19, verification of 2026-11-06): the old home's leader stops creating in the slot
    under its creation lock and commits `SLOT_FREEZE(s, A, e_A)`, conditional on its epoch; only then does the Raft
    leader commit `SLOT_MOVE(s, B)`, and a frozen slot answers creations with MOVED. The first form ("creations pause
    for one metadata commit") needed the old home to have seen that commit: a leader of A with a lagging watch could
    finish a creation after B had asked A and created the same name.
- **Shared mode differs** (design-ha-modes.md M14, §5.7): its volumes sit on NFS pools that can roll back and be away
  for hours, so it keeps no slot index of other volumes' series. A series is created only in its slot's current home,
  a slot's earlier homes are a chain in the metadata, and a lookup asks them in turn. Everything below holds for
  replicated mode.
- A creation in V and its slot record are two commits in two volumes. The home leader records the name first (a
  reservation with `id = 0`), creates in V, then records the id; a crash in between leaves a reservation that the next
  creation of that name resolves by asking V. The name never exists in two volumes.

## 4. The volume log

### 4.1 What travels

The volume log is the leader's WAL, in WAL record version 2 of design-cdc.md:
`[u32 rows | kind << 28][u32 header check][u64 hash][u64 fno][i64 commit_ms][payload]`.

- **Rows** (kind 0): one group commit, as today. Its `fno` is the position of its first row; its rows take
  consecutive numbers.
- **Markers** (kind 1): everything else, each taking `span` numbers (settled in S0: one for every marker but a
  `COMMIT`, which takes the events it expands into; the cluster only needs the first; payloads in `src/marker.h`).
  The cluster adds these kinds to the change feed's markers (their type numbers are reserved in S0, the payloads
  come with the cluster):

| Marker | Payload | Applied as |
|---|---|---|
| `COMMIT` | op (insert, replace, delete), the pending part files (name, size, xxh64 of the file, header checksum), `F` (flush through segment F first), the keys (series, range) | parts_commit of those files (§5.2) |
| `CLASS` | series, T, class | append to CLASSES (§5.4) |
| `SERIES`, `STATE` | name, type, local id / state code | append to SERIES / STATES |
| `SLOT` | name, id (or a reservation) | append to the slot index |
| `RETENTION` | series, limit | append to RETENTION |
| `NOW` | the leader's retention clock | the replica's `eng_now_ms` (§5.4) |
| `DROP` | `drop_before` time and watermark (ha.md D33) | retire partitions, raise the watermark |
| `COLD` | partition key, object reference, the index file | §9 |
| `EPOCH` | the new epoch and its leader | first record of every epoch |

- **Segments**: the leader's segment names, `wal_<seq>.log`, with the epoch in `seq`'s high bits
  (`(epoch << 40) | n`, ha.md D4), so two leaders never write the same segment name. A replica writes the same bytes
  at the same offsets of the same segment. The record check, which binds a record to its segment and offset, holds
  unchanged.

### 4.2 The rule that makes it safe: durable first, applied at the commit point

Every replica, the leader included:
1. **Writes** a record to its WAL as it arrives (the leader: as it forms it in `wal_buffer`), and makes the files a
   `COMMIT` names durable.
2. **Syncs** with group commit, as today, and reports its log end: the leader to itself, a replica to the leader
   in an ACK.
3. **Applies** records only up to the commit point, in position order: rows become visible to queries, a memtable
   may be flushed only if all its records are committed, a `COMMIT` lists its parts, a dictionary is appended.

The leader computes the commit point as the lowest log end over the ISR and sends it with the next records or within
5 ms. A replica keeps the commit point it last heard in memory and writes it to its `REPL` file at most once a
second (the "commit floor", like the Raft log's durable floor), so that after a restart it applies at once what it
knows is committed and waits for the leader about the rest.

Consequences:
- **Parts never hold uncommitted rows.** Whatever a crash leaves above the commit point is in the WAL only (rows and
  markers) or in pending `tmp_*` files, and a returning replica cuts it there (§8.2).
- **Reads see only committed data**, on every replica. A leader's reply OK comes after the commit point passed the
  write and the leader applied it, so a client reads its own write on the leader.
- In sync mode today, a row is visible once the WAL is synced up to it. The cluster replaces "synced" by
  "committed": the same `visible` boundary in `mt_collect`, fed by the commit point instead of `wal_durable`.
  *Built (r3a-gate):* on a leader (`db->jr`, installed by `eng_leader_attach`, which refuses `wal_sync_ms != 0`) the
  boundary is `eng_visible` = min(`wal_durable`, the commit point the driver gives `eng_leader_commit`). A memtable
  row's lsn is its log number (fno) wherever the WAL is on, a marker's its last one, so `wal_durable` and the commit
  point compare directly (`eng_wal_durable_fno` is the leader's own durable end). `mem_insert` acknowledges once the
  commit point passed its batch (the wait goes through the write wait hook, so tsdbd starts another worker);
  `flush_waiting` writes a sealed memtable only once the commit point passed its last position. `eng_leader_depose`
  refuses every write before it is buffered and ends every wait with an indeterminate result, which is never sent as
  UNAVAILABLE or MOVED (both promise "not applied"), and does not fail the engine. A relog (ha.md 15.5) is refused on
  a leader.

**Driver contracts** (*corrected 2026-11-06, gaps 9 and 12*). The replication core is sans-IO; the engine (step 3)
and tsdbd (step 4) that drive it must keep three rules, which the simulator's naive driver breaks on purpose:
- `repl_synced` reports what is durable **now**, after any cut since the sync was issued, never what the sync covered
  when it started.
- A cut (the WAL `ftruncate` and its directory sync) and a SAVE of the REPL state (a raised fence, `led`, the commit
  floor) are durable before the driver carries out the next action the core hands it (mutant 22, seed 1).
- The core does not trust the driver's sync end anyway: a sync issued before a cut that finishes after the replica
  wrote those positions again (from a new leader) does not cover the new records. The core keeps the written end at
  the time the sync was issued, lowers it at each cut, and counts as durable min(log end, that end, written end). A
  slow `fdatasync` and a fast round trip make it real (mutant 35, seed 10; `test_repl sync_cut`).

### 4.3 The REPL file

One per replica directory, two checksummed 4 KiB slots written alternately (like the Raft hard state): the volume
uuid, the cluster uuid, this replica's node id and incarnation, its **instance id** (`rid`), its **open generation**,
the **epoch history** (epoch → first position), the log start (the first retained position, §8.3), the commit
floor, the highest epoch this replica has seen (its fence, §6.3), and `led`, the highest epoch it has led. Written
with `fdatasync` before the replica acts on a new epoch.

*Corrected 2026-11-06* (gaps 3, 4, 7, 13, 14):
- **`rid`**: 64 bits, never 0, drawn when a directory is made fresh (a new replica, a replaced or wiped disk, a
  rebuild); it never changes for the life of the directory. The ISR names it (§2.1); fence replies and ACKs carry it.
- **`led`**: a replica that finds it led the current epoch before a restart never resumes it (§6.1).
- **The epoch history** reaches back to the oldest epoch whose records this replica still holds (its log start), not
  a fixed count: the leader answers a returning replica's last epoch from its own history (§8.2), and that replica
  may hold any epoch back to its oldest retained segment. Where the history outgrows a slot, the oldest entries below
  the log start are dropped (16 bytes per epoch: a 4 KiB slot holds 247).
  *Corrected 2026-12-23:* a retained log can hold more epochs than that (a cluster whose leadership goes back and forth
  while a member is away). The driver keeps all of them in memory; the stored copy then lacks the *newest*, each of which
  begins in a segment of its own whose number names it, so an open reads them from there. It used to forget the oldest,
  and told a member that returned with one of those that the two logs had nothing in common. The log may be removed only
  up to the last position whose epoch the stored copy tells (`replfile_hist_end`), or both places would lack an epoch.
  And at an open an entry that begins beyond the log's end is ignored: REPL is saved with a new epoch before the epoch's
  first record is on disk, so a power cut in between leaves such an entry, and the volume refused to open with it.
- **The open generation** is raised at every open and registered with the metadata group before the replica takes
  part (§8.5).

## 5. The write path

### 5.1 Small inserts (the WAL path)

On the leader, one group commit:
1. `wal_buffer` assigns positions under `buf_lock` (design-cdc.md §2.1, no new lock) and the writer role writes the
   record.
2. The replication sender takes the bytes from the same buffer and sends them to every ISR replica and learner on
   their log stream, **before** the leader's own `fdatasync`, which runs at the same time.
3. Each replica writes the bytes at the same offset of the same segment, group-commits them with its own
   `fdatasync`, and returns `ACK(log end)`.
4. When the lowest log end over the ISR passes the record, the leader advances the commit point, makes the rows
   visible and answers the clients whose rows it covered.

*The engine's hooks (r3a-gate; `struct jr_ops`, src/internal.h).* Step 1: `admit(fno, span)` runs under `buf_lock`
for every record (a batch of rows, which may join the open rows record, or a marker) before it is buffered and after
everything that can fail; a non-zero return refuses the write with nothing buffered (min_isr, not leading). The driver
calls `repl_write` there under its core mutex, which comes below `buf_lock` (and above `lead_mu`: under it the driver
may call `eng_leader_commit`, `eng_leader_depose`, which takes no `buf_lock` and so may be called from `admit` itself,
and `eng_fail`), and fails the volume if the core's position is not the engine's fno. A marker refused there fails its
call (a DROP retires nothing). Step 2: `bytes(seq, off, buf, len, first, last)` runs in the WAL writer role after its
`write()` and before its `fdatasync`, with the sealed bytes of whole records; it must not block. Step 3: `synced(last)`
runs in the WAL writer role after every sync of the leader's log, in position order (the driver's `repl_synced`, no
polling). Step 4: the driver calls `eng_leader_commit(pos)`. A deposed leader answers a call whose own record was never
appended (a write refused before its append, a flush, a large insert, delete or DROP whose first flush the gate ends)
with UNAVAILABLE; only a call whose record is in the log gets the indeterminate result. A leader's close flushes and
waits for the commit point: a driver whose commit point can no longer move deposes the leader first.

Latency: `max(leader fdatasync, one-way + replica fdatasync + one-way)`; on A4's hardware about 0.85 ms against
0.68 ms today. Throughput: group commit amortises both the local and the remote syncs, as it does today for
concurrent writers. The wire carries 20 bytes a row before zstd-1 (C25); time series compress 3 to 6 times on it.

`wal_sync_ms > 0` (periodic sync) is refused in a cluster, as ha.md D15 refuses it: an acknowledgement would come
before durability.

#### 5.1.1 Data links (C25; `server/peerlink.h`, `server/peerlink.c`)

Per pair of servers, one **log link** and one **bulk link**, each a TCP connection of its own to the peer port (so a
proxy or a firewall sees one port). The dialer sends the cluster HELLO (protocol version 4) with a trailing link kind
(0 metadata, 1 log, 2 bulk); the cluster thread's acceptor checks what it checks for any member (cluster uuid, member
id, identity) and hands the socket and the HELLO body to `peerlink_adopt`, after which a thread of that link answers
the handshake and runs it: the cluster thread never reads or writes a data link. The handshake is the metadata link's
under its own labels (`tsdb-link-s`, `-c`, `-k>`, `-k<`), so the key of a data link is never that of a metadata link
of the same pair. The accepted connection answers the handshake first, touching nothing else (an id, uuid and identity
travel in the clear, so a peer without the secret can claim any); only a peer that passed AUTH takes the (peer, kind)
link over from the connection that runs it, which leaves, and closes a connection of the same peer that was still
waiting for the link. At most one connection runs and one waits per link, and no thread ever joins another: a driver
callback stuck on a volume that is away holds its own thread and descriptor, however often the peer redials. The
handshakes in flight are capped (64), and `peerlink_free` waits for every adopt thread (the acceptor is stopped first).
`plink_send_gen` sends on one connection only (`plink_gen`, or the generation `on_link(up)` ran for); sends are
`PL_E_DOWN` until `on_link(up)` has returned, except from inside it, so the driver's resume logic goes first.

From AUTH on a frame is `[u32 len][u8 type][payload][tag 32]`, the tag `HMAC-SHA256(key of that direction, seq u64 |
type | payload)`, the sequence counting per direction from 0: a frame that was changed, dropped, repeated or reordered
ends the link. Types 1 to 0x6f belong to the driver (replication, r3d-stream) and are opaque to the link; 0x70 and up
are the link's own. Bit 0x80 of a log frame's type says the payload is `[u32 raw length][zstd-1 frame]`; the decoded
size must equal the raw length, which is at most 8 MiB. A frame that is not well formed ends the link
(`tests/fuzz/fuzz_replframe.c`).

Back-pressure: every link has a bounded send queue (8 MiB by default); `plink_send` copies the payload and returns
`PL_E_FULL` (or waits a given time, then returns it) when the queue is full, so a peer that stops reading never makes
the sender's memory grow: its reader thread blocks in the callback, TCP stops the sender, the sender's queue fills.
A sender held back that way (its bytes wait in the socket) is not counted silent, and a receiver never counts its own
callbacks' time against the peer; a sender with nothing queued hears nothing from a receiver whose callback blocks, so
a callback must not block longer than `dead_ms` (the driver gives a slow disk its own queue and thread). A resume
prefix is hashed a megabyte per turn of the link's loop, so PINGs go on meanwhile. A receiver whose data callback fails
tells the sender `DONE{PL_E_IO}` at once: the transfer stops (chunks in flight are ignored) and is not retried, since
the receiver's disk is not a link fault.
A dialed link reconnects with backoff (50 ms doubling to 2 s) after any failure or when nothing was heard for
`dead_ms` (PING every `ping_ms`); the queue of a link that went down is dropped and `on_link` tells the driver, which
resumes from its own state.

Bulk: a file is `fd[base, base + length)`, sent as `BEGIN{file, total, meta}`; the receiver answers `RESUME{offset}`
with the bytes it already holds from the start of that file (it hashes them back from its own copy, so the xxh64 at
the end covers resumed bytes too); then `CHUNK{file, offset, bytes}` of 256 KiB at the rate of a node-wide token bucket
(a constant, 256 MiB/s, until r3d-stream gives it a setting); `END{total, xxh64}`; `DONE{status}`. After a reconnect
the job goes back to the head of the queue and starts from the receiver's offset, at most `max_attempts` connections.
One file at a time per link.

*Backpressure in the driver* (r3d review M3, L1, L2; `server/repld.c`). A link's reader thread copies a frame into the
volume's inbox, which holds at most 64 MiB (`INBOX_BYTES`); when it is full the thread waits up to 0.5 s (well below
`dead_ms`) and then drops the frame: the core sends again what was not acknowledged, so a dropped frame costs time,
never data. The log says "frames are dropped (sent again)" once, and "the inbox is empty again". A bulk file above
16 MiB (`SPILL_BYTES`) is received into a stage file (`stage_s<pid>_<n>.tmp`, `O_EXCL`; the open removes any
`stage_*.tmp` as before) instead of memory, then hashed through a mapping, synced, renamed and its directory synced like
one received in memory. An idle volume sends its empty APPEND (the core's heartbeat) to a peer every 100 ms
(`idle_heartbeat_ticks`), and at once when the commit point moved; every 5 ms tick, as before, made 102,400 frames a
second for 256 volumes with two peers each, now 5,120. The volume's thread runs a due tick before it takes the inbox
(L2), so a full inbox cannot starve the ISR rule; and after each tick the inbox gets a tick's time even when the
next tick is due, so a tick longer than one (a catch-up read of 4 MiB for a peer far behind, on a slow disk) cannot
starve the other peers' ACKs either: the leader dropped a healthy replica for silence while another caught up
(`test_cluster rejoinslow`, mutant `inboxstarve`). Tests: `test_cluster backpressure` (mutants `noinboxbound`,
`nospill`), `test_repl idle_heartbeat`.

### 5.2 Large inserts, deletes and replaces

Today: the writer registers an `lw_fence` for its keys, flushes the memtable if it holds rows inside them, writes
pending parts, and commits them through an intent file under `publish_lock` (part.c:877). Small writes into its keys
wait at the fence until the publish (memtable.c:546-660), which keeps last-write-wins in real time.

In a cluster, on the leader:
1. `lw_enter` as today. If the memtable holds rows in the keys, rotate the segment, and record `F` = that segment.
2. Write the parts pending (`pw_finish_pending`) and fsync them, as today. A large insert's parts carry `wal_seq` 0
   (db.c:917, delete.c:118), so nothing in their bytes depends on the replica.
3. Send the files on the bulk link to every ISR replica; each writes `tmp_<same name>`, fsyncs it and the directory,
   and answers PREPARED. (Files of a few MB each; at 1.2 bytes a row a 10 M row insert is about 12 MB per replica.)
4. Append a `COMMIT` marker (names, sizes, checksums, `F`, keys). It is replicated like any record.
5. When the commit point passes the marker, every replica applies it: flush its memtables through segment `F` if it
   has not already (a replica's segments are the leader's, so this is the same set of rows), then `parts_commit` of
   the pending files under its own `publish_lock` and block numbers.
6. The leader applies it the same way, then `lw_leave`, then replies OK.

The fence is held one replication round longer than today (about 1 ms): only a small write into the same series and
time range of a running large write notices.

Why this keeps last-write-wins: on each replica, records are applied in position order and block numbers are
assigned at apply time. Rows before the marker in the same keys are flushed first (step 5, `F`), so they get lower
block numbers; rows after it in the same keys could not exist before the leader's step 6 (the fence held them), so
they come after the marker and rank above it. That is the same argument as on one server, applied per replica.

Deletes and replaces are the same: the tombstone parts (and a replace's rows) are written by the leader and shipped.

A replica that misses a file a `COMMIT` names (it was a learner at step 3, or it lost a `tmp_` file) fetches it from
the leader before it acknowledges the marker: "durable" for a `COMMIT` means the marker and every file it names. *Added
2026-11-09* ([design-cluster-data.md](design-cluster-data.md) review, durability M4): the leader keeps every file a
marker names, hard linked beside the retained segment that holds the marker, until that segment leaves retention
(§8.3), so a replica catching up finds it even after the leader merged it away; a replica further behind installs a
snapshot. At
open, a cluster replica keeps `tmp_*` files that a marker above the commit floor names; others are removed as today.

*Added 2026-12-22* (a review with Specular, finding D-1). Whether a crash came before or after a `COMMIT`'s parts got
their names is asked **at the open and nowhere else**. Before the names, the leader and every replica save `doing` in RSTATE:
the marker's position, the first block number its parts are about to take, and how many they are. Up to 0.13.0 a
block number said whose part it was only until the next one was handed out: an open counted on from the highest block it found
listed, so a `COMMIT` that did not get to its names left its numbers to whatever was published next. (`FNO` holds a floor for the
block numbers now, so an open goes on above them; the first open of a directory from before has none.) So the open looks for those blocks right
after it listed the parts (all or none are there: the intent files ran before) and saves the answer in RSTATE, `done` or not
begun, before anything can publish; when the answer is `done` it first syncs the directory, whose newest names may be in the
page cache only (`rs_settle_doing`, `src/replica.c`). Until then the question was asked when the replay reached the marker.
That was too late on a deposed leader that lost power there with a sealed segment still to be flushed: the flush, which goes
by the saved commit floor and does not wait for the marker, had taken the number, the replica took that part for the
`COMMIT`'s and passed an acknowledged write it did not have. `tests/test_replica.c` case BR cuts the power at every step of
the publish and, for a delete, at every step of the open after it until the answer is on disk.

### 5.3 Flushes and segments

Each replica flushes its memtables when it likes (`buffer_rows`, `flush_interval_ms`), with two limits: only
committed segments, and at the latest when a marker's `F` asks. Segment rotation is the leader's: a replica starts a
new segment when the leader's next record names one. A replica removes a segment only after its rows are in its parts
and every marker in it is applied durably, and keeps sealed segments for catch-up within the budget of §8.3.

*Rules the engine's replica mode (`src/replica.c`, step 3) keeps, found by the review of step 3:*
- **One memtable per leader segment, sealed by a committed record.** A segment's memtable is sealed (and may flush)
  only when the first *committed* record of a later segment is applied, never when the cursor merely reaches that
  record: it may still be cut. The consequence for a new leader: a replica cut at the end of segment s that applied no
  record of s+1 has s unsealed, so a leader that had only s continues it. A new leader that came from a replica which
  did apply s+1's first record holds that record too (committed), so it never needs to append into s.
- **A flushed segment is never appended to.** Rows added to segment s after its memtable became parts with
  `wal_seq = s` would be skipped by the next open's replay (`partition_wal_seq >= s`) and be lost. `replica_append`
  refuses `seq <= sealed_seq` (the highest `wal_seq` of the parts, and of a flush of this run).
- **The last segment's memtable is not sealed until a later segment starts.** An idle leader would therefore leave the
  rows of its last segment in the replica's memory and that segment on disk. *Built in R3 (r3d-isr):* the **idle
  seal**. A replicated leader's flusher flushes the active memtable once it has not changed (rows, segment) for
  `idle_seal_ms` (1 s by default, a cluster setting), which starts a new segment, and appends a `NOW` marker into it
  at once; a replica seals the old segment at that committed record and flushes the same rows
  (`eng_leader_clock`, `test_cluster idleseal`, mutant `noseal`). Measured: parts on all three copies 1.7 s after the
  last write; a trickle of one write every 2 s makes 10 flushes in 20 s (about 1,800 small parts an hour before
  merges); an idle volume's WAL grows by 48 bytes a second (the `NOW` markers, about 168 KB an hour).
- **The retention clock is the `NOW` markers only** (§5.4), not the `commit_ms` of records: the leader stamps
  `commit_ms` with its wall clock, which its retention clock (`opt.clock_ms`, the floor) need not follow. After a
  restart the clock restarts from the parts' `written_ms` and the replay up to the commit floor, so it may be lower
  than before the restart until the apply catches up (retention "now" never going back holds for a leader, not across a
  replica's restart); rows clamped before the restart may show again until then.
- **`RETENTION` and `CLASSES` records are keyed by their file offset** (`record_off`), which makes a replay idempotent.
  That ties a replica to files that hold exactly the leader's records: a snapshot copies both whole (R4: the lock
  barrier of §8.1 step 1 makes every record whose marker is at or below the cut P part of the copy), and a replica never
  writes a class record of its own (a fresh series' class-0 decision stays in memory).
- **A volume with a change feed cannot be opened as a replica yet** (retained `fwal_` segments are not designed for
  it): the open is refused with `TSDB_ERR_INVALID`.
- **The log is contiguous and its durable end is what was synced.** The open refuses a missing middle segment and an
  `FNO` above the log's end (`TSDB_ERR_CORRUPT`), and fdatasyncs every segment (and the directory) before it claims
  their positions: bytes read back after a process kill are the page cache's. A cut syncs the directory after each
  unlink (newest first), so a crash leaves a prefix of the log.

### 5.4 Clocks and classes

- **Retention clock.** A replica never reads its own wall clock for retention. The leader appends a `NOW` marker
  every second (and before any `DROP`; built in R3: the flusher of a replicated leader appends it without waiting for
  the commit point, and a refusal is ignored: the next second sends another); a replica's engine runs with
  `opt.clock_ms` returning the last applied `NOW` (retention.c:176-190 already takes a clock hook and keeps it from
  going back). A new leader starts from
  `max(own clock, last NOW)`. As built the marker carries the leader's wall clock + 2 s (`RET_CLOCK_FAILOVER_MARGIN_MS`,
  a bound that the leader itself never passes, so "now" does not go back when it changes): right after a failover the
  new leader's "now" is up to 2 s ahead of the wall clock, and rows expire that much early until the clock catches up.
  A replica therefore clamps up to a second later than the leader: visible only to a read
  that asked for a replica.
- **Merges** drop expired rows with the replica's clock; queries clamp to the cutoff anyway, so the answer is the
  same.
- **Partition classes.** Only the leader decides switches (at its flushes and idle merges, as today, and a fresh
  series' class with `at = INT64_MIN`). Before it appends to CLASSES it appends the records' `CLASS` markers as one
  unit (`wal_markers_mk`: one admission for the batch's whole span, one sync; a refusal leaves none of them in the
  log), waits for the commit point, and only then writes the file (`append_locked`). A switch holds `flush_lock`,
  `cls_rw` (write) and `class_lock` across it; the fresh decisions of a flush hold `flush_lock` and `class_lock`, and
  those of a large insert `cls_rw` (read) and `class_lock`. The markers cannot go later: rows the leader places under
  the new history right after the switch would precede them in the log, and a replica that seals and flushes their
  segment before it applies the marker puts them under the old one. For the same reason a replicated leader classifies
  its active memtable's fresh series before it seals the memtable (`cls_classify_active`), so their markers lie in the
  segment of their rows; a series whose first rows arrive between that and the seal is decided as class 0 at the
  leader's write, with no marker, as every replica decides it.
  **A replica takes the leader's T exactly** (user decision 2026-11-14, R2 REVIEW H4), never `max(T, its own)`: both
  must place every row under the same key. So the leader's T lies past every row any member may still replay: its
  `wtail` (the newest row per series of every flushed WAL segment, with the segment's `fno_end`; at most 64 entries,
  older ones fold into one bound for every series) is pruned by the **replay floor** L, the lowest log start of the
  members (`start` in ACK and FENCE_REPLY, `repl_replay_floor`, handed to the engine by `eng_leader_replay_floor`; 0
  while a member has not been heard from in this epoch), never by the leader's own removed segments; an entry goes once
  `fno_end <= L` (a member whose log starts at L replays position L). After an open or a promotion the leader knows no
  rows of segments the members may still hold: `wtail_from` is its log end at the attach, raised to the `fno_end` of
  every pruned or folded entry, and a switch while `L < wtail_from` waits (the explicit `eng_class_switch` answers
  `TSDB_ERR_UNAVAILABLE`; the flush guard and the merge's `cls_observe` ask again later and never fail). T is also no
  earlier than the partition edge after the series' retention cutoff (a replica's clock lags, so it may still hold rows
  the leader has expired), and no earlier than the end of a dropped partition that held rows of the series while its
  removal is not yet durable (`cls_dropped`, per series, freed by the directory fsync after the retire).
  **The driver must report the members' log starts** (`eng_leader_replay_floor`). Until it does, the floor is 0 and
  every switch of a replicated leader waits: automatic switches do not happen and `eng_class_switch` answers
  `TSDB_ERR_UNAVAILABLE`. The engine has no call yet that tells the driver which positions it unlinks; the driver of
  step R3 takes L from the replication core (`repl_replay_floor`), which is fed by the members' own `start`.
  A replica, applying a `CLASS` record, first merges the partitions where its parts hold rows of the series at or past
  T (the leader's merges may have removed rows hidden by tombstones or expired, which its own merges have not yet;
  outside `flush_lock`), then checks T against its parts and the WAL segments it may replay (`db->wtail`, the
  dropped partitions of the series): a row past T is `TSDB_ERR_CORRUPT` with a log line (its history is not the
  leader's); a fresh record (`at = INT64_MIN`) for a series it holds rows of is CORRUPT too. **That merge runs inside
  the apply, under the replica's `mu`** (src/replica.c), so while it runs the replica neither receives nor syncs and
  sends no ACK: with `min_isr` a large partition's merge stalls the volume's writes for its length. Moving it out of
  `mu` (a lock of its own for the apply) is left to R3's driver work. A record at an offset below the file's end (a
  replay) is compared with the bytes there: a mismatch is CORRUPT, never skipped as applied.
  Its memtable rows are not checked: they came before the marker in the log, so they are placed after it, under the new
  history, on both sides; the leader's T may not cover all of them (rows appended between taking T and the marker), and
  it need not. A replica never decides a switch itself.

### 5.5 Dictionaries and creation

- **Series and states**: the leader assigns the local id in memory, appends a `SERIES` (or `STATE`) marker, and when
  it is committed every replica appends to SERIES with fdatasync, fail-stop as today. The client gets the id after
  the leader's append. An uncommitted creation can be cut on a returning ex-leader; that id was never handed out, and
  the new leader may give it to another name, so "ids are never reused" holds for every id a client has seen.
- **Retention limits, drops**: `RETENTION` and `DROP` markers, applied in order. ha.md's drop watermark (D33) carries
  over: rows below it are refused (`TSDB_ERR_DROPPED`), so a resend after a drop cannot bring a partition back.
- **The order on the leader** for every dictionary (SERIES, STATE, RETENTION, CLASS): marker, commit point
  (`jr_markers`), then the file; the record is held in memory until then, and a new id is not visible. A replica
  applies RETENTION and CLASS records by offset and skips an offset below its file's end (a replay), so a deposed
  leader's record that reached its file uncommitted would hide the next leader's different record at that offset;
  deposed while it waits, the leader answers `TSDB_ERR_INDETERMINATE` and its file stays as it was. What the leader's own
  write needs (the open file, memory) is there before the marker, where its lack is a plain refusal; a write that fails
  after the commit point fails the engine (the replicas have the record), and the answer is INDETERMINATE too. The same
  holds when a leader's flush or WAL sync fails after a `DROP`, `COMMIT` or `COLD` marker has already entered the log
  (`leader_drop`, `leader_commit`, `jr_cold_ex`): unless the leader was deposed (where the next leader's log decides),
  the engine fail-stops and answers `TSDB_ERR_INDETERMINATE` (so `tsdbd` closes the client connection without a plain
  error answer).
- **Users**: in the metadata group (C22).

### 5.6 Merges

Each replica merges its own parts with the existing policy. The result is logically the same everywhere: the same
rows survive, because every replica applies the same records in the same order and merges only adjacent block ranges
in which the newest source wins. Physically the parts differ, and so does the order in which float sums are added
across granules: two replicas may differ in the last bits of a float sum, as one server does before and after a
merge. Integer sums, counts, minima, maxima and raw rows are identical.

Merge CPU is spent on every replica (three times for the cluster). That is the price of no merge traffic on the
network (C9); the measurement plan (§10.3) checks it.

### 5.7 Fail-stop

A failed WAL write or sync on any replica is fail-stop for that replica (`eng_fail`), as today: it stops acknowledging,
the leader removes it from the ISR, and it is rebuilt or reopened. A fail-stop on the leader stops its acknowledgements
at once; the Raft leader sees the volume reported failed in the next heartbeat and fails it over at once (no 3 s wait).

## 6. Failover and fencing

### 6.1 Detection

- **A server**: the Raft leader declares it down after `node_timeout` (3 s) without a heartbeat, and after the
  server's read leases have run out (§7.1). It commits one entry: the member's state and, for every volume the server
  led, a new leader and epoch (§6.2); for every volume where it was in the ISR, a smaller ISR.
- **A replica, seen by its leader**: a replica that has not acknowledged a record within `isr_lag_ms` (1 s) of its
  sending, or whose log stream broke, is removed from the ISR (§6.3). Writes to that volume wait at most that long.
  *Built in R3 (r3d-isr).* A member silent for `isr_lag_ms` leaves the ISR also while nothing is written (the core
  keeps when it last heard an ACK; before, a dead replica of an idle volume stayed in the ISR, and the first write after
  it waited for it: planted bug 40, `test_repl idle_shrink`). The core's request (`REPL_M_ISR_REQ`) goes from the
  driver into the leader's next heartbeat (`HBS_ISR`, sent at the next duty round of the cluster thread), and the Raft
  leader proposes `ISR_CHANGE` conditional on the epoch and ISR version the request was based on (mutant
  `shrinknocond`), again after a second while the record has not moved; the driver hands the core the record only once
  the metadata group committed it (mutant `commitpastremoved`). A grow (§8.1 step 5) takes the same path.
  **Below `min_isr`** a leader refuses writes before the engine (`UNAVAILABLE`, WHY `unreachable`, retry after 1 s) and
  keeps serving reads. A write admitted while the ISR was large enough but committed after a shrink below `min_isr` is
  not answered until the ISR grows back (mutant `ackbelowminisr`; the core's own `min_isr` check only held its REPLY,
  which the engine does not wait for). *Corrected 2026-12-23:* only the answer is held. The driver used to keep the whole
  commit point from the engine, so everything in it that waits for that point waited too, with its locks: a flush, a
  drop, a new series. A snapshot needs those locks, and a member that can come back only through one (it stopped, or was
  away for longer than the log is kept) never came back: the ISR stayed short for ever, until the leader was restarted.
  Now the engine has two points. The commit point moves as on every replica: rows up to it are visible, memtables are
  flushed, dictionaries written, snapshots cut there. The answer point follows once the ISR is back at `min_isr`
  (`eng_leader_commit_held`, then `eng_leader_commit`), and an operation waits for it last, with no lock held
  (`leader_answer`). So a read may show a write that is not answered yet, as it always may between the commit point and
  the answer. An idempotent write sent again is not told "done" from its session record while the leader would refuse it
  as a new one (`leader_seen`): after a restart below `min_isr` that record says no more than "committed".
  The ISR that counts is the leader's own: the record must name this member as the leader, at the epoch its core is in
  (`may_answer_locked`). A leader that was cut off and replaced by `volume force-leader` found two members in the ISR of
  its successor's record, took them for its own ISR grown back, and answered OK a write that neither had (Specular D-6;
  `test_cluster forceheld`, mutant `heldanyleader`). And every member of that ISR must have the held position
  (`repl_peer_match`): an ISR that the leader itself made grow has it, but `force-leader` first adds its replica in a
  record of the OLD epoch that still names the old leader (6.2), and promotes it in the next one. A leader that got the
  first record without the fence counted that replica, answered OK, and the promotion threw the write away (Specular
  D-33; `forcedown`, mutant `heldanymember`). If the replica gets the write before it is promoted, its ACK lets the
  answer go, with no new record (`forceback`, mutant `heldnorecheck`). With `min_isr` 3 and two of three servers down
  the Raft group has no quorum either, so no change of the ISR commits at all (`test_cluster minisr` takes one replica
  away, `isr` kills one and restarts it).
- **A large write's files** (§5.2 step 3) go out at once and are waited for under one deadline per `COMMIT`: 3 s or
  twice `isr_lag_ms`, whichever is more, plus a second per 32 MiB; a peer that leaves the ISR meanwhile is no longer
  waited for (it fetches the files when it comes back). Waiting 30 s per file, as R3's first driver did, held
  `jr_serial` for minutes behind a stopped replica (r3d review M2; `test_cluster shipstall`: 100,000 rows over 10 days
  answered in 1.6 s with a replica stopped; mutant `shipperfile`).
- **A leader that cannot reach its replicas but reaches the Raft leader**: before shrinking the ISR below 2 while the
  Raft leader still hears the replicas' heartbeats, the Raft leader moves leadership to a replica instead (ha.md D38's
  reasoning: the cut-off one should step aside, not the others). *Built in R3 (r3e-failover):* a member the shrink drops that
  the Raft leader hears and whose heartbeat lists the leader among the peers it has not heard on any data link for a
  second makes it a move (a promotion with reason PLANNED: the old leader is fenced and its own answer is no candidate);
  a shrink below 2 that drops a member heard but not yet reporting waits up to 2 s for that report, and a move with no
  candidate in 2 s gives way to the shrink (`test_cluster cut`, `TSDB_REPLD_TEST=cutlinks`; mutant `cutshrinks`).
  *Corrected 2026-12-27 (Specular D-32):* the Raft leader no longer commits an ISR shrink from a volume leader that has
  died, disconnected, or gone silent (`leader_shrink_live` in `server/cluster.c`). A shrink to one member while a
  dropped member is still heard requires an active connection, a recent heartbeat, and either a heartbeat received at
  or after `cut_move`'s 2 s hold elapsed (so a leader that dies late in the hold is not shrunk to itself before
  followers report it unreachable) or, when `cut_move` does not hold, one confirming heartbeat after first seeing the
  request (`test_cluster deadshrink`, mutant `deadshrink`).
- A tsdbd that hangs but keeps its sockets open stops heartbeating (heartbeats come from the event loop, which also
  serves the volumes), so it is treated as down. A slow disk shows as a replica falling behind: ISR removal, not
  failover.
- **A leader that restarts never resumes the epoch it led** (*corrected 2026-11-06, gap 4*; mutant 5, seed 1). The
  records it sent in epoch e may have outlived its own unsynced log, so a second incarnation leading e would write
  other records at the same (position, epoch) as copies its followers already hold. Its REPL says `led = e`; on
  open it **resigns** (`RESIGN(v, e)` to the metadata group) and follows; the metadata group promotes as for a dead
  leader (§6.2), at e+1, and the restarted server may be chosen again under the new epoch. It happens before the
  node timeout would, so a quick restart costs one promotion, not 3 s.
- **A leader that is up and does not lead** (`leader_deposed` in `server/cluster.c`) counts as resigned too, so that a
  volume never waits for a word nobody will say. Two cases: its report says it follows the epoch it should lead (a
  fence deposed it and no promotion came of it; after 3 s, `test_cluster cutstuck`), or its report does not name the
  volume at all (after 10 s, `silentlead`, mutant `silentlead`). The second is a server that was killed and came back
  within the node timeout: it is never DOWN, and it cannot resign before it has opened the volume, which a slow disk or
  another volume's long recovery can put off for minutes. The wait is longer because a server that was given a volume
  a moment ago says the same of it.
  The promotion that follows keeps the read lease from the old leader until it answers the fence (§6.2), and that lease
  is one for the whole server. So it is kept back only once another member answered and there is somebody to promote
  (`promo_candidate` in `promo_holds_lease`): a server that holds the only copy of a volume, and takes long to open it,
  goes on serving its other volumes, which nobody else could take over either (Specular D-34; `test_cluster openlease`,
  mutant `leasenocand`). No promotion depends on what is kept back: it waits for the last lease that was given to run
  out (`promote_safe_ns`).
- **A leader elected while it is DOWN is elected once** (`down_elected`). A server that is back stays DOWN until all of
  its volumes are open, but the one that has all of a volume's rows is elected before that, for want of another. A DOWN
  leader is replaced as soon as somebody else can lead, and that is an ISR member that is up and reports the start of
  its log: a member that only names the volume is still opening it and would answer no fence, so the same server would
  be elected again at every round. A copy that was found damaged is reported so from the server's start on, before it is
  open, so that says nothing either; its report has the start of the log once it is open, as a healthy one's has
  (`test_cluster openspin`, `openspin2`, `openspin3`; mutants `openspin`, `namedopen`, `damagedopen`).
- **Records reach the open volumes whatever the volume manager is doing** (`feed_main` in `server/cvol.c`). The manager
  opens and closes volumes one after the other, and one open can take minutes. The new records of the volumes that are
  open go to their drivers on a thread of their own: else a server elected leader meanwhile never hears of it and is
  elected again and again, and a leader never hears that a dead member left the ISR (`test_cluster openfeed`, mutant
  `feedbymgr`). A record carries the number of the push it came with, so a driver never goes back to an older one.
- **The serving loop's stamp** (closed the known gap of step 1, 2026-11-16). Heartbeats are still sent by the
  cluster thread (`server/cluster.c`, its own poll loop), but the loop that serves the volumes stores a monotonic
  stamp every round and every tick (`cluster_loop_stamp`, at least once a second), and the cluster thread sends no
  heartbeat while the stamp is older than 2.5 s (`CLUSTER_LOOP_STALE_MS`). A tsdbd whose I/O loop (io_uring or epoll)
  hangs therefore goes down after `node_timeout` although its cluster thread still answers (`test_cluster hungloop`;
  mutant `stampignored`). The stamp covers that loop only: request workers that all hang inside requests (a stuck
  NFS call, an engine lock) while the loop runs keep the member up, and its lease too; that needs a stamp from the
  workers (open). A heartbeat also carries the volumes the server cannot fail over by itself: led volumes with their
  epochs, failed volumes (a volume r3d's fail-stop stopped is reported as LOCAL_FAULT in the next beat), and the
  peers it shares a volume with but has not heard on a data link for a second (`HBS_UNREACH`).

### 6.2 Promotion

For a volume whose leader is down:
1. The Raft leader sends `FENCE(volume, epoch e+1)` to every ISR member it can reach, noting the record's epoch e
   and ISR version as the basis. Each writes e+1 as its fence in REPL (fdatasync), refuses every record of epoch e
   from then on, and answers its log end, its last epoch and its `rid`.
2. Among the replies whose `rid` matches the ISR's entry for that node, it picks the member with the highest log end
   (ties: the preferred leader) and commits `(leader, epoch e+1, ISR)` to Raft, **conditional on the record still
   having epoch e and the basis ISR version**. The new ISR is the members that answered **and every fenced member
   that did not, the old leader included**, the latter marked `unanswered`: each of them holds every committed
   position. The new leader drops an `unanswered` member that has not acknowledged within a few round trips
   (`unanswered_ms`, a few round trips: milliseconds), by an ordinary ISR change, so a dead old leader holds the
   commit point that long and not `isr_lag_ms`.

   *Corrected 2026-11-06* (gaps 3, 5, 8 and 11). The first form, "ISR = the members that answered", let slow replies
   shrink the ISR to one copy (seed 183 of an early configuration; mutant 14, the old rule, killed at seed 25), and
   dropping the old leader stranded a volume whose promoted member then lost its disk although the old leader held
   every acknowledged write (review seed 76; mutant 34, seed 35; 1.1% of simulated runs, about 4% with slow syncs).
   Without the ISR version in the condition, an ISR change the deposed leader got committed after the fences went
   out (dropping a fenced member, then committing without it) was undone by the promotion (mutant 10, seed 1103).
   Without the `rid` check, a wiped disk that answered the fence with log end 0 could be promoted (mutants 13 and
   11+13, seed 1). With these rules D1's wait for an operator ("all ISR members down") is reached only after a
   leader's own shrink of the ISR, never after a promotion.

   *As built (routable-candidate filter, `promo_step` in `server/cluster.c`).* Outside planned transfers (`target == 0`),
   the proposer filters the fence replies it puts in the grant before `meta_promote_pick` runs: when any eligible reply
   comes from a routable, heard member (`META_UP` or `META_DRAINING`, and `heard_fresh`; matching
   `cluster_copy_vol_owner` and `no_owner`, which route clients only to `META_UP` or `META_DRAINING` owners), replies
   from `META_DOWN`, `META_OUT`, `META_DESTROYED`, or unheard members are left out. That prevents a heartbeat-cut leader
   whose data links still work from being re-elected without a lease and spinning epochs, and prevents electing a live
   `META_OUT` member that clients cannot be routed to. A member left out of the grant's replies remains in the new ISR
   as `unanswered` (gap 11), and every ISR member holds every committed position (`advance()` in `src/repl.c` takes the
   minimum durable end across the entire ISR, never a `min_isr` quorum), so leaving out a reply cannot lose an
   acknowledged write. On `META_GR_UNHEARD` an unheard `p->old` is also held out until it is `heard_fresh` again, at
   which point a sole-ISR leader is re-elected immediately.
   *As built (a proposed grant has no time limit).* Once the entry of step 2 is in the Raft log it commits, however late:
   slow metadata disks can take many seconds. So a promotion whose grant is proposed ends only when that entry has been
   **applied** (the record moved, or the entry was refused) or with the Raft term of the leader that proposed it, and
   until then the old leader gets no read lease unless it answered the fence, which goes on being sent to it. The first
   form forgot the promotion five seconds after the proposal. The old leader got a lease again, the grant committed, and
   an old leader that no data link reached answered reads beside the new one (Specular D-40; `test_cluster grantlate`,
   mutant `grantgiveup`; `transfergrant` for a planned transfer, which is not cancelled either while its grant may still
   commit). The same grant can be ahead of the next Raft leader's record, committed and not applied there. So a Raft
   leader gives no lease before it has applied an entry of its own term (`lease_to_give`, `leaseterm`, mutant
   `leaseunapplied`).
3. The new leader cuts any undurable tail above its durable end (such as an unstaged `COMMIT` or `COLD` marker whose
   source leader is gone; every position committed in an earlier epoch was durable on every ISR member, so nothing
   above the durable end was committed), writes an `EPOCH` marker as its first record (a new segment `(e+1) << 40 | 0`),
   keeps every durable record it has (the old epoch's durable tail included, as Raft does), and sends it all to the
   other ISR members. When they have it, the commit point passes the old tail and the tail is committed.
   *As built (CR-3, CR-D-25, CR-D-27, CR-D-28):* `lead()` emits `REPL_A_TRUNCATE(durable)` before `REPL_A_WRITE` of the
   `EPOCH` marker, `replica_epoch_begin()` also refuses a log held by an unstaged `COMMIT` or `COLD` marker, and
   `do_sync()` never sends a `FETCH` to itself and applies its retry back-off while `M_PROMOTING` (`test_cluster
   promoteunstaged`, `test_repl promote_unstaged`, `test_replica`, mutants `promotekeepunstaged`, `MUT(74)`,
   `epochunstaged`). If the volume fails or stops while `rv->mu` is released for `tsdb_cvol_replace()` during promotion,
   the newly installed writer engine is deposed and quiesced instead of entering `M_WRITER` (`test_cluster promotefail`,
   mutant `promotefailedwriter`). The driver updates per-peer `acked`/`full`/`damaged` state only after the core
   accepts an `ACK` (`repl_last_ack_accepted`, matching leader/epoch/bounds/rid/order) and clears per-epoch peer state
   on both promotion and demotion (`test_cluster ackstale`, mutant `ackstalepeer`). `idx_push()` returns
   `TSDB_ERR_NOMEM` on allocation failure and fails/refuses the volume rather than leaving a hole in the WAL record
   index that merges adjacent records across `cut()` (`test_cluster idxoom`, mutant `idxoomignore`).
4. Replicas whose log has records the new leader does not have cut them (§8.2).

If no ISR member answers (all down), the volume waits: UNAVAILABLE(NO_OWNER) to clients, an alert, and a promotion
as soon as an ISR member returns. An operator can force an unclean promotion of a non-ISR replica
(`tsdb cluster volume force-leader`), which may lose acknowledged writes and says so.

*Corrected 2026-11-06 (gap 15; the 1M-seed soak of 9f2cf49, seeds 299557 and 436347: about 0.5% of simulated runs
end in this wait, all after a shrink).* The wait is reached after a leader's own shrink: the leader asks to shrink the
ISR to itself, loses its disk, and the metadata group applies the shrink (or applies it and then promotes the same
one-member set on a fence reply the old instance sent before the loss). The former member that was dropped may still
hold every acknowledged write, but the metadata group cannot tell whether the leader acknowledged anything alone
after the shrink, so promoting it is an unclean election and D1's wait holds. An unclean promotion is safe exactly
when no write was acknowledged after the last shrink. To let the operator judge that, **a shrink's `ISR_CHANGE`
carries the leader's commit point and its epoch (`isr_commit_epoch`, snapshot version 15) when it asked**, and
`force-leader` compares the forced replica's `(last_epoch, durable)` against `(isr_commit_epoch, isr_commit)` using
Raft's log order (`repl_log_as_new`), never position alone (*corrected 2026-12-27, Specular CR-5*): a replica whose
longer log ends in an older epoch's uncommitted tail is reported as having lost writes acknowledged before the shrink
(`test_cluster forcedepoch`, mutant `forceepoch`). Promotion (`repl_meta_promote_to`) likewise compares
`(last_epoch, durable)` so a returning old ISR member of a newer epoch beats a forced replica's longer older-epoch
tail.

*As built (r3e-failover).* `tsdb cluster volume force-leader PEER VOLUME NODE` asks the Raft leader, which accepts it
only while no ISR member is up and NODE is an up replica outside the ISR. It adds NODE to the ISR (an `ISR_CHANGE`
that keeps the record's leader, so no new metadata operation and no new invariant: the leader the promotion then
picks was in the previous ISR); the promotion that waited fences NODE, NODE alone answers and leads at e + 1. The
leader's log line compares NODE's log end with the last shrink's commit point and says whether writes acknowledged
before the shrink are all kept or which ones are lost. Members of the old ISR that come back with records past the new
history (applied at the old epoch, never in NODE's log) stop the volume with "a cut below the applied end" rather than
diverge silently; rebuilding such a replica (a new instance copied from the leader) is `tsdb cluster replica reset` (R4, §8.5): it is out of
the ISR, so the reset is allowed.

Time to writes again: 3 s detection + about 10 ms for fencing, a Raft commit and the first record + the clients'
TOPOLOGY refresh. About 4 s in total for the volumes the server led. Other volumes see only the ISR shrink (§6.1,
under 1 s of waiting).

### 6.3 Why a deposed leader never acknowledges

Claim: a write is acknowledged only if every member of the volume's ISR, as Raft records it when the leader computes
the commit point, has it durable; and every new leader is chosen from that ISR.

*Corrected 2026-11-06 (gap 6; mutant 2, which drops the epoch check altogether, was caught only at seed 1905, through
a cut below the applied end).* What makes acknowledged writes safe is the second and third bullets below: the new
leader was in L's ISR, and it **keeps every durable record it has**. The fence (a fenced replica refusing epoch e's records)
is not what keeps acks safe; it keeps the followers of epoch e+1 from taking records of the deposed leader into a log
that the new epoch's commit point then counts, which would corrupt them. Both are needed; only the first is the
argument for acknowledged writes.

- A leader L of epoch e acknowledges a record only when every ISR member it knows has acknowledged it (an ACK names
  the member's `rid`, which must match the ISR's, gap 3), or after Raft committed a smaller ISR. Raft accepts an ISR
  change only if it names the volume's current epoch and ISR version, and a promotion only if it names the epoch and
  ISR version its fences were sent for (gap 8).
- After the Raft leader decided epoch e+1, (a) any ISR change L asks for names e and is refused, and (b) the new
  leader N was in L's ISR, so L needs N's acknowledgement. N stops accepting epoch e records the moment it is fenced
  (step 1), before its log end is taken as the start of e+1. Whatever N acknowledged to L is in N's log, and N keeps
  it. Whatever it did not, L cannot acknowledge.
- So every write L acknowledged is on N. L learns of e+1 from any replica's refusal (`FENCED(e+1, leader)`), from the
  metadata watch, or from its next heartbeat; it then answers MOVED. None of this uses a clock.
- The same argument covers a leader that pauses (SIGSTOP, a VM pause) and resumes: its old-epoch records are refused.

*Corrected 2026-12-23 (Specular D-5).* L's core follows e+1 as soon as it hears the metadata record of it, and L's engine
is closed a moment later, after REPL is saved. What its WAL writer finished in that moment was sent to the replicas under
the core's epoch, and that was e+1 now, which N leads: a third member that had not handled the record of e+1 yet took L
for the leader of e+1. The record that followed did not correct it, because its epoch was no newer, so the member asked L
for records, for ever, and left the ISR until the next failover. Nothing acknowledged was lost (N's records are the ones
that count), but the volume was one failure closer to a stop. Two rules close it, each enough by itself: **only the leader
of the core's epoch sends records** (`may_append_locked` in `server/repld.c`, asked by both paths that send outside the
core), and **a replica takes records of the epoch its metadata record names only from the leader that record names**
(`msg_refused`), which also covers a server that does not have the first rule yet. `test_cluster lateappend`, mutants
`stampdeposed` and `appendanyleader`.

### 6.4 Clients and the Pulsar sink

Unchanged from ha.md §9 item by item (C17): a node list; HELLO; TOPOLOGY (now from the metadata copy: per volume the
leader's address, the epoch and the replicas); direct mode; one stream per `(session, volume)` with `seq` and
`attempt`; on MOVED, UNAVAILABLE, an I/O error or a timeout, refresh TOPOLOGY and resend the stream in order from the
first unacknowledged frame, frames acknowledged after it included, with attempt + 1; retry by a time budget (30 s;
UNAVAILABLE does not count); `TCP_USER_TIMEOUT` of about 3 s. Forwarding by any server in simple mode (ha.md §9.1),
one hop, never a transparent retry.

**The entry node (S2-1, built; `route_decide` in `server/tsdbd.c`).** A request is served by a node only when every
cluster volume it names is led there (the node's own view: its writer role or `led`, so a copy that lags a promotion
here does not send requests away). A replica, or a node that has no copy of the volume, answers MOVED to the leader
its metadata copy names, reads included (D5: a replica never answers a read; S3's REPLICA_OK may); UNAVAILABLE
(NO_OWNER, about 1 s) when the copy names no leader; UNAVAILABLE (PROMOTING, about 200 ms) when the leader's member
is not UP or the volume is being promoted here. A volume the copy does not know (no copy yet: a node just started; or
a copy that lags the volume's creation) is served only where it is open as a writer; anywhere else it is UNAVAILABLE
(NO_OWNER), because an engine that does not hold the volume answers a read with no rows (jepsen-cluster found that
stale read on a restarted node without the volume). The root (volume 0) keeps the answer of the gates after it. The
price: an id of a volume that was never made, or of one that was removed, is retried until the client's budget runs out
(30 s by default) instead of failing at once; and a user without rights can tell a volume that does not exist
(UNAVAILABLE) from one led elsewhere (MOVED), which TOPOLOGY tells every logged-in client anyway.
Every one of these answers is given before anything of the request is done, so each means "not applied"
(§6.5). The decision comes before any right on a series id is checked: rights on ids resolve through the names of the
volumes served here, so an id of a volume led elsewhere would be DENIED at the entry node; the owner checks them.
The requests that name many ids (packed and many-series inserts, QUERY_MULTI, QUERY_LATEST, STATS_SERIES) are decided
in their handlers on every id (`route_ids`), before their rights.
A frame whose rows name volumes led on two nodes is INVALID with a log line (S3's clients split frames).
`test_cluster route` tests it, and `TSDB_ROUTE_MUTANT` (`rightsbeforeroute`, `movedoffcopy`, `replicaread`,
`spanaccepted`, `nocopyserved`) plants the bugs it must catch.

Risk, open until S3: MOVED carries the address in the copy. A node restarted on another port or host is named at its
old address until its MEMBER_ADDR has committed and reached the copy, so a client moved meanwhile reaches nobody (an
I/O error it retries) or, worse, whatever process holds that address now; the client checks no identity after the
reconnect (a node id in HELLO's reply is S3's). No test covers this case: `test_cluster route` restarts no node, and
jepsen-cluster's clients follow MOVED by the node id through the harness's own table of nodes, never to the address in
the body, so the client's own following after a restart is untested until S3.

Forwarding (S2-2, `server/fwdreq.[ch]`, `--forward on`, the default on a `--cluster` server): instead of MOVED the entry
node sends the request one hop to the volume's leader in an envelope (the epoch of its copy, hops 1, the arrival time,
the user and the users applied index the entry logged her in with) and relays the reply as it comes, LAST_STATS
included. It never retries (D30): a frame not written within `fwd_wait_ms` (2 s) is UNAVAILABLE and was not applied; a
written one whose link breaks, or with no reply within `fwd_reply_ms`, closes the client's connection (unknown outcome,
D12). The owner runs it on its own workers (`fwd_workers`) through the same gates as a direct request, the read lease
among them (`test_cluster fwdlease`), with the user's rights; a volume not led here at the envelope's epoch is MOVED
(UNAVAILABLE where the owner's own copy still names it: never MOVED to itself), never forwarded again (`fwddepose`;
`forward`, part n); while its users are behind the envelope's index it answers UNAVAILABLE, never AUTH
(`forward`, part i). A request older than `fwd_max_age_ms` (1 s) since it arrived at the entry, at the send or at the
owner, is dropped as UNAVAILABLE: its client may have resent it by then. `--fwd-max-age-ms` is capped at 2 s, below
the clients' 3 s floor. Residual (D-S3): the age counts from parsing at the entry, so link transit is not in it, and a
client whose own timeout is under about 3 s (max age plus a reply's way back) gets no guarantee that a frame it gave up
on is not applied later; S3's streams (`seq`) close that. Deviation from ha.md 9.1 (item 597 there): the age is taken
from the event loop's parse on CLOCK_MONOTONIC, not from the kernel's receipt (`SO_TIMESTAMPING`) on CLOCK_BOOTTIME. A
frame that sat unread in the entry's socket buffer while the entry was stopped (SIGSTOP, a VM pause) or suspended
counts that time as zero age, so it can still be forwarded after its client resent it elsewhere, unless the client's
FIN was read first (`client_gone`); a client that resends on the same connection is not affected. S3's streams close
this as well; until then the entry's own stall is the case the age check does not cover.
`TSDBD_FWD_MUTANT` plants `fwdtwice fwdoldframe fwdunavonbreak fwdnouser fwdretry fwdnolease fwdnowait fwdauthlag fwdchunknowait fwdinline
fwdarrival fwdownerage fwdownerclose fwdtailclose fwdepoch fwdgone`;
`make fwd-mutants` and `test_fwd` must catch each.

Through the entry node, end to end (S2-2, s2h-via). `tsdbc-bench via` sends the same load to the leader and then to another
member that forwards it (`test_cluster viabench` runs it in a few seconds). jepsen-cluster's workload `kv-via` is kv on
3 replicas with every client on a random member, so most operations are forwarded, and checks read-your-writes (check 6:
the read on the connection of an acknowledged write sees it or newer). Its nemesis `fwdstall` makes a member that does not
lead hold its forwards for 1.8 s (`TSDBD_TEST_FWD_STALL`, a file in its directory) and requires that no write that began in
that window, lasted 1.3 s or more and was acknowledged (check 7, "old frame"). `make jepsen-cluster-selftest` plants
`TSDBD_FWD_MUTANT=fwdoldframe` (check 7 must fail) and replicas that answer reads (`TSDB_REPLICA_READS=1`, no mutant:
a replica applies at the commit point, after the leader's acknowledgement, so check 6 must fail; this proves check 6
fires, not the route mutant). `TSDB_ROUTE_MUTANT=replicaread` alone shows nothing there: the replica's read gate still
refuses a replica read unless `TSDB_REPLICA_READS` is set, so `test_cluster route` is that mutant's only test.
`fwdstall` holds a frame at the entry node, before its age check, so it catches an entry that applies an old frame
(`fwdoldframe`); the owner's own age check and the arrival stamp (`fwdownerage`, `fwdarrival`) need a frame delayed after
the stamp, which no jepsen nemesis does yet (`test_cluster forward`, `make fwd-mutants` catch them). kv-via also missed
`fwdtwice`, `fwdepoch`, `fwdnolease` and `fwdgone` in one 30 to 40 s run each; those have their own `test_cluster`
scenarios.

The Pulsar sink inherits this through the Java client. Its `ErrorClassifier` already retries unknown codes; MOVED,
UNAVAILABLE and IO become explicitly retryable, DROPPED stays final. It acknowledges a Pulsar message only after tsdb's
OK, so a failover costs it a pause, never a message.

### 6.5 Requests in flight during a failover

| Where the request was | What the client sees | What the data says |
|---|---|---|
| Not yet admitted by the old leader | MOVED or UNAVAILABLE: definitely not applied | nothing |
| Written by the old leader, not on every ISR member | IO error or a timeout: indeterminate | the new leader may have it (kept and committed in e+1) or not (cut) |
| Committed, the reply lost | IO error or a timeout: indeterminate | applied |
| Acknowledged | OK | on the new leader (§6.3) |

The client resends every indeterminate frame (ordered at-least-once). A kept old-epoch copy is always before every
record of the new epoch, so a resend, or a newer write to the same key, ranks above it: last-write-wins gives the
client's final value.

### 6.6 Two servers down, end to end

8 servers, 128 volumes, replication 3, servers A and B lose power at the same moment.

- Volumes with no replica on A or B: 20 of 56 replica sets, about 46 volumes. Nothing happens.
- Volumes whose leader was on A or B: 32. Their ISR members are fenced; after about 4 s each has a new leader on one
  of the 6 others.
- Volumes with A or B as a follower only: their leaders shrink the ISR after at most 1 s.
- Volumes with both A and B among their replicas: 6 of 56, about 14 volumes. Their ISR is the one survivor, which
  takes their writes alone (minimum ISR 1). The placement gives each of them a new replica first (§8.4), so the window
  with a single copy is minutes.
- If A and B are both metadata voters, 3 of 5 voters remain: a quorum. A third voter lost before replacement
  (`voter_replace_s`) would stop failovers and ISR changes, but not writes to volumes whose ISR stays reachable.
- Load: the 6 servers now lead 128/6 ≈ 21 volumes each instead of 16: 33% more work each, which the sizing rule
  (§10.2) provisions for.
- After `out_after_s` (30 min) A and B are declared out and their replicas are rebuilt on the 6 (§8). If A comes back
  earlier, it catches up from the retained WAL instead (§8.2).

### 6.7 Failure modes

| Failure | What happens | Writes pause | Why it is safe |
|---|---|---|---|
| tsdbd killed on a leader | Heartbeats stop; failover after 3 s | about 4 s on its volumes | §6.3 |
| Server power loss | Same; its WAL tail beyond the commit point is cut when it returns | about 4 s | §6.3, §8.2 |
| Follower replica killed or slow | ISR shrink after 1 s | up to 1 s on its volumes | the ISR change is a Raft commit at the current epoch |
| Leader partitioned from everyone | Failover after 3 s; its lease ends after 2 s, so it stops reads first; its writes are refused by fenced replicas | about 4 s | §6.3, §7.1 |
| Leader partitioned from its replicas only | Leadership moves to a replica (§6.1) | about 1 s | the move is a Raft commit and a fence |
| Replica partitioned from its leader only | ISR shrink; it rejoins when the partition heals | up to 1 s | §8.2 |
| Raft leader lost | The voters elect a new one (election timeout 1-2 s); it waits one lease before declaring anyone down | none for writes; failovers delayed by about 3 s | Raft |
| Three metadata voters lost | No failovers, no ISR changes; writes go on while ISRs answer; **leader reads stop** within `lease_ms` (§7.1: only the Raft leader's heartbeat answers extend the read lease), `REPLICA_OK` reads go on | only for volumes that need an ISR change | nothing can be decided without a quorum |
| A paused leader resumes | Its records of the old epoch are refused | none | §6.3 |
| Clock jumps or drifts beyond A5 | A deposed leader may serve reads past its lease | none | writes do not use clocks (C13) |
| Disk full on a replica | Fail-stop for that replica (ENOSPC on the WAL is fail-stop); ISR shrink | up to 1 s | §5.7 |
| Damage found in a part at read | `TSDB_ERR_CORRUPT` as today; that replica's copy is rebuilt from another (§8.5) | none | damage is never silent |

## 7. Reads

### 7.1 On the leader (the default)

A leader serves reads while it holds a **lease**: each heartbeat answer from the Raft leader extends it to
`send time + lease_ms × (1 − drift)` on the leader's monotonic clock (`lease_ms` 2 s, drift from A5). The Raft leader
does not promote another leader for the volume before `lease_ms × (1 + drift)` after the last answer it gave (unless the
old leader answered its fence, or reported the volume failed), whatever the member's state says: a server can be heard,
and be given a lease, after it was proposed DOWN (`test_cluster downlease`; 0.13.0 took DOWN for the end), and
`node_timeout` (3 s) is longer than the lease anyway. The report of a failed volume ends the wait only when it is about
the leadership that is being replaced: from a server heard within `node_timeout`, and of the record's epoch
(`vol_reports_fault`), and only when nobody can have given that server a lease since (`promo_fault_passes`, below). A
Raft leader keeps the last heartbeat of every server. One that is elected again, and has not
heard the server since because the link between the two is broken, may hold a report from before the copy was made again
and was given the leadership once more, with a lease from the Raft leader in between (`test_cluster oldfault`, mutant
`oldfault`). A leader whose lease ran out answers reads with UNAVAILABLE and
retry, and the client refreshes TOPOLOGY. So while the Raft majority is lost, no leader reads are served after
`lease_ms`; clients that accept it read with `REPLICA_OK` (§7.2). A read lease granted by
the ISR instead, which would keep leader reads going, is under "Later".

As built (r3e, 2026-11-16): the Raft leader grants only while its core's own check-quorum lease holds
(`raft_read_lease`), so no grant is given after another Raft leader could have been elected; the send time travels in
the heartbeat (`HBS_LEASE`) and comes back in HB_ACK, and only an ack whose sender is the Raft leader it names
extends the lease (mutant `leaseanyvoter`); the drift margin is taken both ways (mutant `nodrift`). An expired lease
refuses **writes too** on the volumes the server leads (UNAVAILABLE, WHY `UNREACHABLE`, retry after 200 ms; the
writer's admit path in `server/repld.c` as well): a leader that lost the Raft leader cannot know it is still the
leader, and C13 keeps writes safe either way, but a refused write is simpler for clients than one that a fenced
replica later refuses. So "writes go on while ISRs answer" of §6.7 holds only with the ISR lease of "Later".
`test_cluster lease` pauses the Raft leader and checks with timestamped reads that the volume leader answers nothing
from `lease_ms × (1 − drift)` after it, and that a paused volume leader answers nothing once it comes back while no
one renews its lease.

**For which volumes a lease counts.** A server has one lease for all its volumes, and the Raft leader judges by the
heartbeat that asks for it: a server that says it is the leader (`OWNER`) of a volume which the record or a promotion
gives to another one gets none. A lease therefore says something only about the volumes named in the heartbeat that
earned it. It counts for volume V, led in epoch E, only if that heartbeat, or an earlier one of the same leadership,
said that the server leads V (`repld_led_report` notes when it was built, `cluster_lease_covers` compares; `cvol_why`
refuses the rest with WHY `UNREACHABLE`). Without this rule a server could hold a lease, begin to lead V late, and answer
reads that nobody had vouched for:

- It was made the leader in E, and its reopen as the writer, or its copy of the record, took seconds. Meanwhile it was
  fenced and another server became the leader in E + 1. The promotion was over by the time it began to lead, so nothing
  held a lease back from it any more (`test_cluster leadlate`, mutant `leaseanybeat`).
- It was made the leader in E and its copy failed before it led. A promotion for a failed copy waits for no lease, since
  such a copy answers nothing. But it had not led E, so after a restart it might, and it did, while the grant to the next
  leader was on its way (Specular D-46; `faultback`). Here the Raft leader does its part as well: as soon as the old
  leader's report says that it leads the volume again, the promotion waits for its lease like any other
  (`promo_leads_again`, mutant `faultlease`). It can only see what it hears itself. A new Raft leader may have heard the
  failure and nothing after it, because the link to that server broke, while its predecessor heard the server lead again
  and gave it a lease. So for the first `lease_ms × (1 + drift)` of its time a Raft leader waits for every old leader,
  one with a failed copy too, as it does before it takes a server for DOWN (`promo_fault_passes`; `test_cluster
  faultraft`, mutant `faultearly`). The cost: a copy that fails within that time after a change of the Raft leader gets
  its successor up to one lease later than before.

A new leader sends the heartbeat that says so at once (`cluster_beat_now`; at most one every 20 ms, however many
volumes begin), so its first read waits for one round trip to the Raft leader and not for `heartbeat_ms`; a client
that comes earlier is told to try again after 20 ms. Writes do not wait: any lease of the server lets them through
(`cvol_why_write`), because the replicas acknowledge them, and a replica that was fenced for a new leader does not
answer the old one. A write that finds nothing to change, and so logs nothing, is the exception: a delete of a range
without rows that carries no session, or a compression setting that is the setting already. Its "done" says how the
volume is, so it is judged like a read once the engine has looked (`leader_unlogged`, `jr_ops.read_probe`): a leader that
was replaced would else call a row deleted that it had never heard of (`leadlate`; `test_replica` mutant `unloggedok`).
A heartbeat that reports the copy failed takes the volume out of the lease again. A volume without
a replication driver has one copy, and nobody can be promoted over it: any lease counts.

Leader reads see every acknowledged write (C7): read-your-writes, and monotonic reads within a session as long as
the leader does not change. After a failover the new leader has every acknowledged write, so it stays so.

### 7.2 On replicas (on request)

A query flag `REPLICA_OK` lets any ISR member answer from its committed state, which trails the leader by one message
(about 1 ms under load, 5 ms idle). For read-your-writes, insert replies carry the position `(epoch, fno)` of the
write (a body that 1.x adds for clients that ask, §11.2); a query may carry `min_pos`; a replica that has not applied
that far waits up to 50 ms, then answers MOVED to the leader. Use: dashboards and heavy scans spread over all three
copies; the Pulsar sink and anything that reads after writing stay on leaders.

As built (r3e-failover, with s2e's entry node decision `route_decide`, 6.4), `REPLICA_OK` does not exist yet, so tsdbd
answers every request on a replicated volume it does not lead MOVED to the record's leader, reads included: a leader deposed by a failover reopens as a replica and is back
in the ISR with a read lease within seconds, without the writes the new leader acknowledged meanwhile. The environment
variable `TSDB_REPLICA_READS=1` (tests only: `test_cluster` counts a replica's rows through it) lets a replica that
holds a lease answer; a replica without a lease is refused even then.

### 7.3 Many series, many servers

- **QUERY_MULTI** (direct mode): the client splits the series by the leader of their volume, sends one QUERY_MULTI per
  server with the original indexes, and merges the reply frames by index (each frame already carries its index,
  `TSDB_MULTI_PREFIX`). The `max_rows` budget is split by series count and each part's END status is combined (the
  worst one wins). In simple mode the entry server does the same and relays; CANCEL is relayed to every part.
- **Snapshots**: each volume answers from its own cut, taken when its part of the request starts. A cluster has no
  instant common to all volumes; today's "one cut of every volume" holds per volume. Documented.
- **LAST_STATS** after a fanned-out request is the sum of the parts' statistics (the client sums in direct mode, the
  entry server in simple mode).
- **Database-wide operations** (STATS, FLUSH, OPTIMIZE, `drop_before`, `tsdb_series_foreach`) fan out per volume to
  leaders and answer PARTIAL (ha.md §15.4) when some volume is unavailable.

## 8. Rebuild and catch-up

### 8.1 A new replica (learner)

*The steps below are the design; the R4 paragraph at the end of this section says what was built and where it
differs (the source is the leader; no receive-side token bucket; every snapshot copies everything).*

1. **Snapshot** on a source: any ISR member, chosen to spread load (not only the leader). Under `publish_lock` it
   makes `snap_<id>/` in the replica directory with hard links to every listed part, copies of SERIES, STATES,
   CLASSES, RETENTION, the slot index and REPL, and the list of WAL segments not yet in parts with their committed
   lengths, all as of its applied position P. Hard links keep the files through merges and retirements.
2. **Transfer** on the bulk link, throttled by a token bucket per server for sending and for receiving
   (`rebuild_mb_s`, 200 MB/s by default; 2 rebuilds at once per server), checked with xxh64 per file and each part's
   own checksums.
3. **Open** the copy as a replica at P (META with this replica's identity and a fresh `rid`, REPL with the epoch
   history up to P and log start P+1).
4. **Catch up** from the leader: the log from P+1, from retained segments (§8.3). If the leader no longer has P+1, take
   a new snapshot: only parts not yet copied travel (by name and checksum).
5. **Join**: when the learner's log end has reached the commit point **and the start of the leader's current epoch**
   (its `EPOCH` marker), and stays within `isr_lag_ms`, the leader asks Raft to add it to the ISR (conditional on
   epoch and ISR version, like a removal), and **counts it as an ISR member from the moment it asks**: its commit
   point waits for the learner from then on, whether or not the change has committed yet.

*Corrected 2026-11-06.* Step 5 (gaps 1 and 2): right after a failover the new leader's commit point starts at what it
had applied, below its predecessor's, so "reached the commit point" let a learner join that lacked positions the old
epoch had committed (mutant 12, seed 18; Kafka's leaderEpochStartOffset rule); and a leader that kept counting
without the joining replica until the change committed could commit positions in between that the new ISR member
lacks, so the metadata recorded an ISR member missing a committed position (mutant 6, seed 1: "ISR member 1 lacks
committed position 1518"). Steps 3-4 (gap 13): the snapshot path is part of the replication core, not only of
rebuild. A replica's log is [start, end]; a position below start is "not retained", never an error; a leader that
finds a replica's next position not retained tells it to install a snapshot (a message, repeated until the replica
catches up; a replica that already has the position answers with an ACK, so a stale notice cannot stall it); the
replica installs the leader's applied state P only if P is above its own log end, and reopens with start P+1.
Without it one returning replica fail-stopped every leader in turn (mutant 36, seed 1; seeds 75881, 3865 and 25133
for the stale notice; `test_repl trim`, `cut_applied`).

*Built in R3 (r3d-isr, 2026-11-17).* Step 5 as written never fires under writes that never pause: the commit point
runs ahead of a learner that keeps up only as closely as its round trip allows, so it joined only in a pause of the
writes, and behind a lone leader (commit point = the leader's durable end) never (the jepsen-cluster kill run of the
merge: a replica out of the ISR for 30 minutes while it received everything). So a learner whose log has what the
leader had written half `isr_lag_ms` ago, and the start of the current epoch, has the **commit point held** for it: the
leader counts it in the commit point's minimum from then on (the commit point stops where it is), and asks for it as
soon as its log reaches the commit point, which then cannot have passed it; from the ask on the maximal ISR counts it
as before. A learner that has not got there within `join_hold_ticks` (= `isr_lag_ms`) is let go, and not held for again
for four times `isr_lag_ms`, so writes wait at most `isr_lag_ms` for a learner, as for a member that lags. The hold only
adds a node to the minimum, so the commit point is never higher than without it, and the metadata group records a
learner only when it has every committed position. `test_repl steady_join`, `join_giveup` (MUT 42: no hold), the
simulator with the hold on in three seeds of four (MUT 41: asked for at the hold's start, killed at seed 1),
`test_cluster rejoinsteady` (a replica whose ACKs trail by 100 ms joins under two writers; mutant `nojoinhold`).
`isr_lag_ms` and the hold are counted in the core's ticks, which follow the wall clock: a tick that comes a tick or
more late (the leader's catch-up step of the tick before took that long) runs without a catch-up step of its own, after
the inbox had its slice, up to a second of backlog; a thread that is never current still runs a step once as long after
the last one as that one took, so the steps keep at least half its time and a lagging peer is never starved
(`rejoinlate`, mutant `stepcurrentonly`: under TSan a replica never rejoined). Before, each tick ran a step and a late
tick was dropped, so with 20 ms catch-up reads a core tick took 25 ms and a stopped member held the writes 5 s
(r3d-isr review M1; `test_cluster tickwall`, mutant `tickstretch`). A stop of the whole process is not caught up: a
tick wait that returns 250 ms (`STALL_MS`) past its deadline was a SIGSTOP or a VM pause, not a busy step, so the
ticks restart from the resume, the peers count as heard then, and the heartbeat names no peer unreachable while the
driver's thread has not looped for that long. Otherwise a leader and a replica stopped together came back with every
peer silent for a second of ticks (an ISR of one) and the replica named the leader for its own stop (a cut that deposed
it; `test_cluster jointpause`, mutant `stallcatchup`).

A replica's durable end stops below a COMMIT marker whose files it has not staged, and its core starts there at an
open too (`repl_durable.hold`), not at its log end: a replica killed between such a marker and the FETCH of its file
acknowledged its whole log once the leader had verified it, the leader's keep bound passed the marker, and the segment
and the link the file is served from went; the replica asked for the file for the rest of the run (jepsen-cluster
kill, kv and classes, 2026-11-18), and its match claimed positions it could not apply (`test_repl open_hold`,
`test_cluster reopenhold`, mutant `opennohold`).

*Built in R4 (r4-snapmake, r4-snapinst, r4-xferlink, r4-xferinst; 2026-11-24).* A replica that has to be rebuilt (a
learner added by a move, a reset copy, a member past the retention caps) asks for a snapshot when its core says its next
position is not retained, and installs it. As it runs:

1. **Source and cut** (`src/snapshot.c`, `snap_make`; D2, D3). The source is the volume's leader, not "any in-sync
   replica": leaders are spread by rule 2 of §3.2, so a lost server's volumes still copy from many servers. It answers
   BUSY while it is promoting, before its writer engine is attached, with `rebuild_max` snapshots alive, or to a request
   of another set version. The snapshot is the leader's crash image at the cut P = its commit point: P, the part list,
   the memtables' segments that hold committed rows, RSTATE and the files of COMMIT markers in flight are read in
   memory under `flush_lock` then `publish_lock`, which are released before any file is touched. Then every part is
   hard linked by its listed name (by its `retired_` name when a merge renamed it after the cut; neither: the make
   retries), the segments from S (the oldest not wholly in parts) to P's, the last cut at P's record end, the `stage_`
   files of COMMITs above RSTATE's `done` and the `keep_` files of those at or below it. **The lock barrier:** SERIES
   and STATES, RETENTION and CLASSES are copied last, each after taking its own lock (`append_lock`, `ret_lock`,
   `class_lock`) alone, reading the file's length and letting go, so no lock-order edge exists and no engine lock is
   held; their writers hold that lock from the marker to the record, so every record whose marker is at or below P is in
   the copy, and records past P are applied again harmlessly (by id, or by `record_off`). Every file and the directory are
   synced, and SNAPMAN (names, sizes, xxh64, links between a `keep_` file and the part it is, P, P's epoch, the epoch
   history, S) is written last.
2. **Transfer** (`server/rsnap.c`; D7, D16, D18). Snapshots have a link kind of their own (kind 5), so a COMMIT's file on
   the bulk link never waits behind one. The receiver asks (set version and epoch in the request, asked again after 2 s),
   gets SNAPMAN, checks the free space of the file system of `v<N>` against the snapshot's size plus 10% (at least
   1 GiB more: the old directory stays until the new one is in place) and refuses, with a line, when short; then it
   says GO and receives the files one at a time into `v<N>.snap/`, each hashed as it arrives and compared with
   SNAPMAN's xxh64, resumed from the receiver's offset after a broken link. The sender's rate is `rebuild_mb_s` per link
   (200 MB/s); `rebuild_max` (2) snapshots are sent and, counted apart, received at once. Making, releasing and installing
   run on a snapshot worker, never on the driver's thread, a link's or the cluster thread. A source whose link to the receiver
   stays down for 60 s, or that gets no DONE 60 s after the last file, releases its snapshot; a transfer that moves no byte
   for 30 s is abandoned and asked again.
3. **Install** (`snap_install`; D5, D6). The copy is checked whole (every file against SNAPMAN, every part opened and
   every granule's crc, META), FNO is made P + 1, REPL by D6, and SNAPDONE written, each synced;
   then `v<N>` is renamed `v<N>.old`, `v<N>.snap` `v<N>`, the root synced and the old directory removed. A crash at any
   step is finished or undone by `snap_leftovers` before the volume is looked at. REPL keeps the old directory's identity
   and promises: its rid; its fence raised to P's epoch, never lowered; `led` never raised; a doubtful ("unsure") REPL
   stays doubtful with the open generation's belt; a fresh learner gets the record's rid, generation 0, fence P's epoch.
   The reopen is a new open (a new generation, served only after REPLICA_OPEN). A copy whose P is not above the receiver's
   log end, or whose epoch is below the receiver's fence, is refused as stale, before and after the volume is closed,
   and asked for again.
   *Corrected 2026-12-23: a replica that has stopped as DIVERGED* asks for its rebuild at once, while it is still in the
   ISR, and its log is replaced whole. It used to take any copy. But the leader still counts on every position the
   replica has acknowledged, under the instance id the rebuilt replica keeps, and its commit point may lie below them: a
   copy cut there left the replica without a write that the leader then committed on the strength of the old ACK, and a
   failover to that replica lost it. The copy must now be **as new as the log it replaces**, compared as in an election:
   the later last epoch, or the same one and an end at or above the log's (`repl_log_as_new`). Such a copy holds all
   that the replica acknowledged to any leader. A live leader always gets there: its log holds what the replica
   acknowledged to it, and its commit point passes that, or its own first record, at the latest once the silent replica
   has left the ISR, also when that takes the ISR below `min_isr` (5.1: the answers wait, the commit point does not):
   the replica may be the one that the ISR waits for. An older copy is refused as soon as SNAPMAN has arrived, before
   any other file is sent. The request
   names the epoch of the metadata record, not the one the replica's driver stopped in: after a change of leader the
   new one refused the old epoch as stale, every second, until the replica's server was restarted. (`log_end_of`,
   `repld_end_refuses` in `server/repld.c`; `test_cluster divergeack`, mutants `snapdivold` and `snapdeadepoch`;
   `divergeheld`, mutants `snapnoheld` and, for the stall timer of a stopped replica's transfer, `snapstopnostall`.)
   The same holds for the replica set: a stopped replica applies no set change any more, so it asks by the newest record
   it was given (`rset_newest`), else a replica added or removed meanwhile left it refused as stale for good
   (`divergeset`, mutant `snapsetfrozen`).
   The same holds for a replica refused at its open (`MV_REFUSED` / `CL_FAULT_CORRUPT_OPEN`, no driver, keeping its
   `rid`, *corrected 2026-12-27, Specular CR-4*): `snapinst_disk_inspect` / `replica_disk_log_end` scan the on-disk
   `REPL`, `FNO` and `wal_*.log` segments once on the snapshot worker thread (cached per `(vol, rid, root)`, never on a
   peerlink I/O thread, without opening the engine or touching parts) and refuse any copy whose `(p_epoch, P)` is not at
   least as new as `(last_epoch, log_end)` at SNAPMAN, before `snapinst_install`, and inside `inst_body`. When `WAL` is
   unreadable or `FNO` exceeds the scanned WAL end while `REPL` is intact and sure, only a copy from a strictly newer
   epoch `> keep.fence` is accepted under the same `rid`; when `REPL` itself is unreadable or unsure, no copy is
   installed under the same `rid` (because `keep.fence` may be stale). When no copy can be accepted in the current
   `(epoch, rid)`, the receiver stops requesting snapshots for that `(epoch, rid)` and logs that
   `tsdb cluster replica reset` (or a newer leader epoch, when `REPL` is sure) is needed, waking immediately if `epoch`
   or `rid` changes. Otherwise a copy cut below what the replica had acknowledged before crashing replaces its log while
   the leader still holds the higher `match` under that `rid` (`test_cluster snaprefusedack`, mutant `snaprefusedold`).
   A copy is never installed below the receiver's fence. When a promotion to epoch e + 1 is given up after this
   replica saved the fence and before the leader of epoch e heard of it, no copy of that leader can be installed. A
   running replica answers the leader's next message with `REFUSE`, and the leader steps down; a replica that stopped,
   or that was refused at its open, has no core to answer, and fetched whole copies and threw them away for as long as
   that leader led (Specular's D-39). It now sends the same `REFUSE` itself (`fenced_above` in `server/rsnap.c`,
   `rd_tell_fence`), once a second, and asks for a copy only when its record's epoch has reached the fence
   (`divergefence` and `refusedfence`, mutants `stopfencemute` and `refusedfencemute`).
4. **Catch-up and join** as written above, from the log at P + 1 out of the leader's retained segments.

Measured on the build machine (one NVMe, 146 M rows, 1 GB in 147 parts): a make takes 0.44 s with the files cached and
0.7 s without; an install, which reads every byte to check it, 1.0 to 1.6 s; through tsdbd a 20 MB snapshot at
`rebuild_mb_s` 5 took 5.9 s, the make included, while a 2M-row large insert committed in 140 ms. A rebuild of a large
volume over a real network is not measured (R11).

*Not built* (R4's plan, "Scope"): §8.1 step 2's token bucket on the **receiving** side (R4 limits the sender and counts the
snapshots, D16; R9's balancer needs the receiving side); step 4's reuse of files the receiver already holds (D4: a
replica's part names carry its own block numbers, so reuse rarely matches; every snapshot copies everything and a
second one copies it again); a source other than the leader; rebuild progress in `cluster status` (R14);
live changes of the four settings (R14); §8.5's first bullet.

### 8.2 A returning replica

A replica back after an outage or a restart:
1. Opens its volume in replica mode: applies what is below its commit floor, keeps the rest in the WAL unapplied.
2. Sends the leader its last epoch and log end. The leader answers with the end of that epoch in its own history
   (KIP-101). The replica cuts its WAL after that position (an `ftruncate` at the record's offset; later segments
   deleted), deletes pending files that only cut markers named, and syncs. Nothing listed is ever cut (C7).
3. Catches up as a learner from there (§8.1 step 4), and rejoins the ISR.

A former leader goes through the same steps; its unacknowledged tail is what gets cut. The cut asks again until
nothing more is cut (the leader answers with the largest epoch of its history not above the replica's last epoch and
that epoch's last position; the replica cuts after the smaller of that and the end of the same epoch in its own log,
KIP-279), and a cut below the applied end is never made: the core fails instead (damage or a bug, never silently).

*Corrected 2026-12-23: a replica older than the leader's whole history.* A leader that was itself filled by a snapshot
knows its epochs only from the snapshot's segments on, so it may know none as old as the asker's last one. It answers
epoch 0 and the position before its history begins (it used to answer position 0, the end of an empty log: the replica
was to cut below what it had applied, failed, and did so again at every restart). The replica removes what it has from
there on, which is of an older epoch than the leader's records at those positions, and keeps the rest, but nobody can
compare that rest any more: only its applied part counts as verified, and no APPEND, an empty one included, makes
the tail good. (An empty APPEND at its end names epoch 0, since the leader's history does not reach there: up to the
applied end that is no difference between the logs, above it the append is refused.) Its ACK names the applied end;
the leader no longer holds the position after it and tells the replica to install a snapshot (§8.1), which replaces
the log. (`src/repl.c` `on_query`, `on_answer`, `on_append`; `test_repl` `old_epoch`, mutants 68 to 71; the
simulator's histories now begin where a snapshot's would.)

**What a cut may remove** (*corrected 2026-11-06, gap 10*; 8 seeds of the first 1M-seed soak, 200636 among them).
A replica that has not yet heard of epoch e+1 and still follows epoch e's deposed leader cuts by that leader's history,
and can remove records that e+1 committed: e+1's leader came from e's ISR without the old leader's tail, so e's
records at those positions differ from e+1's. That is harmless: such a replica is not in e+1's ISR, and cuts again by
e+1's history when it learns of it. So the property is **a cut never removes an acknowledged record, nor one committed
in the cutter's epoch or earlier**; "a cut never removes a committed record" is false. The engine (step 3) must
therefore not treat such a cut as damage, and a replica's commit floor never covers what it cuts (the core refuses a
cut below the applied end).

*Built in R9 (r9-meta, r9-return, r9-reconcile; E28, D2, D13, D15; `server/meta.c`, `server/place.c` `place_return`,
`server/cmove.c` `cmove_cancel_auto`, `server/sreconcile.c`).* `OUT` is reversible: a server heard again after `OUT`
returns to `UP` under a strictly higher incarnation while keeping its peer address and identity reserved; only
`DESTROYED` (operator `node destroyed`, allowed from `OUT` only) is final. When an `OUT` server returns during an active
rebuild, `place_return` takes back any EC stripe position whose replacement is still `META_STRIPE_FILLING` via
`STRIPE_SET` (`CP_RETURN_SET`, never after `WHOLE`; the displaced replacement's partial fill is released only by
committed `MK_GC_RELEASE` after the returned holder reaches `WHOLE`) and cancels any unjoined log replica move
(`PLACE_PROP_MOVE_CANCEL` -> `cmove_cancel_auto`) while the returning replica is UP, healthy, and its `log_end` is still
covered by the leader's retained `log_start` (carried in `HBS_VOLUMES`). On every start and return, `server/sreconcile.c`
verifies local chunk store ids against `<state-dir>/chunk_stores` and runs `CHUNK_LIST` both ways against the leader's
`CS_OP_OBJLIST`, filling only missing/degraded chunks at margin priority and leaving `MK_GC` deletes to `ecgcmk`.

### 8.3 Retained segments

The leader keeps sealed WAL segments of each volume after they are in parts, for catch-up: up to
`repl_retain_mb` per server (4 GB by default, split over its volumes by write rate) and at most 30 min.
*Built in R3 (r3d-isr), per volume:* `repl_retain_mb` (4096) and `repl_retain_s` (1800) are caps of each volume, not
split per server yet. *Extended in R9 (r9-retain, E29, D16; `server/repld.c`):* while a volume member is `DOWN` or held
(`hold_until_ms`), the leader and replicas ignore `repl_retain_s` for it within the per-server atomic
`repl_retain_down_gb` budget (64 GB default, summed across all volumes held by the server); past the budget a volume
falls back to R3's caps, and the extended retention ends once the member goes `OUT` or its hold expires. The leader keeps what the slowest member still needs (the driver's keep bound) only while the
kept segments, newest first, stay within both caps; past them it unlinks as if that member had caught up
(`eng_leader_keep_cap`), and the member, once back, is told to install a snapshot (R4: it asks the leader for one and installs it, §8.1;
before R4 it stayed a learner). `test_cluster keepcap` (`repl_retain_s` 2, seven flushes a second
apart with a replica down: 3 segments kept, 8 under the mutant `nocap`). The change feed
of design-cdc.md retains segments the same way (`fwal_` names); one mechanism serves both. A replica away for longer
than that, or than the budget, gets a snapshot.

*Corrected 2026-11-06 (gap 13).* Every replica, the leader included, deletes a segment only at or below its **saved**
commit floor (the one in REPL, not the one in memory), and records its new log start in REPL; a replica whose next
position the leader no longer retains is told to install a snapshot (§8.1). A segment deleted above the saved floor
could leave a replica that restarts unable to rebuild what it had applied.

*Built in R3 (r3e-failover, 2026-11-20): replicas retain too.* A replica used to unlink a flushed segment as soon as
its saved floor passed it. After a failover the promoted member is the only source of what a lagging member still
needs, and it had kept nothing below its floor: in jepsen-cluster a deposed writer, reopened as a replica and promoted
again, had dropped the records a killed member needed next, which then stayed a learner ("needs a snapshot") with the
ISR short of it. Now a replica keeps its flushed segments under the same caps as a leader (`replica_keep_cap`, the
volume's `repl_retain_mb` and `repl_retain_s`, counted from the newest flushed segment back): a segment goes once the
saved floor passes it **and** the caps let it go, never above the floor. The driver gives the caps to every replica
open (`replica_keep_next`: a demotion's and a restart's open replay and flush the segments they find, which must not
go by the floor alone before the driver's first save) and again at every floor save. Both caps zero, or a replica
opened without a driver (tests), keeps the old rule (a replica has no keep bound of its own to wait for, so "no cap"
would be "forever"). A promotion keeps every segment still on disk (RSTATE `kept`), so a member that lags the new
leader by less than the caps catches up from it; one past the caps installs a snapshot (R4: no member is left behind a cap).
*Built in R4 (r4-replay, D17), what was "not done" here.* A replica now names its flushed segments in RSTATE `kept` (the
newest segment wholly in its parts and applied, saved durably before it is relied on, the rule a leader follows), and its
open neither replays nor removes a segment at or below `kept`: it no longer reads up to the caps at every open. Its ACK
carries a **replay start** apart from the log start (`replica_replay_start`: the first position of the oldest segment above
the durably saved `kept`, never below the log start), and the leader's replay floor (5.4) is the lowest of the members'
replay starts, not their log starts: a new leader's class switches wait seconds after a failover, not up to
`repl_retain_s` (`test_cluster classfailover`: a switch 2 s after every member was back, at the default caps; the mutant
`replaystartlog` fails it). A leader's own replay start passes a kept segment only once the commit floor the driver
saved covers it, and `leader_rs_kept` never advances `RSTATE.kept` (nor does `lk_unlink_upto` unlink a segment) past an
unpublished `COMMIT` or `COLD` marker (`rs->done < fno` in `db->lf`); deferred segments drain into `RSTATE.kept` when
`jr_commit` or `jr_cold_commit` saves `rs->done`. As defense in depth, `replica_open_log` refuses (`TSDB_ERR_CORRUPT`)
an `RSTATE.kept` that skips an unapplied `COMMIT`/`COLD` marker (`cm[i].first < apply_next`). A fresh series' first switch never waits. A member with an empty log (a learner before its first
position or its install) reports "nothing to replay", and the leader counts it with the lowest position it sent it in
the epoch and its own log start: while a learner fills, the floor sits at the leader's log start, and a class switch
decided by an idle merge waits for it (`test_cluster addswitch`, measured before r4-replay with `repl_retain_s` 5: a switch
6.6 to 7.2 s after the add, the join 1.2 to 2.2 s of it; a switch on four members after the join 0.9 to 1.1 s). The
simulator's floor checker holds with the rule over a soak of 100,000 seeds. What is not covered: a floor once reported can be undercut
within the epoch by an add or a reset (the new member counts with the leader's log start); a kept segment above every
part's `wal_seq` (markers only) has thin tests. `tests/test_replica.c` (`case_replaykept`, `case_power_kept`, `case_leader_replay`, `case_power_leader_kept`).
The files of COMMIT markers go the same way (jepsen-cluster meta,classes power, finding A2: a member that had led an
earlier epoch was promoted again and answered "needs a snapshot" for the files of its own earlier markers, because the
leader's links (5.2, M4) were per leadership and in memory, a replica removed a COMMIT's staged files once applied and
a deposed leader's open removed its links as orphans). Every member now keeps the files of a committed marker as
`keep_<position>_<key>.part` for as long as the segment that holds the marker: a replica renames a staged file to that
name when its marker is applied, a replica's open (a deposed leader's included) renames the stage_ files of markers at
or below RSTATE's `done` that match what the marker names, and the files go with their segment (`unlink_due`,
`leader_unlink_due`). At the attach a leader serves the keep_ files it finds by position and key; the position in the
name is what keeps r3a2 R5 (a file of an earlier leadership is never served for a later marker that names the same
key). (*2026-12-23*: a COMMIT's names no longer repeat across leaderships, they hold a number drawn at the attach instead of
the pid. A COLD's still can, logs of older versions hold pid names, and two COLDs in a row carry the same Y part, name and
bytes, when it stayed above the .ec parts. So a staged file goes only with the last marker that needs it: a cut leaves it
(before, it took the file of an acknowledged COMMIT when a marker above it named its file alike), an apply and the open
make the keep_ file a second link of it (before, a replica that held two such COLDs unapplied stopped at the second), and
the leader's link goes with the last marker that names it, the COLD whose marker is not in the log yet included.)
A replica's open also hands the segments it finds wholly in parts and applied to the same rule (before, a deposed
writer's kept segments stayed until a promotion). `test_replica keepfiles` (mutant `replicadropsfiles`, also
`TSDB_REPLD_MUTANT=replicadropsfiles` in tsdbd).

*Built in R4 (r4-core), in the replication core (`src/repl.[ch]`) and its simulator; tsdbd drives it (next paragraphs).* A set change (8.1's ADD, a REMOVE, a RESET, a move) reaches a running core as `repl_reconfig(r, nnodes, self,
old_of)`: peer state, the record's ISR and rids, a pending ISR request, the join and the leave mark move with their
members; a removed member stops counting in the commit point, the join hold, the replay floor and the unanswered set.
The driver drains the core's actions first (`REPL_E_PENDING` otherwise: they name the old indexes) and hands over only
records of the core's set version (`repl_dropped_meta` counts any other). A leader whose change removes a member of its
record's ISR (its own shrink applied, the record not yet adopted) commits nothing and asks nothing until it adopts a
record of the new version; with no such shrink pending it is deposed (`REPL_E_INVALID`: the driver reopens the core).
Every replication message carries the set version (`repl_set_version`; one of another version is dropped and counted,
a FENCE excepted), and the ACK a replica's replay start (`repl_replay_start`, D17): the leader's replay floor is the
lowest of the members' replay starts, an empty log counting with the lowest position this leader sent it and its own
log start. A move's shrink is `repl_leave(r, A, min_isr)` (D11), a planned promotion `repl_meta_promote_to` with a
target and its `min_end` (D14). On the wire: replwire `RW_VERSION` 2, peer protocol 6. `tests/test_repl.c`
(`reconfig hold unans_remap join_remap busy_drop leave target replay snapshot`), `tests/sim_repl.c` checks 9 and 10,
mutants 43-57 (`tests/sim_repl.sh`).

*Built in R4 (r4-meta, r4-setchg), the set in tsdbd.* The metadata record of a volume has a `set_version`, raised by exactly
REPLICA_ADD, REPLICA_REMOVE and REPLICA_RESET (D8; metadata snapshot version 5 then, 6 with R8's erasure-coded volumes, the
log's entries "TME2" then "TME3": a state directory of another version is refused naming both, never upgraded; the peer
protocol is version 8 with R8's frame check; D9, an older cluster is initialised again). A move's REPLICA_ADD has
`replaces`; one move per volume. The driver (`server/rset.c`) adopts a new version on the volume's thread: it waits while
this member is not named, while a snapshot is being installed or a test file holds it, remaps by node and rid (a reset
member is a new one), drains the core's actions, calls `repl_reconfig`, remaps its own per-index state and logs "replica
set version A -> B" and the new set with the acks it carried over; a message of another version is dropped and counted. A
leader that was cut off can hear of its successor and of a set change in one and the same record: it steps down first (a
REFUSE of the record's epoch to its core), because a leader's core refuses to lose a member of its ISR and the driver
would stop the volume for that (mutant `setnodepose`). The volume
manager (`server/cvolset.c`, `cvolset_mgr.c`; D12, D13): a replica removed by a committed REMOVE closes its driver and
engine, renames `v<N>` to `v<N>.removed-<rid>`, syncs the root and deletes it in the background (the owner's decision: a
removed member is never in the ISR, so the ISR members hold every committed position); a volume that the pushed records
leave out while the metadata copy still names this server, or names it again, is kept and looked at in every later round
of the manager, so that a replica that is added and removed again while the manager is busy goes too (`removeagain`,
mutant `unnamedonce`); at prepare a `v<N>` whose REPL holds another rid than the record's is set aside as
`v<N>.stale-<rid>` (`v<N>.lost-<rid>` when this server saw the reset; neither is ever deleted by tsdb, and a line names
it) and never opened, so a server that was down through a REMOVE and is added again later starts fresh; a `v<N>` that is
missing while the group recorded an open of that replica is refused with a line that names `tsdb cluster replica reset`,
never made again by itself (an unmounted disk looks the same).
Tests: `test_cluster addreplica removereplica removeagain removeindex removedown setstale resetlost setcutoff setchurn
addswitch`, `test_cvolfs` (power loss at every step of a set-aside), `make rset-mutants`.

### 8.4 Priorities

*Built in R9 (r9-plan, r9-pace; E13, D8, D18; `server/place.c`, `server/pace.[ch]`, `server/rsnap.c`, `server/sfill.c`,
`server/peerlink.c`).* Rebuilds are ordered most endangered first (`meta_vol_margins`: smallest young/settled margin,
then volume bytes), before balancer moves. `server/pace.c` runs one token bucket per server and direction (`PACE_SEND`,
`PACE_RECV`) over `PL_KIND_SNAP` (kind 5) and `PL_KIND_CHUNKR` (kind 8): margin 0 runs unlimited and is exempt from
halving; margin 1 of an `m >= 2` volume runs at least 4 × `rebuild_mb_s`; margin >= 2 runs at `rebuild_mb_s` (200 MB/s
default); balancer moves run at `balance_mb_s` (0: = `rebuild_mb_s`) and yield (`PACE_REFUSED`) whenever any rebuild job
is active. Non-emergency rates halve while the server's 1-minute query p99 or WAL sync p99 exceeds twice its 1-hour
median (`pace_set_p99_halved`, exported as `tsdb_pace_*` in `docs/metrics.md`).

Time: a server's hot replicas are rebuilt on all the others at once. With 2 TB of hot data per server, 6 survivors,
200 MB/s each: 2 TB / 6 / 200 MB/s ≈ 28 min.

### 8.5 Damage, disks

- A damaged part found by a query or a scrub (`verify_checksums`, or the scrub of §10.3) makes that replica
  rebuild the partition: the source sends its parts of that partition key as of a position, and the replica swaps
  them in under `publish_lock` (the cold move of §9 uses the same swap). *As built (R9 D6, R12):* R9 replaces a
  replicated volume's whole replica when an UP server reports `CL_HEALTH_LOCAL_FAULT` (fail-stop or corrupt open) for
  `failstop_out_s` (`server/pout.c` -> R4 log move `replaces` = faulted node), setting its directory aside permanently
  as `v<N>.fault-<rid>` (`server/cvolset.c`, never opened or deleted automatically so the evidence stays intact).
  Young-part and `.ec` scrubbing with automatic `DAMAGED` replica healing (`server/cheal.c`) and EC cell repair
  (`server/chunkrepair.c`) landed in R12.
- A replaced disk or server: the replicas on it are learners again and are rebuilt (§8.1), on the same server or elsewhere.
  Each gets a new `rid` (gap 3): its old entry in the ISR does not match it, so it is neither counted nor promoted
  until it has caught up and joined again. *Built in R4 (r4-setchg, D13):* `tsdb cluster replica reset PEER V NODE`
  commits REPLICA_RESET(V, epoch, NODE, a new rid), allowed only for a member that is neither the leader nor in the ISR
  (refused with the reason otherwise); its server sets the old directory aside as `v<N>.lost-<rid>`, or
  `v<N>.stale-<rid>` when it was down for the reset and cannot tell it from a REMOVE and an ADD, makes a fresh one, and
  it is rebuilt by a snapshot. It is never automatic, not even for a missing directory (the server refuses that one with a
  line naming the command); a removed replica's directory goes the other way, deleted once the REMOVE is committed
  (§8.3, D12). *Built in R9 (r9-meta, r9-out, r9-plan, r9-ops; D2, D4, D22; `server/pout.c`, `server/place.c`,
  `server/cnode.c`):* the other half — rebuilding a lost server's log and stripe positions elsewhere after automatic
  `OUT` (at `rebuild_after_s`, or `failstop_out_s` on fail-stop, with bounded holds and the mass-OUT guard) or operator
  `node out` / `node drain` / `node replace OLD NEW`. `OUT` is reversible (`OUT -> UP` on a new incarnation); only
  operator `node destroyed` (from `OUT`, refused while still heard) moves the member to final `DESTROYED` (which frees
  its peer address and identity and feeds E15 `LOST` accounting). Per-disk `DOWN`/`OUT`/`DESTROYED` and `disk
  out|replace|class` landed in R13.
- **A restored replica directory** (*decided 2026-11-06 in this revision, gap 14; the user may change it*; review
  seed 6 of cluster-s2, the rest reasoning).
  A directory restored from a backup or a ZFS snapshot keeps its `rid` but rolls back `led`, its log and its fence:
  it could lead an epoch a second time, be promoted with fewer records than it acknowledged, or let a leader count
  ACKs it no longer holds. The rule: **a restore is a lost disk**. The operator gives a restored directory a new rid
  (`tsdb cluster replica reset PEER V NODE`, which makes it a learner) or, better, lets the replica be rebuilt. Where the
  system can see a restore, it enforces the rule: REPL holds an **open generation**, raised (and synced) at every
  open and registered with the metadata group (`REPLICA_OPEN(v, node, rid, gen)`, conditional on gen being above the
  recorded one) before the replica answers a fence, sends an ACK or leads; a directory whose generation is below the
  record's is refused at open with a message that names both. Each open also draws a random **nonce**, saved in REPL
  with the generation and carried by `REPLICA_OPEN`: the replica serves only once the record holds exactly its own
  (generation, nonce), so a copy taken after an open that was never recorded, which saves the same generation again,
  is refused too ("saved open generation G in another open"), as is an open that finds a record of its generation
  from another open. The volume manager judges a directory only against a metadata copy that holds this run's own
  incarnation (the leader's `MEMBER_STATE` up for it), so every `REPLICA_OPEN` committed before the restart is in it:
  a local copy that has not caught up must not let an older directory pass. That catches a restore of any copy taken
  before the replica's last open. It cannot catch a copy of the running directory restored before the next open (the copy then
  carries the current generation), which is why the rule is the operator's: replica directories are never restored
  in place; backups serve disaster recovery of the whole cluster (`tsdb cluster restore`, design-ha-modes.md §8.1).
  The core fails a follower that sees two records of one epoch at one position, so a double lead is never silent.
  Rejected: fencing only "epoch e was started" in the metadata group, which stops the double lead but neither the
  promotion of a rolled-back copy nor ACKs it no longer holds. The simulator gains a restore fault in R1's next round.

## 9. The boundary to a cold tier

This section is all the hot tier needs; the cold tier itself (erasure coding, placement of its pieces, reconstruction,
repair, scrubbing) is a separate design. *Since 2026-11-09* that design is [design-cluster-data.md](design-cluster-data.md):
its settled tier uses this boundary first (the `MK_COLD` marker, the local index file, the swap under
`publish_lock`, orphan cleanup), with the cluster's own storage servers as the tier, a settle that replaces the
partition by the leader's bytes instead of waiting for idleness (E5, E6 there), and an `.ec` index file in place of
`.cold`. An external tier (isod, S3) comes later behind the same calls (E22 there).

### 9.1 When a partition is cold-eligible

A partition key of a volume is **cold-eligible** when, on its leader:
- its newest row is older than `cold_after` (per volume, for example 30 days; off by default),
- it is settled: one part, no merge pending,
- it is idle: no new rows or tombstones for `cold_idle_s` (1 day by default),
- and the memtables hold no rows of it.

The whole partition moves, never part of one.

### 9.2 The interface

```c
typedef struct tsdb_cold_ops {
    /* store len bytes from fd under key; returns only when the object is durable at the tier's own redundancy */
    int (*put)(void *ctx, const char *key, int fd, uint64_t len, uint64_t xxh64);
    /* read [off, off + len) of an object */
    int (*read)(void *ctx, const char *key, uint64_t off, uint64_t len, void *buf);
    int (*del)(void *ctx, const char *key);
    /* keys under a prefix, after `after`, at most max */
    int (*list)(void *ctx, const char *prefix, const char *after, char (*keys)[256], size_t max, size_t *n);
} tsdb_cold_ops;
```

Keys: `tsdb/<cluster uuid>/<volume uuid>/p<key>_<xxh64>.part`. The object is the part file unchanged, so the offsets in
its granule index are offsets in the object. Errors from the tier are `TSDB_ERR_IO` or UNAVAILABLE, never CORRUPT
unless a checksum says so.

### 9.3 The move

1. The leader `put`s its part. It continues only after `put` returned.
2. It appends a `COLD` marker: the key, the object key, its size and xxh64, and the part's **index file**: header,
   granule index and footer (about 32 bytes a granule: a 1 GB part's index is a few hundred KB).
3. At the commit point, every replica applies it under `publish_lock`: it writes the index file as
   `p<key>_<min>_<max>_<lvl>.cold` (block numbers covering every part of that key it replaces), lists it, and renames
   its own parts of that key to `retired_*`. They are deleted after `obsolete_part_lifetime_s`, as merges' are.
   Before the move it checks that every part it replaces holds only positions below the marker (the part header's
   position range, §11.1); the leader's checks of §9.1 make that so.
4. A `put` that fails, or a leader that changes before the marker, leaves an orphan object: the next leader `list`s the
   volume's prefix and deletes objects no committed `COLD` marker names.

### 9.4 What the hot tier needs from any cold tier

- **Durability before the switch**: `put` returns only when the object survives what the cluster promises (2 servers
  lost). The hot copies are retired only after the marker is committed, and deleted only after
  `obsolete_part_lifetime_s`.
- **Range reads** of a few KB to a few MB at any offset, with latency the operator can live with for cold queries.
- **Statistics-only queries never touch it**: the index file is local on every replica, mapped like a part's index,
  so a query answered from granule statistics costs what it costs today. A query that must decode a granule reads that
  granule's byte range, and checks its checksum always (cold reads do not depend on `verify_checksums`).
- **After a move**: late rows for a cold partition go to the memtable and new hot parts with higher block numbers, which
  rank above the cold part; a delete over it writes tombstones in hot parts. Merges never touch a `.cold` part. A
  retention drop of the whole partition deletes the object after the retirement delay.
- **Rebuild copies index files only**, never cold objects.

## 10. Performance

### 10.1 Targets and how they are met

| | Target | How |
|---|---|---|
| Small insert latency, 1 writer | p50 ≤ 0.9 ms, p99 ≤ 2 ms (0.68 / 0.79 ms on one server today) | replicas write in parallel with the leader (§5.1) |
| Small insert throughput, many writers | ≥ 90% of a single server's per volume | group commit on every replica; zstd-1 on the log stream |
| Large insert throughput, per leader | ≥ 80% of a single server | files encoded once, shipped compressed (C8) |
| Cluster ingest capacity | about N/3 servers' worth for the WAL path (every row is synced on 3), more for large inserts | |
| Queries | unchanged on the leader; one more hop only in simple mode | reads need no replication |
| Failover | writes on a dead leader's volumes back within 5 s; other volumes under 1 s of pause | §6 |
| Two of 8 down | ≥ 75% of the cluster's capacity, with the sizing rule | §10.2 |
| Rebuild | 2 TB per lost server in about 30 min, foreground p99 within 20% | §8.4 |

### 10.2 Sizing rule

With N servers that must survive f failures at full speed, run each server at no more than (N − f) / N of its
capacity in CPU, disk I/O and network: 75% for 8 servers and f = 2, 60% for 5, 87.5% for 16. Disk space: at most
(N − f) / N full, minus the rebuild headroom of one server's share. Below these, two servers down cost no
performance; above them, the cluster stays correct and slows down.

Memory: per series copy a server holds, count 40 bytes for each memtable that holds the series (the active one and
at most one flushing: a memtable joins `flushing` only when none is there; `mt_series` arrays are dense by local
id), 16 bytes for the latest table ([design-latest.md](design-latest.md) §2.4, within its budget), and the rights
maps (1 byte per id per logged-in user, at most RAM/16). At 10^9 series, three copies on 8 servers (3.75 x 10^8
copies per server), the memtables are 15 to 30 GB and the latest table 6 GB of a 256 GB server; the (N − f) / N rule
applies to memory as to the rest.

### 10.3 Measurements to plan (a quiet machine, several runs, the mean)

- Replication round trip plus remote `fdatasync`, p50/p99, against a local `fdatasync` alone.
- `build/insert-bench` against a 3-server cluster: rows per call 1 to 1 billion, 1-64 threads, beside the single
  server's table in the README.
- `build/tsdbc-bench` loading and querying through a cluster, direct and simple mode.
- Merge CPU per replica under the 100 M row load (C9's price), and the network bytes per ingested row.
- Failover time: a histogram over 100 leader kills.
- Rebuild rate against foreground p99, with and without the yield rule.
- WAL fsyncs per second per disk with 48 replicas per server (one WAL per replica).
- A scrub that compares replicas logically (rows per series and partition, xxh64 of the sorted rows) runs weekly and
  reports differences: replicas must agree.

## 11. Format and protocol: what 1.0 needs

### 11.1 On disk

| Change | In 1.0? | Why |
|---|---|---|
| WAL record version 2 with `fno` and `commit_ms` (design-cdc.md §2.1), format 9 | **yes** | The record is the replication unit. Changing it after the freeze would be a break. Shared with the change feed. |
| Marker records (kind 1) in the WAL; replay skips kinds it does not need | **yes** (the kind field; the cluster's kinds come later) | A 1.0 replay must not choke on a kind it does not know in a cluster volume it should not open anyway; a single server writes only rows (and feed markers). |
| A position range `fno_lo, fno_hi` in the part header, covered by its checksum (0 when unknown; a merge takes the min and max), and `written_ms`; **the range covers the rows records a part holds, never markers** (settled in S0) | **yes** | The cold move (§9.3), partial rebuild and the change feed need to know what a part holds; a part claiming the numbers of markers it does not hold could make a rebuild skip a CLASS or RETENTION marker. |
| `FNO`, two checksummed slots in every volume: the durable bound of the numbers, since after 0.13.0 also of the block and segment numbers in file names (design-cdc.md §2.1), written before a segment is unlinked | **yes** | The log's numbers never go back across opens whatever was removed; MANIFEST cannot hold the bound (unsynced, rewritten in place). |
| META `requires=<feature>,...`: an open refuses a feature it does not know | **yes** | A 1.0 server must refuse a cluster volume (and any later feature) instead of opening and writing it. |
| `wal_seq` with an epoch in the high bits | no | Segment numbers are 64-bit already; a single server's epoch is 0. |
| REPL, the slot index, `.cold` index files | no | New files in cluster volumes only, behind `requires=cluster`. |

### 11.2 On the wire

| Change | In 1.0? | Why |
|---|---|---|
| Status codes -10 MOVED and -11 UNAVAILABLE defined, with ha.md's bodies; every 1.0 client retries them and refreshes its node | **yes** | A 1.0 client must survive a failover of a 1.x cluster (in simple mode, at least once). |
| A client connect string with several nodes | yes (cheap) | The same client code then works against a cluster. |
| The 32-byte INSERT_VALUES header with `vol`, `epoch`, `attempt`, `seq` (ha.md §9) | no: 1.x, by HELLO version | A server can accept both headers by version. Without it a 1.0 client gets at-least-once without the stream ordering rule. |
| TOPOLOGY, the insert reply position, `min_pos` on queries, `REPLICA_OK` | no: 1.x | New ops and longer forms, gated on HELLO, as earlier versions did. |
| Peer-link protocol | no | Between servers of one version only (a rolling upgrade is a later design). *Since 2026-11-09*: versions N and N + 1 negotiate per link and a cluster version gates new messages ([design-cluster-data.md](design-cluster-data.md) E37). |

## 12. What stays single-server

- The embedded library (`libtsdb`, the Rust, Python and Java embedded bindings): unchanged.
- `tsdbd` without `--cluster`: unchanged, and refuses a volume whose META requires `cluster`.
- NFS followers (`--follow`): unchanged. In a cluster, replicas take that role.
- Export and import: `tsdb export` against a cluster reads through a client (by name), not from directories.
- The CLI: `tsdb cluster ...` commands (init, node add/drain/out, volume add/move/force-leader, status) talk to any
  server. Built so far: `secret`, `init`, `node add` and `status`; `tsdb cluster` prints them, and
  [cluster-preview.md](cluster-preview.md) is the tutorial.

## 13. Testing

### 13.1 Simulators

- **The metadata state machine** under the Raft core's simulator (`raft_sim`): seeded runs with crashes, partitions and
  clock drift, checking after every event: one leader per volume per epoch, epochs only rise, a new leader was in the
  ISR, the ISR only changes at the current epoch.
  As built (step 1), this simulator is `tests/test_meta.c`'s own: the real Raft cores and `server/meta.c` over an
  in-memory log with explicit durability, the core's wire encoding, snapshots, crashes, partitions, drops, duplicates
  and drift. `raft_sim.c` has no state machine hook, and the copied files stay unchanged (so a re-sync is a clean
  diff); `raft_sim`'s own chaos seeds run beside it in the same test. `make test` runs a few seeds, `make meta-soak`
  thousands. Besides the state checks it checks what each operation named (an applied VOLUME_LEADER or ISR_CHANGE
  named the volume's epoch and ISR version, an applied MEMBER_STATE an incarnation no older than the member's), cuts
  snapshot installs short (a crash between the log's reset and the image being applied, with and without the kept
  image), changes the membership (learners added and promoted, voters demoted and removed, down to 2 of 3) and ends
  every run with a quiet stretch in which everyone is a voter again and every server must catch up.
  `tests/test_cluster.c` runs real tsdbd servers through named scenarios (a wrong secret and oversized
  pre-handshake frames, a relayed handshake, crashes during init and during an install (the kept image, and the
  reseed without it), a failed snapshot directory fsync, an install slower than `voter_replace_s`, ids under a leader change and an impostor, a watcher on a
  paused voter, and the life cycle: growth to 5 voters, a killed leader, replacement, restart).
- **The replication core** (`src/repl.c`, sans-IO like the Raft core: records, ACKs, fences, commit points and ISR
  changes go in; sends, syncs, applies and cuts come out) under its own simulator: a fake disk that loses what was not
  synced on a crash, a network that delays, drops, duplicates, reorders and partitions, and a fake metadata service.
  Checks after every event: every acknowledged position is durable on every ISR member; no replica applies past the
  commit point; replicas' applied logs are prefixes of one another; a cut never removes an acknowledged position.
  Thousands of seeds in `make test`, millions in a soak.
  *As built (step 2, 9f2cf49; corrected 2026-11-06, gap 10):* the cut check is "a cut never removes an acknowledged
  record, nor one committed in the cutter's epoch or earlier" (a stronger "never a committed one" is false, §8.2);
  added are: at every OK, at least `min_isr` durable copies; no wait for an operator while some replica holds every
  acknowledged write and the ISR was last set by a promotion (gap 11); nothing sent while a SAVE is outstanding; an
  intact ISR member checked after every cut. Faults include disk wipes, slow syncs, a naive sync driver (gap 12) and
  trimming with snapshots (gap 13). Every planted mutant is killed (`make sim-repl-mutants`); the soak runs 1,000,000
  seeds, and the waits for an operator it ends in (about 0.5% of runs, all after a leader's shrink) are gap 15's.
  Still to add: a restored directory (gap 14).

### 13.2 Jepsen, extended (`make jepsen-cluster`)

The harness starts 5 tsdbd servers on one host, each with its own directory and ports (`--port 0 --port-file`, as
AGENTS.md requires), peer links through a small fault proxy in the harness (drop, delay, partition per pair; no root,
no containers needed). Workloads `kv` and `classes`, as today, through clients in direct and in simple mode, plus a
`multi` workload of QUERY_MULTI across volumes.

| Nemesis | What it does |
|---|---|
| `kill` | kill -9 a random server, a leader more often than not |
| `kill2` | two servers at once, restart them after 5-60 s |
| `power` | crashfs power loss on one or two servers (unsynced writes lost, torn tails) |
| `partition` | random splits; a leader cut off from its replicas only; a leader cut off from the Raft leader only; a bridge |
| `pause` | SIGSTOP a leader past its lease and the node timeout, then SIGCONT |
| `slow` | a slow disk. *Built in R4 differently:* the outagefs shim delays every call under one node's data root and state directory by 10, 30 or 100 ms for 5 to 30 s; crashfs `fdatasync` delays of 0.1-2 s are not exercised |
| `skew` | a server's monotonic clock runs fast or slow within the configured drift, and beyond it (only stale reads may appear) |
| `midcommit` | crash points: after the leader's WAL write and before sending; after replicas acked and before the client's OK; between PREPARED and the `COMMIT` marker; during a class switch; between `put` and the `COLD` marker |
| `rebuild` | declare a server out under load, and add a new one. *R4's `rebuild` is smaller (a lost directory, one replica):* a stopped replica's `v<N>` removed, the server started (it must refuse the volume with the line naming `replica reset`), the reset, rebuilt by a snapshot. The server-out version is R9's `out` nemesis below |
| `longdown` | (R4) a replica of the replicated kv volume down past `repl_retain_s` (3 s in this run) under writes, then back: it must take a snapshot, seen as another inode of its `v<N>`; a run in which none did fails |
| `churn` | (R4) `volume transfer` and `volume move --log` at random under the workloads, a move now and then cancelled; with churn alone, every node's trace of the volume is followed and the moved-from member must not leave the ISR before the new one joined, nor with fewer members than before |
| `out`, `back`, `two`, `mfail`, `m1`, `slowloss`, `hold`, `stripeset`, `full` | (R9, `tests/jepsen/cluster_r9.h`) permanent server kill past `rebuild_after` + `node add` + fill to `WHOLE` + `fillnocheck` probe (`out`); return mid-fill taking back `FILLING` positions without early deletion (`back`); two nodes down checking the mass-OUT guard (`two`); `m` stripe holders down with full-width cold reads (`mfail`); `m + 1` down expecting `UNAVAILABLE` only plus end-of-run `node destroyed` `tier=lost` check (`m1`); `outagefs` slow follower + leader directory loss (`slowloss`); `node hold` under ingest with degraded EC settles and 0 snapshots (`hold`); `volume move --pos` during active settles (`stripeset`); `TSDB_WHY_FULL` backpressure and resume (`full`) |
| `eio`, `rot`, `misdirect` | as today, on one server at a time |

*Built in R4 (r4-jepsen, `tests/jepsen/jepsen_cluster.c`).* `kill2` (the first round and half the others take two of the
kv volume's replicas), `slow` (the outagefs shim's `slow MS` on one node's data root, 5 to 30 s) and `churn` run in
`make jepsen-cluster` after the other nemeses (`JEPSEN_R4_NEMESES`, `JEPSEN_R4_WORKLOADS`; `none` leaves them out).
`longdown` and `rebuild` are built too (r4-nemeses: run whole against the merged R4, on kv and classes, both IO backends, several
seeds; `jepsen_cluster --built-nemeses` lists all five, and a nemesis whose `built` flag is 0 would be refused with a line, `JEPSEN_R4_TRY=1`
runs it anyway). Their selftest plants `snapdroppart` (a leader's snapshot that lists one part fewer, `TSDB_REPLD_MUTANT`
in tsdbd; `test_snapshot --mutant snapdroppart` too), which the final comparison of the replicas must catch under each. That
proves the plumbing (a snapshot is made, installed and compared), not the races of the cut: the other snapshot bugs
(`snapnostage`, `snapnokeep`, `snapafterp`, `snapdictshort` and the install's REPL fields, planted the same way in a 120 s run) were not
seen by either nemesis, and `test_snapshot` stays the oracle for them. The selftest also plants `nolongdown` (a node back
after 300 ms), `nosnapdone` (a rebuild whose snapshot mark is not seen) and `TSDB_CVOL_MUTANT=makemissing` (a volume made again
where its directory was removed) and requires each to fail with its own line. At the default `repl_retain_s` of 3 a
longdown round takes about 17 s and a rebuild round about 12 s, so the floor of faults of a run is a third of that rate
(`retain + 14` s for longdown, from the chosen nemeses' mean, not 10 s). A run fails when fewer than half its longdown
rounds installed a snapshot (the v<N> directory replaced) or fewer than half its rebuild rounds were filled by one (a SNAPDONE in the
rebuilt directory); `rebuild` waits for the refusal line of the removed volume (60 s), never a fixed pause. Evidence (2026-11-25): 8 longdown
and 8 rebuild runs of 300 s (kv and classes; two lanes on io_uring, two on epoll; seeds 101-104, 201-204, 301-304, 401-404) all valid;
each longdown run did 17-18 rounds, 16-18 of them installed a snapshot, and each rebuild run did 23-26 rounds, all rebuilt;
`make jepsen-cluster-selftest` ok. At the end of every run with a replicated kv volume the members of the final record are the replicas
compared, none is a learner and no `v<N>.snap`, `v<N>.old`, `v<N>.removed-*` or `snap_*` is left on any node. R4's crash
points are terminal points of kv and classes runs: `snap-received`, `snap-swapped`, `snap-halfswap`, `set-removed`,
`transfer-ready`, `move-added`, `move-shrunk` (`server/crashpt.h`). `classes` runs with the default retention caps
(r4-replay), no longer capped at 30 s.

*Built in R9 (r9-jc, `tests/jepsen/cluster_r9.h`, `make jepsen-cluster-r9`).* `--geometry 4+2|8+2|8+4|16+4|r3` sizes
the cluster (7/11/13/21/5 nodes), scales init timers (`rebuild_after_s=15`, `failstop_out_s=3`, `opening_hold_s=20`,
`out_guard_hold_s=30`, `voter_replace_s=10`), and caps `io_uring` at 2 nodes (`epoll` on the rest). Runs the 9 R9
nemeses above across `r3` and all four EC geometries (`JEPSEN_R9=none` skips). The checker fails on any non-rot
`DIVERGED` or `LOCAL_FAULT` sample and requires every EC stripe position at end of run to be `WHOLE` or `FILLING` with
reported progress (`r9_stripe_end_check`), alongside full logical scrub and per-member live read equality. The selftest
(`make jepsen-cluster-selftest`) plants and kills `noguard` (`TSDB_PLACE_MUTANT` under `two`), `wholeearly`
(`TSDB_SFILL_MUTANT` under `out`), `fillnocheck` (`TSDB_SFILL_MUTANT` under `out`), and `partialdelnow`
(`TSDB_PLACE_MUTANT` under `back`). R9 crash points in `server/crashpt.h`: `out-proposed`, `fill-written`,
`whole-proposed`, `return-set`, `release-gc`.

Checks: the existing checks 1-4 over the whole cluster, plus: no acknowledged write lost across any failover; reads
on leaders monotonic per session; `min_pos` reads see the write; at the end, every replica of every volume holds the
same rows (the logical scrub of §10.3), and `tsdb_optimize` per replica leaves the same row count.

### 13.3 Others

- `make integration-tests` gains a `cluster` matrix entry: the four clients and the Pulsar sink against 3 servers with
  a leader killed mid-run (resends, no message lost, no duplicate value).
- `connectors/pulsar/test/integration.sh` with a tsdb cluster and server kills.
- Unit tests per marker kind; the class-switch precondition on a replica that kept a segment longer (§5.4); `tmp_`
  files kept at open when a marker names them.

## 14. Build plan

Each step is a track (build, adversarial review, fixes) with the gates of AGENTS.md: `make test`, `make asan`,
`make tsan`, `make jepsen`; from step 4 on also `make jepsen-cluster`; client changes also `make test-clients` and
`make integration-tests`. Estimates are working weeks of one builder track including review.

| Step | Content | Gate beyond the usual | Weeks |
|---|---|---|---|
| 0 | **Before 1.0**: format 9 (WAL record v2 with `fno`, kinds; part position range; META `requires=`), shared with the change feed; MOVED and UNAVAILABLE in the four clients; node lists | jepsen (it changes the WAL) | 2 |
| 1 | Raft core copied in (Apache headers, `UPSTREAM`, `tools/sync-raft.sh`, an entry in licenses.md), compat shim, metadata state machine, watch stream, heartbeats, `tsdb cluster init / node add / status`; simulator runs | Raft simulator soak | 3 |
| 2 | `src/repl.c` sans-IO replication core and its simulator | replication simulator soak | 3 |
| 3 | Engine replica mode: apply up to the commit point, verbatim WAL writes, markers, pending files kept, replicated clock, class precondition, cut by position | jepsen (single server, regressions) | 4 |
| 4 | tsdbd peer links (log and bulk), replication, ISR changes, failover, fencing, leases, TOPOLOGY, forwarding; heartbeats move from the cluster thread onto the loop that serves the volumes, so a hung loop stops them (§6.1's known gap) | jepsen-cluster: kill, partition, pause, midcommit | 4 |
| 5 | Name slots, creation and lookup across volumes, users in metadata | jepsen-cluster with creations | 2 |
| 6 | Clients: direct mode, streams, the 32-byte header, positions, QUERY_MULTI split; Pulsar sink | test-clients, integration-tests cluster | 3 |
| 7 | Rebuild, catch-up, retained segments, moves, leader balance, throttling | jepsen-cluster: kill2, rebuild, slow | 3 |
| 8 | Cold boundary: `tsdb_cold_ops`, the move, `.cold` index files; a directory-backed tier for tests | jepsen-cluster: midcommit at the move | 2 |
| 9 | Measurements (§10.3), docs (README section, AGENTS.md invariants, an operator guide) | the numbers | 2 |

*Step 7 as built (R4, 2026-11-24).* The row's 3 weeks assumed pieces that were not there: replica set changes in tsdbd, the
snapshot engine, transfer. R4 was planned as 14 tracks of about 20 builder, review and fix track-days in all (a forecast: the days spent are not counted), and came to about 6,000
lines of new server and engine code (`src/snapshot.c`, `server/rsnap.c`, `rset.c`, `rtransfer.c`, `ctransfer.c`, `cmove.c`
and the rest of the files named in AGENTS.md), 2,600 lines of `tests/test_snapshot.c` and about 40 `test_cluster` scenarios. Built: rebuild by snapshot (make, transfer, install), catch-up past the retention caps,
replica set changes (add, remove, reset), the operator's move and transfer, leader balance (default off), the replay
start apart from the log start, and `kill2`, `slow`, `churn` in the cluster gate. Left to R9: the greedy placement pass
and its triggers, `node drain` and `out`, rebuilding a lost server's replicas elsewhere, the balancer, §8.4's priorities, the
receive-side rate limit, file reuse in a snapshot, §8.5's first bullet. Left to R8: stripe positions (the snapshot carries
`.ec` parts and their PPOS records since snap-ec). Left to R14: rebuild progress in `cluster status`, live changes of the settings. The gate's `longdown` and
`rebuild` nemeses run (13.2).

About 28 weeks for one track; steps 1-2 and 6 can run in parallel with 3-4, which brings it to about 5 months.

**With two HA modes (2026-11-06, D3).** The plan above is replicated mode's. The combined plan of both modes, with
estimates, is [design-ha-modes.md](design-ha-modes.md) §7; how this plan's steps map into it:

- **A deployment runs one mode** (`tsdb cluster init --mode`, design-ha-modes.md M7); there is no mixed step.
- **Shared by both modes** (built once): step 0 (S0, which also defines every wire body the HA work needs before the
  1.0 freeze, and the namespace-event payloads shared by the ledger and this design's markers, design-ha-modes.md
  §2.1), step 1 (S1, extended with shared volumes, §7.1 there), the part of step 4 that is peer links, TOPOLOGY and
  forwarding, and users in the metadata group from step 5 (S2; per-volume admission is built once, in ha.md's N1,
  which does not wait for the N0 probe), the rest of step 5 (S4, name slots with two-phase moves), step 6 (S3, clients
  and the Pulsar sink), step 8 (X1, the cold boundary) and step 9 (X3).
- **Replicated mode only**: step 2 (R1), step 3 (R2: the engine's replica mode, and the marker backend of the journal
  hook that N4 builds), the rest of step 4 (R3: replication, ISR, promotion, leases), step 7 (R4, rebuild).
- **Order: shared mode ships first**, because production runs on NFS today: the N0 probe on the production NFS
  servers, then the shared-mode engine and HA manager on the metadata group; replicated mode's R2-R4 after it. R1
  (step 2) continues in parallel: it is sans-IO and blocks nothing. The estimates there are in track-days, gate hours
  and external dependencies, calibrated on the first checkpoints of steps 1 and 2.
- **What steps 1 and 2 already give shared mode.** Step 1 (`cluster-s1`, 35e1456 and ede84e5: the Raft core,
  `server/meta.c` with members, volumes, leader, epoch, ISR, epoch history, name slots and users, epoch-conditional
  operations, snapshots, the step checker, the simulator, tsdbd's peer thread and the CLI) serves shared mode as it is:
  an owner change is `META_OP_VOLUME_LEADER`, with the candidates as the ISR. It must change before its formats settle
  (design-ha-modes.md §7.1): an extensible heartbeat body, heartbeats on a thread with no Raft log I/O and syncs on a
  worker (as §2.3 above already says), step-down on a stalled sync, the state directory on a local disk, a voter-role
  fault instead of `_exit` in a shared-mode deployment, the shared-volume operations, and (from the verification of
  2026-11-06) voter eligibility flags with replacement by Raft progress rather than heartbeats heard, `--witness`,
  metadata copies persisted on every member, reserved epochs and slot freezes. Slot freezes and the progress-based
  voter replacement apply to replicated mode as well. Step 2 (`cluster-s2`,
  44b352b: the replication core) gives shared mode nothing it needs, only the method of a sans-IO core under a
  simulator, which the shared-mode HA manager copies.
- **Amendments the running cluster-s1 track must take** are kept in one list, design-ha-modes.md §7.1 (items 1-22):
  those of the HA modes' review and verification, those from the user's answers of 2026-11-06 (power feeds for voter
  placement, the `failover` and `read_barrier` settings), and those from step 2's simulator ("Corrections from step
  2's simulator" above: replica instance ids in the ISR, `unanswered` members, promotions conditional on the ISR
  version, an uncapped epoch history, replica open generations, resignations of a restarted leader, the commit point
  in a shrink). Steps 3 and 4 take the driver contracts of §4.2 and the join, snapshot and cut rules of §8.

## Later

- **The cold tier itself.** intellistream-objects (`isod`, at c9c938e9) is the user's distributed, erasure-coded
  object store: chunkstores on raw devices, a Raft-replicated metadata service, an S3-style gateway that Reed-Solomon
  codes objects across servers, and self-healing. The cold tier may simply be isod behind `tsdb_cold_ops` over its S3
  API, rather than erasure codes inside tsdb; the separate design should weigh that first (range GETs, `put` durability
  at the pool's redundancy, latency of cold reads, one more system to run against code tsdb would own).
- Shipping merged parts instead of merging on every replica, if the merge CPU measured in §10.3 hurts and the network
  has room (100 GbE).
- Rebuilding a returning replica partially, from the part position ranges, when its absence outlived the retained WAL.
- ~~A rolling upgrade protocol for the peer links.~~ In 0.11.0 since 2026-11-09 ([design-cluster-data.md](design-cluster-data.md)
  E37-E41, §14.1).
- A local cache of cold granules on replicas.
- A read lease from the ISR rather than the Raft leader, so that leader reads go on while the Raft majority is lost:
  each ISR member promises the leader not to answer a FENCE for a higher epoch until `lease_ms × (1 + drift)` after its
  last ack, and a promotion waits those promises out. It changes §6.2's promotion and is worth it only if quorum loss
  turns out to happen (verification of 2026-11-06, design-ha-modes.md).
- Reads across volumes at one instant, if a user needs them.

## Open questions

None for this mode. The six questions of the first draft were answered on 2026-11-06 and are decisions D1-D6 at the
top of this document. The questions about the two modes together (voters and witnesses on nodes without data disks,
the order, the N0 window, placement of names in shared mode, the read barrier, escalation of a stuck release) are in
[design-ha-modes.md](design-ha-modes.md); they were answered on 2026-11-06 (M20-M25 there). Of those, two touch this
mode: voters go on servers in different racks and power feeds (M20; here every server has its own disks, so §2.2's
rule gains the power feed), and prefix groups of names (M23) are built in S4 for both modes, with hash over all
volumes staying the default of §3.3.

## Unverified assumptions

- U1: Replication adds about 0.15 ms to a small insert on 25 GbE (A4). To measure first (§10.3).
- U2: 48 WALs per server with group commit do not saturate the NVMe's flush rate. To measure.
- U3: The Raft core builds with tsdb's flags (gnu11, the warnings tsdb uses) with only the compat shim.
- U4: Merge CPU on three replicas fits the sizing rule at the README's ingest rates.
- U5: Leases need the slew bound of A5; chrony's default `maxslewrate` (83,333 ppm) would make them long. The operator
  guide must set it.
