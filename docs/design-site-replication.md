# Site replication: remote sites to a central site over a thin link

Status: **Plan, not implemented.** Written 2026-12-16 against main at e9ba6e7b (VERSION 0.12.1, disk format 11,
src/internal.h:52); every code citation kept here was checked again at 2255a4d3. No code was changed for this plan (the
commit that adds it also adds its row to docs/roadmap.md). Every number is either a measured result from the repository
(with its source) or marked **estimate**.

**This is the design-level text**, condensed after round 22: every requirement, decision, measured number, alternative,
failure case, test and track is kept; every safety-relevant mechanism is an **invariant** (what must hold and why, with
the test or planted bug that proves it), building it left to its track. Section 14 lists the review's traps as rules.
Sibling plan: `docs/design-lossy.md` (lossy compression); section 11 here and its section 12 say how the two combine.

How to read this: the one-page summary, the word list, the decisions and sections 1 to 4 are for anyone. Sections
marked **(for implementers)** describe engine internals and can be skipped by an operator.

---

## In one page

**The need.** Data is written at remote sites, such as offshore platforms. It must reach a central site (onshore) over
a link that is slow (often a few Mbit/s or less), far away (satellite round trips of more than half a second are
common) and down for hours or days at a time. Pipelines that carry such data as JSON or OPC UA messages spend about 50
to 150 bytes per reading (the owner's figure; not measured here). tsdb stores the benchmark data set at **1.4 bytes per
row** once settled (AGENTS.md:2496, measured 2026-11-29), against 12 bytes raw. If the link carried data in a compact
column form, the same link would carry roughly 30 to 70 times more readings (**estimate**: the site batch size is still
to be measured, section 3).

**Why not tsdb's cluster.** Its replication is synchronous, designed for one data center with round trips below
100 µs (design-cluster.md:111): a site would stop writing during every outage (2.1).

**The proposal.**

1. At the site, tsdb runs with its **change feed** on (the ordered record of every change). A **shipper** inside the
   site's tsdbd reads the feed in order, cuts it into **site batches**, encodes each batch in a small, frozen column
   format, and writes it to an **outbox** on disk. Data is compressed *before* it waits: days of outage take little disk.
2. Two **lanes** share the link. The **live lane** sends the newest value of selected series (alarms, key figures)
   every few seconds, ahead of everything else. The **bulk lane** sends every row, lossless, oldest first, strictly in
   order, as fast as a bandwidth cap allows.
3. At the central site each site is **one volume** that only the site link may write. A batch is applied **in the
   same atomic commit as its position** (a batch too large for one commit goes in several, each recording how far it
   got), and only if it continues exactly where the previous one ended. So every batch is applied exactly once, in
   order, across crashes, retries and reconnects. This matters since 0.12.0: series keep duplicate timestamps by
   default (docs/design-v012.md:14-24), so applying a batch twice would double its rows.
4. Query users at the central site can always see **how complete each site's data is**: a per-site "applied through"
   time, readable as an ordinary series by every client.
5. A site that already has history is **seeded** first: online, or on physical media for large histories.
6. Optional **data-diode mode** for one-way links: the sender repeats batches and adds error-correcting parity; the
   receiver reports any gap it could not fill and never hides it.

**Size of the work** (estimate): about **65 to 84 track-days** in all, in five milestones (section 10). The first
milestone, live values onshore (11 to 14 track-days), is useful on its own. The bulk lane with exactly-once delivery
reaches users only after its fault test (`make jepsen-site`) passes.

---

## Words used here

| word | meaning |
|---|---|
| site, central site | where data is written (offshore), and where it is collected (onshore) |
| link | the network between them: low bandwidth, long round trip, long outages |
| WAL | write-ahead log: every small write is appended here first and made durable; parts are written later |
| part | an immutable file of rows sorted by series and time, compressed with tsdb's codecs |
| merge | background work that combines parts into larger ones; longer runs of rows per series compress better |
| `fno`, position | a 64-bit number every WAL record takes; it never goes back (AGENTS.md "Log numbers") |
| change feed | design-cdc.md: keeping WAL segments after use so a reader can follow every change in order |
| slot | a named reader position in the change feed that holds old segments back, up to a cap |
| source | one source volume of a site with one `feed_id`; a new `feed_id` (after a restore) is a new source |
| cut, exact cut, P | the state of a volume at exactly one position P: every change up to P, none after (5.5) |
| ISR | in-sync replicas: the copies a cluster write waits for before it is acknowledged |
| LWW | last write wins: for a series created with `TSDB_SERIES_UNIQUE_TS`, a later write at the same time replaces the earlier one |
| dup series | a series created without that flag (the default since 0.12.0): equal timestamps are all kept, in write order |
| counter | a series type whose rows are increments (design-v012.md:84-116): applying one twice doubles the sum |
| tombstone | a record in a part that hides older rows in a time range (how deletes and replaces work) |
| exactly once | each batch's effect appears at the central site once: never zero times (unless reported) and never twice |
| outbox | the shipper's durable on-disk queue of encoded batches waiting for the link |
| chain | the order of a source's frames: each names where the previous one ended (`prev_end` and a check) |
| cursor | per source at the central site: where its chain stands (the file `SITECUR`, 5.9) |
| group | the frames of one write too large for one frame, applied together |
| piece | one frame of a bootstrap or resync; the pieces of one resync carry its number and their own |
| watermark | "every write the site committed before site time T has been applied here" (5.10) |
| IDLE frame | a caught-up source's claim that moves its watermark without a batch (5.10) |
| bootstrap, seeding | the first full copy of a site's existing history (online, or on physical media) |
| resync | a repair that replaces series at the central site with their state at an exact cut of the site |
| floor, floor hold | the oldest time of a series the site still speaks for; below it the central site keeps its own history, and a floor the site cannot prove is recorded onshore so no later repair goes below it (5.13) |
| held range, `SITEHOLD` | a range of a series the central site keeps whatever the site does: a held delete (archive mode) or a floor hold; recorded in the file `SITEHOLD` (5.9) |
| key batch | a batch that depends on nothing sent before it on the wire: no codec state carried in, and every history its series need (5.14); every batch's stored form decodes alone (5.3) |
| codec set | the list of column encodings a site stream may use; a version number names it |
| zstd | a general-purpose compressor tsdb already uses |
| data diode | a network device that physically lets data pass in one direction only |
| FEC, parity | forward error correction: extra data that lets a receiver rebuild lost pieces without asking |
| carousel | under a diode: the sender keeps re-sending recent batches slowly, so a receiver that missed them can fill the hole |
| AEAD | encryption that also proves the data was not changed (for example AES-GCM) |
| nonce | a number used once per encrypted frame; reusing one with the same key breaks the encryption |
| TLS, mTLS | encrypted connections; mTLS also checks a certificate on the client side |
| SCRAM | the password login tsdbd uses; the password itself never crosses the network |
| RTT | round-trip time: from sending a message to receiving its answer |
| intent | a small file that makes a multi-file commit all-or-nothing across a crash |
| fence (`lw_enter`) | the engine's guard that keeps a small write from overtaking a large one in progress; on a cluster leader it also orders the log's markers |
| class history | the per-series record of which partition size its rows go to; every placement of rows reads one frozen copy of it |
| `MOVED` | a cluster answer: "this volume is led by another member; go there" |
| settle, EC tier | moving old parts to erasure-coded storage (AGENTS.md "Settled parts") |
| deadband, swinging door | ways of dropping readings that stay within an error band (lossy) |
| lossy history, `from_ts`, finer | words of `design-lossy.md`: a series' list of rounding settings over time, each in force for rows with a timestamp at or after its `from_ts`; a finer setting has a smaller error bound (section 11) |
| invariant | a rule that must always hold; each one here names the test that proves it |
| planted bug, mutant | a deliberate bug built into a test binary; the named test must fail with it, or the test proves nothing |
| Jepsen, nemesis | a fault-injection test: a "nemesis" breaks things (kills, cuts, power loss) while a checker proves nothing was lost or invented |
| crashfs, outagefs | the test harness's simulated power loss and failing or full disks |
| track, track-day | a unit of build work (build, adversarial review, fixes); one agent working day on one track |

---

## Decisions for the owner

The plan is written to the recommendation in each row; any can be changed.

| # | Question | Recommendation | Main alternative | Why |
|---|---|---|---|---|
| D1 | What travels on the link | **Site batches**: position-ordered slices of the change feed, re-encoded per series in a small frozen codec set, in a versioned stream format of their own (5.3) | A far replica of the cluster; shipped part files | Survives days of outage, keeps the two sites' versions apart, carries deletes and replaces, compresses close to parts (sections 2, 4) |
| D2 | Order of the bulk lane | **Strictly oldest first**; the newest values arrive through the live lane | Newest first at full resolution | Out-of-order apply breaks last-write-wins and deletes at the central site unless the engine ranks rows by the site's position, a deep engine change (5.16) |
| D3 | Where live values land onshore | **A separate small live volume per site**, names `_live/<site>/<name>`, short retention (default 7 days) | Into the real series; memory only | Writing live samples into the real series would duplicate rows when the bulk lane delivers them later |
| D4 | Which site operations are forwarded | Inserts, deletes, replaces, series creation, state names: **yes**. Retention changes and `drop_before`: **no** (the central site keeps its own history). See D13 for old deletes | Mirror everything | The change feed decides the same for its Pulsar sink (design-cdc.md:64, F25) |
| D5 | Where the site link lives | **Its own listener and frames in tsdbd** (`--site-port`), TLS and login required | New ops in the client protocol | The client protocol requires every change in all four clients at once (AGENTS.md "Protocol"); a site link has one sender, and diode mode needs its own framing anyway |
| D6 | When the outbox is full | **Stop cutting new batches**: the feed slot then holds the WAL back up to its cap; past that, a **resync** at an exact cut, recorded and alarmed. Never drop silently | Drop oldest (what the client spool does, client/tsdb_spool.h:27) | Silent loss of the oldest data is wrong for a system of record |
| D7 | Data diode in the first release | **Later** (milestone M4); the version-1 format already has the fields it needs (authentication, shards) | In the first release | Most sites have a two-way link; the diode needs its own security and test work |
| D8 | Gap policy under a diode | **Stall and alarm** (apply nothing past the gap, but keep what arrives after it); a superuser may skip a gap, which is recorded with an audit entry | Skip automatically | Skipping hides loss; stalling makes it visible and keeps everything before and after the gap |
| D9 | Who opens the connection | **The site, outbound**: from the site's DMZ out to the central site's DMZ | The central site dials in | Industrial security zones (IEC 62443 zones and conduits) usually allow outbound connections from the site and refuse inbound ones |
| D10 | Compatibility promise of the site stream | **Every later tsdb reads every site stream an earlier one wrote**, for the small frozen site codec set only (5.3); the engine's own block formats stay free to change | Same version on both sides | Remote sites upgrade rarely; the central site upgrades on its own schedule. The export stream makes the same promise with its own simple encoding (docs/export-format.md:8-10) |
| D11 | Lossy data | **Only in the live lane** by default. Lossy bulk only through `design-lossy.md`'s quantization, applied **when the site writes the row**, so both copies hold the same values and the setting travels with the series (section 11) | Lossy encoding in the shipper only | A shipper-only lossy step makes the central copy differ from the site (breaks R3 and the digests) and, once the site expires its data, the lossless original is gone for good |
| D12 | Series names onshore | **`<site>/<name>`**, one prefix per site; reserved names start with `_` (`_live/`, `_site/`) and site names may not; a site name is 1 to 64 bytes of letters, digits, `.`, `-` and `_` (it is a name prefix and a META line, 5.9); a cluster site adds its source volume's number, `<site>/<N>/<name>` (MP-1) | Names as written at the site | Series names are unique across a whole single-server database (include/tsdb.h:249-250; a cluster's per volume, src/volumes.c:2357-2359); the prefix also gives per-site grants with the existing `prefix:` grammar |
| D13 | Deletes of old data at a site | **Archive mode** at the central site: a delete whose whole range ends more than `archive_age` (default 7 days) before the delete's own commit time is still forwarded, flagged "held", and the central site **holds it back**: not applied, but recorded durably in the same commit as the cursor (`SITEHOLD`, 5.9), logged, counted and listed; resyncs and digests respect it (5.13, 5.15). Replaces are always forwarded whole and applied | Mirror mode: every delete forwarded | Site operators delete old data to free a small disk or clean up tests; the onshore history is usually the long-term record. Site operators should free disk with retention or `drop_before` (never forwarded) |
| D14 | May other clients write into a site volume | **No**: only that site's link makes the changes the link carries (5.9, 5.11), lossy settings and rules included; others get `TSDB_ERR_READONLY`, which no client retries, and tsdbd's log line names the site. Retention stays the central site's own (D4) and is allowed, except on the two `_site/<site>/` series, which keep for ever (5.10); `drop_before` is refused on a site volume (5.9: use retention). An operator command detaches a site to make its volume writable again, lossy settings and rules excepted (they come from the site, GT-0) | Allow writes (grants only) | A local write breaks "central equals site" (R3), and a later resync would silently wipe it. Corrections are made at the site and flow onshore |
| D15 | Bandwidth cap and outbox placement | **A link cap is required** (the shipper refuses to start without one), with an optional time-of-day schedule. The outbox has a size cap and a free-space floor (default: stop at 20% free on its file system), so it may share the WAL's disk | Unlimited by default | A shipper at full speed would starve voice and operations traffic on a shared satellite link, and a single-disk site must never fill its WAL disk |
| D16 | How dashboards read live values and history together | **Two names, clearly marked**: `_live/` series are samples, documented as "not every reading, never average or count them"; a documented query pattern joins them. Later, optionally, `QUERY_LATEST` on `<site>/<name>` may answer from the live sample (a protocol change) | Merge them server-side now | Keeps the first release free of protocol changes; the `_live/` prefix makes the difference visible in every tool |
| D17 | Codec set versions and upgrade order | **Pin the codec set per site** (default: the oldest the release supports). Upgrade the central site first. A site refuses to send a codec set the central site cannot read, names both versions, and can re-encode its outbox | Always the newest | The outbox can hold days of encoded batches: an older central site must never receive a backlog it cannot read |
| D18 | Entry address of a central cluster | **One stable address** (a virtual IP or DNS name, or a small TCP proxy); the member that takes a batch stages it and hands it to the volume leader internally | The site follows `MOVED` to each leader | Offshore firewalls usually allow one destination; after a failover the site must not need a firewall change |
| D19 | Exposing a listener to a wide-area network | **Behind a VPN or DMZ proxy**, with limits on connections before login and a handshake deadline on `--site-port` | Directly on the internet | tsdb's threat model is a backend on an isolated network (owner's rule); the site port is the first listener meant to face a WAN |
| D20 | First copy of an existing history | **Online bootstrap for small histories; physical media (a seed file) for large ones**. Rule of thumb: if the history needs more than about two days of the link, seed it on media (5.6) | Always online | Months of history can take weeks over 2 Mbit/s (5.6) |
| D21 | Can a site be renamed | **No**: the name is part of every series name onshore. A renamed site is a new site (seeded again) | Allow renames | A rename would have to rename millions of series consistently |
| D22 | Who may skip a gap | **Superusers only**, with an audit record (log line and a row in `_site/<site>/gaps`) | Any site operator | Skipping accepts data loss |
| D23 | How query answers show known gaps | **Gaps are listed** by `tsdb site status`, a metric and the queryable series `_site/<site>/gaps`; answers themselves are not flagged | Flag every query answer that overlaps a gap | Flagging answers is a protocol change in all four clients and the embedded bindings; it can come later as its own track |

---

## 1. The problem and the targets

### 1.1 The link (assumed; to be confirmed per site)

- Bandwidth from a few hundred kbit/s to a few tens of Mbit/s, often shared with voice, video and operations traffic,
  sometimes metered.
- Round trip from about 40 ms (low-orbit satellite, radio links) to more than 600 ms (geostationary satellite).
  Typical values, not measured here.
- Outages of minutes (weather, handover) to days (equipment failure, maintenance), and partial outages where the link
  is up but loses or stalls packets.
- Possibly a one-way data diode between security zones (IEC 62443 zones and conduits): nothing can come back.

### 1.2 What must hold (requirements)

| # | Requirement |
|---|---|
| R1 | No acknowledged write at the site is lost on its way to the central site, unless the operator accepts a reported gap (diode, or a resync impossible below the site's retention). |
| R2 | Nothing is applied twice at the central site (dup series and counters make a duplicate visible as wrong data). Bootstrap and resync included. |
| R3 | The central copy of a site equals the site's data, rows, deletes and replaces included, for every time range the site still holds, once the link has caught up (archive mode, D13, and below the floors of 5.13, RS-7's included, excepted and reported). |
| R4 | Latest values of selected series reach the central site within seconds while the link is up, even while a backlog is being sent. |
| R5 | Days of outage are buffered at the site without filling the disk that holds the WAL (a full WAL disk stops the database: AGENTS.md "Fail-stop"), also on a site with one disk. |
| R6 | After an outage, sending resumes where it stopped, at the position level, without resending what arrived. |
| R7 | A bandwidth cap per site, and a priority: live values first, then the backlog. |
| R8 | Encrypted and authenticated link: TLS and login on a two-way link; a pre-shared key and per-frame AEAD under a diode. |
| R9 | Operators see lag, backlog, link use and compression per site, and are alarmed on gaps and stalls. The numbers never claim more than is true. |
| R10 | Optional one-way (diode) mode with the same correctness, except that losses beyond the repair capacity are reported gaps. |
| R11 | Query users at the central site can read, per site, the **watermark**: the site time up to which every write has been applied. A rollup job can wait until the watermark passes the end of its range. |

### 1.3 A worked link budget (arithmetic on assumed inputs, not a measurement)

Assume a site with 20,000 series written once a second: 20,000 rows/s, 1.73 billion rows a day.

| form on the link | bytes per row | source of that number | average rate | per day |
|---|---:|---|---:|---:|
| JSON or OPC UA message pipeline | ~100 | owner's 50-150 range | 16 Mbit/s | 173 GB |
| WAL row records, small writes (upper bound) | 20 | record layout (src/internal.h:1739) | 3.2 Mbit/s | 34.6 GB |
| WAL columnar records (writes of 256 rows or more, zstd level -1) | to be measured (M0) | src/internal.h:1744-1756 | | |
| client insert batches, zstd | 5.03 | measured 2026-11-29, benchmark mix (docs/benchmarks-cluster.md:128) | 0.80 Mbit/s | 8.7 GB |
| part files shipped by cluster replication | ~2.0 | measured, benchmark mix (docs/benchmarks-cluster.md:100) | 0.32 Mbit/s | 3.5 GB |
| settled single-copy parts | 1.407 | measured 2026-11-29, benchmark mix (AGENTS.md:2496) | 0.23 Mbit/s | 2.4 GB |

Site batches are **estimated** at 1.5 bytes per row in the outbox (self-contained batches, 5.4); M0 measures it. With
that, three days of outage leave 7.8 GB in the outbox. On a 2 Mbit/s link (21.6 GB a day) with a cap of 75% (16.2 GB
a day) and a steady load of 2.6 GB a day, the backlog clears in about 14 hours. At 100 bytes per row the steady load
alone (16 Mbit/s) does not fit that link at all. Under a diode (5.14) every byte is sent about **2.5 times** (2
repeats plus 25% parity, defaults to be tuned), plus a slow carousel: about 6.5 GB a day, still within that link.

The benchmark mix is generated data (AGENTS.md "Benchmarks"); real plant data differs. On the real hydraulic rig data
tsdb's values cost 2.5 to 11 bits each (bench/hydraulic/README.md:98-148), before timestamps. M0 measures both, and
`tsdb site estimate` (section 8) measures a real site before it goes live.

---

## 2. What tsdb has today

| piece | what it does | where |
|---|---|---|
| Log positions (`fno`) | every WAL record takes numbers that never go back across opens; durable bound in `FNO` (which also keeps the block and segment numbers in file names from coming twice) | AGENTS.md "Log numbers"; src/fno.c |
| Change feed, step F1 | `FEED`, `FEEDSLOTS`, `requires=feed`, retained segments `fwal_<seq>.log`, a cleaner thread with age, size and free-space limits (24 h, 64 GiB, 10% by default) | src/feed.h:25-29; src/feedclean.c; include/tsdb.h:410 |
| Change feed, reading | direct-commit markers, the reader, `FEED_SUBSCRIBE` / `FEED_INFO` (protocol 18), all clients | docs/feed.md; src/feedlog.c, src/feedread.c |
| Change feed, slots, followers, Pulsar source, HA | **designed, not built** (F4, F5, F9, H1, H2) | docs/design-cdc.md |
| Columnar WAL records | writes of 256 rows or more (and session-carrying writes): id deltas, timestamp deltas, raw values, zstd level -1 | src/internal.h:1744-1756 |
| Markers | COMMIT, DROP, RETENTION, SERIES, STATE, SESSION and the cluster's kinds in the WAL | src/marker.h |
| Retried-write deduplication | per volume, up to 4096 sessions in an LRU, `(session, seq)` with a 64-wide window, carried in `MK_COMMIT` behind the flag `MKC_SESSION` | src/session.c:1-7, 271-272; src/marker.h:87-89 |
| Replica apply of WAL and COMMIT files | a replica writes the leader's records, stages the COMMIT's part files, checks them and commits them | src/replica.c |
| Atomic commits | all parts of one insert, delete or replace are committed through one intent file | src/part.c (`parts_commit`, `intents_recover`) |
| Snapshot cut | a leader's crash image at exactly one position P, taken without stopping writes | src/snapshot.c (`snap_make`) |
| Backup cuts | hard-linked copies of a volume at a commit point with its dictionaries, FNO, MANIFEST, META, RSTATE, PPOS; **not SESSIONS** | src/bkcut.c:1244-1266 (the names a cut takes) |
| Token buckets | per peer link kind (`bucket_take`, a virtual clock with a 50 ms burst window) | server/peerlink.c:1128 |
| TLS | client-port TLS 1.2/1.3, mTLS, SNI over OpenSSL loaded at run time; the C client, peer port and metrics port are still plaintext | server/tls.c; docs/roadmap.md:124-125 |
| Login and rights | SCRAM-SHA-256, grants by `prefix:`, `name:`, `glob:` | server/auth.c; AGENTS.md "Login and rights" |
| Export stream | stable, versioned, checksummed logical stream with its own simple encoding and a read-forever promise | docs/export-format.md:8-10; tools/dump.c |
| Logical digest | a hash of the rows a set of parts shows, for one settle key | src/ecdigest.h |
| Reed-Solomon codec | erasure coding over GF(2^8) (at most 255 pieces per block), every CPU level | src/ec/ |
| Client spool | store-and-forward for one client: memory ring, CRC-framed disk segments, cursor file, drop-oldest or block | client/tsdb_spool.h, client/tsdb_spool.c |
| Latest values | `tsdb_latest` (parts and memtables, nulls on request) and the latest table behind it (parts only, non-null) | include/tsdb.h:860-888; src/ltab.c:2-4 |
| Clock offset | a min-RTT estimator of a peer's wall-clock offset over 60 s | server/clockinfo.c |
| Fault injection | jepsen harness, a proxy in front of every peer port, crashfs (power loss), outagefs (slow, full, failing disks) | tests/jepsen/ |

### 2.1 Why today's cluster replication does not fit

- **It is synchronous.** A write is acknowledged when the in-sync replicas have it. The design assumes one data
  center, round trip below 100 µs (design-cluster.md:111).
- **A learner replica** (never in the ISR) avoids the waiting but not the rest: the leader keeps its log for a lagging
  member for 30 minutes and 4096 MB by default (server/meta.h:249-250); a member further behind is rebuilt from a
  full snapshot, which on a thin link means days for a large volume.
- **The far copy would be a member of the site's cluster**: same metadata group, same volume identity, the leader's
  retention, and it cannot be written. A central site that collects many sites does not fit.
- **The peer port is plaintext** (docs/roadmap.md:124-125).

What is reusable from it: apply a position-ordered log, check every file received, commit atomically.

### 2.2 What changed since the change feed was designed

The feed design (docs/design-cdc.md) dates from 2026-11-02 and 2026-11-06, before three things:

- **Duplicate timestamps are the default since 0.12.0** (design-v012.md:14-24). The feed's "position order is
  last-write-wins order" holds for unique-timestamp series only: for dup series and counters a replayed event adds rows.
  Its own resync recipe ("reset the slot, then snapshot", F20, design-cdc.md:53) replays the events between reset and
  snapshot: harmless for last-write-wins, **wrong for dup series and counters**. This plan uses an exact cut (5.5).
- **Columnar WAL records** (format 10) and **session-carrying records** (0.12): the feed reader of F3 must decode
  them, which design-cdc.md does not cover.
- **Protocol 16 is taken** by 0.12.0 (include/tsdb_protocol.h:293); the feed's ops planned as 16 move to 17 or later.
- **Retried writes are deduplicated** (src/session.c), but the table is an LRU of 4096 sessions per volume and any
  `seq` 64 or more below the highest counts as already applied (src/session.c:271-272). Fine for clients (at most
  64 frames in flight); not a cursor for a link that resumes after days (5.9).

---

## 3. Bytes per row: measured, estimated, and how to measure the rest

### 3.1 What is measured in the repository

| what | bytes per row | conditions | source |
|---|---:|---|---|
| raw row (float32 value + int64 time) | 12 | | AGENTS.md:2496 |
| WAL row record, uncompressed | 20 + 32 per record | layout; small writes | src/internal.h:1739 |
| client insert batches (zstd) | 5.03 | 1 M rows per batch, 4 connections, benchmark mix, 2026-11-29 | docs/benchmarks-cluster.md:128 |
| cluster replication of large inserts | ~2.0 per replica | 1 M-row batches, benchmark mix | docs/benchmarks-cluster.md:100 (4.078 for two replicas) |
| settled single-copy part | 1.407 | 100 M rows, benchmark mix, 2026-11-29 | AGENTS.md:2496 |
| parts a minute after load (merges done) | 1.19 | 100 M rows, **before the jitter change of 2026-10-29**: re-measure in M0 | AGENTS.md:2327 |
| 100 billion rows, merged | 1.161 | 10,000 series x 10 M rows, **pre-jitter** | AGENTS.md:2266 |
| hydraulic rig values only | 2.5 to 11 bits | 8192-value blocks, merged | bench/hydraulic/README.md:98-148 |

Not measured: columnar WAL records per row; WAL after zstd over whole segments (the cluster design guesses "3 to 6
times", an estimate); the export stream; anything at short windows.

### 3.2 Why sealed parts compress better than live batches

tsdb's codecs work on **runs of rows of one series**: timestamps as delta-of-delta, values as small integers once a
decimal scale is found, then zstd. A run of 8192 rows of one sensor compresses far better than the same rows spread
over many small batches. Merges also re-encode longer runs and may store a series with few distinct values as a
dictionary ("about twice the bits in float32, up to eight times in float64" without it,
bench/hydraulic/README.md:160-161). So bytes per row on the link depend on **how many rows of one series a batch
holds**: a longer window gives smaller batches per row but more delay. That is the central trade-off of the bulk lane.

### 3.3 Measurement plan (track M0)

Byte counts are deterministic; wherever randomness is involved report the mean of at least three runs (the owner's
benchmark policy), and timings only from a quiet machine. **Inputs**: (1) the benchmark mix, `build/tsdb-bench
--export` (seven sensor kinds with jitter); (2) the hydraulic rig (`bench/hydraulic/get.sh`, `convert.py`), regular and
with 5 to 50 ms of added jitter; (3) if the owner can provide it, one day of a real site's export with hashed names.
**Values per series, by window**: `build/codec-bench --file` and `build/type-bench --file` use 8192-value blocks today;
M0 adds `--block N` (bench-only) and runs N = 60, 300, 900, 3600, 8192.

**Whole rows per transport unit** (timestamps, values, ids and framing included):

| unit | how | report |
|---|---|---|
| WAL row records | small writes (`build/insert-bench`, 1 to 100 rows per call), feed on | bytes of `fwal_*.log` per row; after `zstd -1`, `-3`, `-19`, `--long=27` |
| WAL columnar records | writes of 256 rows or more | as above |
| parts at flush, after merges, after `tsdb_optimize`, settled | merges off / default / optimized | bytes per row (re-measures the pre-jitter 1.19) |
| export stream | `tsdb DIR export` | bytes per row |
| site batch prototype, **self-contained** (outbox form) | bench-only encoder in the site codec set (5.3), windows of 1, 5, 15, 60 min | bytes per row per window, with and without dictionaries; the cost of each batch's series names (5.3) |
| site batch prototype, **wire form** | the same with codec and zstd state carried across batches | bytes per row; **CPU to re-encode** outbox batches into the wire form on send |

**Costs.** Encode CPU per row at the site (one core), decode and apply rate at the central site, memory per window.

**Decision rule.** Default window: the shortest within 10% of the 60-minute size, unless longer than 15 minutes (then
decide with the owner). The outbox is sized on the self-contained figure. Record in `docs/benchmarks-site.md`.

---

## 4. The transport unit: alternatives compared

| criterion | A. WAL records via the change feed | B. Asynchronous far learner | C. Shipped part files | D. Export stream | E. Client spool to the central site (today) |
|---|---|---|---|---|---|
| Bytes per row on the link | 20 for small writes (upper bound); columnar records and zstd unmeasured (design guess 3-6 times) | as A for small writes, ~2.0 for large inserts (measured) | 1.4 to 2.0 (measured), but merges re-ship rows several times | unmeasured; its encoding (varints, byte planes, zstd) resembles the client batches at 5.03 | about the client wire, unmeasured |
| Latency | seconds | seconds when connected | minutes to hours | a job, hours | seconds |
| LWW, deletes, replaces | yes, in position order (once F2 adds markers for direct commits) | yes | only if every commit ships in order: that is B again | deletes invisible; only "what queries see" at one moment | inserts only |
| Dup series and counters | needs exactly-once apply | exactly once by construction | as B | doubled on a rerun into existing series (the stream carries no position) | the session table's bounded window |
| Central retention independent | yes (expiry is not an event) | **no** | yes | yes | yes |
| Outage of days | slot holds raw WAL, 7 days and 256 GiB at most (design-cdc.md:61) | 30 min / 4 GB, then a full snapshot over the link | the data is the buffer | rerun | 64 MiB default, then drop-oldest |
| Version coupling | the feed's records follow the disk format | same cluster, same compat triple | **same disk format** (changes per 0.x release) | none | client protocol floor |
| One-way diode possible | with a framing layer | no | yes | yes | no |
| Exists | F1 only | one data center only | backup cut and content store | yes | yes |

**Verdict.** Combine their good parts: from **A** the *source* (the only complete, position-ordered record of every
change); from **C** the *idea of the encoding* (per-series runs, not the part file itself); from **D** the *format
rule* (a stream of its own with a version and a read-forever promise, using its own small codec set); from **B** the
*apply rule* (check every byte, apply in position order, commit atomically with the position); from **E** the *outbox
mechanics* (framed segments, a cursor file, torn-tail recovery). That combination is the site batch of section 5.

---

## 5. The chosen design

### 5.1 Overview

```
 SITE (offshore)                                               CENTRAL SITE (onshore)
 +--------------------------------------------+                +-------------------------------------------+
 | writers -> tsdbd (feed on)                 |                | tsdbd --site-port (one stable address)    |
 |               |                            |                |                                           |
 |               v  change feed (slot "site") |                |  site receiver (per site: login, rights)  |
 |          shipper thread                    |                |     |                                     |
 |            - reads events in order         |                |     |  live lane -> live volume            |
 |            - cuts site batches             |   live lane    |     |     _live/<site>/<name>             |
 |            - encodes (site codec set)      | ============>  |     |                                     |
 |            - writes outbox, fsync          |   bulk lane    |     |  bulk lane -> apply batch:           |
 |            - then advances the slot        | ============>  |     |    chain check, decode, build parts  |
 |          outbox (cap + free-space floor)   |   TLS, capped  |     |    one atomic commit + cursor        |
 |          link sender (cap, schedule)       | <============  |     |      + watermark row                 |
 |            live: tsdb_latest every 5 s     |   acks with    |     v                                     |
 |            bulk: outbox, oldest first      |   positions    |  site volume (read-only to other users):  |
 +--------------------------------------------+   (none under  |    <site>/<name>, _site/<site>/...        |
                                                  a diode)     +-------------------------------------------+
```

Every safety rule below is an invariant with an id in square brackets (for example **[CUT-1]**). Section 7 and the
tracks of section 10 name the invariants their tests prove; section 14 lists the traps.

### 5.2 At the site: feed, shipper, outbox

**The change feed** is turned on for the site database (`tsdb DIR feed enable`, include/tsdb.h:410). The shipper owns
one feed slot (step F4) and reads events in position order through the embedded reader (step F3). **The shipper** runs
inside the site's tsdbd (`--site-ship FILE`; a thread, nice 19). It groups events into a **site batch** covering a
contiguous range of positions `(prev_end, end]` of one source volume (5.4), encodes it (5.3), appends it to the
**outbox**, makes it durable, and only then advances its slot. The outbox follows the client spool
(client/tsdb_spool.c): segment files of checksummed frames, a torn last frame cut at open, an `acked` cursor written
atomically (temporary file, fsync, rename, directory fsync); unlike the spool it never drops silently.

- **[SH-1] A frame is durable before the slot moves past it, and a restart reads from the later of the slot and the end
  of the outbox's last whole frame** (the slot is only a floor for the feed's cleaner): no range is lost, cut twice or
  overlapped. `test_outbox` (power loss at every step); planted bugs `slotbeforesync`, `restartfromslot`.
- **[SH-2] Only positions the site made durable (single server) or committed (cluster leader) are delivered**
  (design-cdc.md F13), so the central site never gets a write the site could lose. Checker 4.
- **[SH-3] Nothing is dropped silently, and the outbox never endangers the WAL's disk** (D6, D15, R5). Limits:
  `outbox_max_bytes` (required; `tsdb site estimate` suggests one) and `outbox_min_free_pct` (default 20, above the
  feed's 10%, src/feed.h:29, so the outbox stops first and the slot then holds the WAL up to its own cap).
  Acknowledged batches are kept `outbox_keep_acked_s` (default 7 days) to refill a central site restored from backup;
  they never count as backlog and go first, oldest first, before the shipper stops cutting. A reserved area (default
  1 MiB) keeps room for gap and resync records. `test_outbox` (limits), checker 8.
- **[SH-4] Of one source volume only the newest `feed_id` is fed.** A new `feed_id` (`feed new-id` after a restore, or
  the renewal at a torn `FNO`) is a new source, started with a full resync from 0 (5.13, RS-7); no frame of the earlier
  `feed_id` is sent again and the outbox drops them. WM-4 relies on it.

**Why encode before buffering.** Three days of the 20,000-series example as small-write WAL records is up to 104 GB
(20 B/row, an upper bound; large writes' columnar records: M0); in the outbox about 7.8 GB at an estimated 1.5 B/row.
The feed's own retention (24 h and 64 GiB per volume, src/feed.h:27-28) then covers only the shipper's encoding lag.

### 5.3 The site stream format and the site codec set

A **site stream** is a sequence of frames with its own magic and version (`TSDBSITE`, version 1), little-endian, each
frame checksummed like the export stream. Every frame header has an **authentication field** (kind 0: none, inside TLS;
kind 1: AEAD with a per-site key, under a diode, 5.14), so version 1 already allows diode mode. The envelope and the
HELLO, CLOCK and LIVE frames come first, with the live lane (M1); the live lane never depends on a bulk frame (5.7).

| kind | content |
|---|---|
| HELLO | site id, source database and volume identity, the source's `feed_id` (not on a live-only connection, 5.8), stream version, codec set version, the sender's wall clock |
| SERIES | part of one batch, in front of its BATCH: every series the batch names (a batch-local index, name, type, flags `UNIQUE_TS` and `COUNTER`), the state names it uses and, for a lossy series, the `LOSSY` history entries the outbox has not carried yet, oldest first, each with its position in the history (at most `TSDB_LOSSY_HISTORY_MAX` = 1,024), the whole history in a bootstrap or resync piece and a key batch, and under a diode in the first batch naming the series after each key batch (DI-2); with a whole history its length, for a plain series too (0, RS-6) |
| BATCH | one site batch, or one piece of a large write (5.4) |
| LIVE | live samples with the live lane's own declarations (5.7) |
| CLOCK | a heartbeat with the sender's wall clock and newest durable position, for lag on the receiver's clock; moves no watermark |
| IDLE | a caught-up source's watermark claim `(E, T)` with the check of `E` (5.10); outside the chain, never in the outbox, not acknowledged |
| GAP | a gap the site knows of (5.12, 5.13), in the chain like a batch |
| DIGEST | verification at an exact position P (5.15), in the chain; compared when the cursor is at P, never committed (AP-7) |
| PARITY | diode only: Reed-Solomon parity shards (5.14) |

**What a SERIES frame must carry, and when.** A series' description grows after its first batch: a state series uses
new codes (created at first use, include/tsdb.h:485-488) and a lossy setting changes. The feed carries neither (names and
state codes are not events, design-cdc.md:157-158; the lossy plan writes no marker on a single server). So when the
shipper cuts a batch, **after** reading its events, it reads the dictionary and `tsdb_series_lossy_history` and puts the
SERIES frame in front of the BATCH.

- **[ST-1] Everything a batch's rows depend on (series, state names, every history entry in force) is in the chain
  before that batch.** It holds as a code is created, and a setting recorded and synced (design-lossy.md 5.6, W8),
  before any row uses it, and the batch's events are read after its rows were durable. An entry may arrive before the
  site's position of its change, never after the first row it governs; the central site rounds nothing and an entry,
  series or state name it already holds is a no-op, so a shipper that lost track sends again. Early is harmless, but for
  a finer entry made after a site delete and merge of a future-stamped coarse row: central reads that row under the
  finer bound until the delete applies (Q10). A change to a series with no later row goes with its next batch. Planted
  bugs `seriesonce` (names and entries only with a series' first batch; checker 9) and `historybeforerows` (S3's test:
  history read before the rows, so a coarser setting between two unflushed batches is missing in the second).
- **[ST-2] A batch's outbox form (SERIES frame and BATCH) decodes alone, from itself and what the volume holds durably**,
  so a central restart, a leader failover, the member that stages and hands a batch on (5.8) and a diode receiver after
  a restart all decode it. A connection may leave out declarations it carried and carry codec state (5.4), but that
  **wire state** lives only in the decoder of the member that took the connection, which turns each frame back into its
  outbox form first, and ends with the connection. Cost (estimate): 20,000 series of 40-byte names are 0.8 MB a batch
  before zstd; M0 measures it. Planted bug `seriesmemory`.

A **BATCH** carries `prev_end`, `prev_check`, `end`, `end_check` (positions with the low 32 bits of that record's hash,
as the feed's cursor, design-cdc.md F19), `commit_ms_first` and `commit_ms_last`, the site's now at the cut (the
shipper's read of `eng_now_ms`, 5.13), the source's **drop floor** and `ret_seen` (5.13), the floor holds of the retention
changes it covers, the archive mode and age it was cut under, a group id and a "last piece" flag (5.4), and for a
bootstrap or resync piece its resync number, whether full, its piece number (last flagged) and in piece 1 the gap it
records (5.9). Per series it carries **tombstones** (time ranges deleted or replaced, each with a "held" flag), then
**rows** as a timestamp column, a value column and a validity bitmap for nulls.

- **[ST-3] Pre-resolving inside a batch follows position order and part semantics.** Per series, events in position
  order: a delete removes the batch's earlier rows in its range and becomes a tombstone for older data onshore; a
  replace becomes a tombstone plus rows; in a unique-timestamp series a later row replaces an earlier one; dup-series
  rows all stay in order; counter deltas stay. This matches a part, whose tombstones hide older parts' rows, never its
  own. Planted bug `resolveorder`.
- **[ST-4] Archive mode is decided once, when the shipper cuts a batch, and the header records the mode and age**, so a
  resent batch is decided alike (D13). The input is the receiver's last HELLO answer, kept durably with the outbox's
  acknowledged position, also across restarts with the link down; before any answer (a new site, a lost state, a diode)
  the shipper's configuration, **archive mode with the default age unless configured otherwise**: archive by mistake
  keeps rows a superuser can still release, mirror by mistake deletes them for good. Under a diode a receiver whose own
  mode or age differs alarms and applies as cut. In archive mode a delete whose range ends more than `archive_age`
  before its own `commit_ms` is not pre-resolved; it travels flagged **held**, never applied, and recorded (5.9).
  Planted bugs `modebeforehello` and `heldnotforwarded` (old deletes dropped by the shipper, so never recorded).

**The site codec set (frozen, versioned).** The stream does **not** carry the engine's block formats, which may change
with the disk format before 1.0. It uses a **small codec set of its own**, specified in `docs/site-stream.md`:
timestamps as bit-packed delta-of-delta; values as decimal scale with bit-packed deltas, XOR fallback for floats, raw
fallback; bool and state as bit-packed runs, state codes named by SERIES frames; an optional per-series value dictionary
(if M0 shows it pays); zstd over the whole frame. It is the list the roadmap plans for codec-compressed client inserts
(docs/roadmap.md:147, "need only be lossless"); one specification can serve both. The format is defined by the spec and
**golden files** (`tests/data/site-v1.tsdbsite`, as `tests/data/export-v1.tsdbdump` is for export).

- **[ST-5] The receiver decodes every column into rows and its own part writer encodes them: it never stores the
  sender's bytes, and its decoders are safe on any bytes.** A fuzz harness `fuzz_site` joins `make fuzz`.
- **[ST-6] A site never sends a codec set version the receiver cannot read** (D17): each site pins the version it writes
  (default: the oldest the release supports); HELLO's answer reports the highest the receiver reads; on a mismatch the
  site reports both and offers `tsdb site outbox reencode --codec-set N`. Upgrade the central site first.

### 5.4 The bulk lane: order, batch size, large writes

- **Order.** Strictly by position, oldest first (D2); a batch applies only if it continues the cursor exactly (5.9).
- **Where a batch ends.** At the first of: the window (default from M0; estimate 5 to 15 minutes of positions), a size
  cap (default 8 MiB encoded, about 30 s on a 2 Mbit/s link), or an event that must end a batch.
- **Large writes span several frames.** A site may take a billion rows in one call. Such a write becomes a **group**
  of BATCH frames sharing a group id, each at most the cap; the feed marks a write's last event (`group_last`). The
  shipper streams through its parts series by series (memory: one frame plus one series' run, estimate tens of MB).
  The receiver stages a group's frames on disk, as a replica stages COMMIT files, and commits the group when the last
  arrives; the cursor moves only with the last (AP-7, AP-8). A crash or drop midway leaves staged pieces that the next
  connection continues (5.8) or that a chain mismatch discards. Planted bug `groupearly` (pieces committed one by one).
- **Compression across batches** (decided by M0). The outbox stores batches **self-contained** (ST-2). On the wire,
  within one connection, the sender may carry codec state (last timestamp and value per series, a zstd window over
  earlier frames) and skip declarations it already carried, at the CPU cost of re-encoding on send (M0 measures it),
  turned back into outbox form by the member that takes it (ST-2; only an outbox-form batch resumes, 5.8). The state
  resets at every reconnect (the first batch is a key batch), and under a diode every K-th batch is a key batch (5.14).

### 5.5 Exact cuts (for implementers)

Bootstrap, resync and verification need **the site's data at exactly one position P**: every change up to P, none
after. Reading "current data" while writes go on and continuing the feed from another point misses events or delivers
them twice, and for dup series and counters a duplicate is wrong data (2.2).

**The mechanism** is the backup cut's (src/bkcut.c), which follows the snapshot cut but makes a directory a plain
engine reads as a crash image: under `flush_lock` then `publish_lock`, reading memory only, it takes P, the part list
and the memtables' WAL segments; it lets go, hard-links parts and segments into a cut directory (a part a merge retires
meanwhile by its `retired_` name), and copies the dictionaries, each to a length read under its own lock. Writes never
wait; the cost is disk for parts merges replace while the cut is held. **The rule that makes it exact**: a batch built
from a cut covers `(cursor, P]`, the feed resumes at P + 1, and nothing after P is in the cut. Retries are bounded.

- **[CUT-1] P covers every change the listed parts hold, and nothing the list lacks.** A replay of the cut skips
  markers, so a direct commit (large insert, replace, delete, drop) is in the cut through its listed parts or not at
  all. *Single server*: the feed's direct commits list their parts and append their marker in one `publish_lock` hold
  (design-cdc.md F17, built in F2), so P is the **appended end** of the WAL (at `wal_durable`, the backup cut's P, the
  feed would deliver a listed commit again, R2); the open rows record is **closed** in the same hold (else a later small
  write extends it past P and the read up to P fails for good); and the group commit makes the log durable up to P
  **before the cut reads any WAL file**. *Cluster leader*: P is the commit point, and the cut retries while RSTATE's
  `done` is below a committed `COMMIT` or `COLD` at or below P, or an unsettle is in flight (src/bkcut.c:796-798,
  819-827). `test_site_cut` races every direct commit and small writes against cuts (`wal_sync_ms` 0 and above, a write
  right after the hold, a cut right after a segment switch, a leader commit held between commit point and publish) and
  compares each cut with a replay of the log to P. Planted bugs `cutdurable`, `cutopenrec`, `cutlatecommit`,
  `cutnodone`; in jepsen, `resyncafter` (a cut taken, then the feed resumed from before it).
- **[CUT-2] The cut is read by exactly the path a restart of the site at P would take.** So it has **no MANIFEST** (a
  directory with one opens as a follower, src/db.c:1221-1222, which fails past `MAX_TAILS` = 8 segments,
  src/internal.h:2113), FNO, and a **META built for the cut, never copied**, with the lines the open's checks need: the
  layout lines; `parts_v8=1` while a part the cut lists has the format-8 header (src/part.c:211-215), from the hold's
  list (`v8_parts_account` may drop the line after it, src/db.c:664); `lossy` and `lossyfilter` with `LOSSY`; `tier` and
  the live `vuuid=` with `.ec` parts; for each marker type in the WAL up to P a word `mk_type_admitted` takes for it
  (src/marker.c:54-61: `ec` or `tier` for `COLD`, `ec` for GC, DIGEST, UNSETTLE and DROP_OBJ); never `cluster` or
  `replica`, a cluster volume's words (`cluster` opens only in the tsdbd holding the volume, src/db.c:635-639). **An EC
  cluster volume's cut is S10's** (scope below): its `.ec` records carry `ppos`, `stripe_version` and `positions`, which
  `record_valid` admits only under `cluster` and `ec` (src/db.c:627, src/ecpart.c:117-125), and its WAL may hold `COLD`
  with no `.ec` part listed; E1 refuses it with one line, and S10 judges them by a cluster EC volume's rules. It holds
  **every dictionary an open needs**: SERIES, STATES, RETENTION, CLASSES and `LOSSY`, the last with its length read
  together with SERIES's (design-lossy.md 5.5, C2). Planted bugs `cutmanifest` (over 8 segments of unflushed rows),
  `cutnov8` (the format-8 fixture upgraded, cut as its last old part merges away), `cutmetacopy` (the live META copied:
  a leader's cut fails), `cutfewdicts` (only SERIES and STATES copied, with a class switch and a retention change among
  the writers), `cutecwords` (an EC leader's cut, one with `.ec` parts and one with only `COLD`, taken by E1 as a plain
  leader's: refused with its line, never `TSDB_ERR_CORRUPT`).
- **[CUT-3] The copies hold P's classes, limits, finer settings and clock; past P only what no row at P depends on.** A
  snapshot may carry records past P because its installer replays on (src/snapshot.c:35-45); a crash image may not.
  SERIES and STATES records past P are harmless, and so are coarser `LOSSY` entries (they claim more error, never less).
  **No class switch and no finer entry after the hold**: once a delete and a merge took a series' newest rows, a
  switch's time (a follower's same race, src/db.c:1236-1240) or a finer `from_ts` (lossy W9's search no longer sees
  them) can lie below rows the linked parts still hold: the open fails `TSDB_ERR_CORRUPT`, or a piece ships a coarse row
  under the finer bound. **RETENTION holds exactly P's limits**: a lengthening after P lowers F (5.13) under rows the
  merges removed (a resync would wipe onshore history, R1), a shortening hides rows live at P. The cut notes the class
  and retention generations and `lossy_gen` (the same check as design-lossy.md C2, from W15, one change in `src/bkcut.c` and `src/snapshot.c`; a finer
  change holds `flush_lock` while the count is odd, W8, so the cut never sees an odd one in its hold) and retries when one
  moved; a piece's SERIES frame carries the copy's history, never the live one; that RETENTION length is the `ret_seen`
  a bootstrap's or resync's last piece records. **The read has one now, `cut_now`**, read in the hold and given as the
  read's clock (`clock_ms`): a cut has no `CLOCK` file, and a clock stepped back would bring back rows the site had
  expired. F and the days a digest skips take their cutoffs at `cut_now`. Planted bugs `cutclasspastp`, `cutretpastp`,
  `cutfinerpastp` (a future coarse row deleted and merged away, then a finer change, after the hold; lossy C2's `copyfinerpastp` covers the same check), `cutnoclock`.
- **[CUT-4] The check of P comes from the record that ends at P, found where the feed's resume finds a position** (a
  `wal_` segment, a retained `fwal_` segment, or the feed's floor once the cleaner removed it; P = 0 has check 0),
  through F3's one lookup; never from the segments the cut links, which an idle or just-flushed volume lacks. Planted
  bug `cutchecklinked` (an empty, an idle, a just-flushed volume, and one whose segment at P is gone).
- **[CUT-5] A tiered site's cut reads the same chunks, around the same stores, as the live volume**: through a tier
  **opened read-only** (R15 D13's follower tier), from the database root's `TIERS` and `db_id=`, attached for the
  source volume's own number (chunks lie under `s<N>/`, src/chunkstore.c:663-667), with every store DOWN at the cut
  passed as down, never opened, and `LOST`, `SHRINKING` and `REMOVED` stores taken as the open takes them (a read-only
  tier now requires every other store, src/tier.c:625-629, 658-663). A read that fails on a store is a failed cut,
  tried again. Planted bugs `cutvolzero`, `cuttierstrict` (a shrinking tier among its cases).
- **[CUT-6] Every object a held cut lists keeps its chunks until the cut is released, and the cut's hold composes with
  every other hold**: a per-object reference counted with the tier's holds for open parts, taken in the cut's hold and
  released before the engine closes; never the backup's pin callback, one per process (src/ecgc.c:46-62), which a
  cluster's backups set and clear. Planted bugs `cutnoecpin`, `cutpinshared` (two overlapping cuts beside a pin
  callback while settles, re-encodes and GC run past `obsolete_part_lifetime_s`).
- **[CUT-7] Every read of a part's mapping this plan adds** (the cut's, the digests', the apply's checks) **goes through
  the SIGBUS-guarded reads** (src/busguard.h, `bg_run`), as design-lossy.md 5.6 (W10) requires of its own.

**Scope and open points.** E1 builds the single server, tiered or not, and the non-EC replicated leader. A cluster EC
leader's `.ec` chunks are reached only through the cluster's cold ops, its `.ec` records are read only by a cluster EC
volume's rules (CUT-2), and a hold in one member's tier does not stop the next leader's `MK_GC`: that read and its pin
(carried by the metadata group, composed with the backup's) come with S10. E1 settles (U9) whether the read opens the
cut read-only as an engine or reads its parts and WAL records (either way with every check of that open, CUT-2), and
CUT-5's attach. A fence over the volume for the whole read needs no new path, but writes wait (small sets only).

### 5.6 Bootstrap: the first copy of a site's history

The feed holds only what was written after `feed enable`, so a site with history needs a first copy, in this order:

1. enable the feed and create the shipper's slot (its position is now held);
2. take an exact cut at P (5.5);
3. ship the cut as **bootstrap pieces** chained `(0, P]`: per series a replace over `[F, +∞)` (F its floor, 5.13) with
   its rows at P. Replaces are idempotent (also for dup series and counters), so pieces commit one by one in number
   order (AP-7) and a crash resumes at the next; only the last moves the cursor to P;
4. stream the feed from P + 1.

**Two ways to carry it** (D20): **online**, encoded from the held cut only as fast as the link drains it, below the
live lane, while the slot holds the WAL from P (up to its cap, 7 days by default); or **on physical media**: `tsdb site
seed DIR --out FILE` writes the pieces into a seed file (the same stream format), `tsdb site import FILE` applies it
through the same apply path, which records the cursor P, and the site streams from P + 1. The slot must still hold P
when the link resumes: carry the media within its cap, or raise it for the seeding.

**Arithmetic (estimate).** 90 days of the 20,000-series example is about 156 billion rows, about 220 GB at 1.4 B/row:
about 10 days of a whole 2 Mbit/s link, so seed it on media. One week (about 17 GB) takes about a day and a quarter
online at the 75% cap (16.2 GB a day, of which the steady 2.6 GB leaves 13.6 GB for the bootstrap). A
**seed-then-stream** jepsen case (`seed`) checks that no row is missing or doubled at P.

### 5.7 The live lane

- Selected series only (a list in `--site-ship`, with the `prefix:`/`glob:` grammar of grants). Each period the
  shipper also matches series created since the last (ids above the count `tsdb_volume_series_count` gave it then),
  so a series created during a backlog joins within one period.
- Every `live_period_ms` (default 5000) the shipper calls `tsdb_latest` with nulls (include/tsdb.h:860-862) for the
  selected series: parts **and memtables** (the latest table holds only parts and skips nulls, src/ltab.c:2-4). It sends
  a value that changed, a **null as an explicit "no value" sample** (bad quality is what an alarm needs), and a
  heartbeat every `live_heartbeat` periods, so a silent sensor differs from a dead link.
- **Live values may be taken back**: with `wal_sync_ms > 0` a value can be visible before it is durable, and a site
  power loss can remove it. Live samples are previews; the bulk lane is the record.
- One LIVE frame per period: live index, time delta, value; zstd. Estimate: 2,000 series changing every 5 s is at most
  6.4 kB/s (51 kbit/s) before zstd; to be measured. Strict priority on the link with its own cap (default 10% of the
  link cap); not acknowledged, not resent, unchanged under a diode.
- **The live lane describes its own series and never waits for the bulk chain** (R4; M1 has no bulk lane at all). A
  LIVE frame first **declares** every series it names that the receiver may not know: live index, name, type (a counter
  as `TSDB_INT64`, below) and the state names its samples use, read when the frame is built. Live indices belong to one
  **sender run** (an id drawn at start, in every frame) and are never reused within it. A connection starts with every
  declaration, and each is repeated at least every `live_redeclare_s` (default 60 s), spread over frames, so a receiver
  that lost one recovers within that time (estimate: 80 kB a minute for 2,000 series before zstd).
- **[LV-1] A sample is applied only under a declaration of its own sender run, so under its site name, type and state
  name; otherwise it is dropped and counted (`tsdb_site_live_undeclared_total`), never guessed.** The bulk lane's
  batch-local indices are unrelated. S5's test, with no bulk lane: a series and a state code first used after the
  connection opened arrive (planted bug `livebulknames`: samples named through the bulk lane's SERIES frames), a lost
  declaration recovers within `live_redeclare_s`, and after a restart that changed the indices every sample lands on its
  own series (planted bug `liveoldrun`: applied under an earlier run's declaration). Checker 6.
- **[LV-2] Live samples never land in a data series.** They go to the site's live volume (D3) as unique-timestamp series
  `_live/<site>/<name>` (a cluster site's with its source volume's number, MP-1), short retention. Site names may not
  start with `_` and source names land under `<site>/`, so a live name never equals a data name (a test uses a source
  series named `live/x`). Planted bug `livetoreal`.
- **Counters**: a `TSDB_COUNTER` cannot be `TSDB_SERIES_UNIQUE_TS` (include/tsdb.h:256-258), so a selected counter
  lands as a unique-timestamp `TSDB_INT64` series, its sample the newest row (an increment), never a running total (totals
  come from the bulk lane). A test selects a counter.

### 5.8 The link

- **Connection.** The site dials the central site's `--site-port` (D9), one stable address (D18). TLS is required: the
  central side reuses server/tls.c; the site side needs a **client mode** of that run-time OpenSSL layer, which T1 adds
  for tsdbd alone. **Licence split:** server/tls.c is `AGPL-3.0-only` (server/tls.c:1) and the C client `Apache-2.0`
  (tools/check-spdx.sh:25-30), so T1's code is never shared with the C client, whose TLS stays separate roadmap work
  (docs/roadmap.md:124-125) in `client/`; no code moves from AGPL into Apache (the other way is allowed: the shipper may
  use client/tsdb_crypto.c for SCRAM, as tsdbd does). Login: SCRAM-SHA-256 as a **site user** with grants on
  `prefix:<site>/`, `prefix:_live/<site>/` and `prefix:_site/<site>/`; optional mTLS, one certificate per site.
- **Exposure** (D19): limits on connections before login, a handshake deadline, the port behind a VPN or DMZ proxy.
- **Opening.** HELLO names the site, source volume and `feed_id`; the answer holds the cursor (`end`, `end_check`, the
  last resync begun and, while unfinished, its last piece, and any split frame in progress, 5.9), the drop floor and
  `ret_seen` (5.13), the source's membership (5.10), the archive mode and `archive_age` (kept durably by the shipper,
  ST-4), the highest codec set read and, for a new source, its predecessors' cursors (RS-7), or "unknown source" (map
  the site first). A live-only connection names the site alone and gets no cursor.
- **Pipelining.** Batches in flight up to about bandwidth × RTT × 2 (300 KB at 2 Mbit/s and 600 ms); acknowledgements
  are cumulative positions (with resync and piece numbers for a piece).
- **Resumable upload.** A batch is sent in chunks and staged by the receiver in a file keyed by (source, `end`, batch
  hash), as a replica stages COMMIT files; after a reconnect the sender continues what is staged (outbox form, 5.4).
- **Pacing.** A token bucket per site link with the required cap and an optional schedule, reusing the bucket core of
  server/peerlink.c:1128 (`bucket_take`), not server/pace.c's rebuild logic, which does not fit. Service order: live
  lane, bulk lane, bootstrap and resync, verification.
- **Reconnect.** Exponential backoff with jitter; a stalled link is caught by a deadline on every acknowledgement.
- **A central cluster** (D18): any member behind the stable address takes the connection; a batch, LIVE or IDLE frame
  for a volume led elsewhere is staged and handed to the leader over the peer bulk link (a new bulk file kind, CL-1),
  the answer relayed. A jepsen case fails the leader over while the site reaches one member. M1's live lane serves a
  single central server; the hand-off is S10's.

### 5.9 At the central site: apply exactly once (for implementers)

**Mapping.** One central volume per site, added by the operator: `tsdb site add SITE [--volume PATH] [--live-volume
PATH]` (at least one; a live volume alone takes only the live lane; the paths differ and neither is mapped already).
Several source volumes of a site map into its one volume, each with its own cursor, watermark and holds (HD-5; on a
cluster site its own prefix, MP-1). Series are created by name with the site prefix and the source's type and flags; an
existing central series of that name with another type or flags (or, on a single server, in another volume) refuses the
batch and alarms (after a site restore: RS-6). On a single server `site add` also refuses a site whose prefixes name a
series outside the volume of their role (`<site>/` and `_site/<site>/` bulk, `_live/<site>/` live): names are unique per
database there (include/tsdb.h:249-250), per volume on a cluster (src/volumes.c:2357-2359).

- **[MP-1] One central series mirrors exactly one source series.** A single-server site's names are unique in its
  database, so `<site>/<name>` is one series; a cluster site's are unique per volume only (design-cluster.md C18's
  database-wide name slots are not checked at a create, the citation above), so its sources map under
  `<site>/<N>/` and `_live/<site>/<N>/`, N the source volume's number (never reused, kept by a restore). State codes
  are the source volume's own (include/tsdb.h:485-487): central maps them by name into its volume's dictionary, never
  stores them as sent. Else two sources' rows, deletes, resyncs, digests and lossy positions meet in one series. In
  S10's workload two source volumes each make a series `temp`, of two types (planted bug `volnameshared`; checker 1).

**[GT-0] A site volume's `LOSSY` holds only what its link recorded** (else check 9 fails). A cluster's `site add` is a
metadata op that knows no series or `LOSSY`, and a check sent ahead of it races a lossy op; so while the volume's META
lacks `requires=site`, on a single server and a leader, under the `LOSSY` file's lock, the apply refuses the frame
(alarmed, naming the entry and `tsdb site detach`) while `LOSSY` holds any entry, and the engine's public lossy calls
refuse, under that lock, a site volume and any volume whose META says `requires=site` (a detach frees rows, never
settings: they come from the site, so a re-add needs no new check). A single server's `site add` makes the same check in
its writer open. **The check's pass is durable on every member before the link records anything**, since the link's own
lossy creates fill `LOSSY`: a single server writes `requires=site` (MT-1) first; a leader makes an opening commit naming
no source (the watermark row only, no `SITECUR` entry) before the link's first marker. **On every member the word is
durable before RSTATE's `done` or `kept` passes that commit**: past `done` a member never applies it again
(src/replica.c:1801-1804; a deposed leader's moved at its publish, 4407-4420), a reopen skips a segment's markers once
`kept` and the commit floor are both past it (src/replica.c:479-486), and the floor cannot wait (the driver saves it as
the commit point moves, src/memtable.c:2860-2862). So a leader holds `flush_lock` (after `jr_serial`, a drop's order,
src/db.c:1936-1950; its own flush runs held) from before the append until the word is synced, between commit point and
publish, its check under the `LOSSY` lock inside (lossy W8's order): no flush saves `kept` past the commit, and no
snapshot or backup cut (RSTATE, then META: src/snapshot.c:769-805, 925; src/bkcut.c:820, 952) falls between. A replica
writes it in its apply of any `MKC_SITE` commit that finds it missing, before its RSTATE save (its `kept` names applied
segments only, src/replica.c:856, 868). `test_cluster siteadd` holds a lossy setting between admission and append while
`site add` commits, flushes a mapped volume's rows while the opening commit waits, kills the leader at each step from
its opening commit to step 5 (also rejoining as a replica, then promoted after a new leader's lossy entry), snapshots
after the publish, and crashes a replica between word and save; `test_site_apply` crashes a single server there (planted
bugs `addprecheck`: checked by `site add`; `clearbycursor`: keyed on an empty `SITECUR`; `clearlocal`: the leader's own
word as the pass; `wordafterdone`: written after `done`; `wordkeptpast`: `flush_lock` only around the word, `kept`
passes it).

**The write gate (D14).** A site volume is written only by its site link.

- **[GT-1] The gate refuses exactly the changes the link makes (5.11), to all but the link.** Refused: in a site
  volume, every series creation (on a single server whose root is a site volume, a create naming no path lands there),
  and on its series rows by any path, deletes, replaces, state names, design-lossy.md's settings, rules (for future
  series too) and creates with a setting, and `drop_before` (it keeps no floor, so the next digest's scoped resync
  would ship the dropped days again; the whole-database call drops the other volumes and answers the site's error); on
  a single server, in any volume, a create under a mapped site's prefixes (it would refuse that site's batches at every
  retry). Allowed: the central retention (D4), except one naming a `_site/<site>/` series (WM-6), and maintenance that
  changes no row. Every write path checks it (tsdbd's routing and the embedded route family); a write naming any series
  of a site volume is refused whole before any volume is written. Planted bug `localwrite`.
- **[GT-2] The gate keys on the op and the call, never on rights, and runs after every rights check of the op.**
  `unav_write` (server/tsdbd.c:4040) counts `R_RETENTION` as a write (server/users.h:26) and lets a `SERIES` create
  through, and design-lossy.md D8 gives lossy settings `R_RETENTION`; so the four lossy ops (`SERIES_LOSSY_SET` 55,
  `SERIES_LOSSY_SET_MULTI` 56, `LOSSY_RULE` 57, `SERIES_CREATE_LOSSY` 59, and their engine calls) are refused by name. A
  user without the right gets `TSDB_ERR_DENIED`, never the site's refusal (design-lossy.md P8): op 56 checks
  `route_ids`, `auth_ids` with `R_RETENTION`, `cvol_refuse_ids_ex`, then the gate. `tests/test_auth_ops.c` sends every
  op of `TSDB_OPS`, and `test_site_apply` every public embedded write call, from a user with every right (planted bug
  `sitegaterights`: the gate keyed on `unav_write`).
- **[GT-3] The refusal is `TSDB_ERR_READONLY` everywhere, exempt from tsdbd's rewrites, and the log line names the
  site.** Clients retry only `UNAVAILABLE` and `MOVED` (client/tsdb_client.c:1053) and a cluster tsdbd rewrites a
  replica's `READONLY` into one of them (server/tsdbd.c:1777, and in both series ops, 4376-4379 and 4491-4494): a
  rewritten permanent refusal is retried until the budget runs out. The create's rewrite (server/tsdbd.c:4491-4494) is
  the one design-lossy.md SR5 depends on: op 59's handler is built from `SERIES_CREATE`'s and keeps the gate's `READONLY`
  through it. `test_cluster` sends refused ops to a site volume, a `SERIES_CREATE` and op 59 among them, through the
  leader and through a non-leader (planted bug `sitegateunav`).
- **[GT-4] The flag and its mapping have one home per role, and the role is part of it.** Cluster: the volume record's
  `site` and `site_role` fields (a metadata op). Single server: a `site=<SITE>:<ROLE>` line (`bulk` or `live`) in the
  volume's own META, written and removed by `tsdb site add|detach|remove` through the engine's META edit (MT-3) in a
  writer open, so refused beside a running tsdbd (`TSDB_ERR_LOCKED`), as `feed enable` is. Nothing else tells a bulk
  volume from a live one after a restart or restore (planted bug `noroleline`). tsdbd refuses to start, naming both
  paths, when two volumes claim one site and role. `tsdb site detach` clears the flag and stops the link for repairs.

**The cursor.** Per source, `(site, source volume, feed_id) -> (end, end_check, watermark, membership, closed, drop
floor, ret_seen, hold_seq, cseq, rseq, pieces, split)`, in a new per-volume file **`SITECUR`** of checksummed records,
saved like `SESSIONS` (temporary file, fdatasync, rename, directory fsync). Sessions cannot hold it (2.2): an
`MK_COMMIT` session entry is exactly 24 bytes (src/marker.c:320-337), and the table evicts.

- **[AP-1] The cursor is in the same atomic commit as the batch's data, on every role**: without it a batch applies
  twice (R2) or is skipped (R1). Planted bugs `cursorafter`, `cursorsplit` (a commit of its own, against `failover`).
- **[AP-2] It is replicated with the data, carried by snapshots and backups, never evicted, and checked for contiguity
  (`prev_end` and `prev_check`), not "seen".** Planted bugs `cursornotinbackup`, `evictsite`, `nochain`, `nocheckhash`.
- **[AP-3] One place changes it: `parts_commit` under `publish_lock`, on every role; it is saved before the intent is
  removed and never rebuilt from the log.** A site apply always writes an intent (one part too) with a `site` line per
  entry, so the roll-forward restores it; a replica takes the entry from the `MK_COMMIT` it applies. Not where sessions
  are recorded: a leader records those once its marker commits, before its parts are listed (src/replica.c:3948-3962),
  and a snapshot cut in between would skip a batch for good (planted bug `cursorearly`); a log scan would claim batches
  a crashed leader never listed. The intent is sized from its lines (today's `128 + n * 200` bytes truncate silently,
  src/part.c:1546-1550; planted bug `intentcut`), and `SITECUR`'s temporary name is removed at open (`sitecurtmp`).
- **[AP-4] Recording an entry never moves it back**: per source the entry with the higher `cseq` wins, and a commit
  raises the `cseq` of every entry it records, each predecessor's it closes or retires too (AP-5). `parts_commit` unlinks
  its intent without a directory sync (src/part.c:1603-1604), so a power cut can keep an older intent beside a newer one
  and both roll forward in either order (src/part.c:2064, readdir order); a tie could reopen or rejoin a predecessor
  (WM-3, WM-4). A cursor goes back only by a whole-file replacement (snapshot install, `restore-data`). Planted bugs
  `cursorregress`, `cseqownonly` (crashfs between a predecessor's last commit and its successor's close, and the join).
- **[AP-5] On a leader the cursor rides inside the batch's `MK_COMMIT` behind a flag `MKC_SITE` = 2u beside
  `MKC_SESSION` = 1u (src/marker.h:87-89): parts, watermark row, cursor and hold records are one log position**, so no
  failover or snapshot cut falls between them. The decoder reads the site entry after the session list; today it
  refuses other flags (src/marker.c:283-288), and CL-1 keeps older binaries from meeting one. The entry holds every
  source record the commit changes (its own, and those a join retires or a successor closes, 5.10) and a capped list
  of hold records (past the cap the next commits take the rest, AP-8; a retention change's holds past it become one
  over its source volume, 5.13, HD-5). Acknowledge only once durable or committed by the ISR (planted bug `ackearly`).
- **[AP-6] No commit is ever empty**: every commit adds the watermark row (5.10), so a resync piece of a series with
  nothing left on either side still has a part, an intent and an `MK_COMMIT` (`parts_commit` returns at once for no
  parts, src/part.c:1514; a replica refuses `nfiles` = 0, src/replica.c:1816), and a forced resync's release record
  takes effect. A DIGEST frame commits nothing and moves no cursor (5.15).

**Pieces.** All pieces of a bootstrap or resync carry the cursor as `prev_end` and P as `end` (on an idle site P is the
cursor), so each also carries its resync's number, its piece number (last flagged) and whether the resync is full (a
bootstrap is a full resync from 0). Numbers only grow: above the shipper's last, HELLO's `rseq` and, under a diode,
the site's clock in ms. `SITECUR` keeps `rseq` (last begun) and `pieces` (its last piece committed, 0 once finished).

- **[AP-7] A source's BATCH and GAP frames are committed exactly once, in chain order, pieces included, and the cursor
  reaches P only after every piece (or a skip, DI-3); a DIGEST frame has its place in the chain, is compared only when
  the cursor equals its P and commits nothing (AP-6, 5.15): a repeat only compares again.** Next frame: while `split` is
  set, the frame it names (read before `pieces`); else `prev_end`/`prev_check` equal the cursor and, while `pieces` > 0,
  it is piece `pieces` + 1 of `rseq`, while `pieces` = 0 no piece or piece 1 of a resync above `rseq`. Piece 1 of a full
  resync above `rseq`, and a skip, end an unfinished resync and a split frame. Every commit moves `end`,
  `(rseq, pieces)` or `split` forward, so no committed frame passes again. **A source with no entry takes only piece 1
  of a full resync or a skip**: an IDLE one would skip step 2 (GT-0, MT-1). `test_site_apply` loses a middle piece,
  sends a batch between two pieces and IDLE and BATCH frames before piece 1, lets a full resync take over a scoped one
  and repeats an idle site's finished piece 1 (planted bugs `piecenochain`, `resyncagain`, `firstnotpiece`).
- **[AP-8] No commit names more than `MK_FILES_MAX` (4,096) files** (a leader refuses more, src/marker.h:61, and the
  chain would stop for good): a larger frame is applied in several commits over windows of `W` = 1,500 central base
  partitions on a fixed grid (from `partition_ms` and the class sizes, never the volume's parts, so a retry splits
  alike), with **at most two parts per key** (one with every tombstone range, one with every row of every series and
  type, written with the part writer: never the insert path's part per type or per `SORT_CHUNK_ROWS`, src/insert.c:21,
  nor `tomb_part`'s per series, src/delete.c:34); a window then stays under about 3,590 files. Commits before the last
  record `split` = (frame `end`, `end_check`, piece, `done_below`); a resume skips what lies below `done_below`.
  **One-time changes (hold, release and owner records, a gaps row, `closed` marks) go in the first commit; past AP-5's
  hold cap the records go on in the commits after it, in series order, `split` keeping how far they got, and no row of
  the frame commits before the last of them: a frame commits whatever it names (a group naming 20,000 new series, each
  with its owner record; a forced piece's releases), a resume repeats and skips none. The cursor, a join and the
  watermark move only in the last commit.** `test_site_apply` (leader and single server, one-hour partitions, crash
  points between every two commits) covers late rows over 6,000 hours, groups, split pieces, takeovers, a split GAP
  frame resumed twice, every value type in 1,500 partitions and one-time records past the cap. Planted bugs
  `onecommit`, `partperseries`, `splitnoprogress`, `splitanypiece`, `splitpiecesfirst`, `splitredo`, `onetimecap` (all
  in one commit: refused at every retry), `onetimelate` (rows before the last record: a takeover wipes what it held).

**Held ranges: `SITEHOLD`.** A new append-only file per volume of records `(source, seq, kind, series, lo, hi)`, kind
`delete` (archive mode's held deletes, D13), `floor` (`[INT64_MIN, F)`, 5.13; past the cap one over every series of its
source volume, HD-5), `release` (of held deletes only, HD-3) or `owner` (no range: a series' source volume, HD-5); the
kind, never the range, says which record it is.

- **[HD-1] A record is in effect only when its `seq` is at or below its source's `hold_seq` in `SITECUR`**, so it takes
  effect atomically with the commit that wrote it, whether or not that commit moves the cursor; of two records with one
  `(source, seq)` the later in the file wins. Planted bug `holdbycursor`.
- **[HD-2] Records are fdatasynced before their commit's intent or `MK_COMMIT`, and travel with replicas, snapshots
  and backups.** Planted bug `heldinmemory` (a restart or failover, then a resync, wipes archived rows).
- **[HD-3] Records are range operations taken in commit order, and the file's order is commit order on every member**: a
  hold adds its range to its kind's set; a release removes its range from the held deletes however earlier records lie,
  and never from a floor hold, of one series or of a source volume (floors only grow, RS-4). Two sources may hold one
  series, so a single server and a leader append under the per-site lock, a replica in its applier's order. `hold_lock`
  covers an append and its fdatasync (under the per-site lock or `apply_mu`, never under `publish_lock`) and is taken
  alone by a snapshot's or backup's barrier. Planted bugs `holdorder` (a replica's held set compared with the leader's),
  `releasefloor` (a forced resync over floor holds of RS-2 and RS-4: the archived rows under them stay).
- **[HD-4] Held ranges of a source no longer fed stay in effect**: they protect the series; the source's entry stays,
  closed then retired, with its `hold_seq`.
- **[HD-5] A hold over every series covers only its own source volume's series** (every `feed_id`, HD-4): else one
  source volume's floor (RS-2, RS-7, DI-4) cuts another's bootstrap or resync rows, no gap recorded (R1). Central knows
  each series' source volume, a cluster site's by its prefix (MP-1), a single-server site's by an `owner` record in the
  first commits of the first frame naming it (any number, AP-8), and refuses another source volume's frame naming it as
  `SITE_DIVERGED` (a name re-made after a site restore). Planted bugs `holdallvolumes` (one's floor over all, another's
  bootstrap and resync), `ownernocheck`.

**META** (MT-2 to MT-5, MT-1's rules for the volume add and `restore-data`, and LD-2 are one change for both plans,
design-lossy.md M2 to M7, M1's copy rules and S2, made by whichever of S2a, S2, S2b and lossy's L2 comes first, with
both plans' planted bugs).

- **[MT-1] A directory holding `SITECUR` or `SITEHOLD` has `requires=site` in its META, written before the first of them
  on every role, and before the link's first `LOSSY` entry (GT-0); an open finding either without it fails naming the
  file, a read-only one only once a second read of META, after the file's, lacks it too.** Written by `eng_meta_require`
  where GT-0 says (the apply's step 2; a replica's apply of an `MKC_SITE` commit that finds it missing, before its
  RSTATE save; cvolfs writes META only for a new `v<N>`, server/cvolfs.c:380). **`MKC_SITE` is never gated on the word**
  (as design-lossy.md C1's `MK_LOSSY`; CL-1 keeps older binaries from it): a replica syncs the opening commit, and a
  leader commits it, before the word is written, so a gate would refuse a member's own log after a crash between
  (planted bug `mkcsitegated`: `test_cluster siteadd` crashes a replica there). Every fixed list of `requires=` words
  learns `site` and keeps it per volume: both tables of src/feedfile.c (which must agree; lossy's planted bug
  `metawordtable`), the CLI's root whitelist (`clitierwords`), the volume add (it copies the root's META: it drops
  `site=`, `site` and lossy's `lossy` and `lossyfilter`, keeps `feed` and `tier`; planted bugs `volumeaddsite`,
  `addcopieslossy`), and `restore-data`, which today drops every `requires=` line (server/restore.c:1115), keeps every
  word it does not decide and copies the record's `site` fields (planted bugs `restorenosite`, `restorestrips`).
- **[MT-2] Every reader of META reads the whole file through one NUL-terminating helper; every parse of `requires=` goes
  through `meta_requires_parse`, which reports an unknown word whatever its buffer holds; every rewrite of the line is
  one function of src/feedfile.c, sized from its input.** Today fixed reads (512 bytes in the open, src/db.c:572-579)
  cut the last line, `requires=`, and the parser drops an unknown word that does not fit (src/feedfile.c:414). A hand
  list of readers was short three times, so a source check in `make test` fails on any read of a `META` file in src/,
  server/ or tools/ outside the helper, in every spelling (allowed: other formats' `META`, opens only to fsync), and on
  any search for `"requires="` outside src/feedfile.c. Tests pad META past 64 KiB, give an EC volume a 96-plus-byte
  line ending in `ec`, and one unknown word of 200 bytes (`metashortread`, `reqshortbuf`, `metanonul`, `requnknowndrop`).
- **[MT-3] Every rewrite of an open engine's META takes a per-engine `meta_lock`, its directory sync through
  `eng_sync_dir`.** Today rewrites take no lock (src/feedfile.c:426-430) and several writers race (feed enable and
  disable, `v8_parts_account`, two sources' first commits, lossy's first setting): the second rename drops the first's
  word and the next open fails for good. Directories no engine has open keep the plain calls. `chunkpeer_cluster_prepare`
  (server/repld.c:2190, 3399) runs with the old engine open and writes META in a conversion to EC, so S2 moves it
  between the old engine's close and the new open. Planted bugs `metanolock`, `prepareopen` (`test_cluster redund`).
- **[MT-4] The root's writer open gives META a `db_id=` before anything of the engine can rewrite it, synced whatever
  `fsync` says**: the first `tier add` writes it from the CLI beside a running tsdbd under only VOLUMES's lock
  (src/tiers.c:980). A new root gets it in its first META; an existing one after `LOCK` and META's load, under VOLUMES's
  OFD write lock (VOLUMES made if missing; it fails if TIERS lists a store while META lacks `db_id=`), before the tier
  attach, the feed reconcile and every engine thread. A cluster root gets it harmlessly (src/volumes.c:5312-5320);
  tests/test_tiers.c:466-468, 619-628 with 662-672 (the strip case) and 752-756 change. Planted bugs `dbidlate`,
  `dbidnolock`, `dbidnosync`, `dbidremint` (an id minted where `TIERS` names a store).
- **[MT-5] The snapshot make writes the META bytes it read, never a second open** (src/snapshot.c:925-927): a rewrite
  between them leaves META cut inside `requires=`. Planted bug `snapmetareopen`.

**[CL-1] A central cluster takes the feature in a maintenance window, never a rolling upgrade.** The record's fields
move `META_SNAP_VERSION` and the hand-off's file kind moves `PL_CL_VERSION`, both in the compat triple, so differing
builds refuse each other at HELLO; S2 and S10 bump `tests/data/compat.txt` (`make check-compat`, an `inplace.sh` case).
`tsdb site add` on a cluster is refused until `upgrade finish` has recorded a triple that knows `MKC_SITE`
(`META_OP_COMPAT`, design-lossy.md U1's gate): no `MKC_SITE` commit exists while the operator may still go back.

**Snapshots and backups.**

- **[SB-1] The `SITECUR` image is taken inside the cut, under `flush_lock` and `publish_lock`, beside RSTATE's**, so it
  is the cursor of exactly the commits published there; a commit in `(done, P]` travels as a COMMIT and the installed
  replica applies it. Never read after the locks, as `SESSIONS` is. A new SNAPMAN kind. Planted bug `cursorlate`.
- **[SB-2] `SITEHOLD` is copied like the dictionaries, to the length read under `hold_lock` after the cut**: records of
  commits in the image are in the copy; later ones are not in effect against its `hold_seq`.
- **[SB-3] Backups carry both the same way and every name list knows them**: the backup cut (a new file kind for the
  image; today it refuses unknown names, src/bkcut.c:1244-1266), the store's `bks_kind_name_ok`, `restore-data`'s lists
  (`SITECUR` its own kind, `SITEHOLD` under `SNAP_DICT`) with MT-1's rules; `bkexport` skips both, so its scratch META
  never says `site` (it says `lossy` and `lossyfilter` only with a `LOSSY` file, design-lossy.md M6). The lists a search
  for "RETENTION" does not find count too: `engine_file_name` (src/volumes.c:376-386, the check behind the volume add),
  the import's undo (`vname_engine`, tools/dump.c:1167-1171) and the upgrade's scan (`up_scan`, src/volumes.c:5062-5085),
  which refuses `SITECUR` and `SITEHOLD` in a format-8 directory before writing anything: otherwise MT-1's rule fails
  the upgraded volume's first open (design-lossy.md C3 for `LOSSY`).

**Loading and reopen.**

- **[LD-1] Every open, read-only too, reads `SITECUR` then `SITEHOLD` from storage, never in the writer-only block that
  loads `SESSIONS` (src/db.c:1194-1204); a writer open judges `SITEHOLD` and builds its held set, cursors and membership
  from `SITECUR` as `intents_recover` leaves it (src/db.c:1249)**, since a roll-forward raises an entry's `hold_seq` and
  `cseq` (AP-3, AP-4) and a hold judged before it is out of effect till the next open. A damaged `SITEHOLD` record
  before a valid one, a record in effect naming a series SERIES lacks, or missing records 1 to `hold_seq` fail the open
  `TSDB_ERR_CORRUPT`; only a writer cuts a torn tail, only past every record in effect. **A read-only open judges both
  against a SERIES read after them** (it reads SERIES first, src/db.c:1189, and an apply beside it may create and hold a
  series): a series past its count reloads SERIES with `LOSSY` (the one reload, design-lossy.md 5.5, as the replay does,
  src/memtable.c:3711-3714), judged by the count loaded after `SITEHOLD`, never the published one; a series still
  missing or `hold_seq` past its read is read again within one `follow_patience_ms` (src/manifest.c:48; lossy's F5)
  before it is damage. Planted bugs `holdtailcut`, `holdnoseries`, `holdbeforeroll` (crashfs between a held record's
  intent sync and `SITECUR`'s save, then a resync over the held range), `holdseriesearly` (read-only opens in a loop
  beside a new site's first applies, which write the word and create and hold series: none fails; MT-1 too).
- **[LD-2] A reopen after a storage outage takes both files from storage alone, never merged from the halted engine,
  and `reval_logs` reports the volume diverged when `SITEHOLD` is shorter, a `SITECUR` entry is missing or has a lower
  `cseq`, or the `site=` line changed** (today it compares RETENTION and CLASSES only, src/revalidate.c:162-166).
  `test_outage` rolls storage back (planted bugs `sitecurmerge`, `revalnosite`; lossy's `revalnolossy` for `LOSSY`).

**The apply** of one frame (BATCH, a group's last, GAP, a piece, IDLE), a new engine entry point on a single server and
a leader; a replica applies the resulting `MK_COMMIT` as any other:

1. take the source's lock; apply only the next frame (AP-7), else answer `EXPECTED(end)` (with any piece or frame in
   progress); a retired or closed source (5.10) applies nothing and alarms. An IDLE frame is taken only at the cursor
   of a source with an entry (so META says `requires=site`, MT-1), with no resync or split in progress and `T` above
   the watermark; it skips steps 2 and 3, never 4; otherwise it is dropped and counted, never answered;
2. while META lacks `requires=site`, GT-0 and its durable pass (on a leader its opening commit); then create declared
   series (existing and alike: no-op, else RS-6, HD-5) and record state names and new history entries (section 11);
3. decode; classify fresh series from their rows; build at most two parts per key (AP-8) under one frozen class history
   (AP-11), held tombstones left out (D13); steps 4 and 5 run once per commit (AP-8);
4. register the keys with the fence (`lw_enter`), always with both `_site/<site>/` series over all time, flush the
   memtable if it holds rows in them; leave once the parts are listed;
5. take the per-site lock through the commit and check again that the source is not retired or closed; in the first
   commits (AP-8) append the hold records (HD-2); `parts_commit` with the intent's `site` line, `MKC_SITE` on a leader,
   the watermark row and membership changes, all one commit;
6. **[AP-9] acknowledge only once durable or committed; an outcome unknown (`TSDB_ERR_INDETERMINATE`, a leader deposed
   after appending) answers nothing and closes the connection**, as for a client write, also after earlier commits of a
   split frame: never `EXPECTED` or a refusal. The resend applies once or gets `EXPECTED`.

A retry of an applied frame or piece gets `EXPECTED(end)`, counted as a duplicate; a frame from the future too (rewind).

- **[AP-10] Every commit holds the fence of step 4 (`jr_serial` on a leader) from before its `MK_COMMIT` is appended
  until its parts are listed, an IDLE frame's included**: RSTATE keeps one `doing` and `done` as the highest marker
  finished (src/replica.c:4392-4420), so a commit beside a settle's `MK_COLD` can see `done` pass it and a reopen skips
  it. Planted bug `idlenoserial`.
- **[AP-11] Every window's parts are placed by one frozen class history** (src/classes.c:30-42): `cls_rw` read-held
  from the first class lookup until the parts are listed, never while waiting for the fence or a flush (build after
  step 4, as a replace does, or before under `cls_freeze` and again if `cls_gen` moved, as the leader's parallel insert
  does); else a switch puts a series in two keys and the next open fails at `cls_check_parts` (src/db.c:1256). The
  build is the apply's own, with the part writer, which rounds nothing. Planted bug `applynofreeze`.
- **Lock order:** source lock > `jr_serial` > `flush_lock` (GT-0's opening commit, its check under the `LOSSY` lock
  inside, as lossy's W8) > `cls_rw` read > per-site lock > `hold_lock`, with `publish_lock` and the engine's locks below.
  `meta_lock` is under `flush_lock`, a source lock, `apply_mu`/`mu` or lossy's `LOSSY` lock (and SERIES's `append_lock`
  before it), above `dir_sync_lock` and `fail_lock`, never under `publish_lock`, `latest_rw`, `db->lock` or `buf_lock`.

**Disk format.** No part, block or WAL record layout changes; the files and intent line are gated by `requires=site`,
`MKC_SITE` by CL-1 alone (MT-1). Whether the new SNAPMAN kind needs a new version (an older reader refuses a kind above
`SNAP_SESSIONS`, src/snapshot.c:1232, yet `SESSIONS` came within version 3) S2 decides with `make check-compat`, and
`FORMAT_VERSION` moves with it (U6). **History tier**: a site volume may be EC or tiered; it settles like any other.

### 5.10 Completeness: the watermark (R11)

Each applied batch moves its source's **watermark** to the batch's `commit_ms_last`, kept non-decreasing. Meaning: every
write that source committed **before** that site time is applied here. Before, not at: a group commit stamps all its
records with one time (`wal_seal`, src/memtable.c:1156-1166) and a batch may end inside one group (U10). **A quiet source
moves its watermark too**: once caught up, the shipper sends at most every `idle_watermark_s` (default 60 s) an **IDLE**
frame `(E, T)`, read by one engine call, the **idle mark**, in one `buf_lock` hold in which nothing is appended past the
deliverable end `E`, with `T` the site's clock; it is sent only when `E` is its last frame's end, with that frame's check.

- **[WM-1] No watermark, of a batch or of an IDLE frame, covers a write that is neither applied nor in a recorded
  gap.** A record appended after the idle mark's hold is stamped at `T` or later, and an IDLE frame applies only at the
  cursor (5.9 step 1). Planted bugs `watermarkearly`, `idleinflight` (`T` read while a group commit is between stamp
  and sync), `idleanywhere` (an IDLE frame applied off the cursor). Checker 7.
- **[WM-2] Every check the shipper sends comes from a record it read from the log or a frame it sent, never from engine
  memory**: the engine keeps only its last write's hash, 0 after an open (src/memtable.c:1971, src/db.c:1278-1280), so
  after a quiet restart such a check matches no cursor and the watermark never moves again. Planted bug `idlememcheck`.
- **[WM-3] The site watermark is the minimum over the joined sources, and membership is durable cursor state, never
  derived from watermarks.** `member` goes `pending` -> `joined` -> `retired`. A source joins once its bootstrap is done
  (applied, or ended by a skip, DI-3) and a frame it applied gave it a watermark at or above the site's (any, for a
  first source); a skip applies none, so its source joins with its next frame, never at 0 (WM-5). Its joining commit
  retires every other non-retired source of its source volume. Planted bugs `watermarkonesource`, `memberfromwm`
  (membership derived at open pulls the watermark back), `skipjoinzero` (joined at the skip: reads 0). Checker 7.
- **[WM-4] One source of a volume applies at a time.** A successor's first commit (piece 1 of its full resync) sets
  `closed` on its predecessors in the same commit; a closed source applies nothing and keeps its membership, its value
  frozen, until the successor's join retires it. Both checks run again under the per-site lock (5.9 step 5); the shipper
  sends only the newest `feed_id` (SH-4). Planted bugs `oldidapplies` (no `closed`), `retirerace` (checked in step 1).
- **[WM-5] The watermark row's time increases strictly in commit order, whatever the central clock does.** The row is
  `_site/<site>/applied_through` (time: the larger of `eng_now_ms` and one ms past the series' newest row; value: the
  site watermark in ms), written in every commit, also when its value did not move. A promoted replica runs on its own
  clock, and a test clock can lose a step at a crash (src/retention.c:45-49): `QUERY_LATEST` would rank a newer row with
  an older time lower. **While no source has joined** (GT-0's opening commit, a first bootstrap's pieces or skip) **the
  value is null**: a minimum over no source claims nothing, and `QUERY_LATEST` without nulls answers none
  (include/tsdb.h:860-866); a 0 would claim every write before 1970. Planted bugs `wmwallclock`, `wmbeforejoin`.
- **[WM-6] What the central site records about a link never expires**: `_site/<site>/applied_through` and
  `_site/<site>/gaps` have no retention wherever it is read (cutoff and class cap), and a `SET_RETENTION` naming one is
  refused (GT-1); an override would not do, since `SET_RETENTION_ALL` clears them (include/tsdb.h:468-470). Planted bug
  `siteretention`. Cost: about 1 MB a year per source at a commit a minute (estimate).

Every client reads the watermark with an ordinary query or `QUERY_LATEST`: no protocol change. Rollups, reports and
alarms wait until it passes the end of their range. **Data time is not completeness**: a late row with last week's
timestamp arrives with today's batch. **Clock caveat**: `commit_ms` is the site's wall clock; a step back can make the
watermark claim slightly too much (positions stay exact); the receiver reports the offset. `tsdb site status` also
shows a catch-up estimate (backlog bytes over the achieved rate).

### 5.11 What a site action does onshore (operator table)

| site action | effect at the central site |
|---|---|
| insert, append, late rows | applied, in order |
| replace | applied whole: its tombstone and its rows |
| delete of recent data, or any delete in mirror mode | applied |
| delete whose range ends more than `archive_age` before it was made (archive mode, D13) | forwarded flagged "held", **not applied**; recorded in `SITEHOLD` in the cursor's commit, logged, counted, listed, kept out of resyncs and digests |
| `set_retention`, expiry | nothing applied (D4); a change that lowers a cutoff is recorded as a floor hold at the cutoff it replaced (5.13) |
| `drop_before` | nothing (D4); its boundary travels as the source's drop floor, which the site keeps durably, so a lost event never loses it (RS-3) |
| new series, state names | created as `<site>/<name>`, same type and flags |
| lossy setting (per series or by rule) | recorded as the site recorded it, `from_ts` included, before the first row it governs (5.3) |
| rename of the site | not possible (D21) |

Advice to site operators: free disk with retention or `drop_before`, never with deletes. At the central site retention
is the operator's own (D4), and every change of this table plus `drop_before` is refused there to all but the link.

### 5.12 Correctness, outages and resume

| case | how it stays right |
|---|---|
| Last write wins | position order gives higher block numbers; within a batch the shipper resolves it (ST-3) |
| Dup series, counters | position order inside and across batches (design-v012.md:14-24, U1); exactly once prevents doubles |
| Deletes, replaces | tombstones with their rows in one commit (per window past the file cap, AP-8); archive mode as 5.11 |
| Writes the site lost | none delivered (SH-2) |
| Link down for days | outbox grows, live lane pauses, the receiver's cursor says where to continue |
| Outbox at its cap or floor | acked batches go first, then the shipper stops cutting; the slot holds the WAL to its caps; alarm at 80% |
| Feed slot invalidated (`FEED_GONE`) | possible with no fault of the shipper (below the feed's `min_free_pct` floor, include/tsdb.h:398, 404): **full resync** (5.13) and a recorded gap "changes below each series' floor or inside a held range may be missing" |
| Site restarts or loses power | outbox recovers to its last whole frame; resume after it (SH-1) |
| Central site restarts | cursor is in the data's commit; the sender resends from it |
| Central site restored from backup | the backup carries `SITECUR`; the older `end` is answered; resend from the outbox (acked batches kept 7 days), else a full resync |
| Site restored from backup | `tsdb DIR feed new-id`; a new source (SH-4, WM-4) whose resync treats deletes as unknown (RS-3), never removes what the old source applied (RS-7) and refuses, as `SITE_DIVERGED`, a series description central recorded after the backup (a longer lossy history, another type: RS-6) until the operator's way back, done offline with `feed new-id` before the site writes or ships (RS-6, Q11); a rollback without `new-id` is caught by `prev_check`: `SITE_DIVERGED`, alarmed, nothing applied |
| Site outbox disk lost | restart from the receiver's cursor if the feed still holds it, else (or with a resync or a split frame unfinished: their rows lie past the cursor, and only the lost frame continues them, AP-7) a full resync |
| `REASSERT` from the feed (should never happen, F24) | counted, logged, scoped resync of the series |

### 5.13 Resync

A **resync** covers `(cursor, P]` for a new exact cut P: the series it resyncs as replaces over `[F, +∞)` with their
state at P, every other series by its ordinary events; pieces commit in number order (AP-7), the last moves the cursor
to P, and the feed resumes at P + 1. **Full** (after `FEED_GONE`, a lost outbox, a site restore: every series, a full
copy, so media is the alternative) or **scoped** (a digest mismatch, a `REASSERT`, `tsdb site resync SITE --series
GLOB`; S8b may later scope a `FEED_GONE` resync by a per-segment summary the cleaner keeps). It starts only when the
outbox has room for its first pieces; the watermark stays put until its last piece. A range past the site's retention
is a **permanent gap**, alarmed.

**The floor F of a series** is the lowest time the site still speaks for: F = max(the series' retention cutoff at the
site, the source's **drop floor**), the highest boundary `drop_before` has had there, kept durably by the site (RS-3;
today it persists none, src/ltab.c:607-617), carried in every BATCH header, kept in `SITECUR` and returned in HELLO.

- **[RS-1] No resync or digest ever reaches below the series' floor, below the highest retention cutoff it has had at
  the site since its rows began reaching the central copy, or into a held range in effect.** Otherwise a resync replaces
  onshore history with nothing (R1, D4). The site does not know the holds in effect (HELLO returns none): the apply
  cuts every replace outside them. Planted bug `resyncnofloor` (replace from the cutoff, ignoring the drop floor).
- **[RS-2] A change that lowers a series' cutoff (a longer retention) is recorded onshore as a floor hold `[INT64_MIN,
  c)`, c the cutoff it replaced**, in the commit of the frame covering its `RETENTION` event: a lengthening brings back
  no row a merge removed (`ret_set`, src/retention.c:800-803). The replaced limit is read at the marker's `record_off`
  (src/marker.h:125-129), which F3's reader hands the shipper (the feed event lacks it, design-cdc.md:812); c is taken
  at the shipper's read of `eng_now_ms` (never back, src/retention.c:17-25), never the marker's wall clock. Past a
  commit's cap the changes become one hold over the source volume at the highest cutoff replaced (HD-5). The receiver
  keeps `ret_seen` (the last `RETENTION` record seen); where events may be unknown, F is raised as if every later record
  were made at the cut. Planted bug `floorlengthen` (shorten, let merges expire rows, lengthen, digest and resync, also
  with the lengthening lost to `slotgone`).
- **[RS-3] The drop floor is durable at the site, never inferred from what a cut holds**: a late row into a dropped
  range would lower the guess, and a resync then wipe onshore history (R1). With the feed on, `drop_before` raises a
  monotone floor of the volume, durable before it retires a partition and no later than its commit (design-cdc.md F17),
  carried by the site's backups, read by a cut in its hold (a floor above P's only keeps more onshore): `FEED_GONE` and
  a lost outbox lose events, never the floor. **Where deletes may be unknown** (those two, a new `feed_id`'s first
  resync), **in archive mode F is also at least `cut_now` − `archive_age`** (a lost held delete lies below that).
  Planted bugs `droplaterow` (a drop lost to `slotgone`, a late row below it, the full resync), `dropfloorlate` (saved
  after the retire; crashfs between), `gonenoarchive`. (A partition straddling a drop keeps rows below F on both sides.)
- **[RS-4] A floor once raised is kept, as a floor hold in `SITEHOLD`, written by the piece's first commits**: the next
  digest or resync would compute `max(cutoff, drop floor)` again and wipe the history the resync spared. Planted bug
  `floorforget`. Rows the site later writes below a floor are applied but never checked or restored.
- **[RS-5] Held deletes are never covered by a resync; `tsdb site resync --force` releases them with one release record
  per series, `(series, F, +∞)`, in the piece's first commits** (any number, AP-8, `onetimecap`), which trims a held
  delete across F to its part below F and leaves every floor hold whole (HD-3), so the forced replace still stops at
  them (RS-1, `releasefloor`). A crash before those commits, as a resync without `--force`, keeps hold and archive.
- **[RS-6] A site restored from backup never has rows applied under a series description that central recorded after
  that backup.** The restore takes the site's dictionaries back, while central's only grow (a lossy history,
  design-lossy.md P1; a series with its type and flags). So a SERIES frame's whole history comes with its length, 0
  for a plain series; central holding more entries (design-lossy.md SR3), or the series under another type or flags
  (5.9), refuses the frame as `SITE_DIVERGED`, naming the series, alarmed, nothing applied: the source stalls, never
  a no-op, since rows the site rounds under its older entry would read onshore under the later, finer one. The way back
  is the operator's, part of the restore procedure, done offline with `feed new-id` before the restored site writes or
  ships: central's entries past the site's history (only from central, never typed in; by Q11, also behind a diode) are
  recorded at the site as given (a series made after the backup is created with central's whole history), under
  design-lossy.md SR3's rules: W5-W8 and W9's search, not its clamp at now, so a finer entry is refused where a row the
  restore brought back lies at or past its `from_ts`. A series where that is refused, a history the restored site
  already changed otherwise, or a series re-made with another type, leaves only a new site (D21). Jepsen `newid` after
  a finer change (planted bug `historyrollback`: a shorter history taken as held; checker 9).
- **[RS-7] A successor source never removes what its predecessors applied**: those writes were acknowledged at the site
  and reached the central copy; a restore from an older backup lost them at the site only (R1). Unless piece 1 proves
  from the site's log that the site still holds its newest predecessor's cursor (HELLO's `end` and `end_check`, looked
  up as CUT-4 looks up a check; never under a diode), a successor whose predecessors applied anything records in its
  first commit a floor hold per series of its source volume (HD-5) at the later of their highest watermark and one ms
  past the series' newest row onshore (past the cap one over them all, at the highest), and a gaps row as `FEED_GONE`'s:
  changes the site made below those floors that no predecessor applied may be missing. **A cursor proves only what lies
  at or below it**: the predecessor judged is the newest that committed anything, and a cursor of 0 (any log proves it,
  CUT-4) or one with a resync piece or split window committed past it (`pieces` > 0, `split`: their rows lie past `end`,
  AP-7, AP-8) proves nothing; proof and floors are judged on the entries under the per-site lock in piece 1's first
  commit (an entry moved since the build: built again). Jepsen `newid` (checker 4; planted bug `restorewipescentral`:
  the floor left out); `test_site_apply` (`proofpartial`: proofs at 0, past such a commit, before a predecessor's last).

### 5.14 Data-diode mode (milestone M4)

Nothing comes back, so:

- **Security.** No TLS or SCRAM. Each frame is sealed with AEAD (AES-256-GCM through the run-time OpenSSL layer) under a
  pre-shared per-site key, rotated by key id (two keys valid during a change). **[DI-1] No (key, nonce) pair is ever
  used twice**, across restarts, a lost outbox and a clock set back: 96-bit random nonces per frame, never a counter or
  a time; a key is rotated before 2^32 frames (NIST SP 800-38D 8.3; at ten frames a second about 13 years, estimate).
  The authenticated data holds the sender run and the frame's sequence; a `(run, sequence)` window (RFC 4303 3.4.3)
  drops repeats to save work, while the chain is what applies each frame once. Planted bug `noncereuse`.
- **Repair of losses.** Batches are cut into shards (default 1,200 bytes) in Reed-Solomon blocks of `k` data and `m`
  parity shards (k + m ≤ 255, src/ec/; default 200 + 50), interleaved over time; each batch is sent R times (default 2).
  A **carousel** re-sends the last H hours slowly (`diode_keep_s`); H must exceed the operator's reaction time.
- **[DI-2] A key batch, every K batches (never a later frame of a group or a resync), depends on nothing sent before
  it, and nothing sent before it is needed after it**: no codec state, its SERIES frame carries the whole history of
  every series in it, and after it the first batch to name a series it does not name carries that series' whole
  history. A skip lands on a key batch (DI-3), so a setting changed in a lost frame reaches the central site with its
  series' next batch, also when the series is absent from the key batch; a loss leaves only the frames up to the next
  key batch undecodable. Planted bugs `keynoseries`, `keydrop` (section 7) and `keyhistoryonce` (entries carried once
  across key batches: such a setting is missing onshore after the skip and later entries do not fit; checker 9).
- **[DI-3] Under a diode the receiver stalls at a gap (D8): frames after it are staged durably (own cap and alarm) and
  applied once it is filled; a superuser's skip is a GAP commit through the one apply** (cursor to the first staged key
  batch's `prev_end`, the gaps row and the `SITECUR` entry in one commit, an audit line once durable); staged frames
  below that key batch are dropped and counted. **The skip ends what it skips**: it clears `pieces` and `split` (else
  AP-7 waits for ever), a bootstrap it ends counts as done for WM-3 (else its source stays `pending`; it joins with its
  next applied frame, WM-3), and as a source's first commit it does piece 1's one-time work (WM-4, RS-7); the lost
  pieces lie in the gap, under DI-4's hold. Planted bugs `skipkeeppieces`, `skipnojoin` (skips inside a bootstrap, a
  scoped resync and a split frame). **A frame whose `LOSSY` entry leaves a hole (design-lossy.md SR3) is refused with an
  alarm and records nothing; under a diode that refusal stalls the chain, and it is the expected alarm when a skip lands
  on a key batch that lacks a series' earlier entries.** Planted bug `diodeskip` (section 7).
- **[DI-4] A skip also records a floor hold `[INT64_MIN, T)` over its source volume's series (HD-5)**, T the site's
  now in that key batch's header: a lost frame may have carried a floor hold or held delete. Planted bug `skipnohold`.
- The sender's rate is fixed configuration below the diode's capacity (the link budget counts repeats and parity); the
  carrier adapter (UDP or file transfer) is per product (Q6).

### 5.15 Verification digests (milestone M3)

Every `verify_period` (default daily) the shipper takes an exact cut at P and computes, per series and day, the row
count, null count and a hash of `(ts, value)` in query order, sent as a **DIGEST frame in the chain at P**. The receiver
compares only when its cursor equals P (the central state is then exactly P's, since only the link writes, D14). Days
below either side's cutoff (the site's at `cut_now`), below the series' floor at P, and days overlapping a held range in
effect are skipped (RS-1). A mismatch is alarmed and triggers a scoped resync. A new digest function is needed:
`ec_logical_digest` is a per-key settle digest, not a general read.

### 5.16 Rejected or deferred

- **Newest-first bulk at full resolution** (deferred; the live lane gives freshness): rows are ranked by central block
  numbers, so an older batch applied later would win and its deletes would miss rows; it needs ranking by site position.
- **A preview lane** (a backlog's lossy summary in another volume), deferred: needs lossy marking and a third name set.
- **The asynchronous learner** (2.1); **shipping part files** (section 4, C); **raw WAL held for the whole outage**
  (larger, bounded by the slot caps, 5.2); **at-least-once with deduplication by content** (impossible for dup series);
  **engine blocks with a read-forever promise** (would freeze the engine's formats, 5.3); **lossy encoding in the
  shipper only** (section 11); **an exact read by a fence over the volume** (writes wait: small sets only, 5.5).
- **Live names `live/<site>/<name>`**: collides with a site named `live`; the reserved `_` prefix is used instead.
- **Capping live values at the deliverable position**: would delay every live value by up to the WAL sync interval;
  live samples are documented as previews instead (5.7).
- **Flagging every query answer that overlaps a gap**: deferred to a later protocol change (D23).
- **A per-series "sampled" flag**: series carry only name, type and flags; the `_live/` prefix plays that role (D16).
- From the review rounds: **routing the single-server `site` commands through a running tsdbd** (a new admin op for a
  rare action that a writer open handles, as `feed enable` does); **the old engine's `meta_lock` for the promotion's
  prepare** (its raw directory fsync of `PPOS.init` would stay on a running engine, MT-3); **an `MK_LOSSY` marker on
  single servers with a feed event** (a new marker kind, feed event and three plans changed, for an order only ST-1's
  one exception needs, Q10); **the oldest partition as the floor** (a late row into a dropped range lowers it; the site
  keeps a durable drop floor, RS-3); **a fresh volume made inside `site add`'s metadata op** (mapping an existing volume
  stays supported; GT-0 covers it); **gaps rows keyed by their end with a retention override** (the watermark row stays
  exposed, and `SET_RETENTION_ALL` clears overrides, WM-6).

---

## 6. Failure model

| fault | where | expected behaviour |
|---|---|---|
| Partition (minutes to days) | link | outbox grows; no loss; resume by cursor |
| Stall (connected, no progress) | link | acknowledgement deadline; reconnect; a partial batch resumes from staged chunks |
| Bandwidth below the encoded ingest | link | outbox grows; alarm on the trend; nothing dropped until the outbox limits (D6) |
| Corrupted bytes | link | TLS rejects; under a diode, checksums and AEAD, then parity and repeats |
| Duplicate or replayed frames | link | chain check: `EXPECTED`, applied once; under a diode, sequence numbers too |
| Kill -9 | either side | recovery from durable state; outbox tail cut; cursor atomic with data; staged group pieces resumed or dropped |
| Power loss | either side | as kill; the outbox frame is synced before the slot moves, the central commit before the ack |
| Disk full | site outbox | acked batches go first, then the shipper stops; the WAL disk keeps its floor |
| Low free space on the WAL disk | site | the feed invalidates the slot; full resync and a recorded gap |
| Disk full or failing | central volume | apply refused under the volume's fail-stop and FULL rules; the sender waits |
| Restore from backup | central site | cursor goes back with the data; resend from the outbox or full resync |
| Restore from backup | site | new `feed_id` or detected rollback; alarm; the operator chooses a resync, which keeps onshore what the old source applied (RS-7); a series central describes past the backup stalls the source until the way back, done offline with `feed new-id` before the site writes or ships (RS-6, Q11) |
| Clock steps | site | positions drive the cursor; the watermark may read wrong (5.10); lag on the receiver's clock |
| Failover | central cluster | cursor and holds in the batch's `MK_COMMIT` and in snapshots; the stable address hands batches on |
| Failover | site cluster (later, design-cdc.md H2) | the new leader's shipper resumes from the receiver's cursor |
| Datagram loss | diode | shards, parity, repeats, carousel; else a reported, stalling gap with later batches staged |
| Forged frames | diode | AEAD refuses them |

---

## 7. The Jepsen-style test (`make jepsen-site`)

**Setup.** Two tsdbd processes started under AGENTS.md's rules (port 0 and a port file, `--exit-with-parent`, login
on): a site server with the feed and the shipper, and a central server with the site listener (a single server, and a
three-member cluster behind one address). Between them a link proxy of the harness, extending the peer proxy of
tests/jepsen/jepsen_cluster.c: cut, delay (300 ms each way), throttle (about 1 Mbit/s), stall without closing, and in
diode mode datagrams one way with a chosen loss, also in bursts.

**Workload at the site.** Small writes and large inserts (one far above the batch cap); recent and old deletes;
replaces; late rows; nulls; `drop_before` with a longer retention (also a drop lost to `slotgone`, then a late row below
it, a lost outbox and a digest); a retention shortened until merges expire rows, then lengthened (also lost to
`slotgone`); late rows and large writes over more central partitions than one commit may name (one-hour central
partitions); unique, dup and counter series; series created during the run; lossy series whose setting changes (finer,
coarser, a rule) and state series with new codes, each written once more after its last change; several clients per
series; two source volumes, one held behind the other and, at times, quiet for hours; a live-lane reader, a watermark
reader and a rollup job that waits for the watermark at the central site.

**Nemeses.** `cut`, `slow`, `stall`, `kill` and `power` (crashfs) on either side; `fill` and `eio` on the outbox;
`slotgone` (outagefs fills the site's WAL disk so the feed invalidates the slot); `restore-central` (a real `tsdb
cluster backup` and restore, or a directory roll-back on a single server); `restore-site` (roll back **without** `feed
new-id`); `newid` (`restore-site` with `feed new-id` from a backup older than what central applied, RS-7, also with a
finer lossy change between backup and restore: it ends in `SITE_DIVERGED` or, after RS-6's way back, with every onshore
row's bound at least its error, checker 9); `bigcut` (a link drop or kill inside a large write's group); `seed`
(bootstrap by seed file, then stream); `failover` (the central leader killed, the site on one member); `diode` (one-way,
with loss); combinations.

**The checker** (after the nemesis stops, the link heals and the outbox drains):

1. **Equality.** For every series and range the site holds (minus held deletes, which must be exactly those listed):
   unique series row for row, dup series as ordered sequences per timestamp, counters by exact totals, nulls as nulls.
   Below each series' floor, rows the site dropped, expired or lost to a restore (RS-7) survive every resync and digest.
2. **No double apply.** The apply log (a test hook) lists each frame once (`(source, end)`, plus resync and piece
   numbers); the cursor never decreases except through `restore-central`, and then consistently with the data.
3. **No resurrection.** No row deleted at the site (outside archive mode) is visible onshore.
4. **Acknowledged means kept.** What the site acknowledged before a crash or restore is onshore or in a recorded gap.
5. **Gaps are reported, never silent.** Every missing row lies in a recorded gap, every recorded gap really lacks data
   (one that says "may be missing", of `FEED_GONE` or RS-7, may lack none), and `restore-site` ends in `SITE_DIVERGED`,
   never in applied data, as does `newid` after a finer lossy change until the harness takes the way back (RS-6).
6. **Live lane.** Every live value read onshore existed at the site in the series of that name (state codes under their
   site names, nulls as nulls), including series and codes first used during the run, also behind a backlog.
7. **Watermark honesty.** At every read, every site write committed before the watermark is visible onshore in every
   joined source or lies in a recorded gap, and the site watermark never decreases.
8. **The site is never harmed.** Under `fill` and `eio` on the outbox the site never fail-stops or refuses writes
   because of the shipper, and its WAL disk never passes its floor because of the outbox.
9. **Names and settings.** Every series' state names and lossy history onshore equal the site's (`from_ts` included).
10. **Liveness** (INCONCLUSIVE, exit 3): after the heal, lag falls below a bound from the throttle and the backlog, and
    the site watermark comes within that bound plus `idle_watermark_s` of the site's clock, also with a quiet source.

Exit codes as the existing harness: 0 valid, 1 violation, 2 harness error, 3 inconclusive.

**Planted bugs** (each must fail the run; through `tools/mutants.sh`; the invariant in brackets says what each breaks):
`nochain`, `nocheckhash`, `cursorafter`, `cursorsplit`, `cursornotinbackup`, `evictsite` [AP-1, AP-2]; `slotbeforesync`,
`restartfromslot` [SH-1]; `ackearly` [AP-5]; `resolveorder` [ST-3]; `resyncafter` [CUT-1]; `resyncnofloor`,
`floorforget`, `floorlengthen`, `gonenoarchive`, `droplaterow`, `historyrollback`, `restorewipescentral` [RS-1 to RS-4,
RS-6, RS-7]; `heldinmemory`, `heldnotforwarded` [HD-2, ST-4]; `cursorlate` [SB-1]; `skipnohold`, `diodeskip`, `keydrop`,
`keynoseries`, `keyhistoryonce` [DI-2 to DI-4]; `seriesonce` [ST-1]; `watermarkonesource`, `watermarkearly`,
`memberfromwm` [WM-1, WM-3]; `groupearly` [5.4]; `restorenosite` [MT-1]; `localwrite` [GT-1]; `livetoreal` [LV-2]. S7
writes down four the first review named without a change: `watermarkearly` (watermark moved before its batch applies),
`diodeskip` (gap skipped without the superuser), `evictsite` (cursor evicted), `keydrop` (key batch left out).

**Unit tests and their planted bugs** (by file; each case is described with its invariant):

| test | proves | planted bugs |
|---|---|---|
| `tests/test_site_stream.c` | format, golden files, every refusal, ST-4, DI-1 | `modebeforehello`, `noncereuse` |
| `tests/test_site_apply.c` | AP-1 to AP-11, GT-0 to GT-4, HD-1 to HD-5, MT-1 to MT-5, LD-1, ST-1, ST-2, LV-1, WM-2 to WM-6, RS-5, RS-7's proof, DI-3's skip; crashfs at every step on a single server, a leader and a replica; cluster replay; snapshot and backup under load | `clearbycursor`, `cursorearly`, `cursorregress`, `cseqownonly`, `proofpartial`, `intentcut`, `sitecurtmp`, `piecenochain`, `resyncagain`, `onecommit`, `partperseries`, `splitnoprogress`, `splitanypiece`, `splitpiecesfirst`, `splitredo`, `holdbycursor`, `holdorder`, `holdtailcut`, `holdnoseries`, `holdbeforeroll`, `holdseriesearly`, `onetimecap`, `onetimelate`, `releasefloor`, `idlenoserial`, `applynofreeze`, `seriesmemory`, `historybeforerows`, `noroleline`, `volumeaddsite`, `sitegaterights`, `oldidapplies`, `retirerace`, `idleanywhere`, `wmwallclock`, `wmbeforejoin`, `siteretention`, `metanolock`, `metashortread`, `reqshortbuf`, `metanonul`, `requnknowndrop`, `dbidlate`, `dbidnolock`, `dbidnosync`, `dbidremint`, `holdallvolumes`, `ownernocheck`, `livebulknames`, `liveoldrun`, `historyrollback` (a whole history shorter than central's taken as held: RS-6, design-lossy.md SR3), `historyhole` (a diode gap-skip case: a lossy series whose setting changes in a lost batch, is absent from the next key batch, and is written in the batch after it; design-lossy.md SR3), `skipkeeppieces`, `skipnojoin`, `skipjoinzero`, `firstnotpiece` |
| `tests/test_snapshot.c` | MT-5 | `snapmetareopen` |
| `tests/test_site_cut.c` | CUT-1 to CUT-7, WM-1, WM-2, RS-3's floor | `cutdurable`, `cutopenrec`, `cutlatecommit`, `cutnodone`, `cutmanifest`, `cutnov8`, `cutmetacopy`, `cutfewdicts`, `cutecwords`, `cutclasspastp`, `cutretpastp`, `cutfinerpastp`, `cutnoclock`, `cutchecklinked`, `cutvolzero`, `cuttierstrict`, `cutnoecpin`, `cutpinshared`, `idleinflight`, `idlememcheck`, `dropfloorlate` |
| `tests/test_outbox.c` | SH-1, SH-3: power loss at every step, torn tails, limits | `slotbeforesync`, `restartfromslot` |
| `test_outage` | LD-2 | `sitecurmerge`, `revalnosite` |
| `test_cluster siteadd`, `redund`, gate case | GT-0, GT-3, MT-1, MT-3 | `addprecheck`, `clearbycursor`, `clearlocal`, `wordafterdone`, `wordkeptpast`, `mkcsitegated`, `sitegateunav`, `prepareopen` |
| `fuzz_site` (`make fuzz`) | ST-5: decoders safe on any bytes | |

The live cases run in S5 with no bulk lane, `historybeforerows` in S3; the META cases are shared with design-lossy.md.

---

## 8. Operator view

**Before going live**: `tsdb site estimate DIR --days N --cap MBIT` encodes the last day of local data and prints bytes
per row, daily volume, outbox size for N days of outage, drain time at the cap, and whether to seed on media.

**Metrics** (Prometheus, `docs/metrics.md`):

| side | metric | meaning |
|---|---|---|
| site | `tsdb_site_outbox_bytes`, `_outbox_backlog_bytes`, `_outbox_oldest_age_seconds`, `_outbox_capacity_ratio` | backlog (acked batches not counted) |
| site | `tsdb_site_head_position{volume}`, `tsdb_site_acked_position{volume}` | how far the central site has applied |
| site | `tsdb_site_link_bytes_total{lane}`, `tsdb_site_link_rate_bytes{lane}`, `tsdb_site_link_up` | link use |
| site | `tsdb_site_rows_encoded_total`, `tsdb_site_encoded_bytes_total`, `tsdb_site_feed_slot_hold_bytes` | bytes per row; WAL held by the slot |
| central | `tsdb_site_applied_position{site,volume}`, `tsdb_site_source_watermark_seconds{site,volume}`, `tsdb_site_watermark_seconds{site}` | completeness (5.10) |
| central | `tsdb_site_lag_seconds{site}`, `tsdb_site_clock_offset_seconds{site}` | lag on the receiver's clock from CLOCK frames, offset by the min-RTT method of server/clockinfo.c |
| central | `tsdb_site_batches_total{site,result}` (applied, duplicate, refused, diverged) | apply health |
| central | `tsdb_site_gaps{site}`, `tsdb_site_held_deletes_total{site}`, `tsdb_site_digest_mismatches_total{site}` | integrity |
| central | `tsdb_site_live_age_seconds{site}`, `tsdb_site_live_undeclared_total{site}` | live lane (5.7) |

**Commands.** `tsdb site status` (either side: per source the head, applied and acked positions, watermark and
membership, lag, catch-up estimate, outbox use, link state and rate, bytes per row, gaps, held ranges by kind) and
`tsdb site add|remove|detach|resync|skip-gap|seed|import|estimate`, `tsdb site outbox reencode`. **Queryable by every
client**: `_site/<site>/applied_through` and `_site/<site>/gaps` (time = gap start, value = gap end). **Alerts** in
`dist/alerts/` (checked by the alert-rule tests): lag above a per-site bound, outbox above 80%, link down too long, any
gap, any digest mismatch, `SITE_DIVERGED`, a clock offset above a bound. **Operator guide** `docs/site-replication.md`:
sizing, cap, schedule and window, enabling the feed, seeding, users, keys and certificates, network placement (D19),
the table of 5.11, data time versus watermark, gaps, restores on either side, upgrade order (central first).

---

## 9. Protocol and format impact

| item | impact |
|---|---|
| Site stream | a new stream format, version 1, with its own frozen codec set, golden files and a read-forever promise (D10); no client protocol change (D5) |
| Site listener | new tsdbd options `--site-port`, `--site-ship`, each with a row in server/tsdbd_keys.h and docs/config.md |
| Central volume | **changes**: files `SITECUR` and `SITEHOLD`, a `site` intent line, `requires=site` (MT-1), the `site=<SITE>:<ROLE>` line on a single server (GT-4), and the shared META rules MT-2 to MT-5; read at every open (LD-1), checked at a reopen (LD-2). No part, block or WAL record layout changes |
| Cluster metadata | **changes**: the record's `site` and `site_role` fields bump `META_SNAP_VERSION` |
| Cluster log | **changes**: `MKC_SITE` in `MK_COMMIT` (AP-5), refused until `upgrade finish` (CL-1) |
| Peer protocol | **changes** for a central cluster: the hand-off bulk file kind bumps `PL_CL_VERSION` (S10) |
| Compat triple | meta and peer members move (disk too if `SNAP_MAN_VERSION` does): a maintenance window, never rolling (CL-1) |
| Snapshots and backups | a SNAPMAN kind and a backup file kind for the `SITECUR` image; `SITEHOLD` with the dictionaries (SB-1 to SB-3) |
| Site database | the feed's F2 and F4, F3's reader handing over a `RETENTION` marker's record offset (RS-2), and a durable drop floor per feed volume (RS-3); exact cuts read only |
| Feed protocol op | not needed for the in-process shipper; protocol 16 is taken (include/tsdb_protocol.h:293-294), so a later wire op of the feed moves past 16 |

---

## 10. Build plan

Each track: build, adversarial review, fixes (`.claude/skills/tsdb-tracks`), with AGENTS.md's gates and the tests
section 7 names for its invariants. Track-days are **estimates**; the feed steps are re-estimated above design-cdc.md's
7 to 10, which predates columnar and session-carrying WAL records and dup series.

| track | content | needs | gates beyond `make test` | days |
|---|---|---|---|---:|
| M0 | measurements of 3.3 (self-contained versus wire sizes, re-encode CPU, `--block N`), `docs/benchmarks-site.md` | none | a report | 2-3 |
| T1 | TLS client mode in server/tls.c for tsdbd's shipper only (AGPL; never the Apache-2.0 C client, 5.8) | none | `test_tls.sh` cases | 3-4 |
| S4a | frame envelope with HELLO and CLOCK and golden files; listener with pre-login limits; SCRAM; required cap and schedule; reconnect; `fuzz_site` | T1 | link-proxy tests, `make fuzz FUZZ=site` 600 s | 3-4 |
| S2a | single-server site volumes: the `site=` line and the write gate (GT-1 to GT-4), `tsdb site add|detach|remove`, `meta_lock` (MT-3), the volume add's per-volume words (MT-1), whole-file META reads and one `requires=` rewrite (MT-2); shared with lossy L2 | none | tsan, crashfs | 2 |
| S5 | live lane (LV-1, LV-2): `tsdb_latest` with nulls, LIVE frames with declarations and sender run, live volume, `_live/` names; tested with no bulk lane | S4a, S2a | | 2-3 |
| S6a | status and metrics for link and live lane | S4a | alert-rule tests | 1 |
| F2-F4 | the feed's remaining engine steps, plus columnar and session-carrying records, re-checked for dup series (U1) | none | as design-cdc.md | 10-13 |
| E1 | exact cuts (CUT-1 to CUT-7) on a single server and a leader that is not EC (an EC leader's: S10), tiered sites included; the idle mark (WM-1) | F2-F4 | tsan, crashfs | 3-4 |
| S1 | stream format (SERIES, BATCH, GAP, DIGEST, IDLE; ST-1, ST-2, ST-5), the frozen codec set's spec, encoder, decoder, golden files, `fuzz_site` for every kind | M0, S4a | `make fuzz FUZZ=site` 600 s | 5-6 |
| S2 | central apply: `SITECUR` and `MKC_SITE` (AP-1 to AP-11), pieces and split, `SITEHOLD` (HD-1 to HD-5), membership and IDLE (WM-2 to WM-6), MT-1 on every role, MT-3's prepare move, MT-4, MT-5, LD-1, LD-2, GT-0, GT-3, MP-1's state codes, SB-1, SB-2, CL-1 with the compat bumps, the cluster's record fields | S1, S2a | asan, tsan, crashfs, `make check-compat`, an `inplace.sh` case | 5-8 |
| S2b | backups: the `SITECUR` image and `SITEHOLD` in the backup cut, the store's name check, `restore-data` (files, META words, record fields), `bkexport` skipping both (SB-3, MT-1) | S2 | `test_cbackup`, `test_bkexport` | 2 |
| S3 | shipper: slot consumer, pre-resolve, batch cutting with SERIES frames, archive mode by the stored answer (ST-1, ST-3, ST-4), the site's now in headers, IDLE frames (WM-2), groups, outbox with limits and restart rule (SH-1 to SH-4) | F2-F4, S1 | asan, tsan, crashfs | 4-5 |
| S3b | bootstrap and full resync, online and by seed file (`tsdb site seed|import`); floors and floor holds (RS-1 to RS-4), the site's durable drop floor (RS-3); a restored site's shorter histories and its old source's rows (RS-6, RS-7) | E1, S3, S2 | crashfs | 2-3 |
| S4b | bulk lane on the link: cursor, pipelining, resumable chunks, codec-set negotiation, outbox re-encode, wire state turned back into outbox form (5.4) | S2, S3, S4a | link-proxy tests | 2-3 |
| S6b | operator view complete: commands, `estimate`, alerts, `docs/site-replication.md`, CHANGELOG | S4b | alert-rule tests | 2 |
| S7 | `make jepsen-site`: proxy modes, workload, checker 1-10, nemeses, planted bugs, selftest | S3b, S4b, S5 | the new target, selftest | 5-6 |
| S8 | digests at exact cuts, scoped resync, archive mode (held deletes, RS-5), gap records; S8b optional: the cleaner's summary | S7 | jepsen-site | 3-4 |
| S9 | diode (DI-1 to DI-4): AEAD and keys, shards and parity, repeats, carousel, key batches, staging, the skip; the `diode` nemesis | S7 | jepsen-site `diode` | 5-6 |
| S10 | clusters: central hand-off of batches, LIVE and IDLE frames to the leader (`PL_CL_VERSION`), central failover; the EC leader's cut and pin (5.5); site clusters after design-cdc.md H2, names per source volume (MP-1, `volnameshared`) | S7, feed H2 | `make jepsen-cluster` with a site workload | 4-5 |

**Milestones.**

| milestone | tracks | what users get | days |
|---|---|---|---:|
| M1 live values onshore | T1, S4a, S2a, S5, S6a | alarms and key values within seconds over a capped, encrypted link, to a single central server | 11-14 |
| M2 bulk lane, exactly once | M0, F2-F4, E1, S1, S2, S2b, S3, S3b, S4b, S6b, S7 | every row, lossless, with watermark, bootstrap and full resync | 42-55 |
| M3 verification | S8 | daily digests, scoped resync, archive mode | 3-4 |
| M4 diode | S9 | one-way sites | 5-6 |
| M5 clusters | S10 | a central cluster behind one address; site clusters later | 4-5 |

**Total about 65 to 84 track-days.** M1 and M0 can start at once; S1 and the feed steps can run side by side. **M2's
exit criteria**: `make jepsen-site` valid under `cut`, `slow`, `stall`, `kill`, `power`, `fill`, `eio`, `slotgone`,
`restore-central`, `restore-site`, `bigcut` and `seed` on both IO backends, every planted bug of the M2 tracks caught,
the selftest green. Nothing of the bulk lane reaches users before that.

---

## 11. How lossy compression combines with this (sibling plan `design-lossy.md`)

1. **The live lane is already lossy**: it samples the newest value every few seconds; a deadband filter could cut it
   further, harmlessly, because the bulk lane delivers every row.
2. **Lossy bulk only through quantization at the site's write** (D11): design-lossy.md rounds values to a per-series step
   when a row is first written, recorded in a per-volume `LOSSY` file under `requires=lossy`. Applied at the site, **both
   copies hold the same rounded values**: R3 and the digests hold, and batches shrink with the values (**to be
   measured**). What this plan promises that plan:
   - the SERIES frame carries the whole `LOSSY` history with its length (0 for a plain series) where 5.3 and DI-2 say
     (at most `TSDB_LOSSY_HISTORY_MAX` entries), and each later entry, with its position in the history, before any
     batch with a row it governs, **after a skipped loss too** (design-lossy.md SR3: no row reaches central before it
     holds the entry in force at the row's timestamp and every entry before it);
   - the central site **creates** a shipped series with that whole history in one step, before any of its rows, with
     the create flag set so no central rule enters it (`SERIES_CREATE_LOSSY`'s order, design-lossy.md 5.5, S5;
     followers read its several `LOSSY` records before the SERIES record as a create in progress, never as damage, F2);
   - later entries are recorded **as given**, `from_ts` included, through an internal path, never the public set ops: an
     entry already held is a no-op, a different entry at the same position is refused, one past the next position (an
     entry lost on the way) refuses the frame, alarmed (design-lossy.md SR3), and a shorter whole history is RS-6's
     `SITE_DIVERGED`, never a no-op; nothing is rounded, and the record publishes MANIFEST as `ret_set` does, so
     followers show it at their next poll (design-lossy.md 5.5, F7: a follower applies a series record that is not a
     create only with a MANIFEST naming a `LOSSY` length past it, so this path publishes MANIFEST after it writes the record);
   - a link's create and every entry it records are durable before its frame commits (design-lossy.md SR2); the rest
     is invariants here: GT-0 (the `LOSSY` lock, a pass durable on every member, detached `requires=site` volumes
     refused), GT-1 to GT-3 (ops 55-57 and 59 by name after every rights check, P8), CUT-2, CUT-3 (C2), CUT-7 (W10),
     SB-3, MT-1 to MT-5, LD-2, CL-1 (U1); no `MK_LOSSY` on a single server (X1).

   **Rows only the central copy holds.** design-lossy.md 5.6 (W9) moves a finer `from_ts` past the site's rows and
   clamps it to at least `eng_now_ms` on **every** role, a single server included; that keeps below it every central row
   stamped before the change (an expired row lies below a cutoff of a now that never goes back, RS-2; a held range ends
   `archive_age` before its delete's `commit_ms`). The current cutoff would not do (a lengthening lowers it), nor a
   clamp on cluster leaders alone. Not covered: rows stamped past the change's now that a `drop_before` with a future
   boundary removed, RS-7 kept past a site restore, or a site delete and merge removed before its frame reached central
   (ST-1), and a held range whose delete's wall clock ran more than `archive_age` ahead (Q10). A coarser setting at the
   central site would be a second lossy step, refused for a shipped series by default (design-lossy.md section 12, SR4).
3. **Not in this plan: lossy encoding in the shipper only** (site lossless, central lossy): it breaks "central equals
   site" and the exact digests, and the lossless original is gone once the site expires it; it would need an
   error-bounded digest and a lossy marker in answers in all four clients.

docs/roadmap.md has lossy compression as a plan row (:152), to which "Not planned" points (:176); store on change stays
exact by default (:142). This plan does not depend on the lossy plan: by default (D11) only the live lane is lossy.

---

## 12. Open questions

| # | Question | Who | Why it matters |
|---|---|---|---|
| Q1 | Typical bandwidth, round trip, outage pattern, metering, per site | owner | caps, outbox sizing, window |
| Q2 | Series per site, rates, jitter, share of deletes and replaces, history to seed | owner | M0 inputs; D20 |
| Q3 | Site hardware: CPU and disks for the shipper and outbox | owner | encoder choice; D15 defaults |
| Q4 | Is a site one server or a small cluster | owner | S10's priority |
| Q5 | Should the central site ever write back to a site (setpoints) | owner | this plan is one-way |
| Q6 | Which diode products and carriers (UDP, file transfer) | owner | S9's carrier adapter |
| Q7 | How long must the central site keep history; which `archive_age` | owner | D4, D13 |
| Q8 | Is a 5 to 15 minute delay of full-resolution data acceptable while live values arrive in seconds | owner | the window |
| Q9 | Should the site stream promise extend past 1.0 like the export stream | owner | D10 |
| Q10 | A finer lossy entry whose `from_ts` lies below central rows stamped past the change's now (removed by a `drop_before` with a future boundary, or by a site delete and merge before the change while that delete's frame has not reached central, ST-1, held by a delete whose wall clock ran more than `archive_age` ahead, or kept by RS-7 past a site restore). Options: (a) record as given, list and alarm the conflict; (b) record with `from_ts` raised to the drop floor or the held range's end; (c) **recommended**: on a source volume the shipper reads, a finer change's `from_ts` is also at least the source's drop floor, every floor a resync raised and the highest end of a range flagged held, and past a series' newest row in the frames central has not acknowledged and the log the shipper has not cut, when a delete or replace of it lies there too (numbers the shipper keeps, **plus RS-7's floors, which only central can compute** (one ms past the series' newest row onshore, also recorded when the newest predecessor's frame is unfinished): a restored site is handed them before any finer lossy change there, in an answer to piece 1 or HELLO, or by Q11's per-site file under a diode, or it clamps under a bound too low for the future-stamped rows RS-7 kept), which tsdbd hands the engine's finer change | owner | design-lossy.md 5.6's bound (W9) at the central site; D13 |
| Q11 | How a restored site gets central's later histories for RS-6's way back, also where nothing comes back (a diode). **Recommended**: the central operator writes them to a file per site (`tsdb site status` reads them with the public history read), carried to the site like a seed file and recorded there with `feed new-id`, before the site writes or ships; **the file also carries RS-7's floors** of that site's series (Q10 (c)), each with its source-volume scope (`SITEHOLD`, HD-5), which a restored site cannot compute | owner | RS-6, design-lossy.md SR3 and its O16 |

---

## 13. Unverified assumptions (to check first)

| # | Assumption | Check in |
|---|---|---|
| U1 | Position order at the site equals the order queries show for dup series and counters too | F2-F4, a test like `test_lww_realtime` |
| U2 | Self-contained batches reach about 1.5 B/row at a window of 15 minutes or less on real data | M0 |
| U3 | Codec state across batches makes short windows nearly as small as long ones, at acceptable CPU | M0 |
| U4 | zstd over WAL records gives 3 to 6 times (design-cluster.md:541) | M0, comparison only |
| U5 | The shipper's encoding keeps up with ingest on the site's CPU | M0 |
| U6 | The two files and the intent line under `requires=site`, and `MKC_SITE` behind CL-1, need no `FORMAT_VERSION` bump, and the SNAPMAN kind fits version 3 as `SESSIONS` did | S2, `make check-compat` |
| U7 | server/tls.c's OpenSSL layer can run as a client with modest change, inside tsdbd | T1 |
| U8 | The harness's link proxy emulates satellite delay, bandwidth and datagram loss well enough | S7 |
| U9 | An exact cut can be taken and read without a new query path (CUT-1 to CUT-5), and how: an engine open of the cut directory or a direct read of parts and WAL records | E1 |
| U10 | Commit times are close enough to monotone in position order for the watermark to be useful | S2, a clock-step test |

---

## 14. Build hazards found in review

Each rule is a trap a reviewer found in an earlier draft, with the invariant that guards it.

- META is read whole through the one helper, buffers sized from their input, an unknown word always named (AP-3,
  MT-2); a snapshot writes the bytes it read (MT-5); an open engine's is rewritten only under `meta_lock` through
  `eng_sync_dir`, a promotion's or demotion's between the old engine's close and the new open (MT-3); the root's
  `db_id=` in the writer open under VOLUMES's lock, always synced (MT-4); every `requires=` list learns `site`, the
  volume add drops per-volume words, `restore-data` keeps what it does not decide and the record's `site` fields
  (MT-1); a hand-kept list (META readers, `requires=` tables, backup names) becomes a check: each was short.
- The cursor is not `SESSIONS` (eviction, record time, log rebuild, late snapshot read): only `parts_commit` under
  `publish_lock` records it, saved before the intent goes, raising `cseq` in every entry it records, a closed or
  retired predecessor's too (AP-2 to AP-4, SB-1).
- Parts, watermark row, cursor and holds share one log position (AP-5); no commit is empty (AP-6) or names more than
  `MK_FILES_MAX` files: fixed windows, two parts per key, never by today's parts (AP-8); a split frame's one-time
  records come first, in as many commits as they need, before any row, its cursor last, `split` read before `pieces`
  and naming its piece (AP-7, AP-8); one frozen class history per window, the fence over every commit, IDLE's too
  (AP-10, AP-11); an apply of unknown outcome answers nothing and closes the connection (AP-9).
- Under the per-site lock check retired and closed again and append `SITEHOLD`: per-source order is not commit order
  (WM-4, HD-3); a hold takes effect with its own commit's `hold_seq` (HD-1); a release frees held deletes only, floors
  only grow, and the apply, never the site, cuts each replace outside the holds (HD-3, RS-1, RS-5).
- Cut a torn tail only past every record in effect; every open loads both files and judges them against `SITECUR` as
  the roll-forward leaves it, a read-only one against META and SERIES read after them, for a bounded time; a reopen
  takes them from storage alone (MT-1, LD-1, LD-2).
- A cut's P is a single server's appended end, its open record closed and durable first; a leader's cut retries while
  `done` lags a committed `COMMIT` or `COLD` (CUT-1). The cut has no MANIFEST, a META whose lines the open's checks
  decide (`parts_v8=1` from the hold's list: the backup cut reads META after its hold, src/bkcut.c:952, the same race;
  an EC cluster's cut is S10's), every dictionary an open needs with P's CLASSES, RETENTION, finer `LOSSY` entries and
  clock (retry on `cls_gen`, `ret_gen` or `lossy_gen`; one `cut_now`), and pieces carrying its own history (CUT-2,
  CUT-3). P's check comes from where the feed resumes, no check from engine memory, 0 after an open (CUT-4, WM-2). A
  tiered cut reads through a read-only tier for the volume's own number, DOWN stores passed down, its chunks kept by
  per-object holds, never the backup pin; every part mapping through the SIGBUS guard (CUT-5 to CUT-7).
- A batch decodes from its outbox form; wire state dies with its connection (ST-2); history and state names are read
  after the batch's rows, an entry held is a no-op, early is safe but for a finer one ahead of a delete (ST-1, Q10);
  archive mode from the stored answer, else archive (ST-4).
- A lost frame may have carried holds or entries: a skip, a lost outbox and `FEED_GONE` record floor holds (RS-3,
  DI-4), and after a key batch each series' next batch carries its whole history (DI-2); the site keeps its drop floor,
  never inferred from a cut's rows (RS-3); a lengthened retention's replaced cutoff is a floor hold, times from
  `eng_now_ms`, never a wall clock (RS-2, WM-5).
- A one-time check's pass is durable on every member before the first change it guards and before RSTATE's `done` or
  `kept` passes its commit (`flush_lock` held from before the append), never keyed on a later commit's file or one
  member's write, run by the apply, not a metadata op (GT-0); `MKC_SITE` is never gated on the word its own apply writes
  (MT-1).
- The gate keys on the op and the call, after the rights checks, and `READONLY` escapes tsdbd's rewrites (GT-2, GT-3);
  `drop_before` is refused on a site volume, the central retention passes (GT-1); the two `_site/<site>/` series never
  expire, also under `SET_RETENTION_ALL` (WM-6).
- Names are unique per database on a single server, per volume on a cluster: check prefixes, prefix each source volume
  of a cluster site, map state codes by name (MP-1); a hold over all series covers only its source volume's (HD-5).
- A site restore's shorter whole history is `SITE_DIVERGED`, never a no-op (RS-6); old sources' rows stay under a floor
  hold unless the site's log holds the newest one's cursor (not 0, no piece or split past it; RS-7).
- A source's first frame is piece 1 or a skip, never an IDLE one, which skips step 2 (AP-7); a diode skip ends
  `pieces`, `split` and a bootstrap and does piece 1's one-time work, and its source joins with its next applied
  frame; none joined: null, never 0 (DI-3, WM-3, WM-5).
- Random 96-bit nonces under a diode, never a counter or a time (DI-1); a live sample needs its own sender run's
  declaration, counters land live as `TSDB_INT64` (LV-1); no AGPL code (server/tls.c) in the Apache-2.0 client (5.8);
  protocol 16 is taken (section 9).

---

## Appendix: Review history

| round | points on this plan | class of issue (where it went) |
|---|---|---|
| reviews 1, 2 (adversarial, 2026-12-16, at e9ba6e7b) | 14 accepted plus minor ones; 5 taken differently (5.16) | inexact resync, no completeness signal, no bootstrap, backups without the cursor, format and log changes, engine blocks on the wire, large writes, diode security, digests, effort, defaults, archive, site-volume writes, live and history reads, lossy, missing decisions (D13-D23) |
| 1 to 11 | 1: 5, and 1 taken differently (U6); 2 to 4: 9 (2, 4, 3); 5 to 7: 7 (3, 2, 2); 8 to 11: 8 (3, 2, 1, 2) | the drop floor (RS-1), the cluster upgrade gate (CL-1), live counters (5.7), arithmetic, citations; the cursor in a marker of its own (AP-5) and where `SITECUR` changes (AP-3); archive mode not durable (HD-2); cursor read after the cut (SB-1); release records with their piece and a forced piece with no part (AP-6, RS-5); one source's watermark (WM-3); no floor for an empty series (RS-3); backup name lists (SB-3); restore dropping `requires=site` and the volume add copying per-volume META (MT-1); AGPL code in the client (5.8); a cut's dictionaries (CUT-2); live META rewrites racing (MT-3); the roll-forward moving a cursor back (AP-4); the status line; cuts against direct commits and inside an open WAL record (CUT-1); META written at a promotion (MT-3); snapshot META from a second open (MT-5); `db_id=` without a lock (MT-4); a later lossy setting with no way to the shipper (ST-1); the live lane naming series through the bulk lane (LV-1); the status line |
| 12 to 17 | 12 to 14: 8 (3, 3, 2), 1 on both plans and a cross-plan leftover; 15 to 17: 10 (3, 5, 2) | P made durable too late (CUT-1); `db_id=` sync (MT-4); fixed-size and missed META readers (MT-2); the file cap (AP-8); a raised floor not kept (RS-4); bulk and live volumes not told apart (GT-4); a split piece not told from the others (AP-7, AP-8); a release per held range (RS-5); durable membership (WM-3); an idle site's finished resync reopened (AP-7); a held delete from `INT64_MIN` (`SITEHOLD`'s kinds, 5.9); `SITEHOLD` order and the retirement race (HD-3, WM-4); the cut's META (CUT-2); a fixed buffer (MT-2); `db_id=` loose ends (MT-4); the gate keyed on rights (GT-2); a quiet source holding the watermark (IDLE, WM-1) |
| 18 to 22 | 18: 8; 19: 5; 20: 4; 21: 9; 22: not itemised | IDLE without `jr_serial` (AP-10); the cut's META on tiered and EC sites (CUT-2); split frames and takeovers (AP-8); gate creates and the rewritten error (GT-1, GT-3); storage rollback (LD-2); diode keys, skip and nonces (DI-1 to DI-3); the idle check (WM-2); `site add`'s checks (GT-0); the check of P (CUT-4); MANIFEST in a cut (CUT-2); retention of the link's own series (WM-6); the watermark row's clock (WM-5); the file cap's part builder (AP-8); `SITECUR`'s temporary name and snapshot kind (AP-3, SB-3); the parser dropping words (MT-2); a cut pinned by the backup pin (CUT-6); files loaded where `SESSIONS` is (LD-1); a lengthened retention (RS-2); the META helper's end mark and spellings (MT-2); the class freeze (AP-11); P's CLASSES, RETENTION and now (CUT-3); declarations from an earlier batch (ST-2); a tiered cut's volume and stores (CUT-5); a skip dropping holds (DI-4); `SITEHOLD`'s open checks (LD-1); archive mode only from HELLO (ST-4); the `RETENTION` event's offset (RS-2); the plan was condensed after this round |
| 23, 24 | 23: 3, and 1 on the lossy plan only; 24: 4 (1 shared with the lossy plan), and 1 on the lossy plan only | a one-time check's pass not durable on every member, so a crash or failover wedged the link (GT-0, MT-1); a history entry carried once and lost in a diode skip (DI-2); DIGEST said to commit (AP-7); a namespace or state assumed to hold across a boundary: a site restore's shorter history taken as held (RS-6); two source volumes of a cluster site in one central series, state codes stored as sent (MP-1); the held set judged before the roll-forward (LD-1); the watermark before any source joined (WM-5) |
| 25 | 3, and 2 on the lossy plan only | a rule whose reach was left open or listed by hand: a forced release trimming floor holds (HD-3, RS-1, RS-5); the cut's META words listed by hand, not by the open's own checks, and an EC cluster's cut inside E1 (CUT-2); a read-only open judging `SITEHOLD` against an earlier SERIES read, retried without bound (LD-1), and, found with it, both files against an earlier META read (MT-1) |
| 26 | 5 (1 naming both plans, whose lossy side was right), and 2 on the lossy plan only | a state that outlived what it stood for: a restored site's resync wiping rows its old source had applied (RS-7); `MKC_SITE` gated on the word its own apply writes (MT-1); a diode skip leaving a resync in progress and its source pending (DI-3, WM-3); three citations (GT-3's series create, CUT-5's store states, the session window) |
| 27 | 2, both taken, and 2 found with them | one source's own state taken for all that a commit changes: a predecessor's close and retire recorded at a tied `cseq`, so a roll-forward could reopen or rejoin it (AP-4; two intents suffice, not the review's three: each intent's directory sync makes the unlink before it durable); a predecessor's cursor taken as proof while its resync pieces or split windows had applied rows past it, or at 0 (RS-7); found with them, `closed` missing from `SITECUR`'s fields (5.9) and a lost outbox with a split frame unfinished (5.12) |
| 28 | 5 (3 major, 2 minor), all taken; 2 of the 5 also name the lossy plan, its side left to it | a fact guessed, ordered or scoped where it is not durable or bounded: the drop floor guessed from the cut's oldest partition, which a late row lowers (RS-3: now durable at the site; the empty series' F = +∞ went with it, the floor it stood for being known); `requires=site` written after RSTATE's `done` passed the opening commit, so a rejoining leader, a snapshot or a replica's crash skipped it (GT-0, MT-1); holds over every series cutting a sibling source volume's rows (HD-5, with an owner record per single-server site series); citations (MT-4's tests, with `dbidremint`; CUT-1; AP-10) |
| 29 | 2 (both major), both taken; 1 more on the lossy plan only | a limit or a guard stated where it cannot hold: per-series one-time records (owners, releases, raised floors) in one capped commit, so a group naming many new series or a large forced piece was refused at every retry (AP-8: past the cap, record-only first commits before any row; HD-5, RS-5; `releaseeach` became `onetimecap`, with `onetimelate`); the opening commit's word required before the commit floor, which the driver saves on its own clock, and `flush_lock` taken after the append, so a flush in the commit wait could save `kept` past it (GT-0, MT-1: `flush_lock` from before the append, `wordkeptpast`) |
| 30 | 4 (all major), all taken; 1 names both plans (its lossy side, F7 and C2, fixed in the lossy plan as W15) | a fact assumed past the point where it was checked: a finer `LOSSY` entry past P taken as harmless, though after a delete and a merge W9's search no longer sees rows the cut's parts still hold (CUT-3, `cutfinerpastp`; found with it, a backlogged shipper carrying such an entry ahead of the delete: ST-1's claim corrected, the case added to Q10); an IDLE frame skipping step 2 before any bootstrap (AP-7: a source's first frame is piece 1 or a skip, `firstnotpiece`); the cut's built META without `parts_v8=1` (CUT-2, `cutnov8`; the backup cut, which reads META after its hold, has the same race: section 14); a diode skip joining a first source with no watermark (WM-3, DI-3, `skipjoinzero`; found with it, WM-1 and checker 7 silent on recorded gaps) |

Every review checked each point against the code (e9ba6e7b, 1fdbabb2, 2255a4d3): confirmed, but those "taken
differently". Most were a nearby mechanism that does not fit, an order left implicit, or a hand-kept list, now a check.
