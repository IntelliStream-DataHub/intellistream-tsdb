# Compatibility

What a release of tsdb promises about the files it writes, the protocol it speaks and its programming
interfaces. Two things matter: **the disk format** (the files in a database directory) and **the wire
protocol** (what tsdbd and its clients say to each other). Both have a version number in the code.

| | where | now |
|---|---|---|
| release version | the file `VERSION`, `tsdb.h` (`TSDB_VERSION`), `tsdbd --version`, `tsdb --version` | 1.0.0 (`v1.0.0-rc.1`) |
| disk format version (`disk`) | `FORMAT_VERSION` in `src/internal.h`, in the `META` and `MANIFEST` files | 13 (frozen for 1.x; 0.12.x wrote 11, 0.11.0 wrote 10, 0.10.x wrote 9, 0.9.x wrote 8) |
| metadata snapshot version (`meta`) | `META_SNAP_VERSION` in `server/meta.h`, in cluster snapshots and `meta.snap` | 15 (frozen for 1.0.x; 0.13.0: 14) |
| peer protocol version (`peer`) | `PL_CL_VERSION` in `server/peerlink.h` (covers client ops too, via forwarding) | 16 (0.14.0: 15, 0.13.0: 14) |
| wire protocol version | `TSDB_PROTOCOL_VERSION` in `include/tsdb_protocol.h`, answered to `HELLO` | 19 (0.14.0: 18, 0.13.0: 17) |
| oldest protocol spoken (the floor) | `TSDB_PROTOCOL_MIN` in `include/tsdb_protocol.h` | 19 (frozen at 1.0; 0.12.x–0.14.0: 16) |
| embedded C ABI version | `TSDB_ABI_VERSION` in `include/tsdb.h`, `tsdb_abi_version()` | 10 (unchanged from 0.14.0; 0.13.0: 9) |
| compat triple (`disk meta peer`) | `src/compat_triple.h`, `tsdbd --compat`, `tsdb --compat` | `13 15 16` (0.14.0: `13 15 15`; 0.13.0: `13 14 14`; `level 1`) |

**What each release reads and speaks:**

| release | reads disk format | wire protocol (floor) | embedded C ABI | clients it talks to |
|---|---|---|---|---|
| 1.0.0 | 13 | 19 (19) | 10 | protocol 19+ clients (1.x floor frozen at 19) |
| 0.14.0 | 13 | 18 (16) | 10 | protocol 16, 17 and 18 clients |
| 0.13.0 | 13 (export/import from 0.12.x) | 17 (16) | 9 | protocol 16 and 17 clients |
| 0.12.x | 11 | 16 (16) | 8 | protocol 16 only |
| 0.11.0 | 10 | 15 (12) | 7 | clients and servers of protocol 12, 13, 14 and 15 |
| 0.10.1 | 9 (a format-8 database after `tsdb <dir> upgrade`, below) | 14 (12) | 7 | clients and servers of protocol 12, 13 and 14 |
| 0.10.0 | 9 (a format-8 database after `tsdb <dir> upgrade`, below) | 14 (12) | 7 | clients and servers of protocol 12, 13 and 14 |
| 0.9.1 | 8 | 12 (12) | 3 | protocol 12 only |
| 0.9.0 | 8 | 12 (12) | 3 | protocol 12 only |

**1.0.0 (`v1.0.0-rc.1`):** freezes disk format `13`, wire protocol `19` (floor `19`, adding durable change-feed slots
and `TOPOLOGY` redundancy margins), metadata snapshot `15`, peer protocol `16`, compat triple `13 15 16`, and embedded
C ABI `10`. Single-node `0.13.0` and `0.14.0` databases open directly; upgrade clients alongside `tsdbd` since the
1.0 floor refuses protocol `< 19`. A **cluster** upgrades from `0.14.0` (`13 15 15`) to `1.0.0` (`13 15 16`) via the
maintenance window of [cluster-operations.md](cluster-operations.md#format-change); within `1.0.x` (same triple
`13 15 16`), clusters support rolling upgrades one server at a time.

**0.14.0:** protocol 18 adds resampling, first and last values, the value filter and the change feed's
two ops; everything of 17 is as it was. A 0.14.0 client sends none of these to an older server and answers
`TSDB_ERR_INVALID` itself. The disk format stays 13, with one exception: a database with the change feed on gets
`requires=feedlog` in META, and 0.13.0 no longer opens it (`feed disable` with 0.14.0 takes the word away).

A **cluster** needs a maintenance window for `0.13.0 -> 0.14.0`, not a rolling upgrade: servers forward client requests to each
other (`PL_CL_VERSION` 14 to 15) and the metadata format records the epoch of the last ISR shrink's commit point
(`META_SNAP_VERSION` 14 to 15, `TMEB` to `TMEC`), raising the compat triple from `13 14 14` to `13 15 15`, so servers
of the two versions refuse each other and 0.14.0 binaries refuse v14 metadata snapshots/logs at startup. Carry data over
with the backup/export/import window of [cluster-operations.md](cluster-operations.md#format-change) (full backup while
serving, stop writers, final backup + verify, stop all `tsdbd`, export with 0.13.0's `tsdb cluster backup export`,
initialize fresh directories on 0.14.0, `tsdb import`, `tsdb cluster upgrade finish`; rows acknowledged after
the final backup's `P` are not carried over). Within `0.14.x` (same compat triple `13 15 15`), clusters support rolling
upgrades one server at a time via `upgrade check`, `node prepare`, and `upgrade finish`.

0.10.0 changed the disk format (8 to 9), the wire protocol (12 to 14: 13 adds the HA reply bodies of docs/ha.md section
15.4, 14 adds `QUERY_LATEST`) and the C ABI (3 to 7: the statistics, the latest table and the tenants added fields to
`tsdb_options` and `tsdb_volume_stats`, and the functions and structs of the change feed, the statistics and the latest
table). 0.11.0 raises the wire protocol to 15 (`STATS_SERIES` and `STATS_TENANTS`, `docs/design-stats.md` 5.1) and the
disk format to 10 (export with 0.10.x, import with 0.11.0), keeping C ABI 7. Its floor stays 12: a client or server of 0.9.x speaks to it, with these limits. A client of 12 gets the bare
status codes it knew (the HA bodies only go to a client whose HELLO said 13), and a call that needs a newer server than
the one connected (`latest` needs 14, `series_stats`/`tenant_stats` need 15) fails with `TSDB_ERR_INVALID` without sending. A database of 0.9.x is refused by
0.10.0 and 0.11.0 until it is upgraded, a format-9 database is refused by 0.9.x and by 0.11.0 (export and import), and
a format-10 database by 0.10.x and 0.9.x. A binary built for ABI 3 (an embedded
program) must be rebuilt: the Rust and Java bindings check `tsdb_abi_version()` against the one they were written for and refuse a mismatch
(Python goes through the Rust crate). Use the same release on the server and its clients all the same.

Cluster compatibility and rolling upgrades (1.0.0): a cluster (`tsdbd --cluster`, `tsdb cluster ...`) runs replicated
(`--replicas`), erasure-coded (`--redundancy ec=K+M`), or shared NFS (`--mode shared`) volumes with failover,
leadership transfers, copy moves, and snapshot rebuilds ([cluster-preview.md](cluster-preview.md),
[design-cluster-data.md](design-cluster-data.md), [design-ha-modes.md](design-ha-modes.md)). Every build carries a
**compat triple** (`format`, `meta`, `peer`, defined in `src/compat_triple.h` as `FORMAT_VERSION`,
`META_SNAP_VERSION`, `PL_CL_VERSION` = `13 15 16` in 1.0.0; printed by `tsdbd --compat` and `tsdb --compat` as
`compat 13 15 16 level 1 build ...` and checked against component macros by `tools/check-compat.sh` /
`tests/data/compat.txt`). Client protocol changes fold into `peer` because forwarding carries client ops across peers.

- **Rolling upgrades within `1.0.x` (same compat triple `13 15 16`):** two builds with the exact same compat triple
  interoperate in one cluster. Operators verify with `tsdb cluster upgrade check PEER --to FILE --secret-file F`,
  upgrade servers one at a time via `tsdb cluster node prepare PEER N --to FILE --secret-file F` (keeping margin
  `>= 1` in both tiers and moving volume/Raft leaderships off `N` first), and raise the committed cluster version
  (`META_LEVEL`) last with `tsdb cluster upgrade finish`. Until `upgrade finish`, servers may roll back to the earlier
  build of the same triple.
- **Maintenance window (`0.14.0` -> `1.0.0`, or whenever any triple member moves):** `1.0.0` keeps `FORMAT_VERSION`
  at `13` and `META_SNAP_VERSION` at `15`, and moves `PL_CL_VERSION` from `15` to `16` (wire protocol `19` with
  floor `19`; embedded C ABI stays `10`). Builds whose triples differ refuse each other at `HELLO` (`F_HELLO_REJECT`,
  logging both triples), at `upgrade check` / `node prepare` (before holding or moving anything), and at startup when
  opening per-server state files (`NODE`, `DISK`, `REPL`, `FNO`, chunk `META`/`EPOCH`, Raft snapshot/log) naming both
  versions and the CHANGELOG's window procedure (`tsdb cluster backup` while serving -> stop every writer -> final
  `tsdb cluster backup` + `backup verify` -> stop all `tsdbd` -> export the final backup with `0.14.0`'s `tsdb` via
  `tsdb cluster backup export DIR --id ID -o cluster-014.tsdbdump` -> install `1.0.0` and start `tsdbd` on new, empty
  directories -> `cluster init` / `node add` / `volume add` and recreate logins/grants -> `tsdb import --server HOST:PORT --login USER --password-file F cluster-014.tsdbdump --volume NAME=NAME`
  -> `tsdb cluster upgrade finish`; rows acknowledged after the final backup's `P` are not carried over; see
  [cluster-operations.md](cluster-operations.md#format-change)).

The change feed is off until `tsdb <dir> feed enable`; with it on, `META` says `requires=feed,feedlog` and a binary without
those features refuses the directory.

0.9.1 changed neither the disk format nor the protocol, and the C ABI stayed 3: it only added functions and structs
(`tsdb_latest`, the volume and health calls) and the status codes `TSDB_ERR_UNAVAILABLE` (-11) and
`TSDB_ERR_ABANDONED` (-14). A database of 0.9.0 opens in 0.9.1.

## Disk format versions

| version | what changed |
|---|---|
| 13 | Summary granules (`GT_SUMMARY`, exact 64-bit end-row and last-non-null index fields `GF_SFIRST`..`GF_SLNNVAL`) in the packed granule index (`src/gindex.c`, Phase D downsampling), and removal of the legacy format-8 24-byte part-header reader and `tsdb DIR upgrade`. Older binaries do not know `GT_SUMMARY` or the new index fields and refuse format-13 databases at open |
| 12 | `BLK_QUANT_STEP` (block kind 21): lossless arbitrary-step integer-grid / constant-slope-RLE float32/float64 value block codec (`src/quant.c`, Option B lossy storage). Older binaries do not know block kind 21 and must refuse format-12 databases at open |
| 11 | `BLK_INT_FOR` (18), `BLK_BOOL_PACK` (19), `BLK_TS_FOR_BP` (20), and dividing decimal/binary scales (`0.12.x` is the last release that reads format-8 24-byte part headers) |
| 10 | columnar WAL records (kind 2, `WAL_KIND_COL`: a batch of 256 rows or more as column streams, zstd-compressed; `docs/design-cdc.md` 2.1) and the `F64_FOR` flag (0x40) in the scale byte of float64 fixed-point blocks (`BLK_F64_DECIMAL`, `docs/design.md`); nothing else: the other files are those of 9. The number went up so that 0.10.x refuses the database at open (a 0.10.x binary read a columnar record as a torn WAL tail and would have cut acknowledged rows without a word) |
| 9 | the WAL record has a 32-byte header with a log number (`fno`) and the group commit's time, and can be a marker (`docs/design-cdc.md` 2.1); the part header is 48 bytes (the range of log numbers its rows had, and the time they were written); each volume has an `FNO` file, the durable bound of the log numbers; `META` may say `requires=` (a feature this binary does not know is refused, and named); `MANIFEST` has an `fno_next` line (for followers) |
| 8 | `CATALOG` is gone: a series id is `(volume + 1) << 32 \| local`, so it names its volume, and each volume's `META` holds its number (`volume=N`, checked at open) |
| 7 | part keys `4 x first base partition + class` and the `CLASSES` file (partition classes); zstd frames without magic number and content size; the granule index bit-packed per part (about 32 bytes an entry instead of 160) behind a 64-byte footer that gives the index's length (`index_len`) |
| 6 | block headers name their codec in 7 bits; the dictionary codec |
| 5 | the spread in every granule entry (160 bytes) |

Each version is refused by every release that reads another one; carry data over with export and import. **A
format-9 database (0.10.x) is refused and is not carried over in place**: export it with 0.10.x (`tsdb <dir>
export -o FILE`) and import it here (`tsdb <newdir> import FILE`).
The stream holds series, their types, retention and rows: what it does not carry is set up again. Logins: `0.11.0` reads a `0.10.x` `USERS` file copied into the new directory (tsdbd refuses to start without a superuser), though existing `insert`-only accounts now also need `create` to create new series. Once any grant includes the new `retention` (16) or `create` (32) right, pre-`0.11.0` binaries (which enforce `R_EVERY = 15`) reject that `USERS` file or cluster user record as invalid — grant `retention` / `create` only after every node runs `0.11.0+`, and do not downgrade to `0.10.x` afterwards. Alternatively, make a new superuser with `tsdb <newdir> user add NAME --superuser --password-file F`. Volumes: a series
goes back to a volume of the same path, which `import --create-volumes` adds (or `tsdb <newdir> volume add` before the
import; `--volume-root OLD=NEW` moves them). A change feed starts again with `tsdb <newdir> feed enable`. Two corners:
a 0.10.x upgrade from 8 that did not finish (the root still at 8) is finished with 0.10.x's `tsdb <dir> upgrade` first,
since 0.10.x exports only a database that is all 9; and a database written by a development build of 0.11.0 from before
the number went up says 9 but may hold columnar WAL records and `F64_FOR` blocks: export it with that build, never with
0.10.x, which would cut those records as a torn tail and call those blocks damage.
The in-place format-8 upgrade (`tsdb <dir> upgrade`) and the reader of 24-byte format-8 part headers have been
removed. To carry a format-8 (0.9.x) database forward, use 0.12.x's `tsdb <dir> upgrade` and then `tsdb <dir> optimize`,
or export with 0.9.x (`tsdb <dir> export -o FILE`) and import here (`tsdb <newdir> import FILE`):

- An upgraded database that still has any part with a 24-byte format-8 header is now refused at open like any damaged
  part, and the error names the fix: run 0.12.x (the last release that reads them) until the open reports no format-8
  part remains, or run `tsdb DIR optimize` with it, or export with it and import here.
- All earlier disk formats (including format 8 and format 9) are refused at open; export with the release that wrote
  the database (`tsdb <dir> export -o FILE`) and import here (`tsdb <newdir> import FILE`).

## What 0.x promises

0.x (0.9.x, 0.10.x, ...) is the road to 1.0, and the format and the protocol are still being shaped (series addressed by
volume path, for example, changes both). So:

- **A 0.x release may change the disk format and the wire protocol.** Each change is in the changelog
  under "Changed", and the format or protocol version goes up by one.
- **Data does not get lost silently.** A release that changes the format says how to carry the data over:
  an export from the old release and an import into the new one (`tsdb <dir> export -o FILE` with the
  old release, `tsdb <newdir> import FILE` with the new; [export-format.md](export-format.md)), or a
  migration tool shipped with the release. Keep the old release's binaries until the data is
  in the new database.
- **A database of another format version is refused, never read as if it were the new one.**
  `tsdb_open` returns `TSDB_ERR_CORRUPT` and writes one line to stderr:

  ```
  tsdb: the database has disk format version 11; tsdb 0.14.0 reads version 13 only. Export the data with the
  release that wrote it and import it here (docs/compatibility.md)
  ```

  (For a format-9 database the line says that 9 is not carried over in place, and to export with 0.10.x and
  import here; any other earlier format names export and import.)

  `tsdbd` and `tsdb` then exit with an error and have touched nothing. A downgrade is refused the same
  way: a newer release's database is not read by an older release.
- **Use the same release for the server and its clients.** On connect a client sends `HELLO` with the
  protocol version it speaks, and the server answers with the lower of its own and the client's. Each 0.x
  release names the oldest protocol it speaks (the floor, 16 now): the server refuses a client below it,
  and a client refuses a server below it, with `TSDB_ERR_INVALID` at connect. The floor moved to 11 because
  every series id on the wire became 64 bits (a version-10 peer would read a `u32` where a `u64` is sent, so
  there is no operation both could do safely), and to 12 because every connection now logs in (a version-11
  peer has no login messages and no rights to check). Above the floor, a client
  never sends what the server's version does not know: if it asks for something that needs a newer server,
  the call fails with `TSDB_ERR_INVALID` without sending it. Across a 0.x release that changed the
  protocol we do not promise more than that: upgrade the server and its clients together, the server last.
  From 1.0 on the floor is 1.0's version and stays.
- **The programming interfaces** (`tsdb.h`, `tsdb_client.h`, `tsdb_calendar.h`, the Rust, Python and Java
  clients and bindings) may change in a 0.x release too; the changelog lists it. Names and meanings
  that do not need to change stay.
- **Not versioned at all in 0.x:** the log lines, the CLI's output text (except the data columns of
  `query`) and the benchmark tools.

## What 1.0 promises

At 1.0 the format (`13`) and the wire protocol floor (`19`) freeze. From `1.0.0` on:

- **A 1.x release reads the databases of every earlier 1.x release** (and of 1.0), and keeps them
  readable. A change that needs a new format is either backwards compatible (new files or records that old
  data does not need, as the value codecs already work: a block names its codec) or waits for 2.0. A database
  that an older release cannot read is refused with a message, as above, never read wrongly.
- **A 1.x server speaks every protocol version of 1.0 and later**, and a client of any 1.x release works
  against any other 1.x server for the operations both know. New operations get a new protocol version
  number and fail with `TSDB_ERR_INVALID` against an older server.
- **New grant selector kinds and rights bits may appear** in the users and grants a later server reports
  (`WHOAMI`, `USER_LIST`). Clients must accept them: every 1.x client keeps a grant of a kind it does not know
  (Rust `Selector::Other`, Java `Selector.Kind.UNKNOWN`, shown as `kind#N:TEXT`; the C client keeps the kind
  byte) and shows rights bits it cannot name as `0xHH`, which every parser reads back. Such a grant cannot be
  granted or revoked from a client that does not know its kind.
- **Semantic versioning.** The C, Rust, Python and Java interfaces change incompatibly only in a new major
  version. New functions come in minor versions, fixes in patch versions.
- **Release notes** say which format and protocol versions each release reads and speaks.

The 0.9 to 1.0 road is in [roadmap.md](roadmap.md).
