# The memtable arena's tests: catch the planted bugs, and the growth stall under buf_lock

**Done (§1 and §2 Done).** From the review of b0770cad ("memtable: per-memtable bump arena for series rows and deferred
mt_unref outside flush_lock"), which went to main without a track review. The code itself was found correct (readers
copy under `buf_lock`, blocks reach the free list only after the series points at its new block, sizes and
alignment hold, the rollback and the deferred unref are right); its test is what is thin.

## 1. `test_arena_high_cardinality` (tests/test_flush_tail.c) misses most planted bugs — Done

The review planted eight bugs in `src/memtable.c` (`mt_reserve_to`, the slab free list, `mt_big`, the rollback of
`mt_reserve_rows`). `test_flush_tail` caught three: an unref inside `flush_lock`, a wrong `MT_BIG_PAD`, a short copy
of `ts` on growth. It let five through:

- no copy of `v` when a series grows into a bigger block (`arenanov`);
- no copy of `lsn` when a series grows (`arenanolsn`);
- a free-list pop that does not move the head (one block handed to two series, `arenanopop`);
- the old block freed before it is copied (`arenafreeearly`);
- no free in the rollback of a failed `mt_reserve_rows` (a leak only, `arenarollbackleak`).

Done:

1. `test_arena_high_cardinality` now verifies every row (`ts`, `v`, and `lsn`, both directly and via `mt_collect` with
   `visible` bounds across growth boundaries) for all grown series across slab classes `4 -> 8 -> 16 -> 32 -> 64 -> 128`
   and both `mt_big` series (`128 -> 16384`).
2. Interleaved series growth exercises immediate free-list pop/reuse across series from both `lgcap == 0` and
   `lgcap == 3` through `128`.
3. Failing `mt_reserve_rows` is run 1000 times each for slab and `mt_big` rollback, asserting `lgcap == 0`, flat
   `free_blk` list lengths, flat chunk `used` bytes, flat `big_head` count, and flat `mt_test_big_live` (0 after
   `mt_unref`), verified under AddressSanitizer + UBSan.
4. All five mutants are planted behind `#ifdef TSDB_TEST_HOOKS` (`TSDB_ARENA_MUTANT` / `--mutant`) in `src/memtable.c`,
   guarded in `tools/check-release-hooks.sh`, and wired into `make arena-mutants` via `tools/mutants.sh` (all 5 caught
   by `test_flush_tail` alone).

## 2. A large series' growth stalls the volume under `buf_lock` — Done

Above 128 rows a series' growth previously malloc'd a fresh monolithic block of the new capacity, copied `n * 24` bytes
into it and freed the old one, all under `buf_lock` (`mt_reserve_to`). `--buffer-rows` is capped at 16M rows
(`TSDB_BUFFER_ROWS_MAX`, held back at 32M), so one series could reach ~32M rows in one memtable (a copy of up to 768 MiB
under `buf_lock`).

Fixed by chunking large series (`> 4096` rows, `lgcap == MT_CHUNKED_LG`) into fixed `4096`-row (`96 KiB`) `mt_big` blocks
indexed by `mt_big_vec` (keeping `mt_series` at 40 bytes via a union and adopting the `4096`-row flat block into
`blks[0]` with zero bytes copied; all readers use `mt_series_ts/v/lsn` and chunk-by-chunk `mt_copy_range`).

Measured with `./build/test_flush_tail --measure` (single series grown via single-row `mt_add` up to 32M+1 rows, before -> after):

- `512K -> 1M` (12.0 MiB): `4.680 ms` -> **0.004 ms**
- `1M -> 2M` (24.0 MiB): `9.910 ms` -> **0.006 ms**
- `2M -> 4M` (48.0 MiB): `20.100 ms` -> **0.005 ms**
- `4M -> 8M` (96.0 MiB): `39.649 ms` -> **0.004 ms**
- `8M -> 16M` (192.0 MiB): `75.612 ms` -> **0.004 ms**
- `16M -> 32M` (384.0 MiB): `148.817 ms` -> **0.004 ms**
- `32M -> 64M` (768.0 MiB): `298.498 ms` -> **0.025 ms**
- Worst single `mt_add` across all 33,554,433 rows: `298.498 ms` -> **0.186 ms**.

Verified by `test_flush_tail` (including chunked `MT_CHUNKED_LG` rollback leak test and `make arena-mutants`),
`test_tsdb`, `test_latest`, `test_classes`, and AddressSanitizer + UBSan.
