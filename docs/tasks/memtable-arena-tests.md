# The memtable arena's tests: catch the planted bugs, and the growth stall under buf_lock

**Partial (§1 Done; §2 Measured, chunking Open).** From the review of b0770cad ("memtable: per-memtable bump arena for series rows and deferred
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

## 2. A large series' growth stalls the volume under `buf_lock`

Above 128 rows a series' growth mallocs a fresh block of the new capacity, copies `n * 24` bytes into it and frees the
old one, all under `buf_lock` (`mt_reserve_to`). AGENTS.md says nothing holding `buf_lock` may touch a large block of
fresh memory. Measured in the review: the worst single `mt_add` at 8M rows of one series took 54.6 ms, against 33.4 ms
with the three `realloc`s before; about the same as before at 1M-4M rows. `--buffer-rows` is capped at 16M rows
(TSDB_BUFFER_ROWS_MAX, held back at 32M), so one series can reach about 32M rows in one memtable: a copy of up to
768 MB under the lock.

Measured with `./build/test_flush_tail --measure` (single series grown via single-row `mt_add`, Ryzen 9 7950X, Linux):

- `512K -> 1M` (12.0 MiB copy): **4.680 ms**
- `1M -> 2M` (24.0 MiB copy): **9.910 ms**
- `2M -> 4M` (48.0 MiB copy): **20.100 ms**
- `4M -> 8M` (96.0 MiB copy): **39.649 ms**
- `8M -> 16M` (192.0 MiB copy): **75.612 ms**
- `16M -> 32M` (at 16M+1 rows, 384.0 MiB copy): **148.817 ms** (worst single `mt_add` up to 16M+1 rows)
- `32M -> 64M` (at 32M+1 rows, 768.0 MiB copy): **298.498 ms** (worst single `mt_add` up to 32M+1 rows)

Because `buf_lock` stalls of **75.6 ms** (8M->16M), **148.8 ms** (16M->32M), and **298.5 ms** (32M->64M) far exceed the
single-digit-ms bound held for `buf_lock` operations (`test_flush_tail.c` motivated lazy `mremap` to avoid a 9 ms stall),
chunking large series (`mt_big` as a list of fixed/bounded chunks or lazily faulted `mremap`) **is needed** in a follow-up
track.

To do (follow-up): grow large series (`> 128` rows) in chunks (a list of blocks per series, or a mapping grown with
`mremap`) instead of one large copy under `buf_lock`.
