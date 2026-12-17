# test_cluster diskeio: drive the "a chunk on h0" precondition instead of hoping for it

**Done (2026-12-17).** Planned on 2026-12-06. A test fix only: no product change.

## The problem

`scen_diskeio` (`tests/test_cluster.c`, the settle loop before "Inject EIO on h0 via outagefs") writes up to 12
partitions to the 2+1 EC volume `de21`, waits after each until node 0's two HDD chunk stores h0 and h1 together hold
one more chunk file, and stops once h0 holds at least one (and at least 2 partitions are written). After 12 partitions
with nothing on h0 it dies: "diskeio: no settled chunk landed on h0 after %d partitions".

Which of node 0's stores gets a chunk is a coin flip per object: `chunk_be_place` (`src/chunkstore.c`) places a chunk
at `(xxh64(oid) + pos) % n`, n = 2 here, and the oid is random per object (`chunk_random` in `src/settle.c`). So the
run fails when 12 objects in a row land on h1: about once in 2^12 = 4096 runs (less often when a key settles as two
objects). The same flaw in `scen_adopt` failed CI on 5b52e24c (h0=11 h1=1) and was fixed in d82ae97f the same way as
below.

## What to build

- Keep the precondition (the EIO step needs a chunk on h0 to break), but drive it: keep settling partitions until h0
  holds at least one chunk, with a bound that makes a miss practically impossible (28 partitions: 2^-28), and keep the
  partitions' days in the past so every one of them can settle (check `part_step` against the clock as d82ae97f did for
  adopt). On the bound, die with a message naming the partitions written and both stores' counts.
- Print the number of partitions on the "settled %d partition(s) pre-fault" line (it does already) so a long run is
  visible.
- A comment citing the placement formula and the probability, as in adopt.

## Evidence

- Show the old precondition is a dice roll from the placement code, and count in the logs of a batch of runs how many
  partitions each needed (the tail of that distribution is the failure).
- 20+ runs of `test_cluster diskeio` after the change, and `make diskfault-mutants` (`stallexit stallnoresign
  storeeioexit`) still caught.
- grep the other `test_cluster` scenarios for the same pattern (a check that a particular store of a server holds a
  chunk after a fixed number of settles: `count_chunk_files_in` against one store), and fix any that is a dice roll the
  same way.
