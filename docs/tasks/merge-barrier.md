# Follow-up to the merge-wait fix (0.9.1)

**Status: done (both the damaged-part barrier and the per-partition part-count cap).**

- **A damaged part as a barrier (done):** `select_merge_locked`, `eng_optimize`, and `db_wait_merges` treat a damaged
  part as a barrier so adjacent ranges below and above it still merge while whole-partition drops stay blocked.
- **A cap on the part count (done):** `PARTS_TO_THROW_INSERT = 3000` (runtime-overridable via `parts_to_throw_insert` /
  `TSDBD_TEST_PARTS_CAP` under `TSDB_TEST_HOOKS`), tracked lock-free on the hot path via `db->max_part_parts` (non-EC
  parts only). Checked before writing anything (WAL, memtable, or parts) in `write_rows_inner`, `eng_replace_range`
  (`n > 0`), and `insert_slots` (all-or-nothing across volumes); returns `TSDB_ERR_UNAVAILABLE` (`-11`) with wire reason
  `TSDB_WHY_TOO_MANY_PARTS` (`19`), exposed and tested across C, Rust, Python, and Java clients. Pure deletes, drops,
  queries, merges/`optimize`, and writes to other partitions remain allowed. No new `tsdb_stats` field was added so C
  ABI stays unchanged.
