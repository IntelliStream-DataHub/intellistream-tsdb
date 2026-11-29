# Directory scans through a dup of a shared fd

**Open: an audit of the `fdopendir(dup(fd))` scans outside the chunk store.**

A `dup` shares its open file description, and so its directory offset, with the fd it copies and with every other
dup of it. Two such scans of one cached directory fd at once (two threads, or a scan inside the callback of another)
rewind and advance one offset between them: each misses or repeats entries, and neither sees an error. The chunk
store's listing (`store_list` in src/chunkstore.c) did this: the EC orphan sweep at open and a heal listing from the
tier worker listed one store volume at the same time, and tier-bench's sweep of 100000 orphans found 97-98% of them.
It now opens its own description (`dir_open_own`: `openat(dirfd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC)`), and
`test_chunk` `test_list_nested` holds it there.

These scans still dup a shared fd (mostly `db->dirfd`). For each: can another thread scan the same fd at the same time
(the flusher, merges, the snapshot maker, the feed cleaner, the ecgcmk and digest workers, replication), and what does a
missed or repeated name do there (a part left out of a snapshot, a file not cleaned, one counted twice)? Where it can,
switch it to its own description as in src/chunkstore.c, with a test like `test_list_nested`.

- src/db.c:845, src/part.c:1835, src/memtable.c:3020
- src/snapshot.c:483, 695, 982, 1052, 1322
- src/replica.c:280, 1763, 2827, 3467
- src/feedclean.c:124, src/feedfile.c:531, 576, 599
- src/ecgcmk.c:1033, src/ecdigest.c:909, src/ecunsettle.c:1083
- src/volumes.c:392, 4856, src/disk.c:911
- src/raft/raft_log.c:1221: the Raft core is copied from upstream (`UPSTREAM`, `tools/sync-raft.sh`); fix it there.

(Line numbers as of the commit that added this file.)
