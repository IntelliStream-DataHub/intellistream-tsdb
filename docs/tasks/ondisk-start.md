# What a start relies on: left over

`src/ondisk.c` (AGENTS.md, Durability) makes every file and directory true that a writer's or a replica's open relies on.
Not done, and what no test here can show:

- **A directory after a failed fsync.** A file's clean pages can be dropped (`posix_fadvise`), the names of a
  directory cannot. When the fsync of a directory failed, the kernel may hold the names as clean, and the fsync of the
  next start returns 0 over names that are not on the disk. tsdb stops at such a failure, but the start after it
  cannot tell. In practice ext4 and XFS commit names through a journal, and one that cannot be written shuts the file
  system down until it is mounted again, which reads the disk. On a file system that goes on instead, the names are at
  risk until then. Nothing short of a remount or a restart of the machine is known to help.
- **Four calls have no test that fails without them** (`TSDB_ONDISK_MUTANT=skip:SITE` plants it for the others):
  `state` and `parent@state` (`server/cluster.c`; `test_cluster killpower` passes without either: tsdbd syncs the
  state directory again when it saves its copy and its snapshot, and the test makes the directory itself), `disk`
  (`server/disks.c`: `chunks/` is synced before a `DISK` names the disk, a `DISK` that no server ever used is bound by
  the start, which syncs the directory, and `v<N>` is synced again by its own open) and `TIERS@append` (`src/tiers.c`:
  the append's own sync, a few lines further, writes what a killed process left, and after a sync that failed the
  append cuts the file back). They stay: each covers a directory or file that the start relies on, and what hides it
  is not a promise.
- **What crashfs does not model** (its header says the same): an error that nobody has seen is reported once more, to
  the next process that syncs the file; the kernel drops clean pages by itself, at any moment, also between two reads
  of one process; a `DONTNEED` returns 0 and leaves the pages that another process has mapped or that are being
  written back, which is a limit of the fix as well (a follower on the same machine maps parts, none of the files that
  are dropped here); two processes that write one file at the same moment (a process that dies beside a running one is
  modelled, by turns); and a directory after a failed sync, where crashfs is harsher than ext4 and XFS: it never gets
  a name to the disk again.
- **A jepsen nemesis for it**: kill -9, start again, then the power loss, with the clients writing in between. crashfs
  can carry the state from one process to the next (`CRASHFS_STATE`), but only at an end that it sees: its own kill
  (`CRASHFS_MODE=kill`) or a normal exit, not a kill -9 from outside. The nemesis would have to ask for the kill with
  SIGUSR2 and start the next server with the same state file. Today `tests/test_ondisk.c` does it file by file and
  `test_cluster killpower` for the metadata log.
- **An append of more than one page whose sync failed after some of its pages got through** leaves a hole of zeros in
  front of valid records. The open calls that damage and refuses, in SERIES, STATES, CLASSES, LOSSY, VOLUMES, TIERS,
  USERS, PPOS and GCMK alike; a power loss in the middle of such an append does the same. Nothing acknowledged is
  lost, but an operator has to act. The last segment of a replica's or a feed's log is repaired (`wal_tail_true`).
- **A backup target** (`src/bkstore.c`): a file under `files/<xx>` that an earlier backup named and never synced is
  reused as it is found. A backup that relies on it can lose it with the target machine's power.
