# What a start relies on: left over

`src/ondisk.c` (AGENTS.md, Durability) makes every file and directory true that a writer's or a replica's open relies on.
Not done:

- **A jepsen nemesis for it**: kill -9, start again, then the power loss, with the clients writing in between. crashfs can
  carry the state from one process to the next (`CRASHFS_STATE`), but only at an end that it sees: its own kill
  (`CRASHFS_MODE=kill`) or a normal exit, not a kill -9 from outside. The nemesis would have to ask for the kill with
  SIGUSR2 and start the next server with the same state file. Today `tests/test_ondisk.c` does it file by file and
  `test_cluster killpower` for the metadata log.
- **An append of more than one page whose sync failed after some of its pages got through** leaves a hole of zeros in front of
  valid records. The open calls that damage and refuses, in SERIES, STATES, CLASSES, LOSSY, VOLUMES, TIERS, USERS, PPOS and GCMK
  alike; a power loss in the middle of such an append does the same. Nothing acknowledged is lost, but an operator has
  to act. The last segment of a replica's or a feed's log is repaired (`wal_tail_true`).
- **A backup target** (`src/bkstore.c`): a file under `files/<xx>` that an earlier backup named and never synced is reused as it is
  found. A backup that relies on it can lose it with the target machine's power.
