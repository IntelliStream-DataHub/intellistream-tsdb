# Claude Code reviews of 2026-12-01 – 2026-12-03 (done)

Commits made on `phys-fixes` while Claude Code review was skipped or unavailable (weekly quota): 56 commits, listed below.

**Reviewed on 2026-12-04.** The commits were reviewed by subsystem at `ef015b71` (the state at the end of the branch, so a
defect that a later commit had already fixed is not listed), and every finding was checked by a second reviewer who tried to
refute it: 76 findings (about 60 distinct: some were found by two reviewers), 6 blockers, 41 majors and 29 minors, all
confirmed. They are fixed on the branch `claude-review-fixes`, with a regression test for each where one could be written; what
could not be tested or was left as it is stands in the commit messages of the fixes. An entry without sub-items had no finding.

Known and left as it is:

- A raw chunk store whose newest fence record rotted in both copies at the very end of its log cannot be told from a torn tail
  (it opens sure at the older epoch). Closing it needs a fence kept outside the log, which is a format change.
- A Raft leader that dies after it wrote a backup's `MANIFEST` and before `BACKUP_DONE` committed: an abort given to its
  successor succeeds, and `backup list` shows a complete, valid backup (`docs/cluster-operations.md`).

- A lookup by name alone (`tsdbc_series` with no volume) in a cluster asks only the volumes that are open on the server it
  reaches: a series of a volume held elsewhere is "not found" there. A client names the volume.

Found by the full suite on the merged fixes, older than the commits below, and fixed: while a cluster volume's leadership
moved, a lookup by name alone on the server taking over said "not found" for a few milliseconds (now UNAVAILABLE, which
clients retry).

What this review did not cover, and somebody should:

- [ ] `src/rawcs/` (the raw-disk chunk store copied from intellistream-objects): its replay, checkpoint, collector, quarantine
  and zoned code were read only where a finding led there. There is no systematic power-loss sweep at every step of an append,
  a collection or a checkpoint (`tests/test_rawdisk.c` has no crashfs run), and nothing ran on a real HM-SMR or ZNS drive.
- [ ] `client/tsdb_rdma.c` and `server/plrdma.c` on hardware other than one InfiniBand HCA (iWARP, Soft-RoCE, RoCE).
- [ ] Power loss during a restore's install and during a replica's in-place apply of a salvage.
- [ ] The harness files `tests/alerts/eval_local.py`, `tests/cluster/soak_alerts.py` and `tests/jepsen/cluster_upgrade.h`.

## Physical Cluster Fixes & 1B+ rows/s Ingest (`phys-fixes`)

- [x] `528b937c` (2026-12-03) — Fix CI, 0.11.0 docs, security audit findings, and implement P6 clockjump
  - blocker: The security fix capped hash_fd_pread at 64 MiB, so any part, WAL segment, dictionary or EC object larger than that makes the backup fail as CORRUPT
  - blocker: A 64 MiB size cap on the content hash makes every backup with a file over 64 MiB fail, and existing good backups read as CORRUPT
  - blocker: A 64 MiB cap in hash_fd_pread() makes backup, backup verify and backup export fail with 'corrupt data' for any data file larger than 64 MiB
  - major: The new default gate directory makes every outagefs nemesis of the release matrix die with exit 2, because its unix socket path is too long
  - major: As root, `tsdb DIR ...` now becomes the owner of the first non-root ancestor directory instead of the owner of the database directory
  - minor: With --no-archive, the gate directory inside the repository makes the tree dirty, so --resume and --status refuse the gate's own manifest
- [x] `b5d16255` (2026-12-02) — Add zpool-style cluster/disk CLI, EC cluster tutorial, and ecslow TSan fix
  - minor: The EC tutorial test is run by no make target or CI job, although the tutorial says the test suite executes it word for word
  - minor: The tutorial's dead-disk procedure for raw drives never puts the new drive into service
- [x] `89f9fc46` (2026-12-02) — Fix remaining CI failures in health probes, applyholdsmu, removesnap, and upgrade
- [x] `990e75d7` (2026-12-02) — Chunk large memtable series and close open margin and cut_move follow-ups
- [x] `a84e3ddc` (2026-12-02) — Fix CI regressions across libtsdb.so, repld pruning, PIPE_CAP, snapshot, and docs
- [x] `9ddd709d` (2026-12-02) — Add raw group commit, parallel direct encode, and parallel degraded decode
- [x] `af296460` (2026-12-02) — Zero-copy pooled raw I/O paths and parallel raw object open
- [x] `b969d2ed` (2026-12-02) — Parallelize raw EC commits/reopens and coalesce multi-cell/degraded reads
- [x] `489c7c5d` (2026-12-02) — Optimize raw chunkstore reads, opens, deletes, and S_ISBLK flock reopen
  - major: Opening a raw store reads one random 4 KiB header per live chunk, even after a clean close with the catalog, so a large HDD blocks the server start for hours
  - minor: The udev flock retry was added only in chunkstore_raw.c; try_lock_disk still refuses the start with 'another tsdbd owns it'
- [x] `32af3fc8` (2026-12-02) — Add raw block device and HM-SMR/ZNS zoned drive support for EC chunk stores
  - blocker: Damaged chunks on raw stores can never be repaired: every replace-put fails with TSDB_ERR_IO
  - major: A raw store whose log is full fail-stops at the next epoch raise, also after every reopen, so nothing can free space on it
  - major: A blank or wiped raw device at a configured --disk path stops the whole tsdbd from starting, instead of that store being reported DOWN
  - major: Chunk repair never works on a raw store: store_has_chunk_file probes a directory fd of -1 and answers IO
  - major: On a full raw store an epoch raise fails the store, so space can never be freed, even after a restart
  - major: A raw store's acknowledged EPOCH fence goes back silently when its one record is damaged
  - major: A rotted chunk that the raw segment collector meets first vanishes, and the scrubber skips it as 'deleted'
  - major: One unreadable chunk header fails the open of the whole raw store when the catalog does not cover that chunk
  - major: A raw store whose log fills up is marked DOWN as a failed disk, and then goes OUT and is rebuilt, instead of refusing the put
  - major: One unreadable sector in one chunk's header keeps the whole raw store from opening after a crash
  - minor: `tsdb disk init --raw --force IMAGE` formats a raw image that a running process has open; its later acknowledged puts are lost
  - minor: The shipped cluster unit blocks every raw block device, which the quickstart documents as supported
  - minor: LICENSING.md and tools/blake3/UPSTREAM say BLAKE3 is never in tsdbd, the engine or a package; it is now linked into all of them
  - minor: Deleting a raw chunk whose record header is unreadable or corrupt answers NOTFOUND, which counts as deleted, and the chunk stays
  - minor: The start-time dedupe does nothing on raw stores and says nothing
  - minor: Chunks larger than one record: a failed replace deletes the tail of the copy it was to replace, and a crash leaves pieces nobody removes
  - minor: A failed rewrite of a multi-piece raw chunk deletes the pieces of the good chunk that is already there
  - minor: The scrubber never reports a raw chunk with a missing continuation piece, and skips the rest of that volume on the store
  - minor: Start-time dedupe cannot remove duplicate or damaged copies on raw stores
- [x] `08fd5e82` (2026-12-02) — Optimize peerlink RDMA throughput and add client-to-server RDMA verbs transport
  - major: A byte pipelined behind RDMA_UPGRADE makes tsdbd free the connection twice (remote crash)
  - major: rdma_step uses the connection after conn_close freed it (epoll backend)
  - major: The client's RDMA 'auto' mode fails the connection instead of using TCP when the fabric path does not work
  - minor: Over RDMA an application that pipelines inserts slowly is disconnected after --send-timeout
  - minor: client.rdma.poll_us / --client-rdma-poll-us does nothing
- [x] `f31ac2a5` (2026-12-02) — Fix RDMA/cluster regressions and scale replicated bulk ingest past 1B rows/s
  - major: Peer links flap on RDMA for ever when the accepting side's QP fails: the backoff to TCP is disabled
  - major: MAX_JOBS raised from 64 to 2048: a down replica pins up to 2048 open part files, and pruning its link leaks them until restart
  - major: One hung disk or NFS volume takes every slot of the new process-wide merge semaphore: merges of all healthy volumes stop and drops on them hang
  - major: Group-committed directory fsync: after a failed nofail fsync the callers it covered fsync again, get 0 and report durable names (fsyncgate)
  - minor: Pruned peer links never finish their queued part-file jobs: up to 2048 open part files per removed replica stay pinned until tsdbd exits
  - minor: Process-wide stage worker pool: a hung disk can occupy all 32 workers, and healthy volumes' COMMIT files then wait behind it with their FETCH suppressed

## `v0.11-full` Integration & Native Prometheus Fixes

- [x] `1fa158ee` (2026-12-01) — Support native Prometheus binary without Podman in alert e2e and soak watch
- [x] `6a82b4e9` (2026-12-01) — Integration: check make targets via make -qp instead of make -n in release-gates.sh
- [x] `63f2e5cc` (2026-12-01) — Integration: add upgrade-test umbrella target and handle present soak.sh/suite-gates in test_release_gates.sh
- [x] `a3b41252` (2026-12-01) — Integration: restore restored_from print placement in cluster-cli.c print_status_summary_text
- [x] `57768c58` (2026-12-01) — Integration: preserve HELLO v12 compat tail in test_cluster RELAY_CLAIM
- [x] `de719e9e` (2026-12-01) — Integration: sync site/docs/install.html with shifted dist/README.dist Install lines
- [x] `9cd37850` (2026-12-01) — Integration: regenerate golden meta-snap-v14.bin for compat triple 10/14/12
- [x] `1aa152be` (2026-12-01) — Integration: refresh compat.txt ledger baseline to META_SNAP_VERSION 14 and ENTRY_MAGIC TMEB
- [x] `3c65a846` (2026-12-01) — Integration: link bkcopy.o into tsdbd-l2

## Standalone Bugfixes & Engine Tests

- [x] `f0e325cf` (2026-12-01) — Fix false fail-stop on straddling granules appearing during replicated delete commit (`delete-reopen-race`)
- [x] `61027c57` (2026-12-01) — Strengthen memtable arena tests, add 5 arena mutants, and record §2 buf_lock measurements (`memtable-arena-tests`)
- [x] `060d580e` (2026-12-01) — engine: give every directory scan on a shared fd its own offset (`dir-scan-dup`)

## P1–P6 Tracks & R11 Docs (`v0.11-full`)

- [x] `c2a67174` (2026-12-01) — P5 cluster operations guide pass 2, 14 live runbooks, and 30/30 alert rules (`p5-guide2`)
  - major: The format-change window takes its backup before stopping writes and then carries the data over from that backup, so every write acknowledged in between is lost
  - major: The dead-disk procedure destroys the store and runs rm -rf whether or not the drain finished, and its test passes with undrained chunks
  - major: Lost --state-dir recovery cannot be followed on the same host: NEW is refused as 'already exists', and the obvious way out throws away the surviving data disks
  - minor: The Salvage chapter omits 'volume salvage --from-backup', the in-place recovery the same release ships
- [x] `aa071267` (2026-12-01) — P6 soak scheduled operations, live alert watch, and soakops-selftest (`p6-soakops`)
- [x] `3e9a2a00` (2026-12-01) — P3 Jepsen cluster backup nemesis, second-cluster restore oracle, and selftest (`p3-jc`)
  - minor: No gate ever runs a backup together with a fault: the kill-during-backup branch and the abort checks are dead code in every target
- [x] `8e8bc204` (2026-12-01) — P2 rolling upgrade Jepsen nemesis, bumpearly mutant, and roll selftest (`p2-roll`)
- [x] `ddc1d60a` (2026-12-01) — P3 volume salvage --from-backup EC object recovery (`p3-salvage`)
- [x] `12b6148b` (2026-12-01) — P2 window upgrade refusal, backup-export migration tests, and selftest (`p2-window`)
  - minor: The maintenance-window runbook says `import --server` cannot take a named cluster volume and makes the operator copy all data through a local staging database; 12b6148b removed that limit
- [x] `ebb50973` (2026-12-01) — Document P1-P3 as built across design, release, compatibility, cluster-preview, CHANGELOG, and AGENTS.md (`p-docs`)
  - major: Release gate: a jepsen violation is rerun with another seed by --resume and then counts as passed
- [x] `1d7ebdfb` (2026-12-01) — Add EC settled-object re-encode during restore, chunkpeer hook, and rencnosum mutant (`p3-renc`)
  - major: A verified backup of a volume under EC -> replicas conversion cannot be restored, and the failed attempt leaves the new cluster stuck in restore_active
- [x] `6ac422d1` (2026-12-01) — Add cluster node prepare duty, CLI, R4/R9 hold exclusions, and prepare mutants (`p1-prepare`)
  - major: `node prepare` never checks the Raft voter quorum: it reports READY for a voter whose stop takes the metadata group below a majority and halts the whole cluster
  - minor: READY is not withdrawn when a volume of the prepared node loses another replica after the prepare was accepted
- [x] `da5d75e2` (2026-12-01) — Add end-to-end cluster alert fault harness, promote p4-clock rules, and wire alert-selftest (`p4-e2e`)
- [x] `3a7e4cf7` (2026-12-01) — Add cluster volume restore orchestrator, restore_install_vol, CLI restore-data, and restore mutants (`p3-rvol`)
  - major: A backup that is complete and verified can never be restored if a volume was added while it ran, or if it was taken with --volumes
- [x] `24c61d4c` (2026-12-01) — Add Raft-leader backup orchestrator, VOLCMD_BACKUP, EC pin/decode wiring, CLI, metrics, and donebeforeall mutant (`p3-orch`)
  - blocker: A superseded backup worker overwrites v<N>.man of a finished backup, leaving it corrupt and unreadable
  - major: After a Raft failover a worker replays a cached 'copied' result for a volume whose files were swept, and the backup is declared complete with files missing
  - major: v<N>.man has no fence: a paused or partitioned old worker can overwrite it after the backup completed, which corrupts the finished backup
  - major: A backup during which a volume is added (or any --volumes backup) reports complete and verifies, but restore-data always refuses it
  - major: A volume stays COPYING forever on a worker that is heard but stuck or gone; there is no deadline and no way to cancel
  - major: `tsdb cluster backup` exits 1 'timed out' after 65 minutes while a healthy backup is still copying
  - minor: A cut left by a crash is cleaned only if the node opens the same volume again on the same disk, otherwise it holds the volume's space for good
- [x] `9e3268d9` (2026-12-01) — Add 72-hour cluster soak harness, soak.sh preflight/wrapper, and soak-selftest mutants (`p6-soak`)
  - major: The 72-hour soak and its restore comparison read only 32 constantly rewritten rows per volume, so it passes while tsdbd acknowledges and drops nearly all ingested data
- [x] `4182c820` (2026-12-01) — Add offline tsdb cluster backup export tool, dump.c writer/cluster-name support, and bkexppastp mutant (`p2-bkexp`)
  - major: backup export refuses a valid backup whose WAL tail segment is larger than 64 MiB
- [x] `8e6fa3d0` (2026-12-01) — Add cluster upgrade CLI, level-gate fail-stop, mixed-builds metric, and finishnocheck mutant (`p1-cli`)
- [x] `cc6e0179` (2026-12-01) — Add compile-time upgrade bump builds, release guards, and upgrade-builds-test harness (`p2-bump`)
- [x] `87a7bdb8` (2026-12-01) — engine,server: add content-keyed backup target store, copy worker, and offline verify (`p3-copy`)
  - major: bks_delete treats an unopenable backup directory as if it did not exist and sweeps that backup's files
  - minor: Temporary names on the shared target are only pid plus a per-process counter, so nodes with equal pids collide and the volume copy fails
- [x] `c72b3bd2` (2026-12-01) — docs,tests: fill cluster-operations.md chapters 1-6, alerts, and 5 live runbooks (`p5-guide1`)
- [x] `9ac4be91` (2026-12-01) — cluster: add BACKUP_*, VOLUME_RESTORE, restored_from, and v14 golden snapshot (`p3-meta`)
- [x] `9936e94f` (2026-12-01) — tools: add single-commit release gate runner and release ops checker (`p6-runner`)
  - major: A jepsen VIOLATION (exit 1) turns green on --resume: only the latest attempt counts, and it runs with another seed
  - major: --no-archive runs whatever old binaries are in build/ and records them as passes of COMMIT
  - major: A few-second smoke run satisfies the 300 s release matrix entry, because the run id has no duration
  - minor: The release alert gates pass without evaluating the rules when promtool or the image is missing
  - minor: build-release/ is not in .gitignore: after a gate run, make test fails in the main tree and --no-archive can no longer be resumed or queried
- [x] `e2f5f749` (2026-12-01) — cluster: version per-server state files and refuse mismatches before any write (`p1-files`)
  - minor: check-compat does not track the two state-file versions that e2f5f749 introduced (NODE_FILE_VERSION, DISKS_FILE_VERSION)
- [x] `bfef11a3` (2026-12-01) — tests: add jepsen --release-set checked table, --ec 8+2/8+4 defaults, and test_cluster ec8 (`p6-geom`)
- [x] `332e1d4e` (2026-12-01) — cluster: add clock sync/offset metrics (HBS_CLOCK) and volume target geometry gauges (`p4-clock`)
- [x] `a25052d6` (2026-12-01) — cluster: add compat triple in HELLO, HBS_BUILD heartbeat, --compat, and check-compat.sh (`p1-triple`)
  - major: After an in-place maintenance window (e.g. a peer-protocol-only change) the cluster keeps its old recorded triple forever: `upgrade finish` refuses, every later rolling upgrade is refused, and `upgrade check` says the OLD build is fine
- [x] `e670f889` (2026-12-01) — engine: add hard-linked backup cut and EC GC backup-pin hook (`p3-cut`)
  - blocker: Every writer open recursively deletes sibling directories named <database>.bk-* that tsdb did not create
- [x] `7c0a96b1` (2026-12-01) — docs: add README redundancy modes section and audit AGENTS.md invariants and benchmarks (`r11-docs`)
- [x] `513a55ce` (2026-12-01) — cli: add tsdb import --server network import sink and tests (`p2-netimp`)
  - major: Rerunning an interrupted `tsdb import --server` with the --skip-existing it suggests silently loses rows and exits 0
- [x] `c1f6cf26` (2026-12-01) — cluster: add cluster version, recorded compat triple, NODE_PREPARE, and v13 golden snapshot (`p1-meta`)
- [x] `8cae91d6` (2026-12-01) — docs,tests: add cluster-operations.md skeleton, runbook harness, and install runbook (`p5-rbh`)
- [x] `80e65643` (2026-12-01) — alerts: add Prometheus cluster alert rules, PromQL unit tests, and check-alerts.sh (`p4-rules`)
  - major: TsdbChunkStoresFull7d compares with 90% of disk size, but stores stop taking settles at 95% x (1 - largest domain share): the alert stays silent while settles stall
  - minor: TsdbMemberDown (state==1 for 5m) can never fire for a fail-stopped server: it goes OUT after 60 s by default, and no rule covers OUT
  - minor: TsdbSettleBacklogOverdue measures the age of the partition, not the wait: any backfill or late rows into an old day fire it
- [x] `429f9479` (2026-12-01) — docs: add R11 cluster benchmark results and plain-language sizing guide (`r11-sizing`)
  - minor: README and sizing guide say 'tsdb cluster init' picks ec=4+2 automatically at 7 or more servers; it never does
- [x] `98226476` (2026-12-01) — dist: add cluster systemd unit, properties template, chrony drop-in, and unit checks (`p5-units`)
  - major: DevicePolicy=closed blocks the documented raw block-device chunk stores: tsdbd cannot start under the shipped unit
