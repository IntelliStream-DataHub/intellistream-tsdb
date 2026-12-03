# Pending Claude Code Reviews (2026-12-01 – 2026-12-02)

Commits made in the last two days (`main..phys-fixes`, 52 non-merge commits) while Claude Code review was skipped or unavailable due to weekly quota exhaustion.

Run post-commit review once quota resets (or with `--use-api-key`):

```sh
# Per commit:
claude-review.sh --commit <sha>

# Or for the whole branch against main:
claude-review.sh --base main
```

## Physical Cluster Fixes & 1B+ rows/s Ingest (`phys-fixes`)

- [ ] `528b937c` (2026-12-03) — Fix CI, 0.11.0 docs, security audit findings, and implement P6 clockjump
- [ ] `b5d16255` (2026-12-02) — Add zpool-style cluster/disk CLI, EC cluster tutorial, and ecslow TSan fix
- [ ] `89f9fc46` (2026-12-02) — Fix remaining CI failures in health probes, applyholdsmu, removesnap, and upgrade
- [ ] `990e75d7` (2026-12-02) — Chunk large memtable series and close open margin and cut_move follow-ups
- [ ] `a84e3ddc` (2026-12-02) — Fix CI regressions across libtsdb.so, repld pruning, PIPE_CAP, snapshot, and docs
- [ ] `9ddd709d` (2026-12-02) — Add raw group commit, parallel direct encode, and parallel degraded decode
- [ ] `af296460` (2026-12-02) — Zero-copy pooled raw I/O paths and parallel raw object open
- [ ] `b969d2ed` (2026-12-02) — Parallelize raw EC commits/reopens and coalesce multi-cell/degraded reads
- [ ] `489c7c5d` (2026-12-02) — Optimize raw chunkstore reads, opens, deletes, and S_ISBLK flock reopen
- [ ] `32af3fc8` (2026-12-02) — Add raw block device and HM-SMR/ZNS zoned drive support for EC chunk stores
- [ ] `08fd5e82` (2026-12-02) — Optimize peerlink RDMA throughput and add client-to-server RDMA verbs transport
- [ ] `f31ac2a5` (2026-12-02) — Fix RDMA/cluster regressions and scale replicated bulk ingest past 1B rows/s

## `v0.11-full` Integration & Native Prometheus Fixes

- [ ] `1fa158ee` (2026-12-01) — Support native Prometheus binary without Podman in alert e2e and soak watch
- [ ] `6a82b4e9` (2026-12-01) — Integration: check make targets via make -qp instead of make -n in release-gates.sh
- [ ] `63f2e5cc` (2026-12-01) — Integration: add upgrade-test umbrella target and handle present soak.sh/suite-gates in test_release_gates.sh
- [ ] `a3b41252` (2026-12-01) — Integration: restore restored_from print placement in cluster-cli.c print_status_summary_text
- [ ] `57768c58` (2026-12-01) — Integration: preserve HELLO v12 compat tail in test_cluster RELAY_CLAIM
- [ ] `de719e9e` (2026-12-01) — Integration: sync site/docs/install.html with shifted dist/README.dist Install lines
- [ ] `9cd37850` (2026-12-01) — Integration: regenerate golden meta-snap-v14.bin for compat triple 10/14/12
- [ ] `1aa152be` (2026-12-01) — Integration: refresh compat.txt ledger baseline to META_SNAP_VERSION 14 and ENTRY_MAGIC TMEB
- [ ] `3c65a846` (2026-12-01) — Integration: link bkcopy.o into tsdbd-l2

## Standalone Bugfixes & Engine Tests

- [ ] `f0e325cf` (2026-12-01) — Fix false fail-stop on straddling granules appearing during replicated delete commit (`delete-reopen-race`)
- [ ] `61027c57` (2026-12-01) — Strengthen memtable arena tests, add 5 arena mutants, and record §2 buf_lock measurements (`memtable-arena-tests`)
- [ ] `060d580e` (2026-12-01) — engine: give every directory scan on a shared fd its own offset (`dir-scan-dup`)

## P1–P6 Tracks & R11 Docs (`v0.11-full`)

- [ ] `c2a67174` (2026-12-01) — P5 cluster operations guide pass 2, 14 live runbooks, and 30/30 alert rules (`p5-guide2`)
- [ ] `aa071267` (2026-12-01) — P6 soak scheduled operations, live alert watch, and soakops-selftest (`p6-soakops`)
- [ ] `3e9a2a00` (2026-12-01) — P3 Jepsen cluster backup nemesis, second-cluster restore oracle, and selftest (`p3-jc`)
- [ ] `8e8bc204` (2026-12-01) — P2 rolling upgrade Jepsen nemesis, bumpearly mutant, and roll selftest (`p2-roll`)
- [ ] `ddc1d60a` (2026-12-01) — P3 volume salvage --from-backup EC object recovery (`p3-salvage`)
- [ ] `12b6148b` (2026-12-01) — P2 window upgrade refusal, backup-export migration tests, and selftest (`p2-window`)
- [ ] `ebb50973` (2026-12-01) — Document P1-P3 as built across design, release, compatibility, cluster-preview, CHANGELOG, and AGENTS.md (`p-docs`)
- [ ] `1d7ebdfb` (2026-12-01) — Add EC settled-object re-encode during restore, chunkpeer hook, and rencnosum mutant (`p3-renc`)
- [ ] `6ac422d1` (2026-12-01) — Add cluster node prepare duty, CLI, R4/R9 hold exclusions, and prepare mutants (`p1-prepare`)
- [ ] `da5d75e2` (2026-12-01) — Add end-to-end cluster alert fault harness, promote p4-clock rules, and wire alert-selftest (`p4-e2e`)
- [ ] `3a7e4cf7` (2026-12-01) — Add cluster volume restore orchestrator, restore_install_vol, CLI restore-data, and restore mutants (`p3-rvol`)
- [ ] `24c61d4c` (2026-12-01) — Add Raft-leader backup orchestrator, VOLCMD_BACKUP, EC pin/decode wiring, CLI, metrics, and donebeforeall mutant (`p3-orch`)
- [ ] `9e3268d9` (2026-12-01) — Add 72-hour cluster soak harness, soak.sh preflight/wrapper, and soak-selftest mutants (`p6-soak`)
- [ ] `4182c820` (2026-12-01) — Add offline tsdb cluster backup export tool, dump.c writer/cluster-name support, and bkexppastp mutant (`p2-bkexp`)
- [ ] `8e6fa3d0` (2026-12-01) — Add cluster upgrade CLI, level-gate fail-stop, mixed-builds metric, and finishnocheck mutant (`p1-cli`)
- [ ] `cc6e0179` (2026-12-01) — Add compile-time upgrade bump builds, release guards, and upgrade-builds-test harness (`p2-bump`)
- [ ] `87a7bdb8` (2026-12-01) — engine,server: add content-keyed backup target store, copy worker, and offline verify (`p3-copy`)
- [ ] `c72b3bd2` (2026-12-01) — docs,tests: fill cluster-operations.md chapters 1-6, alerts, and 5 live runbooks (`p5-guide1`)
- [ ] `9ac4be91` (2026-12-01) — cluster: add BACKUP_*, VOLUME_RESTORE, restored_from, and v14 golden snapshot (`p3-meta`)
- [ ] `9936e94f` (2026-12-01) — tools: add single-commit release gate runner and release ops checker (`p6-runner`)
- [ ] `e2f5f749` (2026-12-01) — cluster: version per-server state files and refuse mismatches before any write (`p1-files`)
- [ ] `bfef11a3` (2026-12-01) — tests: add jepsen --release-set checked table, --ec 8+2/8+4 defaults, and test_cluster ec8 (`p6-geom`)
- [ ] `332e1d4e` (2026-12-01) — cluster: add clock sync/offset metrics (HBS_CLOCK) and volume target geometry gauges (`p4-clock`)
- [ ] `a25052d6` (2026-12-01) — cluster: add compat triple in HELLO, HBS_BUILD heartbeat, --compat, and check-compat.sh (`p1-triple`)
- [ ] `e670f889` (2026-12-01) — engine: add hard-linked backup cut and EC GC backup-pin hook (`p3-cut`)
- [ ] `7c0a96b1` (2026-12-01) — docs: add README redundancy modes section and audit AGENTS.md invariants and benchmarks (`r11-docs`)
- [ ] `513a55ce` (2026-12-01) — cli: add tsdb import --server network import sink and tests (`p2-netimp`)
- [ ] `c1f6cf26` (2026-12-01) — cluster: add cluster version, recorded compat triple, NODE_PREPARE, and v13 golden snapshot (`p1-meta`)
- [ ] `8cae91d6` (2026-12-01) — docs,tests: add cluster-operations.md skeleton, runbook harness, and install runbook (`p5-rbh`)
- [ ] `80e65643` (2026-12-01) — alerts: add Prometheus cluster alert rules, PromQL unit tests, and check-alerts.sh (`p4-rules`)
- [ ] `429f9479` (2026-12-01) — docs: add R11 cluster benchmark results and plain-language sizing guide (`r11-sizing`)
- [ ] `98226476` (2026-12-01) — dist: add cluster systemd unit, properties template, chrony drop-in, and unit checks (`p5-units`)
