# AGENTS.md

Notes for coding agents working on tsdb: an embedded time series database in
C (MergeTree-style storage), the `tsdbd` server and its client.

## Commands

```sh
make                      # library, CLI, server, client, benchmarks (into build/)
make test                 # all unit, integration and server tests
make test IO=epoll        # server tests on epoll only (where io_uring is disabled)
make asan                 # the tests under AddressSanitizer + UBSan
make tsan                 # the tests under ThreadSanitizer, in build-tsan/ (about 80 minutes on 4 CPUs; CI runs the groups of
                          # make test as separate jobs: make tsan TEST_TARGET=test-meta, see TEST_GROUPS in the Makefile)
make tsan-par             # make tsan with the groups of TEST_GROUPS and the rest of make test side by side (tools/tsan-par.sh:
                          # one build, then one make per group, logs in $TSAN_PAR_LOGS; at most TSAN_PAR_JOBS (6) makes at once; not yet run whole, its memory peak
                          # unmeasured: the weekly gate stays `make tsan` with its groups as jobs until a full run is recorded)
                          # Planted bugs (every `--mutant` loop of the Makefile, tests/*_mutants.sh) run in parallel through
                          # tools/mutants.sh, each in a scratch dir of its own: MUTANT_JOBS (default half the CPUs, shared by all
                          # helpers of the user through a pool in $XDG_RUNTIME_DIR; 1 = one after the other, and a set MUTANT_JOBS
                          # is no pool), MUTANT_URING_JOBS (default 2: the rings of tsdbd count against the 8 MB memlock),
                          # MUTANT_TIMEOUT (a hang is a survivor), MUTANT_SLOT_DIR + MUTANT_SLOTS (one pool for several helpers);
                          # it names every survivor and keeps its log; a new loop: `$(MUT) --name X --list "a b" -- ./$(B)/X --mutant @M@ @D@`
make jepsen               # fault injection: kill -9, simulated power loss, pauses, EIO; workloads kv and classes;
                          # misdirected I/O (verify_checksums on and off) and damage at rest (rot) on kv;
                          # kv also with login on (jepsen --auth) under kill and power, on each backend;
                          # JEPSEN_SECONDS=300 makes every run that long (the weekly CI run)
                          # (JEPSEN_WORKLOADS=classes: series switching partition classes under every nemesis)
                          # (JEPSEN_TIER, "3 6" by default: a directory tier of 2+1 and of 4+2 stores, `jepsen --tier N`, built via
                          # `tsdb DIR/db tier add` with stores in DIR/tier/s0..s(N-1) and timings via TSDB_TEST_TIER (grace_s/keep_s/eager;
                          # JEPSEN_TIER_LEGACY=1 keeps the legacy dirs= path without TIERS): kill, power, eio and settle-steps
                          # (TSDB_SETTLE_CRASH_AT: a power cut at each named step of a settle) on kv and classes, both backends,
                          # JEPSEN_TIER_SEEDS 1 2; plus JEPSEN_TIER_REENCODE (`jepsen --tier 6 --reencode`: eager re-encode
                          # policy via TSDB_TEST_TIER `reencode_objects`/`reencode_tomb_pct`/`reencode_max_bytes` plus a
                          # ~257 KiB partition-0 anchor part > 2x `reencode_max_bytes=131072` so partition 0 exercises
                          # partial-partition `tombs_below` re-encodes and checks `re_partial > 0` on `kill`/`power`,
                          # under `kill`, `power`, `settle-steps` with `reencode-*` crash points, and `eio`, gated on `TSDB_EC`); plus JEPSEN_TIER_R15
                          # (`store-eio`, `store-stuck`, `store-lost`, `salvage`, `fill`, `single-copy`) under outagefs (`rate MB/s`
                          # and `fill PCT` controls added to tests/jepsen/outagefs.c); a run in which nothing settled (or
                          # re-encoded, with `--reencode`) fails; JEPSEN_TIER= turns them off; tests/jepsen/mutant-settle.sh
                          # plants ecrankdown, swapearly and droptomb (`TSDB_SETTLE_MUTANT=droptomb` under `--tier 6 --reencode`),
                          # and tests/jepsen/mutant-tier.sh plants downnoread, fullnoflag, lostnoreplace and salvagelatest via
                          # TSDB_TIER_MUTANT: jepsen-selftest runs both and every mutant must be caught)
                          # (kv also writes nulls and checks every QUERY_LATEST answer, and the final ones; tests/jepsen/mutant-latest.sh
                          # plants stale latest-table entries in tsdbd, which the check must fail: jepsen-selftest runs it)
                          # jepsen exits 0 valid, 1 VIOLATION (a wrong answer of tsdb: never repeated), 2 harness failure, 3 INCONCLUSIVE
                          # (a liveness or coverage check of the run itself failed: the nemesis too slow for its floor, a server dead
                          # too long, a gap, a step that idled, the kv or classes workload that wrote or switched too little, the healthy outage volume
                          # slowed; says nothing about tsdb). The final state and the whole history are judged first, whatever the liveness
                          # checks found: a lost, resurrected or wrong row is exit 1 on its own attempt, never an INCONCLUSIVE rerun
                          # (tests/jepsen/mutant-loss.sh plants a loss in tsdbd beside a lazy nemesis; jepsen-selftest runs it).
                          # A tsdbd that ends by itself (a crash, an exit of its own) or stops answering is a VIOLATION on that attempt under
                          # every nemesis and under none: every request has a deadline (60 s; JEPSEN_REQ_DEADLINE_S), no answer is
                          # "server stopped answering", joins and stops are bounded and the harness stops its servers by pid at every end.
                          # How soon writes resume after an outage heal is liveness (INCONCLUSIVE). A tsdbd that does not start is a harness
                          # error (exit 2) unless its log says the data is damaged (a violation). tests/jepsen/mutant-crash.sh plants a crash
                          # (JV_CRASH) and a hang (JV_HANG) in a copy of tsdbd and requires exit 1 at the first attempt under each nemesis.
                          # tests/jepsen/rerun.sh runs every gate's jepsen: an INCONCLUSIVE run is rerun with the next seed, twice at
                          # most, printed each time; three in a row fail the gate with all three messages; the summary line at the
                          # end of make jepsen counts the reruns. jepsen-selftest requires each planted nemesis to end in that failure
                          # with its check named (tests/jepsen/expect.sh), the honest ones to end valid
make jepsen-cluster       # 5 tsdbd (a proxy of the harness in front of every peer port) under kill, partition, pause, midcommit
                          # (crash points: server/crashpt.h, TSDB_CRASH_AT=name[:n][@file|@!file] -> _exit(99): `@` once the file exists,
                          # `@!` the crash takes the file away, one crash however many servers are armed) and power (crashfs), workloads meta
                          # and kv-local (a cluster volume of 1 replica per node), and users (every tsdbd requires a login, an admin thread
                          # changes users, passwords and grants, every node is probed with logins and reads: an acknowledged change must hold
                          # on every member; tests/jepsen/cluster_users.h, what it does not cover: docs/tasks/users-stale-answers.md; --auth runs the other
                          # workloads with a login too), and kv-via (kv's volume of 3 replicas with every client on a random member, so
                          # the operations are forwarded; check 6 read-your-writes on the connection of an acknowledged write, and the
                          # nemesis fwdstall: a non-leader holds its forwards for 1.8 s, check 7 "old frame": no write held that long may
                          # be acknowledged; JEPSEN_VIA_NEMESES, default fwdstall, runs it as an extra loop; the selftest plants fwdoldframe and
                          # TSDB_REPLICA_READS=1 with no mutant; kv-via costs one more run of JEPSEN_SECONDS per nemesis and backend
                          # on top of kv, which already roams and forwards: JEPSEN_CLUSTER_WORKLOADS leaves it out);
                          # JEPSEN_SECONDS, JEPSEN_NEMESES, JEPSEN_SEED,
                          # JEPSEN_NODES, both IO backends; tests/jepsen/jepsen_cluster.c; make jepsen-cluster-selftest plants what it must catch (not part of jepsen-cluster)
                          # (kv/classes: the nemeses aim at kvr's leader too, the clients roam and follow MOVED to it; JEPSEN_TERMINAL=name
                          # picks the run's terminal crash point, failover points included; JEPSEN_SETUP_MOVE=1 transfers kvr right after its first series: the kv setup follows a moved leader,
                          # and a setup that cannot create its series is exit 2; JEPSEN_TRACE=1 stamps the nemesis's
                          # actions and kvr's leader changes in ms and details the first stale reads)
                          # R4's nemeses (header of jepsen_cluster.c; all five are built: one whose `built` flag is 0 is refused with a line,
                          # exit 2, `jepsen_cluster --built-nemeses` lists what runs, JEPSEN_R4_TRY=1 runs it anyway): kill2 (two servers at
                          # once; the first round and half the others take two of kvr's replicas), slow (outagefs `slow MS` on one
                          # node's data root, `--outagefs build/liboutagefs.so`: fd calls only, not mmap faults), longdown (a replica
                          # down past repl_retain_s, `--retain-s S`, 3 s: it must take a snapshot, seen as another inode of its v<N>;
                          # a run in which fewer than half the rounds did fails; the selftest plants `snapdroppart`, a snapshot that leaves a part out), rebuild (v<N> removed, the server must refuse it, `replica reset`), churn
                          # (`volume transfer` and `volume move --log`); the end checks compare the members of the final record, want no
                          # learner and no v<N>.snap, v<N>.old, v<N>.removed-* or snap_* on any node. make jepsen-cluster runs them
                          # after the others on kv and classes (JEPSEN_R4_WORKLOADS, JEPSEN_R4_NEMESES, `none` leaves them out): IO x 2 x
                          # the built ones more runs of JEPSEN_SECONDS: 20 runs, about 100 min at 300 s)
                          # R12's young-part rot nemesis (`rotyoung`: flips a byte in the last granule of a young `.part` on one
                          # follower, sets `TSDB_SCRUB_TEST=interval_ms=400` and `TSDB_CLUSTER_TEST=heal_cooldown_ms=2000`, and
                          # checks `/metrics` `tsdb_young_scrub_damaged_total`, `tsdb_cluster_auto_resets_total{why="damaged"}`,
                          # replica rebuild via `rid` change, and replica equality via `replicas_equal`/`rep_check`) runs in
                          # `make jepsen-cluster` on `JEPSEN_R12_WORKLOADS` (`meta,kv`) with `JEPSEN_R12_NEMESES` (default `rotyoung`; `none` leaves it out).
                          # `jepsen-cluster-ec` (`JEPSEN_EC=4+2`, `JEPSEN_EC_NODES=7`; `JEPSEN_EC=` skips): runs `--ec K+M`
                          # (`tests/jepsen/cluster_ec.h`, `nodes >= 2` use `--io epoll` per D15), two chunk stores per node,
                          # nemeses `kill partition partial pause diskloss rot midcommit power rotparity rotcold rotthenm`
                          # (when `TSDB_EC` is built; `rotparity` flips a parity chunk's last cell, `rotcold` flips a cold `kvr.fill`
                          # data chunk and ends with a D9 GC-vs-repair check using `TSDB_REPAIR_TEST=pause_before_put` and
                          # `TSDB_ECGC_TEST=orphan_grace_ms=1000,poll_ms=200,lifetime_s=1`, `rotthenm` rots up to `m-1` members,
                          # confirms every rotted chunk is replaced on disk, then kills `m` stripe members and reads every settled
                          # series; R12 EC runs configure `scrub_days=1`, `scrub_mb_s=20`, `scrub_out_count=100000` plus
                          # `TSDB_CHUNKSCRUB_TEST=interval_ms=400` and verify `/metrics` damage and repair totals),
                          # live per-replica verification across all ISR members via `VOLUME_TRANSFER`, `kvr.fill` batch
                          # check, and settled `.ec` part count; selftest checks `ec-diverged`, `ec-member-differs`,
                          # `ec-notransfer`, `ec-nosettle`, and server mutants `ycold`, `ecabovey`, `cutnogate`,
                          # `scrubskipcell` (`TSDB_CHUNKSCRUB_MUTANT`), `repairnolive` (`TSDB_REPAIR_MUTANT`), and
                          # `youngskipgranule` (`TSDB_SCRUB_MUTANT`);
                          # `jepsen_cluster --ec 16+4 --nodes 22` tests 22-node geometry (2 io_uring + 20 epoll).
                          # `jepsen-cluster-r9` (`tests/jepsen/cluster_r9.h`, run by `make jepsen-cluster`; `JEPSEN_R9=none` skips;
                          # `JEPSEN_R9_R3_NEMESES`, `JEPSEN_R9_EC_NEMESES`, `JEPSEN_R9_GEOMS`, `JEPSEN_R9_LARGE_NEMESES`):
                          # `--geometry 4+2|8+2|8+4|16+4|r3` sets nodes 7/11/13/21/5, scaled D24 init timers (`rebuild_after_s=15`,
                          # `failstop_out_s=3`, `opening_hold_s=20`, `out_guard_hold_s=30`, `voter_replace_s=10`), and at most 2
                          # `io_uring` nodes; nemeses `out` (kill for good + `node add` + fill to WHOLE + `fillnocheck` probe),
                          # `back` (kill past `rebuild_after` + return mid-fill), `two` (mass-OUT guard), `mfail` (`m` stripe holders
                          # down, full-width `kvr.ecwide` reads whole), `m1` (`m+1` down -> `UNAVAILABLE` only + end-of-run `node destroyed`
                          # `tier=lost` check), `slowloss` (`outagefs` slow follower + leader dir removal), `hold` (`node hold` under
                          # ingest: degraded EC settles verified via `.ec` `positions` bitmask, 0 snapshots), `stripeset` (`volume move --pos`
                          # during settles), `full` (`fill_pct_file=1` -> `TSDB_WHY_FULL` backpressure + resume); checker fails on
                          # any non-rot `DIVERGED` or `LOCAL_FAULT` and requires every stripe pos `WHOLE` or `FILLING` with progress;
                          # selftest plants `noguard` (`TSDB_PLACE_MUTANT`), `wholeearly` (`TSDB_SFILL_MUTANT`), `fillnocheck`
                          # (`TSDB_SFILL_MUTANT`), and `partialdelnow` (`TSDB_PLACE_MUTANT`) (~45 runs across r3/4+2/8+2/8+4/16+4).
                          # `jepsen-cluster-r13` (`tests/jepsen/cluster_r13.h`, §15.9, D21; run by `make jepsen-cluster`; `JEPSEN_R13=none`
                          # skips; `JEPSEN_R13_DISKS`, default `nvme,nvme,hdd,hdd`; `JEPSEN_R13_NEMESES`): runs `--disks` (`tsdb disk init`,
                          # `--allow-shared-device`, fast disks under the scratch root, `:hdd` disks under `--hdd-dir` wrapped by
                          # `outagefs` `--hdd-slow-ms 4` + `--hdd-rate-mb 150`, `io_uring` on at most 2 nodes) with nemeses
                          # `hddeio` (EIO on one HDD -> DOWN -> OUT -> sibling-HDD rebuild with 0 chunks on NVMe -> replace/adopt UP),
                          # `nvmestuck` (NVMe hang -> leader failover within `disk_stall_s` + process stays alive -> heal/reopen),
                          # `diskloss` (one HDD and one NVMe lost -> sibling/peer rebuild -> replace/adopt UP),
                          # `diskback` (HDD and NVMe hung and healed within `--rebuild-after-s`, `--diskback-hold-s` -> clean attach, 0 rebuild;
                          # `jepsen-cluster-r13-diskback-long` runs the 35-min run with `--rebuild-after-s 2400 --diskback-hold-s 1500`),
                          # and `nvmefill` (one NVMe fills via `TSDB_DISK_USAGE_FILE` -> `kvr` refused with `TSDB_WHY_FULL` while sibling
                          # volume on the other NVMe of the same node keeps accepting writes); `jepsen-cluster-selftest` plants
                          # `TSDB_DISKS_MUTANT=stallexit` (under `nvmestuck`) and `TSDB_DISKS_MUTANT=fullall` (under `nvmefill`).
                          # `jepsen-cluster-r10` (`tests/jepsen/cluster_r10.h`, §6.4, §11, D26-D29; run by `make jepsen-cluster`;
                          # `JEPSEN_R10=none` or `NO_EC=1` skips; `JEPSEN_R10_CONVERTS`, default `replicas=3:4+2 4+2:4+3 4+2:replicas=3`;
                          # `JEPSEN_R10_NEMESES`, default `kill partition`): runs `--convert A:B` (started `--convert-at` 30 s into
                          # the run, `--io epoll` on nodes >= 2 per D15), checking normal invariants plus conversion completion,
                          # phase ordering, final `.ec` geometry (or 0 `.ec` parts for `replicas=3`), and no lost/resurrected writes;
                          # `jepsen-cluster-selftest` plants `TSDB_CLUSTER_MUTANT=dropearly` under `--convert 4+2:replicas=3`
make fuzz-frames FUZZ_SECONDS=600   # mutate tsdbd request frames under ASan+UBSan (build-fuzz-frames/); a crash-* input,
                          # once fixed, goes to tests/fuzz/frames/, which make test replays
make fuzz FUZZ_SECONDS=600 [FUZZ="codecx import"]   # the on-disk harnesses (tests/fuzz/fuzz_<name>.c: codec, codecx = codec
                          # with an output buffer of exactly n values, part, manifest, wal, dict, volumes, tz, import = the
                          # export stream, users = USERS, classes = CLASSES, marker = WAL marker payloads, chunk = a chunk file, ec = the decode path of objects and the codec, ecpart = a settled part's .ec file and its object record, metasnap = a metadata snapshot, quant = quantizers and BLK_QUANT_STEP) under ASan+UBSan in build-fuzz/; make test
                          # replays tests/fuzz/corpus/<name>/ (codecx uses codec's). A crash-* input, once fixed, goes there.
                          # At a CPU level: make fuzz FUZZ_ARCH=-march=x86-64-v4 (or -v3; its own dir build-fuzz-v4, and a changed level in a FUZZ_B you name
                          # empties it; make fuzz-v4-check replays part and codecx at v4 under ASan with use-after-return on; the
                          # decoders compile differently at each; the harnesses' 64-byte locals are _Alignas(64) because
                          # ASan's fake stack aligns to 32). make asan ASAN_ARCH=-march=x86-64-v4 likewise (engine code copies the
                          # footer the same way, so that run turns detect_stack_use_after_return off).
make PORTABLE=1           # without -march=native
make NO_URING=1           # tsdbd on epoll only, without liburing (after make clean)
make NO_EC=1              # an x86-64 engine without the erasure codec (what the embedded bindings and other machines build; after
                          # make clean, or with its own B=build-noec): every R7 stub and test must build and pass both ways; the tier
                          # tests print that they are skipped, and a configured tier is refused. Only NO_EC=1 turns it off
make dist                 # portable tarball (x86-64-v2 + v3/v4 codecs) in build-dist/; checks glibc and ISA
make dist-test            # the tarball's own test suite, at every CPU level (TSDB_CPU=v2|v3|v4)
make dist-check-almalinux10   # that suite in an AlmaLinux 10 container (Podman)
make dist-check-sandybridge   # TSDB_CPU=v2, and under qemu-x86_64 -cpu Westmere/SandyBridge if installed
make meta-soak            # the metadata simulator (tests/test_meta.c) over META_SOAK_SEEDS=5000 seeds of 30 virtual s
                          # on META_SOAK_JOBS (nproc) processes (tests/meta_soak.sh, which counts that every seed ran)
make place-soak           # the placement/timer/balancer simulator (tests/sim_place.c over real server/place.c, pout.c,
                          # balance.c) over PLACE_SEEDS=10000 seeds plus mutants (`tests/sim_place.sh mttdl` prints the MTTDL table)
make place-mutants        # planted bugs in server/place.c, pout.c and balance.c via tests/sim_place.sh (standard + --classes)
make quant-mutants        # planted bugs in src/quant.c via tests/test_quant
make lossy-mutants        # planted bugs in src/lossy.c, src/series.c, src/memtable.c and tools/dump.c via test_lossy, test_replica and test_export
make check-version        # VERSION, tsdb.h, tsdbd/tsdb --version and the client manifests agree (make test runs it)
make test-clients         # Rust, Python and Java clients (network and embedded) against build/tsdbd, and test-licenses
                          # (needs cargo, python3, mvn); make test-spdx: the licence line of every file (part of make test)
make test-rdma            # real-verbs RDMA tests (test_peerlink --rdma and test_cluster rdma; docs/design-rdma.md §8):
                          # uses an active IB HCA or Soft-RoCE rxe* device (tests/rdma_dev.h, tools/setup-rxe.sh), with
                          # pool_mb 1-2 and TSDB_PLRDMA_TEST=rnr_retry=0; skips cleanly on NO_RDMA=1 or without a device
                          # unless TSDB_RDMA_REQUIRED=1 is set (which fails instead of skipping; TSDB_RDMA_DEV=DEV[:PORT] pins one)
make test-pulsar-faults   # the Pulsar sink under kill -9 of tsdbd and of the sink, tsdbd down for minutes, poison records, exactly once
                          # (podman, mvn, java and the Pulsar image; about 20 min; a weekly-gate step when runnable)
tools/weekly-gate.sh      # the whole weekly gate (every test group under asan/tsan, jepsen, every *-mutants target, soaks, rdma,
                          # fuzz, pulsar) as detached fleet jobs; --list, --dry-run, --summary PREFIX, --list-excluded;
                          # --detach starts it in the background and returns at once with its name (refused, exit 3, while another
                          # full run is alive or, where the jobs run on this machine, when it has too little room); a name that has
                          # results of an earlier run is refused too, detached or not: they would count for the new run; a cluster
                          # lane in which no cell ran is NOT FINISHED, never a pass;
                          # tools/cluster-gate.sh is its cluster part (every lane of make jepsen-cluster, the selftests, upgrade,
                          # an RDMA lane on a host tagged ib); tests/test_gate_lists.sh (make test) requires a new mutants
                          # target, mutant script, selftest, soak or nemesis to be in the gate or its exclusion list with a
                          # reason, and tests/data/gate-manifest.txt (tools/weekly-gate.sh --manifest > that file) pins every
                          # step, cluster cell and lane and the `make jepsen-run` recipe: dropping one is a visible diff;
                          # tests/test_gate_rules.sh (make test) tests the judging: only an INCONCLUSIVE cell (3) is rerun, a
                          # failed cell, a lane that never started or finished and a SKIPPED cell/step (no mvn, no codec) make
                          # --summary red (--allow-skip accepts skips), reruns are counted; --local runs 2 jobs at once
                          # (WG_LOCAL_JOBS, CG_LOCAL_JOBS). tools/release-gates.sh refuses a host with no
                          # ACTIVE InfiniBand/RoCE port (the release set holds rdma-qperr runs)
tools/gate-report.py NAME # one full run in one page: GREEN, RED or still running, and EVERY job or cluster cell that did not pass
                          # with its kind (violation, sanitizer, hang, crash, survivor, skipped ...), its seed and the lines that say
                          # what failed; --wait SECONDS, --running, --explain LOG (the same reading of any one log). It excuses
                          # nothing and has no option to: exit 0 green, 1 red, 10 still running, 2 no such run. The cheap model that
                          # runs the gate (the skill full-test-run) hands this on as it is. tests/test_gate_rules.sh tests it
make hooks                # once per clone: the commit-msg hook (no session links, sign-off last)
make integration-tests    # tsdbd + CLI + C/Rust/Python/Java clients end to end, uring and epoll (~2 min, same tools);
                          # INTEG_ARGS="--only matrix,follower --io epoll"; logs in build/integ/logs/;
                          # make integration-mutants (mutate.py: 23 planted bugs, ~40 min, CI weekly) checks it has teeth;
                          # `mutate.py --check` (in `make test`, milliseconds) that each planted bug still finds its text;
                          # run.py --auth off,on (default both): matrix and cli also as users with grants, cross-tenant reads fail;
                          # make integration-selftest tests the harness itself (seconds)
make crash-tools          # build/log-writes-replay, build/crash-workload, build/libnofsync.so (tests/crash/; build as user
                          # before running sudo make test-crash-block / test-crash-vm so build/ stays user-owned; unit test
                          # test_log_writes_replay runs in make test)
make test-crash-block     # kernel block-layer crash suite (outside make test; requires root, dmsetup, losetup, dm_log_writes,
                          # dm_flakey, mkfs.ext4, mkfs.xfs): dm-log-writes replay (ext4/XFS, uring/epoll, strict + volatile
                          # reorder/tear + libnofsync mutant) and dm-flakey (error_writes + drop_writes); CRASH_BLOCK_ARGS=
make test-crash-vm        # QEMU/KVM VM hard power-cut suite (outside make test; requires /dev/kvm, qemu-system-x86_64 or
                          # /usr/libexec/qemu-kvm, readable /boot/vmlinuz-*): single-VM (ext4/XFS, uring/epoll) + 3-VM Raft
                          # cluster rolling & simultaneous blackout cuts; pass CRASH_VM_ARGS="--host-dm-log-writes" as root
                          # for host dm-log-writes volatile-cache rollback + libnofsync mutant
```

Requirements: C11 (gnu11), pthreads, libzstd, liburing (server only; not with `NO_URING=1`), rdma-core's headers
(`libibverbs-dev` / `rdma-core-devel`, or `RDMA_CFLAGS=-I<dir>`) for tsdbd's verbs transport (detected; without them
`NO_RDMA=1` with one line, and `make dist` refuses unless `NO_RDMA=1` is given: the release carries it). No RDMA library
is linked: libibverbs is loaded with dlopen at run time, so one tsdbd runs with and without rdma-core
(`tools/check-rdma-syms.sh`, in `make test`). macOS never builds it.
Platforms: Linux is the one production platform; every gate, benchmark and durability claim is about Linux. macOS
(arm64, x86-64) is a developer platform only (docs/macos.md): it must build and pass `make test IO=epoll`, but never
at any cost to Linux. macOS code goes behind `#ifdef __APPLE__` or into the portability headers (`src/compat.h`,
`server/epoll_compat.h`, `tests/portable.h`), whose Linux side is the plain call inline, so the Linux objects stay
the same machine code (check with `objdump -d` against main). A new Linux-only call in shared code needs its shim
there; a test that cannot run on macOS prints that it is skipped. Answers must have the same bits there: arm64 has
no x87 `long double` (int_variance takes `src/ext80.h`). Nobody here has a Mac: what needs one goes into
docs/tasks/macos.md.
Tests take a scratch directory as their first argument
(`./build/test_tsdb /tmp/x`); default `/tmp`.

Run the tests that cover what you changed (integration tests of the behaviour, end to end where it shows), and
those test binaries under the sanitizers for anything concurrent or touching memory layout. A change to how data
reaches the disk (writes, fsync, renames, recovery, merges, the WAL) also needs a power-loss or crash-point case for
that path. The full gates (`make asan`, `make tsan`, `make jepsen`, the cluster gate, the mutant suites) run once a
week on main (.claude/skills/tsdb-tracks/SKILL.md), not per change.
`make tsan` builds into `build-tsan/`, the server under test included, and
leaves `build/` alone. `make asan` starts with `make clean`: while anything
else uses `build/` (a running tsdbd, client tests, another agent), run it in a
copy of the tree instead. Stop only the tsdbd processes you started (by pid),
never all of them (and no `pkill -f`: it matches your own shell). In test code,
signal a process only through a helper that refuses pid 0 and -1: `kill(-1, sig)`
reaches every process of the user, the terminal included, and a server that
failed to start is exactly when a test holds such a pid.

Ports: no harness picks one. Several worktrees test at once, and a port computed from the pid or found free and
released again can be taken by another run's tsdbd, whose clients then answer yours (jepsen once reported 192 million
"lost writes" that way). Start tsdbd with `--port 0 --port-file FILE` and read "PORT PID" from FILE, which tsdbd writes
(atomically, once it serves; a third number is the metrics port of `--metrics-port auto`). Check that the pid is the child you started (`tests/harness.h` also checks that the child
holds the port), and fail if the server exited or the file names someone else. A restart gets a new port; clients
reconnect to the one in the new file. Ask after the connect whether the pid holds a socket that LISTENS on the port now
(`th_owns_port`: the listeners from netlink sock_diag, not `/proc/net/tcp`, which grows with every reconnect), never
whether it merely holds the socket: a failing tsdbd shuts its listener down 200 ms before it closes it, and another
run's server can get the port meanwhile (jepsen eio, 2026-11-09: one run's clients wrote into another's database).
`tests/test_ports.c` is the test of this; C harnesses include `tests/harness.h`,
`tests/integration/run.py` has `Server`, and the client test helpers under `client/*/tests` do the same in their language.
Every harness also passes `--exit-with-parent=PID`, PID being its own pid (the server stops cleanly once its parent is
gone, and refuses to start under any other parent): a test killed by a timeout otherwise leaves its tsdbd running
under init, holding an io_uring ring, until a later run cannot get one. C: `th_follow_me` before the fork; bash:
`me=$BASHPID` in the shell that runs `tsdbd ... &` (`$BASHPID` written on that line expands in the child, and `$$`
is wrong in a subshell). Start tsdbd as a direct child of the test (or through wrappers that exec), and keep the
flag out of supervised servers. `tests/test_ports.c` (`orphan`, `launcher_race`) checks it.

Login: tsdbd requires one by default and refuses to start while USERS has no superuser. A harness that tests something
other than login starts it with `--no-auth` (every data op runs unchecked; the user admin ops are refused). A login
test makes USERS first, with the CLI (`tsdb DIR user add NAME --superuser --password-file F`, never a password in argv)
or `tests/auth_harness.h`, and starts tsdbd without the flag; the client helpers take a flag or a root password for it.

Every bug fix comes with a regression test that fails without the fix (check
by building the old code). Query timings go on a quiet machine: no builds or
tests alongside them, and ClickHouse in its own container competes per
cgroup, so `nice` does not keep your work out of its way.

## Layout

- `include/tsdb.h`: public API. `include/tsdb_protocol.h`: wire protocol.
- `src/volumes.c`: the public `tsdb`, which routes each series to a volume.
  Everything else in `src/` is the engine for one directory (`eng`, declared
  in `src/internal.h`).
- `src/part.c`: part files, the writer, atomic commits (intent files). `src/gindex.c`: the packed granule
  index (`gix_encode`, `gix_parse`; the readers `gx_*` and `gx_load` are inline in `internal.h`).
- `src/insert.c`: sorting and writing batches. `src/memtable.c`: WAL and memtable. Nothing that holds `buf_lock` may
  touch a large block of fresh memory (the series array is a lazily touched mapping, `mt_s_grow`, kept on 4 KiB
  pages with `MADV_NOHUGEPAGE` so sparse high-id writes never blow up RSS by 512x, which merely not asking for huge pages
  did not do where the kernel's setting is `always`, the default of RHEL and AlmaLinux), and big buffers freed on
  the flush path go through `tsdb_free_big` / `tsdb_zap_slices_pg` (`src/compat.h`, 2 MiB interior-aligned
  `MADV_DONTNEED` slices so THPs are zapped without splitting PMDs): a `munmap`
  or a memset of tens of MB stalls every append and lookup for ms (`tests/test_flush_tail.c`). `src/ondisk.c`: what an open does to a file before it relies on it (Durability, below). `src/fno.c`: the `FNO` file (the
  durable bound of the WAL's log numbers, and the floors of the block and segment numbers in file names). `src/replfile.c`: a replica directory's REPL file (rid, open generation and its
  nonce (format 2), fence, `led`, epoch history, log start, commit floor; FNO's two-slot scheme; a load with one bad slot is "unsure": the
  open generation skips a belt and the caller takes fence, `led` and log start from the metadata group, never from the
  surviving slot (the `unsure` flag is stored by the next save and cleared only by one with `led` = `fence`: a restart does not make the older
  slot's values trusted). A slot holds 247 epochs (`REPLFILE_MAX_HIST`); a history with more is stored without its newest,
  which their own segments name (`epoch << 40`), so the log is removed only up to `replfile_hist_end` (a full slot means a
  history that may be cut short, so entries the log no longer needs go while the slot would be full: `hist_first`), and
  `replfile_history` puts the two together at an open, leaving out an entry of REPL's that begins beyond the log's end
  (saved before the epoch's first record was synced: a power cut in between kept the volume closed). `tests/test_replfile.c`
  (mutants `histbeyond histoldest histend histfull` among them), `fuzz_repl`). tsdbd's volume manager keeps its replicas' open generation and
  nonce in it: `server/cvolfs.c` (make `v<N>`: META, REPL, FNO in `v<N>.tmp`, renamed; load, check and raise REPL at every
  open; R13 `r13-cvolfs` E48/E51/D14: `cvolfs_prepare_disks`/`cvolfs_pick_disk` place a new `v<N>` on the UP fast disk
  with fewest replicas weighted by 1h WAL bytes/s below `young_move_pct` (`nvme` before `ssd`; `log_on_hdd` allows `hdd`
  only when no fast disk is UP), scan every UP fast disk (and `hdd` with `log_on_hdd`) plus probe non-UP disks so a copy
  on a DOWN disk is never duplicated, refuse duplicate `v<N>` across two disks naming both paths, keep R4 siblings and
  snapshot staging/space checks on `v<N>`'s disk, and report each volume's disk `store_id` in `HBS_VOLUMES`/`STATUS`
  alongside local `cvol_vol_disk`/`cvol_vols_on_disk`; a missing, unreadable or CORRUPT REPL, another identity and a failed
  save refuse the volume with a line naming the path; `tests/test_cvolfs.c`: power loss at every step under crashfs on
  primary and second disk, mutants `nosync nodirsync nononce trustunsure tornstale samerid removenodirsync cvolfirstdisk
  cvoldupok`, also settable as `TSDB_CVOL_MUTANT` in tsdbd for `test_cluster volumes` and `test_cluster twodisks`;
  `make cvolfs-mutants`), `server/cvol.c` the manager thread above it, which opens and closes volumes one after the other;
  the records of the volumes that are open go to their drivers on a second thread (`feed_main`; `cluster_vol_rec.push`
  orders the two, `mv_note_rec` and `repld_update` drop an older one), never on the manager's, whose opens can take
  minutes (`test_cluster openfeed`, `TSDB_CVOL_MUTANT=feedbymgr` in `make repld-mutants`).
  Replica set changes (R4, r4-setchg; design-cluster.md 8.3): `server/rset.c` applies a new `set_version` in the driver
  on the volume thread (`rset_change` keeps a newer record, `rset_apply` drains the core, `repl_reconfig` with `old_of`
  by node AND rid, so a reset member is new; the driver's cursors move with their members; a newer record that came
  during the drain restarts the apply; messages of another set version are dropped and counted; it defers during a
  snapshot), `server/cvolset.c` the manager's side on disk (a removed replica closed, renamed `.removed-<rid>`
  and deleted in the background; at prepare, a v<N> of another rid that the group never saw opened is set aside as
  `stale-<rid>`, or `lost-<rid>` after a reset this server saw; a missing v<N> with a recorded open is refused naming
  `tsdb cluster replica reset`), `server/cvolset_mgr.c` (the push's RESET and UNNAMED, the start sweep),
  `server/cset.c` (REPLICA_RESET on the Raft leader, refused for the leader and ISR members; the `setop_file` test hook
  for ADD/REMOVE). A volume that the records no longer name is forgotten by the manager only under `M.op` and never while
  a snapshot's install has it (`MV_INSTALL`): the install would still put its v<N> in place, with nobody left to remove it
  (`test_cluster removeinst`, `TSDB_CVOL_MUTANT=removeinst` in `make repld-mutants`, hook `TSDB_REPLD_TEST=snapinstdelay=MS`).
  It is asked about in every round of the manager for as long as the pushes leave it out and the metadata copy does not
  show the removal (kept), never marked as seen to: the answer changes with the copy, and a second removal needs no push
  that names the volume before it (`removeagain`, mutant `unnamedonce`, hook `TSDB_CVOL_TEST=mgr_hold_file=1`, which holds
  the manager's thread while `<dir>/push_hold` or `gone_hold` exists).
  Tests: `test_cluster addreplica setnext addswitch removereplica removeindex removedown setstale
  setchurn resetlost setcutoff voterreplay`, `test_cvolfs` setpower; `make rset-mutants` (tests/rset_mutants.sh). `TSDB_REPLD_TEST=keepall` keeps every
  leader segment, for the tests that fill a learner from the log (a fresh learner otherwise gets a snapshot, below).
  `src/marker.c`, `src/marker.h`: the marker payloads (one encoder and
  decoder; `MK_COLD` = 11, `MK_GC` = 12, `MK_DIGEST` = 13, `MK_UNSETTLE` = 14, `MK_DROP_OBJ` = 15 = `MK_TYPE_LAST`;
  `mk_type_admitted` gates both writer and replay on `requires=ec|tier`; `test_marker`
  mutants `mkcoldbounds mkadmitall ecpposloose mkwriteany`; `jr_intent`/`jr_commit` and `jr_cold`/
  `jr_markers_append`/`jr_markers_wait` in `src/replica.c` carry them).
- `src/stats_tenant.c`, `src/stats_hot.c` (`src/stats_priv.h`): statistics steps 3-4: the tenant list, map and
  per-partition vectors, the HyperLogLogs of active series, the hot lists (reads, writes, bytes per row) and the
  sampled page-cache residency; `tests/test_tenants.c` is their oracle, `tests/test_cli_stats.sh` the CLI's test.
  A recount handles the events queued meanwhile (`partition_cut`), which can free any partition's vector
  (`pv_drop_whole`): `tenants_step` lists its queue by key and looks each up again, never holds a `pvec *` across a
  recount (`test_tenants` `test_step_drop`, hook `stats_test_step_hook`).
- `src/stats.c`: statistics (`docs/design-stats.md`, steps 1-2): the per-thread query counters
  (`tsdb_query_totals`), the event ring and sweeper thread behind `tsdb_volume_stats`' column totals, and the
  per-series walk of `tsdb_series_stats`. `tests/test_stats.c` is its oracle (`stats_ring_cap`, `stats_pause` and
  `sstats_budget` are its hooks).
- `src/merge.c`: merge selection and execution; the cap on concurrent background merges is per device (`st_dev` of
  the volume's directory, `merge_slot_limit()`, never one count for the process: a merge hung on a dead disk keeps its
  slot; a merge that finds its device full gives its sources back and queues for the device in arrival order, holding no
  part marked `merging`, and is handed the slot by the release: never a retry loop, which starved a quiet volume of a
  busy device; `test_failstop`, hook `merge_test_dev`, `merge_dev_of`;
  the fairness check counts hand-offs through `merge_test_slot` (each waiter is handed its slot at the (ahead + 1)th hand-off
  since it queued, a refused thread takes none except through the queue), never a time; `make test` plants `mergepoll` and
  `mergelifo` via `test_failstop --only-merge-fair --mutant`).
  `src/query.c`: snapshots, raw
  queries, aggregation, bucketing. `src/manifest.c`: MANIFEST, retired parts, followers.
- `src/sched.c`: the query scheduler, one per `tsdb` handle (`query_threads - 1` helpers): fork/join jobs, one
  group per outermost query or multi-series call capped at `request_threads`, the caller always works.
  `query_threads_for` (query.c) picks the threads one query step uses from the rows it decodes
  (`QUERY_ROWS_PER_THREAD`, `TWA_ROW_WEIGHT`, measured with `build/threads-bench`; `tests/test_threads.c` checks
  that answers are bit-identical at every count).
- `src/multi.c`: `tsdb_query_multi`, many series in one call from one cut of every volume (`cur_cuts`), delivered
  in index order; series ahead of the head run under a memory budget (`cur_budget`) or are deferred to their turn.
- `src/vfilter.c`: the value filter of `tsdb_query_opts` (a granule is skipped, taken from its statistics or decoded, by
  its min and max; the filter runs after last-write-wins, so a replaced value never comes back). `src/resample.c`:
  `tsdb_query_resample`. TWA and resampling take no filter. Both answer through `fp_nearest`, the filter's comparisons too
  (a host with denormals-are-zero would take a subnormal value for 0). First and last per bucket are in `src/query.c`
  (`agg_first_last`, `agg_fl`). Rows of one timestamp in a series that keeps them have one order everywhere: the part's
  newest block, then the granule the run began at (`mem_run.at`, `src.at`), then their order in it (`src_before`,
  `cmp_src_first`); a granule cut by a tombstone keeps its place. A filter that no query takes is refused where there are no rows too
  (`query_filter_ok`). A host callback may query again, this database or another: `host_enter`/`host_leave` put the
  call's cuts and route aside around every one (`src/multi.c` `give`, `src/resample.c`), and a new callback needs them.
  `tests/test_qfeatures.c` compares all of it with models over what `tsdb_query_values` returns (mutants `rsgap
  rsdup rsnobefore rscuts vfreplaced vfround vfnan flstats flprio noplace unknown flushmode emptyok`),
  `tests/test_server_qf.c` and `tests/test_cli_qfeatures.sh` the server and the CLI. First and last come from the index entry (`GF_*` fields of format 13) unless it cannot hold
  the value exactly (int64 from 2^53 on, states, NaN, a null end): then that granule is decoded.
- `src/codec*.c`: codecs; `src/simd.c`: dispatched aggregation kernels.
  `src/levels.h`: the functions compiled once per CPU level in `make dist`;
  `src/cpu.c`: picks the level at startup and dispatches to it.
- `tools/mkdist.sh`, `tools/check-glibc.sh`, `tools/check-isa.sh`, `dist/`:
  the portable tarball. `tests/distro/`: running it in containers and qemu.
- `client/tsdb_calendar.c`: time zones (TZif and POSIX rules) and the UTC
  bounds of local periods. The engine and the server know UTC only; the
  clients turn local periods into bounds (QUERY_BOUNDS). `src/calendar.c`:
  the same for embedded use (`tsdb_query_group_local`).
- `server/tsdbd.c`: the server core (`tsdbd_run(argc, argv, hooks)` archived into `libtsdbd_core.a`, with
  `server/tsdbd_main.c` as the thin `tsdbd` wrapper passing `NULL`), one event loop on io_uring or epoll (`--io`;
  epoll where io_uring is disabled, as on RHEL/AlmaLinux 10); `make test` and `make jepsen` run the server tests on
  both. `server/tsdbd_hooks.h` defines the optional neutral extension hooks (extra CLI/config keys, lifecycle
  callbacks, request observer gated on a single relaxed atomic load, admission/deadline callbacks, connection auth/close
  hooks, and `auth_ext_ops` external credentials). `worker_main` zeroes `req_acc` and calls `query_stats_forget`
  (`src/qstats.h`) before every request, `fwd_serve` too: a request refused before the engine must not be given the
  query that the thread ran before it. A new op needs `req_op_name`. Tests: `tests/test_hooks.c`.
  `server/metrics.c`: the `--metrics-port` thread (Prometheus text format, own poll loop, counters
  the server bumps through small hooks); `tsdb_get_volume_stats` feeds it. `docs/metrics.md` lists the metrics.
  `server/auth.c`: login (SCRAM-SHA-256 and RFC 5929 `SCRAM-SHA-256-PLUS` over TLS) and the rights checks: `auth_ops`, one row per op of `TSDB_OPS`
  (who may send it, where its series are, the rights it needs), which `handle()` consults before its switch, and
  the per-user rights maps. `server/tls.[ch]`: optional client-port TLS 1.2/1.3, mTLS (`--tls-ca`,
  `--tls-client-auth none|optional|require`), SNI (`--tls-sni HOST=CERT:KEY`, exact and RFC 6125 wildcard), and
  `tls-server-end-point` channel binding over OpenSSL memory BIOs loaded lazily via `dlopen` (zero `NEEDED` OpenSSL
  libs; `NO_TLS=1` stub; `make dist` refuses missing OpenSSL headers unless `NO_TLS=1`; tested by `tests/test_tls.sh`).
  `server/users.c`: the USERS file, shared with `tools/users-cli.c` (`tsdb DIR user ...`,
  which edits it beside a running tsdbd). `client/tsdb_crypto.c`: SHA-256, HMAC, PBKDF2 and base64 for SCRAM, used
  by tsdbd, the C client and the CLI. `docs/design-auth.md` is the design (decisions A1-A33).
  `client/`: C client library (does not link the engine; plaintext only);
  `client/rust`, `client/python` (PyO3 over the Rust crate; its shared glue is `client/python-common`), `client/java`:
  the other clients, network only and Apache-2.0, with TLS/mTLS/SNI + `SCRAM-SHA-256-PLUS`, automatic reconnect with
  backoff/jitter, and cluster-aware smart-routing (`ClusterClient` / `TsdbClusterClient`) with background topology
  refresh. The embedded bindings, which contain the engine and are AGPL-3.0:
  `client/rust-embedded` (`tsdb_embedded::Db`; it uses the client crate's `#[doc(hidden)] __private` module and
  `client/rust-sys`), `client/python-embedded` (the wheel `intellistream-tsdb-embedded`, module `tsdb_embedded`) and
  `client/java-embedded`. A protocol change has to reach all four clients; `make test-clients` runs their tests.
- The cluster (`docs/design-cluster.md`, `docs/design-cluster-data.md`): metadata group, replicated and erasure-coded
  cluster volumes, failover, moves, transfers, and snapshot rebuilds. `src/raft/`: the Raft core copied from intellistream-objects (`UPSTREAM`; `tools/sync-raft.sh` copies it
  again, never edit the copies; `compat.[ch]` is tsdb's shim for what they include). `server/meta.c`: the metadata
  state machine (members, volumes, replicas, epochs, ISR, slots, users; entries of ops, snapshots, the §13.1
  invariants as `meta_check_step`; R4's replica set: `set_version`, raised by exactly REPLICA_ADD, REPLICA_REMOVE and
  REPLICA_RESET, one move per volume (an ADD with `replaces`; the REMOVE of the replaced member puts the learner into
  its slot, so rep[0] stays the preferred leader's), a planned grant's `target` and `min_end`;
  R8: a volume's redundancy, an EC volume's stripe group (picked by the proposer), `stripe_version`, `gc_suspended`,
  ops STRIPE_SET, GC_SUSPEND, GC_RESUME (`test_cluster ecadd`; an EC add is admin op VOLUME_ADD_EC, so an older server
  refuses it); `cluster_copy_caught_up_at(copy)` (D9: the copy has applied the leader's commit index heard last and that
  heartbeat's lease still holds, read on the caller's clock; `test_cluster copycaught`, mutants `copynodeadline
  copynofloor` in `make copy-mutants`); R10 (`r10-meta`, `r10-driver`; `server/meta.[ch]`, `server/credund.c`):
  persisted per-volume conversion record `v->conv` (`phase` `META_CONV_NONE..META_CONV_SHRINK`, `target_redundancy`/
  `target_k`/`target_m`/`target_replicas`, `new_stripe_version`, `orig_redundancy`/`orig_k`/`orig_m`/`orig_replicas`/
  `orig_min_isr`), `conv_cancel_gen`, cancelled-`REENCODE` leftover tracker (`mixed_redundancy`/`mixed_k`/`mixed_m`/
  `mixed_sv_lo`/`mixed_sv_hi`), `stripe_pos[].retired_ver`, and volume-leader live-object counts (`live_epoch`,
  `live_sv_at`, `live_overflow`, `live_sv[META_LIVE_SV_MAX]`, reported via `HBS_LIVE_OBJS` and committed by
  `META_OP_VOLUME_LIVE_OBJS`); ops `META_OP_VOLUME_REDUNDANCY`, `META_OP_VOLUME_CONV_STEP` (strictly
  `GROW -> RECORD -> REENCODE -> DROP -> SHRINK -> NONE`), `META_OP_VOLUME_CONV_CANCEL` (before `DROP` only);
  `META_OP_STRIPE_SET` with `node == 0` (`meta_op_stripe_drop`) is allowed only in `META_CONV_NONE` or `META_CONV_DROP`,
  never drops active or `mixed_redundancy` positions, and refuses unless `stripe_drop_safe()` proves current-epoch,
  non-overflow `live_sv[]` has 0 live objects at every `stripe_version < retired_ver` (D28; `tests/meta_mutants.sh`
  mutants `stripelive`, `convskip`, `retireclear`, `livestale`, `reencskip`); Raft-leader conversion driver
  `server/credund.c` (`credund_admin` for `CLUSTER_OP_VOLUME_REDUNDANCY = 26`, `credund_duty`, crash points
  `conv-grow`/`conv-record`/`conv-drop`, E38 `cluster_versions_mixed()` pause hook, `test_cluster redund`,
  `make redund-mutants`: `dropearly`, `shrinkfirst`; a conversion changes `min_isr` with no new ISR, epoch or set version:
  the driver hands it to the running core of every member, `repl_set_min_isr`, `test_cluster minisrconv`, mutant
  `minisrkept`, `test_repl` `min_change`; a server's stop during a step: `conv_stop`, `test_cluster convstop`, mutant
  `convstop` via `TSDB_CHUNKPEER_MUTANT` in `make redund-mutants`); R13 (`r13-meta`): per-member registered disks
  (`META_DISKS_MAX = 64`: `store_id`, `nvme`/`ssd`/`hdd`, `log`/`chunk`, size, sync_us, `UP`/`DOWN`/`OUT`/`DESTROYED`), declared `role`
  (`both`/`compute`/`storage`) and computed `capability`, ops `STORE_ADD`/`STORE_CLASS`/`STORE_STATE`/`MEMBER_ROLE`,
  R12/R13/R9 settings (`META_SETTINGS_WORDS = 39`: `scrub_days`, `scrub_mb_s`, `scrub_out_count`, `log_on_hdd`,
  `young_warn_pct`, `young_move_pct`, `disk_stall_s`, `balance`), `cluster_member_disks()`; R14 (`r14-settings`, D25):
  `settings_version` in `meta_state` (1 at INIT, +1 per `META_OP_SETTINGS`), CAS + D25 init-only whitelist and range
  validation at both proposer (`CLUSTER_OP_SETTINGS` = 21) and `meta_apply`, live settings watch on consumers,
  `tsdb cluster settings show|set`, `test_cluster settings`, `make settings-mutants` (`settingsany`, `settingsnocas`);
  snapshot version 12 and entry magic "TME9": a state directory or log of another version is refused naming both, never upgraded);
  R9 failure handling, placement, rebuilds, pacing, and operator ops (`docs/design-cluster-data.md` §5, §6.2):
  `server/place.c`, `server/pout.c`, and `server/balance.c` (`server/place.h`) are pure modules (no I/O, no clock,
  no locks) called once a second on the Raft leader (`place_duty`) and driven deterministically by `tests/sim_place.c`
  (`make place-soak`, `make place-mutants`, `tests/sim_place.sh mttdl`): `pout.c` evaluates DOWN/OUT timers
  (`rebuild_after_s`, `opening_hold_s`, `failstop_out_s`, bounded holds <= 24 h, computed mass-OUT guard `out_guard_pct` /
  `out_guard_hold_s`) and per-replica `LOCAL_FAULT` escalation (`v<N>.fault-<rid>` set-aside in `server/cvolset.c`, D6);
  `place.c` handles initial placement (`place_volume`, `place_stripe`, E9 rack rule `place_rack_survivable`),
  endangered-first re-placement after OUT/fault/drain/replace, `STRIPE_WHOLE` / `MK_GC_RELEASE` proposals, and
  return-during-rebuild (`place_return`); `balance.c` runs greedy log/stripe/leader balancing within 5% concurrent and
  25% automatic plan caps (`balance` setting default `on`, `tsdb cluster balance [--apply]`). `server/sfill.[ch]` runs
  the checked stripe fill worker (`rebuild_concurrency` objects in flight, `CS_OP_OBJLIST`, 1x copy from `prev` before
  whole-cell RS decode over `PL_KIND_CHUNKR` = 8, encode-time sum checks on survivors and rebuilt cells, read-back scrub,
  `CP_FILL_WRITTEN`, `CS_OP_REOPEN` -> `eccache_reopen`, `HBS_FILL`). `server/sreconcile.[ch]` runs startup and return
  two-way `CHUNK_LIST` reconciliation against `OBJLIST` and `<state-dir>/chunk_stores` (plus `sreconcile_note_missing`
  for E10 degraded settles). `server/pace.[ch]` provides per-server `PACE_SEND`/`PACE_RECV` token buckets paced by
  lowest active margin (margin 0 unlimited and exempt from halving, margin 1 >= 4x `rebuild_mb_s`, margin >= 2 at
  `rebuild_mb_s`, balance at `balance_mb_s` yielding to any rebuild, and 1-min query/WAL-sync p99 > 2x 1-hr median
  halving; wired into `server/rsnap.c`, `server/sfill.c`, `server/peerlink.c`, `server/metrics.c`).
  `server/cnode.c` implements the Raft leader handlers for `node hold|out|drain|replace|destroyed` and
  `volume move --pos`, answered after commit, plus `cnode_duty` DRAINING->OUT, replace completion/abandon, and live
  OUT leader handoff (`test_cluster nodehold nodeout nodedrain nodereplace nodedestroyed posmove`; `make ops-mutants`
  for `drainleaves` and `replaceclear`).
  `server/cluster.c`: tsdbd's `--cluster` thread (own poll loop on the peer port:
  the Raft core, the watch stream, heartbeats, the admin ops of `tools/cluster-cli.c`, `tsdb cluster init|node
  add|status`; users: USER_PUT/DEL answered after commit with the members still behind, the uid assigned at apply,
  puts conditional on the user's version, `cluster_users_caught_up`, `tools/cluster-user-cli.c` for `tsdb cluster
  user ...`, `test_cluster users`). `src/repl.[ch]`: the replication core (sans-IO); a set change reaches a running core as
  `repl_reconfig` (drain its actions first, `REPL_E_PENDING`; hand it only records of its set version), every message
  carries the set version (`repl_set_version`, others dropped and counted) and the ACK the replay start
  (`repl_replay_start`, D17); `repl_leave` and `repl_meta_promote_to` for moves (design-cluster.md 8.3, R4);
  a QUERY of an epoch older than the leader's whole history (it begins where a snapshot that filled the leader began) is
  answered with epoch 0 and the position before that history begins, never "ends at 0": the replica cuts what it has
  above there, keeps the rest unjudged (`verified` = `applied`, which no APPEND raises, an empty one included), and its
  ACK of the applied end brings the snapshot (design-cluster.md 8.2; test_repl `old_epoch`, mutants 68 to 71, 70
  caught there only; the simulator cuts its histories as an install does (`hist_from`) and sends the driver's empty
  append, `driver_probe`);
  `tests/test_repl.c`, `tests/sim_repl.c` (`make sim-repl-mutants`, `make sim-repl-soak`); replwire `RW_VERSION` 3, cluster
  version (`PL_CL_VERSION`) 11 (11: columnar WAL records in APPEND; 10 brought this): every driver message
  (replication messages, FETCH, a bulk file's meta) ends its
  fields with the driver check, an XXH3-64 that the decoder verifies before any field is read out (`RW_E_CHECK`:
  dropped and counted, the resend repairs it), at every check level, `none` included, never over record bytes
  (rd-drvcheck, review F3: a flipped ACK `durable` inside [durable, written]; `tests/test_replwire.c`, `test_cluster
  drvcheck` with TSDB_REPLD_TEST `flipraw=ack|head|desc`, mutants `checknocmp checkshort checklate`, `build/rw-bench`);
  the data links' frame check is an option (`--peer-check none|header|full`, key
  `cluster.peer.check`, `none` by default on every transport; `header` XXH3-64 over the length, type, zstd header and
  the first 256 payload bytes, `full` XXH3-128 over the frame; `server/plcheck.h`, xxHash vendored unchanged in
  `server/xxhash/`; seeded with the frame's number and a salt per connection from the handshake, whose HMAC-SHA256
  still proves the secret; the level is a check type negotiated in HELLO, a link runs at the stronger end's;
  `plink_check`, STATUS `links.KIND.*`, metrics `tsdb_peer_links`; docs/design-rdma.md §6). Under `none` the receivers
  are the guard, in every mode: bounds and consistency checks (repld `msg_refused`: ACK beyond the log, a record
  unlike its descriptor, metadata-only types from a peer, an epoch above the member's highest, descriptor epochs out
  of order; driver frames on BULK; DONE/RESUME status; fwd's checked frame id and op of the link's kind; chunksrv's
  checked put meta, requests and answers, answers matched by op; open under `none`: an ACK's `durable` flipped inside
  [durable, written], design-rdma.md §6), each with a
  test and a mutant, and every receive path safe on any bytes (fuzz-replframe per level). `test_peerlink --check
  LEVEL` (mutants `notag noseq nosalt checktype samesalt notranscript dialanytype notype halfcmp seq8` at header and
  full; `donestatus`, `noidcheck`); HELLO and
  HELLO_ACK end with a capability byte, `PL_CAP_RDMA` sent 0 until rd-upgrade, unknown bits ignored). A link connection's
  bytes go through `struct pl_transport` (`server/pltransport.h`: read, writev, poll_fds with `*ready`, poll_ready, close
  last after on_link(down); the handshake, connect and accept stay on TCP); the TCP transport is in peerlink.c,
  `tests/pl_fake.h` an in-memory pair (level and edge modes) that `peerlink_test_attach` runs a link on: `test_peerlink
  fake|fakeready|fakeend` (mutants `noready closefirst wnoshort nhandall`).
  `server/plrdma.[ch]` (rd-verbs; docs/design-rdma.md §4, D7-D9): the verbs transport under that seam, for rd-upgrade to
  switch a link connection to: one registered pool per tsdbd and device (one slot size; memlock checked, naming
  RLIMIT_MEMLOCK), one RC queue pair per link connection with its own receive ring (data and control slots), SEND/RECV
  only, credits (a SEND never finds no posted receive; 4 to 255 control slots, fewer storm), WRITTEN = posted, completions on the completion channel's fd in
  the link's poll, the drain (error state, a marker, then destroy) before any slot goes back; `plr_ep_encode/decode` are
  the numbers the upgrade exchanges over the TCP link. The pool is divided by the links to come (design-rdma.md §4
  "Shares"): `cluster.c`'s `copy_publish` tells it the number of other members (`peerlink_rdma_expect`, two links per
  member and kind, both ends dial; one member's worth kept spare), a connection gets the window it asks for only while the
  missing links' shares stay free, else its share, else 2 + ctl + 2 slots, and open connections above a new, smaller share
  shrink in place: a read data slot is not posted again and its credit not returned (`retire_rx`), the send ring loses its
  tail once nothing in flight lies there (`shrink_tx`; every send is signalled meanwhile). A slot leaves a connection only
  there or after the drain. Without shares the links that come up last (LOG, BULK) are refused for good. A link that did
  not get onto RDMA says so through `rdma_say` (the first line of a reason at once, then once a minute with a count), and
  the dialer's pause between attempts goes back to its minimum only after a connection that came up.
  Every verb goes through `struct plr_ops`: `server/plrdma_dl.c`
  fills it by dlopen of libibverbs (`NO_RDMA=1` leaves it out), `tests/plr_fake.h` is a fake fabric that checks
  ownership and flushes a failed queue pair asynchronously, as an HCA does. A connection whose queue pair failed
  writes one byte on its TCP anchor before closing it (`rd_close`): the dialer counts only failures, a bare EOF is a
  restart, so without the byte an acceptor with a bad queue pair is redialed on RDMA for ever (`backoffacc`). The
  answer goes on the anchor before the drain puts the queue pair into error (a clean close half-closes it first, and
  an acceptor in UP_A_WAIT_GO, whose TCP connection is a dialer's anchor already, sends the EOF, or the byte when its
  upgrade failed, before `up_cleanup`), and `plr_conn_peer_closed` takes one last look at the anchor when a completion
  failed: a dialer's send that fails on the drained queue pair must find the EOF there, or a restart counts as a failure
  (`gorestart`, `gofail`, `peerlook`).
  A stopped dialed link (`plink_stop`, `repld_prune_links`) completes its queued bulk jobs with `PL_E_CLOSED` and
  refuses new ones (each job holds an open part file until its done runs; mutant `stopjobs`), and `bulk_out` ships a
  COMMIT's files to a non-ISR replica only while its link is up (`test_cluster shipdown`, mutant `shipdead`).
  `tests/test_plrdma.c` (mutants `writtencqe
  noctl ctlstorm pausectl nodrain unsigearly nocredit splitoff room crown norecvmark norearm anchorbyte nofailbyte
  failbytealways closenoeof nolook errasexit gonoeof gonobyte noheadroom noshare noshrink shrinkcredit shrinklive
  oldquarter eagerredial sayall`;
  `--verbs-listen`/`--verbs-dial` run two hosts on real InfiniBand with `rnr_retry` 0, the numbers of design-rdma.md §3.6).
  `server/stagepool.[ch]`: the follower's stage workers of `repld.c`, one bounded pool per disk (a hung disk fills only
  its own; a full pool refuses the file and never stages it on the link thread; `tests/test_stagepool.c`, mutant
  `onepool nosignal drainactive nobytes nogive noexpire noclear activeunlocked`, `make stagepool-mutants`).
  tsdbd's client RDMA path (`RDMA_UPGRADE`, `rdma_activate`, `rdma_run`) is tested on the fake fabric by
  `build/tsdbd-rdmafake` (tsdbd with `-DTSDB_TEST_RDMAFAKE`, `tests/tsdbd_rdmafake.h`: a client thread of the same
  process) and `tests/test_rdma_server.sh` (part of `test-net`; the run under `make asan` is what finds a connection
  freed twice or used after its free): a close of a connection inside `rdma_step` only marks it dead
  (`rdma_in_step`), and `rdma_activate` never closes it (its caller does, once).
  The C client's side (`client/tsdb_rdma.c`, `client/tsdb_client.c` `maybe_upgrade_rdma`): the server can send only as many
  replies as the client has data slots, and a slot goes back when its bytes are read, so a client that pipelines
  (`tsdbc_insert_async`) takes the arrived replies off the slots into a spill buffer (`crd_spill`, up to 4 MiB, read
  first by `tsdbc_rdma_read`) while it sends or waits to send: otherwise tsdbd's output froze and, past `--send-timeout`,
  it closed the connection (`tests/test_client_rdma.c`, real device, skips without one; the spill inside `crd_wait` has
  no test, see the comment there). Nothing takes the replies off the slots between the application's calls, so tsdbd's
  tick (`on_tick`, `rdma_unread_small`) leaves the send window of an rdma-active connection alone while no more than
  `RDMA_UNREAD_SLACK` (256 KiB, what a TCP socket buffer would have absorbed) of replies wait; a larger backlog is closed
  by the window as ever (`test_rdma_server.sh` modes `unread` and `unreadbig`). `TSDBC_RDMA_AUTO` that finds the
  upgrade accepted and the queue pair not connecting (a port that is up on another fabric) redials on a new socket
  without RDMA (`rdma_fell_back`; in `reconnect_to` as well) and skips RDMA for 5 minutes process-wide
  (`g_rdma_off_until`: one timer for every node, not one per node; the fallback connection keeps its AUTO mode for a later
  reconnect); `TSDBC_RDMA_ON` stays a hard error. A cached device and port are asked again at each connect
  (`crd_get_dev`: a fixed port that is not ACTIVE is TCP's business, one without a fixed port goes on to the search; LID,
  GID and MTU are refreshed and copied under `g_crd_mu` into the connection, `struct crd_snap`). `tests/test_client_rdma_fallback.c`
  (stubs of the `tsdbc_rdma_*` calls ahead of the library, a fake server; in `test-net`).
  `server/repld.c`: the replication driver, one thread and one `repl` core per replicated volume
  (log records on the peer data links, `server/replwire.[ch]` their encoding, fuzzed by `fuzz-replframe`; part files
  over the bulk link; commit point; promotion of the record's leader); a leader's WAL record stays below
  `jr_rec_max_rows` so that it fits one peer frame; its index of record starts (`idx_*`, rec_find) is sorted and is
  rebuilt whole by `core_build` (a deposed writer's engine writes what it admitted until demote closes it: an entry
  kept from that window stopped the volume at the cut of its uncommitted tail; `test_cluster deposetail`); `idx_push`
  returns `TSDB_ERR_NOMEM` on allocation failure and `index_log` propagates `replica_read`/`wal_rec_hdr` I/O, OOM, and
  corruption errors, failing/refusing the volume rather than leaving an index hole (`test_cluster idxoom`, knobs
  `idxoom` and `idxreadfail`, mutants `idxoomignore` and `idxreadignore`). Promotion cuts any undurable tail (`r->durable < r->written`,
  covering unstaged `COMMIT` and `COLD` markers) in `lead()` before writing `EPOCH`, `replica_epoch_begin` refuses a
  held log, and `do_sync` never fetches from self (`test_cluster promoteunstaged`, `test_repl promote_unstaged`, mutants
  `promotekeepunstaged`, `MUT(74)`, `epochunstaged`); a failure arriving during `tsdb_cvol_replace` deposes and quiesces
  the new writer instead of entering `M_WRITER` (`test_cluster promotefail`, knob `promoteswaphold`, mutant
  `promotefailedwriter`); `handle` updates `rv->peer[]` only after `repl_last_ack_accepted()` and resets per-epoch peer
  state on promotion and demotion (`test_cluster ackstale`, mutant `ackstalepeer`). A deposed
  leader's core follows a newer epoch before its driver demotes, so whatever sends records outside the core (`op_bytes`,
  `catch_up`) asks `may_append_locked` first: `repl_epoch()` is another leader's epoch then. A receiver refuses an APPEND of
  its record's epoch from anyone but the record's leader (`msg_refused`; `test_cluster lateappend`, knobs `lateappend`,
  `oldsender`, `TSDB_CLUSTER_TEST hold_recs_file`, mutants `stampdeposed appendanyleader`). The epoch history
  in memory (`rv->hist`, under `rv->mu`) has every epoch of the log, however many; a floor handed to the engine goes through
  `floor_told` (`test_cluster manyepochs`, knob `histcap=N`: how many epochs REPL stores, mutant `histdrop`). `TSDB_REPLD_MUTANT` and `TSDB_REPLD_TEST` are its test hooks, `TSDB_REPLD_TRACE=1` logs the core's and the cursors' state every 2 s
  (`make repld-mutants`); `test_cluster replicate|replindet|replfail` its end-to-end tests. Five knobs of TSDB_REPLD_TEST
  hold a situation for as long as a file of that name is in the server's directory, so that a scenario never depends on
  how fast the machine is: `steadysend`, `steadycommit` (a learner's ACKs stop one short of the commit point until it is
  held for the learner; `rejoinsteady`), `fetchhold` (no FETCH goes out; `replicate`), `demotehold` (a deposed writer's
  engine stays open, 60 s at most; `ecgc`), `promotehold` (a new leader is held before its reopen as the writer, 60 s at
  most; `leadlate`). A new knob that needs a moment to last works this way. `server/fwd.[ch]`: the forwarding links' transport (S2-2), a peerlink of its own on every member with link kinds
  FWD (3) and FWDQ (4) to every other member (`server/fwd_cluster.c` keeps them to the metadata copy's members), per frame
  NEVER_WRITTEN (no byte reached the socket: `plink_sendv` tracked) or WRITTEN, replies only from the connection the frame
  went on, CREDIT for streamed query replies (a chunk beyond it ends the connection); `test_peerlink kinds|toobig|written|wbcut|fwdstall|fwd|fwdgrow|fwdredial|fwdslow|fwdstream|fwdover`
  (mutants `queuedasunsent kindshared lateclose nocredit inboxwait inboxdrop chunkfirst wbwritten pausedead nocreditcheck`); a full inbox
  pauses the link (`plink_pause`: no reading, keepalive goes on) and never blocks its thread; `fwd_cancel`; the
  instance is freed only after tsdbd's workers are joined (`fwd_cluster_free`), `test_cluster fwdlinks`. The entry node's decision is `route_decide` in `server/tsdbd.c` (D5, S2-1:
  served only where every cluster volume of the request is led here, else MOVED to the copy's leader, reads included, or
  UNAVAILABLE NO_OWNER/PROMOTING; before any right on an id is checked; a frame spanning two owners is INVALID;
  docs/design-cluster.md 6.4; NO_OWNER when no ISR member is UP, 6.2); a refusal after it (a leader deposed by a failover
  before the engine call) takes the same answer (`route_fill` in `frame_put`), and `TSDB_REPLICA_READS=1` (a test hook) lets
  a replica that holds a lease serve reads (test_cluster defaults to it: a scenario about a read's safety sets
  `strict_reads`, the production path); a read admitted under the lease (`lguard`) records which of its volumes are led
  here and at which epoch, and its first reply frame (after the snapshot) refuses it when that leadership changed
  (deposed, or deposed and promoted again) or the lease lapsed meanwhile: never "led now", which a read held across a
  deposal answers from the demoted replica engine (`test_cluster readdepose`, mutant `leadnow` in repld_mutants.sh); `TSDB_ROUTE_MUTANT` plants its bugs, `test_cluster route` must catch each.
  Forwarding (S2-2, `--forward on`, the default; `server/fwdreq.[ch]` the envelope and the entry's rules): where
  route_decide would answer MOVED, the entry sends the frame one hop to the leader (`fwd_entry`, never retried: unsent by
  `fwd_wait_ms` is UNAVAILABLE, written and lost closes the client's connection) and relays the reply; the owner runs it
  on reserved workers (`fwd_serve`) through the same gates with the user's rights, MOVED when not led at the envelope's
  epoch, UNAVAILABLE while its users lag the envelope's index; `tests/test_fwd.c` (fake link), `test_cluster
  forward|fwdseries|fwdseriesstrict|fwdlease|fwddepose|fwdload`, `make fwd-mutants` (`TSDBD_FWD_MUTANT`; test hooks `TSDBD_TEST_FWD_STALL`,
  `TSDB_CLUSTER_TEST hold_copy_file|hold_users_file`); end to end through entry nodes: `test_cluster viabench`, jepsen-cluster `kv-via` with
  `fwdstall` (read-your-writes, "old frame"). Planned leader transfer and leader balance (R4 D14, D15;
  design-cluster.md 3.2 "as built"): `server/rtransfer.c` the volume leader's drain, READY and hold (TSDB_REPLD_MUTANT
  `transfernodrain transferadmit transferresume`), `server/ctransfer.c` the Raft leader's TRANSFER, CANCEL, targeted
  promotion and balance (TSDB_CLUSTER_MUTANT `transferanycand transferfewreplies balanceflap balanceupbreak nocancel readynocancel`);
  transfer ids increase across Raft leaders and every VOLCMD of a transfer carries one; `make transfer-mutants`
  (tests/transfer_mutants.sh), `test_cluster transfer|transferslow|transferhold|transferstale|transfermarkers|transferkill|
  transferraftkill|balance|balancetwo|balancecut` (hooks: TSDB_REPLD_TEST `admithold`, TSDB_CLUSTER_TEST `drop_fence_file`,
  `lose_ready_file`; `TR_TRANSFERS` the count of `transfer`, TR_DEBUG=1 its slow writes; `transferadmit` is caught by
  `transferlag`, from how far the log grew while the leader drained). Replica moves (R4, r4-move; design-cluster.md 3.2
  "as built"): `server/cmove.c` on the Raft leader (`tsdb cluster volume move PEER V --log --from A --to B [--cancel]`:
  ADD of B with `replaces` A, wait for B in the ISR noting `min_isr`, a transfer first when A leads, DROP_MEMBER to the
  volume leader (`rset.c` -> `repl_leave(core, A, min_isr)`), REMOVE of A; resumed from the record by a new Raft leader;
  STATUS's `moves` counters and lines; crash points `move-added`, `move-shrunk`; TSDB_CLUSTER_MUTANT `moveshrinkfirst
  movenoreplaces moveremovebeforeshrink moveleaderfirst movenominisr movekeepleave movekeepcancel movekeeplost movelastgood transferuponly healuponly moveoutlost movecancelsmall movetargetfixed movetransferkeepleave movecancelkeepleave movetransferdamaged healpickout moveresetkeepleave`, `make move-mutants` (tests/move_mutants.sh);
  `test_cluster move|movelag|moveleader|moverep0|moveraft|movekill|movecancel|moveforget|movecanceldead|movecancelfault|movethirddead|movethirdfault|movelastgood|movelastmin|movelastdrain|movecanceldrain|movelastout|movedrainmin|movedrainthird|moveoutmin|movecancelmin|movecancelforce|moveresumeleave|moveresume1|movecancelleave|moveresetleave|moveleadflap|moveprefflap|moveold`, which follow every record of the volume
  through `vol_trace` and require the ISR without A never smaller than before B joined; hooks TSDB_CMOVE_TEST
  `hold_remove=PATH`, `hold_shrink=PATH`; a cancel lives in its Raft leader's memory only, so one that resumes a move tells the volume
  leader every second that nobody leaves until B is in the ISR; it is dropped, and the move finishes, when A is OUT and only B is in
  the ISR; no step takes a good copy out of the volume or the lead from it while the copies that stay are damaged, unheard or failed (`keep_out`,
  asked up to the REMOVE itself, D-43): counting ISR members is never enough; what a good copy is, a server being drained included, has one
  rule for `cmove.c`, `ctransfer.c` and `cheal.c`, `cl_copy_good` and `ctr_may_lead`: two rules are a wait for ever, `movelastdrain movedrainmin`); jepsen-cluster's `churn` nemesis moves kvr's replicas at random (the same ISR check over every node's voltrace when it runs alone). Users are the metadata group's: `tsdb cluster user ...`, logins on every member
  (Login and rights, below; docs/cluster-preview.md "Logins"). `tests/test_meta.c`: the state machine and a simulator of it under real Raft cores (`make meta-soak`
  for thousands of seeds; `make meta-mutants` plants bugs in meta.c and requires test_meta (its unit tests or the simulator's checker) to catch each);
  `tests/test_cluster.c`: tsdbd end to end (init, node add, leader killed, restart, witness, flags, retired, stalled
  disk, power loss under crashfs; `lease` and `hungloop` the leases and the serving loop's stamp, whose mutants
  `make lease-mutants` plants; `silentlead`: a leader that is heard and names no such volume in its report
  (killed, back within the node timeout, its volume not open yet) counts as resigned after `ABSENT_HOLD_NS`, 10 s, as
  one that reports itself a follower does after 3 s (`leader_deposed`; `cutstuck`); `ownlease`, `staleraft`: the Raft
  leader gives itself a lease on the terms of everyone else's (`promo_holds_lease(C.id)` in `heartbeat`, after its own
  report); `openspin`: a leader elected while it was DOWN (back, its other volumes still opening, nobody else in the
  ISR) is not elected again at every round (`down_elected`), nor for another ISR member that is up and still opening the
  volume, whose report names it but has no log start (`report_open`, `openspin2`), be its copy DAMAGED or not: the saved
  damage is loaded at the start and reported before the open, so DAMAGED never means "open" (`openspin3`, mutant
  `damagedopen`; a report has the log's bounds for OK and DAMAGED); `downlease`: DOWN is no proof that a
  lease is over
  (`promo_step` waits for `promote_safe_ns`: a heartbeat before DOWN is applied gets a new one); `oldfault`: a report of
  a failed copy replaces a leader at once, without that wait, so it must be fresh and of the record's epoch
  (`vol_reports_fault`; `C.heard` outlives a Raft leadership); `openlease`: a
  promotion keeps the lease from the old leader, one lease for all its volumes, only once another member answered the
  fence (`promo_candidate` in `promo_holds_lease`: with nobody to promote, a server that opens the only copy of one
  volume goes on serving the others); `grantlate`: a promotion whose grant is proposed has no time limit, since the grant may
  commit however late: it ends when the entry is applied or with the Raft term (`promo.index`, `promote_duty`), and
  holds the old leader's lease back till then (`transfergrant` for a transfer); `leaseterm`: a Raft leader gives no lease before
  it has applied an entry of its own term (`lease_to_give`); `leadlate`, `faultback`: a read lease counts for a volume only if
  the heartbeat that earned it, or an earlier one of the same leadership, said that this server leads it
  (`repld_led_report`, `cluster_lease_covers`; ask `cvol_why`, `cvol_led_leased` or `cvol_lead_leased` about a cluster volume, never
  `cluster_lease_valid` alone), and a promotion for a failed copy waits for the lease of an old leader that reports it leads
  again (`promo_leads_again`), and for every lease while the Raft leader is newer than one lease (`promo_fault_passes`,
  `faultraft`: its predecessor may have given one after the last report that it heard itself); `forcestale`: a Raft leader answers `volume force-leader` with CLUSTER_ERR_STATE, "try
  again", until it has applied an entry of its term, its record being behind its log till then, made with
  `TSDB_CLUSTER_TEST hold_apply_file`: no batch applied while `<state-dir>/holdapply` exists). The metadata state (NODE, IDENT,
  `raft/`, snapshot, `copy`, `retired`) lives in `--state-dir` on a local file system; log syncs and snapshot writes run on a disk worker thread (`dw_*`), never on
  the cluster thread; the hard-state save stays on the cluster thread (its slot sequence is shared with the durable
  floor, which the copied log does not lock). `tests/jepsen/crashfs.c` follows dup'ed descriptors (the Raft log syncs
  duplicates of its segments).
- `src/ec/`: the erasure codec (Reed-Solomon over GF(2^8); `gf256*.c`, `rs.[ch]`) copied from intellistream-objects
  (`UPSTREAM`; `tools/sync-ec.sh` copies it again, `--check` compares; never edit the copies; `compat.[ch]` and
  `compat/` are tsdb's own). Built without gf256's constructor (`-DISO_GF256_NO_BOOT`): `src/cpu.c` hands the level to
  `tsdb_ec_select`, which caps what `iso_cpu_has` says, so a `TSDB_CPU=v2` process never runs an AVX kernel
  (`tools/check-isa.sh` allows the wide kernels by name). In `libtsdb` on x86-64 only, never in a client library
  (`tools/check-ec-symbols.sh`). `tests/test_rs.c` (exhaustive erasure patterns, every level and kernel, mutants via
  `--mutant coef|kernel|guard`; it also checks that the ladder picks the widest kernel the level allows),
  `tests/test_levels.c`, `build/ec-bench`; `tools/check-exports.sh` (libtsdb.so exports the public headers' names only:
  `tsdb_ec_*` are `local:` in the map) and `tools/check-ec-baseline.sh` (no SSSE3 outside its kernel in a generic build).
  The embedded bindings' crates (`client/rust-sys/build.rs`, `vendor.sh`, Python/Java embedded) vendor `src/ec` and
  build with `-DTSDB_EC` on x86-64 (unless `NO_EC=1`) so tiered databases open embedded (R15 D19); non-x86-64 and
  `NO_EC=1` builds compile without `TSDB_EC`, so engine callers of `iso_rs_*` still need `#ifdef TSDB_EC`.
- `src/chunk.h` (the API; internal, called by the engine only through R7's tier, below), `src/chunk.c` (the geometry of an object,
  the chunk file format, the encoder), `src/chunkstore.c` (chunk stores: META with the store id, `s<volume>/EPOCH`, the
  fences, the directory backend), `src/chunkread.c` (reads of any byte range with decode): design-cluster-data.md R6.
  The geometry (k', m, cell, length) is recorded in the object and in every chunk header and never taken from settings
  (E2); a chunk whose header, size, sums table, footer or identity is wrong, or whose cell fails its sum, is an erasure,
  never decoder input, and a short read is an error, never the end (`CHUNK_MUT_EOF`). The rebuilt cell of a decode is
  checked against the object record's sum when the caller has it. A temporary file is always a new inode (`tmp_*`,
  removed at open): one that a failed write or sync left may have had its pages dropped. A put or delete below a volume's
  EPOCH (two checksummed slots, FNO's scheme, fail-stop) is refused; a failed directory fsync after a name appeared or
  went, or any failed EPOCH write or sync, fails the store (`chunk_store_failed`: it acknowledges nothing more, reads
  go on). A store directory has one owner: `chunk_store_open` takes a `flock` (a second open is `CHUNK_ERR_BUSY`),
  because two owners would each keep their own epoch and one would write it back lower. A volume with one damaged EPOCH
  slot opens "unsure" (a torn store and rot look alike): puts and deletes are refused (`CHUNK_ERR_EPOCH_UNSURE`) until
  `chunk_store_raise` / `chunk_be_see_epoch` is given the epoch the metadata group holds; a writer's own epoch never
  stands in for the lost fence. A readdir error is an error, never the end of a directory. `chunk_be_open` takes a NULL
  path for a store known to be down (its index stays; named stores must open). `tests/test_chunk.c` (exhaustive damage patterns for every geometry, power loss and EIO under crashfs, mutants
  via `--mutant nosums|nofence|eof|settings|nosync|epochnosync`), `tests/fuzz/fuzz_chunk.c`, `tests/fuzz/fuzz_ec.c`.
  The embedded bindings copy `src/*.c`: the files build without `TSDB_EC` (`chunk_encode` then says `TSDB_ERR_INVALID`).
- `src/chunkstore_raw.[ch]`, `src/rawcs/` (raw block-device and image chunk stores; the rawcs log is vendored from
  intellistream-objects and edited here only for `cs_repair_system`, `cs_repair_catalog` and `cs_iterate_index` in `cs.h` and `cs_dev.c`, and for `verdict_pending` and `gc_stop` alone in their words in `cs_internal.h` (`check-atomic-words`): a re-copy from upstream
  must carry it over, or `chunkstore_raw.c` stops linking): a volume's fence is two records (`TSDBEPO2`, ids
  `TSDB_EPO2` + copy, a generation each; records of another version are refused at open, naming both), and EVERY
  raise writes both, the older copy first and each synced: replay takes a record with a bad payload at the end of the log
  for an ordinary torn tail and reports nothing, so with one record per raise the newest fence could be lost silently
  (a crash image with rot in it). The volume opens sure only with two valid copies of one epoch; one copy missing or
  damaged, the two apart, no fence at all beside data, or a log walk that dropped a record opens it unsure
  (`CHUNK_ERR_EPOCH_UNSURE` until `chunk_store_raise` writes both copies), and a failed open never follows from one bad
  copy (an unreadable sector is a bad copy). "A log walk dropped a record" lasts: that open writes the store's unsure
  mark (`TSDBUNS1`, a sequence one above any it can see, before anything else is done) and every fence record carries
  the mark in force when a raise wrote it, so a volume is sure only with two valid copies of one epoch that carry the
  current mark (a clean close and a reopen walk nothing and change none of this); a volume the index does not name
  (its records went with the damage) is unsure too while a mark is in force (`chunk_store_epoch_unsure`, and `vol_get`
  creates it without the mark), until `chunk_store_raise`. Open: a crash between the walk and the mark's record, and
  the mark's own record rotted at the very end of the log with no volume raised since. A refusal for room leaves the
  volume's epoch as it was in memory (at most the first copy on disk): `chunk_be_see_epoch` and `cs_see` ask again
  while a live store's epoch is below the one asked (`chunk_be_epoch_lags`), the backend's own memory proves nothing
  about the disks. The start's preflight looks for fence records of another version in a raw store
  (`chunk_raw_check_epoch_versions`), as for a directory store's EPOCH. A store is judged before anything is written: META
  and the fence versions lie in the log, and a writable `cs_open` writes by itself (its epoch's root, a superblock, a
  segment header, a collection), so `chunk_raw_open` opens the device read-only first (`raw_check_store`, the caller's
  `accept` on META: version, store id, database id), under the flock, and only then for writing; a refused store keeps
  every byte (`test_rawdisk` 6i, 6p), and an open given up later (out of memory) is `chunk_raw_abandon`, never a close, which
  saves a catalog and a checkpoint. Any other writable open of the device (`raw_sys_write`: the DISK record of a disk
  that is bound or adopted) walks the log in the store's place and must write the unsure mark for what it finds
  (`raw_mark_if_hurt`, 6r). Where one call raises several stores, each is judged by its own answer and state
  (`chunk_be_see_epoch_each`, `cs_see_raise`, `cs_report_failed`), never by the call's one code, and a store still unsure
  at the epoch asked has refused the raise. Fences, META and DISK records are written with `cs_repair_system` (past the put line, like a
  tombstone): a full store must still raise a fence before the delete that frees space; a refusal for room
  (`CHUNK_ERR_FULL`) wrote nothing and never calls `store_fail`, and `cs_store_fault` never takes a raw disk DOWN for
  FULL (`chunk_raw_fs_stats` reports full where puts stop). A chunk above `max_chunk_bytes` is several pieces whose ids
  do not depend on the write: a failed rewrite deletes pieces only when piece 0 was not there before, a delete takes
  the piece count from the index when the record header is unreadable (never NOTFOUND for a chunk that stays), and a
  writable open removes continuation pieces no live piece 0 names (not when a piece-0 header was unreadable, not after
  a log walk that dropped or could not read a record, and never failing the open for a delete: housekeeping). The scrub
  asks `chunk_store_stat_chunk` again before it calls a CORRUPT chunk damaged (a delete takes the pieces of a raw chunk
  under a reader, which holds nothing open): a deleted chunk is skipped, never reported.
  `store_has_chunk_file` asks the raw index (a repair replace-put). The adapter's catalog is the authority for which
  chunks exist: a name in it that the device index lacks is a record the collector dropped for a bad digest (cs_gc.c
  `drop_damaged`, which tells nobody), so reads, `stat_chunk`, peek and listing say CORRUPT for it (the scrub reports it,
  the repair's replace-put and `chunk_raw_exists` accept it), and only a name in neither is NOTFOUND; a delete takes the
  name out of the catalog BEFORE the record (a scrub in between must not see a deleted chunk as damaged) and puts it
  back when the delete fails. The open walks the index alone (`cs_iterate_index`, no header read per chunk: a header
  read is a random read), reads only the headers the saved catalog misses, in block order, and a header that cannot be
  read or decoded is one chunk left out of the catalog and logged (the metadata group's reconcile refills it; a device that
  fails more than `RAW_OPEN_IO_HDR_MAX` (16) of those reads with EIO, or has `cs_failed`, fails the open: a dead drive
  is DOWN, never an empty store that is UP). The catalog is `TSDBCAT2`: numbered parts (ids `TSDB_CAT_V1` with the part in bytes 12-13,
  each at most `max_chunk_bytes`, one nonce, `nparts` and `total` in every header), loaded only when every part is there
  with that nonce (a save that stopped halfway is no catalog), so it is saved at a clean close however many chunks there are, past the put line like a fence (`cs_repair_catalog`: a store at the line holds the most chunks; only a device with no segment left refuses it, and that is one log line, part 0 is taken away and the next open reads the headers, never a stale catalog); `TSDBCAT1`, the
  single record, is still read. `chunk_raw_format` takes `LOCK_EX` on the path like the open (`--force` does not
  override a store open in another process), `chunk_raw_flock_ex` is the bounded udev retry that `server/disks.c`
  `try_lock_disk` uses too, `raw_sys_read` maps a device without our superblock anywhere to NOTFOUND and a damaged one
  to CORRUPT, and `disks_prepare` takes a known raw disk with CORRUPT or IO as that store DOWN instead of
  refusing the start (unless its open fails with EACCES, EPERM or EBUSY, the operator's; ENXIO and the like are the
  drive dying). A reader that misses the device index and finds the name in the catalog asks the index again before
  it says CORRUPT (a put writes index first, catalog second), and only calls the chunk damaged when the catalog still holds the
  same entry (every put of a name gives its entry a new number: a put and delete in between made it another one). A chunk
  left out of the catalog for an unreadable header can still be deleted (`chunk_store_del` does not need the header: the
  fence was checked, and the object's MK_GC must not stop at one bad sector); nothing counts such a chunk but the log
  line at each open until reconcile refills it. `raw_no_superblock` does not call a host-managed drive
  blank (its backup lies at the end of the conventional zones, untested here: no zoned drive). Start-time dedupe removes raw copies through `chunk_raw_del_chunk` + sync. Tests: `test_rawdisk`
  (`6a`-`6o` (the refusal hook `chunk_raw_test_refuse` makes 6b deterministic), `7a` gcdrop, `8a` openreads, `8b` catparts, `8c` hdreio with `tests/jepsen/sectoreio.c` (which also fakes S_IFBLK and an ENXIO open), `8d` cathalf
  (`chunk_raw_test_cat_save_stop`), `8e` race, `8f` mpdrop (`CHUNK_RAW_CUT_KEEP_NAME`), `9a` fmtbusy, `9b` blank, `10`
  and `10b` srvdisks; `test_rawdisk DIR NAME` runs the tests whose name contains NAME), `test_chunkscrub`
  `raw_missing_piece` `raw_delete_during_scrub` `raw_gc_drops_rotted`, `test_chunkmove` raw dedupe, `test_chunksrv`
  `raw_full_stays_up`.
- `src/chunk*.c` (objects, chunk files, stores, the directory backend; R6): `chunkstore.c` (files, EPOCH, `chunk_be_open2` with
  `min_up`: a store that is missing, has another id, a damaged META or EIO is DOWN and read around, BUSY and one store twice
  always fail the open), `chunkread.c` (decode; UNAVAILABLE while stores are down, CORRUPT only when lost), `chunkheal.c`
  (heal, repair, settle, attach, replace: rebuilt chunks are checked against the survivors' sums, written as new files at
  the object's epoch, never from fewer than k' positions, never for what `live` says is deleted; a new store gets every
  fence before its first chunk). `tests/test_chunk.c`, `tests/test_chunk_heal.c` (mutants in the Makefile).
- `src/ecgc.c`, `src/ecgcmk.c` (R7, r7-gc; R8, r8k-gc; D6, D13, E14): retired `.ec` parts and their objects. Single-server
  tiers keep R7's rules: a retired `.ec` keeps its `retired_` name until every chunk of its object is deleted
  (`part_unref` leaves it: `ecgc_owns_name`); nothing is deleted while any `.ec` part of the object is open (holds in
  the tier acquired in `part_open_ec` via `ecgc_hold` and dropped in `ecgc_last_unref`, keyed by `const part *` and
  `(volume, oid)` in O(1) open-addressing hash tables); chunk I/O runs on the tier's worker, never under an engine lock;
  the open sweeps orphans (D6: after recovery, before any thread starts) by file name, reading one header per object to
  check `vuuid`. On cluster EC volumes (`db->ec_cluster`): `ecgc_purge_entry` returns false and `ecgc_open_sweep` is
  skipped; deletes go exclusively through committed `MK_GC` via `ecgcmk_work` on the tier's GC worker (`ecgc_tier_work`).
  The leader appends `MK_GC` (`MK_GC_RETIRED` for retired `.ec` objects past `obsolete_part_lifetime_s` with zero holds,
  even when `gc_suspended`; `MK_GC_ORPHAN` for orphans meeting E14's four conditions: not named by any listed or retired
  `.ec` or any WAL `MK_COLD`/`MK_DIGEST` record committed or uncommitted, written in an earlier epoch `< leader_epoch`,
  older than `GCMK_ORPHAN_GRACE_DEFAULT_MS` 60000 ms, and `gc_suspended` false), waits for commit, issues `CHUNK_DEL` to
  all stripe positions with its `lead_epoch` (`coldvol_epoch`) and the `MK_GC` marker's position (`mk_pos > 0`; `ABSENT`
  counts as deleted), and appends `MK_GC_DONE` once every position answers; `CHUNK_ERR_FENCED` stops GC on a deposed
  leader (`fenced`). Every member applies `MK_GC` in `ecgcmk_apply`: retires any still-listed `.ec` of those oids first,
  records pending oids in the durable checksummed `GCMK` file (48-byte offset-bound xxh64 records, torn tail cut,
  compacted via `GCMK.tmp` + `tsdb_fdatasync` + `rename` + dir fsync), unlinks `retired_` names with directory fsync,
  and clears `GCMK` + lingering `retired_` entries on `MK_GC_DONE`; a promoted leader drains pending oids from `GCMK`.
  R9 (r9-whole, D12) adds `MK_GC` reasons `MK_GC_RELEASE` (4) and `MK_GC_RELEASE_DONE` (5) carrying a 32-byte release
  body `{volume, pos, node, version}` with `noids == 0` and corresponding `GCMK` ops `GCMK_OP_REL_ADD` (3) /
  `GCMK_OP_REL_DONE` (4): once a replacement holder is whole (its `CHUNK_LIST` verified against `OBJLIST` on a caught-up
  copy), the leader commits `MK_GC_RELEASE` (`CP_RELEASE_GC`), issues guarded `CS_OP_DEL_REL` (verifying `caught_up`,
  whole state, exact `set_ver`, and server-side `rel_guard` before every delete), and commits `MK_GC_RELEASE_DONE`.
  `tests/test_ecgc.c` (mutants `gcunlinkfirst gcunrefleak gcnohold sweeplive sweepinflight sweepforeign unlistednoop
  noretrytimer gcuncommitted gcnamedorphan gcsuspendignored holdatretire gcreplicanoop releasenomark
  gcnogiveup`), `test_cluster ecgc`, `test_cluster ecwhole`, `make ecgc-mutants` (`gcsuspendignored gcreplicanoop`, and
  the loop `ecdepose` below), and `make whole-mutants` (`wholeearly releasenomark readfromfilling`). A close of the engine
  waits for the clean-up's round (`ecgc_eng_stop`), and a deposed leader closes before it is a replica again: so
  `ecgcmk_work` runs with `cur_abandon` = the engine's `give_up`, which `ecgcmk_stop` raises, and a call to a stripe
  member that is dead or hangs ends within 50 ms (it held the reopen for up to 30 s; `test_cluster ecdepose` reads the
  time from the old leader's log line, `test_ecgc` `stop_midcall_case`).
- `src/snapshot.[ch]` (R4 D3, D4; design-cluster.md 5.2-5.3, 8.1): the make side of a leader's snapshot. `snap_make`
  takes the cut P (the commit point) under `flush_lock` then `publish_lock` with no I/O (the part list, the memtables'
  segments and S, RSTATE, the COMMIT markers' files), releases both, hard links every part before it reads any (by its
  `retired_` name when a merge renamed one after the cut; neither: `SNAP_RETRY`; a memtable's segment the keep bound
  removed before the listing is `SNAP_RETRY` too, never CORRUPT), the segments S..P (P's copied up to its record end), the
  `stage_` files of COMMITs above `done` and the `keep_` files of those at or below it, copies SERIES, STATES, RETENTION
  and CLASSES to the length read under their one lock each (taken alone), then fsyncs every file and the directory and
  writes `SNAPMAN` last (temporary, fsync, rename, directory fsync; version 2: a `keep_` file that is a listed part's
  inode is named as that entry's link, read once). `snap_man_read` refuses `.`, `..`, its own names, a name twice,
  unknown kinds and bad links (a SNAPMAN comes from another node). `snap_release` removes a snapshot, and the open of an
  engine removes every `snap_*` directory (no make survives its engine). `tests/test_snapshot.c` (`snap_verify_cut`, the
  windows, merges during the links, a segment removed before and after the listing, random writers, power loss at every
  step under crashfs with the link model; the verify also requires everything the leader had at the cut, noted by
  `snap_test_cut` under the cut's locks; mutants `snapafterp snapdictshort snapnokeep snapnostage snapnoretired
  snapnodirsync snapnoneedseq snapnosegretry`).
  The install side (r4-snapinst, snapshot.c's second half): `snap_install(root, N, "<root>/vN.snap", id, keep)` checks
  every file against SNAPMAN and every part's checksums, refuses a file SNAPMAN does not name, writes META, FNO = P + 1,
  REPL (floor P; D6 with `keep`, the replaced directory's REPL: fence never lowered, led never raised, unsure kept with
  the open generation's belt) and `SNAPDONE`, each synced, then swaps vN -> vN.old, vN.snap -> vN, syncs the root,
  removes vN.old and syncs the root again: a 0 means vN is the new directory on disk, before any recovery.
  `snap_leftovers` (before vN is looked at) finishes an install whose SNAPDONE is there and removes or renames back
  the rest. SNAPMAN never names the install's own files (SNAPDONE, REPL, FNO, LOCK, META.tmp): leftovers trusts SNAPDONE
  by its name. vN.old without vN is refused (leftovers puts it back first). `rm_dir_at` removes subdirectories too (a
  former leader's vN holds its `snap_*` directories until a writable open sweeps them) and syncs a directory after each
  pass of unlinks (crashfs keeps unsynced unlinks aside in the directory, and on disk an emptied directory must be
  durable before its rmdir). Tests: `test_snapshot` install cases
  (made under writers, installed, compared with a replica fed 1..P, fed on to the leader's end, promoted and serving
  every COMMIT file; `keep`; `verify`: each check of the verify alone on a damaged or foreign copy, and what a good
  install wrote; power loss at every step of an install under crashfs with tearing (SNAPDONE durable: new), the step that ran
  whole with 16 seeds; `--only install` runs these alone), mutants `snaplowerfence snapraiseled snapkeepunsure
  snapswapfirst snapinstnodirsync`. A crashfs child that must lose power at its end exits with `exit`, never `_exit`
  (the loss at exit is the shim's destructor).
  An erasure-coded cluster volume (META `requires=` with `ec`; snap-ec): SNAPMAN version 3 gives every entry a `ppos`
  (0 = none; only PART and EC entries may carry one), the make lists the cut's `.ec` parts (kind `SNAP_EC`, their index
  file and object record; the chunks stay on the stores) and takes each listed name's PPOS record under `db->lock`; the
  install opens every `.ec` with `part_open_ec_at` (hashes, record; the record's ppos must be at or below P and SNAPMAN's
  must be what the leader's swap recorded: the record's ppos, or PPOS_UNKNOWN for a record ppos of 0), requires a ppos on every part of an ec volume and none elsewhere, and writes `PPOS` (`ppos_write_new`, synced with
  the directory) BEFORE META, FNO, REPL and SNAPDONE (PPOS is one of the install's own names). `settled_` and `retired_`
  names never travel (snap_man_read refuses them in every kind); COLD's `stage_`/`keep_` files travel as a COMMIT's.
  The install never checks that an object's chunks are on the stores (it does not open them; r8k's MK_GC keeps them).
  A member built from a snapshot has no `settled_` copy of the objects settled before P, so it adds no digest of them.
  `test_snapshot --only ec` (`ec`: snapshots made under writers around a settle, one between its COLD marker and its
  swap, installed, read back from the stores, fed on, no chunk removed by the receiver's open; each install check of an
  ec copy alone on a damaged or foreign copy; `ec power`: crashfs at every step of such an install); mutants
  `snapinstnoppos snappposafter snapcarrysettled snapskipec snapecnoverify snapecnozeq snapecnozp snapecnoppos` (their
  own Makefile loop, built only with `TSDB_EC`); `--only man` runs SNAPMAN's refusals (mutant `snapnoreserved`) and the install check's name comparisons, counted (n log n, mutant `snaplinear`).
- `server/rsnap.c`, `server/snapinst.c`, `server/snapinst_run.c` (R4 r4-xferlink, r4-xferinst; D2, D7, D16, D18;
  design-cluster.md 8.1 "Built in R4"): a snapshot's transfer and install. The receiver's driver calls `rsnap_need` at the
  core's `REPL_A_SNAPSHOT` (the notice names the leader); frames REQ, BUSY, GO, DONE, ABORT and the files go on the
  snapshot link kind 5 (`PL_KIND_SNAP`, its own token bucket `rebuild_mb_s`, `peerlink_set_kind_rate`: a COMMIT's file on
  kind 2 never waits behind one), SNAPMAN first, then each file hashed as it arrives by the link's own data callback.
  One worker thread per server makes, releases and installs (`rebuild_max` jobs alive per role, sent and received counted
  apart); never the driver's, a link's or the cluster thread. The receiver checks free space (total + max(10%, 1 GiB))
  before it says GO. `snapinst_run.c` takes the volume from the manager (`cvol_install`: RECOVERING, driver stopped, engine
  closed), reads the old REPL as `keep` only then, runs `snap_install`, and the manager opens the volume as a new record
  (new open generation, REPLICA_OPEN waited for); P at or below the stopped driver's log end, or an epoch below the fence,
  is "stale and not installed", checked before and after the close. A replica that stopped as DIVERGED (or a failed
  step-down) has its log replaced whole, by a copy that is as new as that log (`repl_log_as_new`: last epoch, then end;
  `log_end_of`, `repld_end_refuses`, one rule for the manifest, the check before the close and the one after it; for a
  refused-at-open copy with no driver, `replica_disk_log_end` / `snapinst_disk_end` scan on-disk `REPL` + WAL segments
  with the same rule, `test_cluster snaprefusedack`, mutant `snaprefusedold`): it asks at once,
  still in the ISR, and the leader counts on what it acknowledged under the same rid (`test_cluster divergeack`); it asks
  with the record's epoch, never the one its driver stopped in, and by the newest record, never the set it stopped with
  (`rset_newest`, `test_cluster divergeset`). A replica that is stopped or was refused at its open, and is fenced above
  the epoch of its leader (a promotion that was given up), asks for no copy, which could not be installed: it sends the
  REFUSE that a running core would (`fenced_above`, `rd_tell_fence`; `test_cluster divergefence refusedfence`), and the
  leader steps down. A leader below `min_isr` can make a
  snapshot too, cut at its commit point (its writers' answers wait elsewhere, `leader_answer`; `test_cluster
  divergeheld`). `snapinst_leftovers` runs `snap_leftovers` at `cvolfs_prepare`. Crash points `snap-received`, `snap-swapped`, `snap-halfswap`; STATUS `snap.*` and the metrics
  `tsdb_snapshot_*` (docs/metrics.md). Tests: `test_cluster snapxfer snaplarge snapnospace snapbusy snapsrckill snaplost
  snapstall snapcatch snapkill snappower snapfence snapdiverged divergeack divergeheld divergeset divergefence refusedfence
  snaprefusedack addsnap keepcap`, `test_cvolfs`; mutants through
  `make repld-mutants` (`snapnoverify snapsamelink snapnospacecheck snapsrcpromoting snapnosrcmax snapsharedmax
  snapnodonebits snapmakedown snapnowaitdone snapnostale snapnostall snapnosrcdown snapstalekeep snapinstallstale
  snapservebeforeopen snapkeepdiverged snapsetnodefer snapclosekeep snapdropafter snapnoendafter snapnofence
  snapdivlogend snapdivold snapdeadepoch snapnoheld snapstopnostall snapsetfrozen snapnoleftovers`; each pinned to its FAIL line in `tests/repld_mutants.sh`). Not built: the receive-side
  rate limit, reuse of files the receiver holds (D4). An EC volume's `.ec` parts travel with their PPOS
  records (snap-ec, `src/snapshot.[ch]` above).
- `server/repld_int.h` (r4-iface): the replication driver's structs (`rvol`, `rpeer`, `item`, `G`) and the few helpers
  that `repld.c` shares with `rsnap.c`, `rset.c` and `rtransfer.c` (the names it exports for them are `rd_*`, `#define`d
  back to the short ones in the header, so each source reads as before); the lock rules of `repld.c` hold in every file that includes it.
  `server/cluster_int.h`: what `ctransfer.c`, `cmove.c`, `cset.c`, `cnode.c` and `cheal.c` (the Raft leader's side) need of `cluster.c` (`cl_*`:
  the clock, this node, the leader's peer, a proposal and its reply, the duty hooks, reported volume health) and the entry points `cluster.c` calls;
  all of it runs on the cluster thread only (`cheal.c` uses a private leaf lock only to hand its blocked-volume snapshot to the metrics collector).
  `server/cheal.c` (R12, r12-heal; PLAN.md D8): automatic healing of `CL_HEALTH_DAMAGED` replicas on the Raft leader (`cheal_duty`: planned transfer via `ctransfer.c` for a DAMAGED leader to a healthy non-DAMAGED ISR member, `REPLICA_RESET` for a DAMAGED non-leader non-ISR replica while healthy non-DAMAGED ISR `>= min_isr`, one rebuild at a time, 10 min per-volume cooldown with exponential failure/recurrence backoff up to 1 h, `tsdb_cluster_auto_resets_total{why}` and `tsdb_cluster_heal_blocked{volume,why}` via `creport.h`; `TSDB_CLUSTER_TEST` `heal_off=1`, `heal_cooldown_ms=N`; `TSDB_CLUSTER_MUTANT` `healleader`, `healbelowmin`, `healrepeat`, `healskipmove`; `test_cluster scrubheal movedamaged`, `make heal-mutants`). R4's wire pieces: admin ops 10 to 12
  (`CLUSTER_OP_VOLUME_TRANSFER`, `_VOLUME_MOVE`, `_REPLICA_RESET` in `cluster.h`), the Raft leader's command to a volume's member
  (`F_VOLCMD`, `CL_VOLCMD_*`) and the member's READY, link kind 5, peer protocol 7 for these, 8 now.
- `src/coldops.h`, `src/coldops_dir.c` (R8, E22): the cold ops of one volume (put, open/read, delete, list, owner,
  epoch, see_epoch, writable, all_up); settle.c, eccache.c, eckeep.c, ecgc.c and tier.c reach the stores only through them
  and never name a store index. Per attached engine (`tier_attach`: ops, settings, epoch provider; a refcounted `coldvol`
  in the tier's registry, `tier_cold_get` by volume); the epoch is the provider's (`tier_epoch`, 1 on a single server),
  and an unsure store is raised only by it (mutant `selfepoch`, `test_tier`).
- `src/settle.c`, `src/ecpolicy.c` (R7, design-cluster-data.md E5-E7, E26): `eng_settle` turns a key's parts into `.ec`
  parts in ONE pass over each part's map (each stripe copied once; the granule crcs, the header, index and footer hash
  and the CLASSES judgement are checked on that copy, which is what is encoded: never read the map twice), then
  `ec_index_write` and one `ec_swap_commit`. Pinned by `settling` under `db->lock`; merging, damaged, v8, pending and
  granule-less parts are skipped, a dropping key is skipped whole; refused on a cluster or replica volume (D1), without
  a tier and while a store is not UP (`tier_writable`). A CORRUPT check marks the part damaged; any failure hands its
  own chunks to r7-gc, each object once (a NOMEM intent write: the caller, never the swap too). A refused swap
  (`swap_discard`) hands them over only after the directory fsync of its unlinks (until then a power cut can bring the
  intent back with its temporaries and roll it forward), also after a failed intent write, and never on a failed
  engine (the next open's sweep takes them). Configurable concurrent settle worker threads per tier (`ec.settle.workers` /
  `--ec-settle-workers`, default 4, range 1..32; nice 19; never `jr_serial`, `flush_lock`, `cls_rw`; leaf `deg.mu` and
  `ps->pmu` taken under `db->lock` for eager reservation); `eng_halt` and `eng_close` stop and wait for all active
  settle workers of their engine to drain (`se->active == 0`). The policy (`ecpolicy_pick_locked`,
  ages from `eng_now_ms`): class 0 a key after `grace_s` once no merge of it is selectable; classes 1-3 part by part, at
  most once per `coarse_s` from the newest `.ec` record's settle time; `eager` (jepsen) after a merge round or above
  1 MiB, 30 a minute; a failed key (a full store too) waits an hour, a key refused for now (`ecpolicy_transient`:
  UNAVAILABLE, deposed, fenced) 5 s doubling to 5 min (`ecpolicy_settle_refused`), said in the log with the key and the
  code up to the cap (`test_settle --case backoff`, mutant `backoffhour`), and a re-encode by the same rules on a list of
  its own (`ecpolicy_reencode_refused`, the waits start over after a success; `--case rebackoff`, mutants `reencodehour
  reencodenoforget`: with the hour for any refusal, a key settled again and again beside a member that had been away for
  seconds went to 205 `.ec` parts in 15 minutes); a cluster settle asks the driver whether the
  volume would admit its COLD marker before any put (`eng_leader_admits`, `jr_ops.admit_probe`: below min_isr no
  orphans; `test_eccold --case down`, mutant `noadmitprobe`). `tests/test_settle.c` (mutants `ecrankdown settlenocheck
  settletwopass settlebusy coarsewhole`; the failure paths' handoffs `gcskip* gccommitted gcdouble` (gcpaths), `gcearly
  nullnosync syncfailgo` (gcpower, crashfs), `nohaltstop` (halt), `putnogiveup` (putstop: `settle_put_as` runs the put,
  and only the put, with `cur_abandon` = the engine's `give_up`, raised by `ecsettle_eng_stop`)); `tests/test_settle_oracle.c`
  against an unsettled
  twin (`tests/oracle_mutants.sh`: a mutant counts as caught only by its own line).
- `src/tiers.[ch]`, `src/tier.[ch]`, `src/tierctl.[ch]`, `src/tiersalv.[ch]`, `src/tier_health.c`, `src/tierfill.[ch]`,
  `src/tierscrub.[ch]`, `src/ecpart.[ch]`, `src/eccache.[ch]`, `src/ecswap.[ch]`, `src/ecskip.h`, `src/eckeep.[ch]`
  (R7, R15; `docs/tier.md`, `docs/design-cluster-data.md` §2.3-2.4, §15.7; R15 D2-D20): settled parts on ONE server
  (`requires=tier` is production in 0.11.0). **Catalog and lock (`src/tiers.[ch]`, `src/volumes.c`):** `<root>/TIERS`
  (beside `VOLUMES`, append-only 8-byte-aligned records `[u32 plen][u8 type][payload][pad][u64 xxh64(off ^ seed)]` of
  kinds `STORE`, `STATE` (`LOST`|`REPLACED_BY`|`SHRINKING`|`REMOVED`), `SETTINGS`; torn tail cut under `VOLUMES`'s OFD
  write lock, damaged record before a valid one fails open; `tests/test_tiers.c`, `tests/fuzz/fuzz_tiers.c`, mutants
  `tiersnosync`, `nodbid`, `samedev`). Every write to `TIERS` (`tsdb_tier_add`/`tsdb_tier_add_dir`, `cmd_tier_set`,
  `tierctl_lost_impl`, shrink `REMOVED`) takes `VOLUMES`'s OFD write lock (`F_WRLCK`), cuts any torn tail, fdatasyncs
  `TIERS` (plus root dir fsync on creation), and releases the lock before any store I/O on the tier worker. **Store
  binding:** the first `tier add` writes a random 16-byte `db_id=` into root `META` (tmp, fsync, rename, dir fsync)
  before initializing the store; `chunk_store_init2` (`src/chunkstore.c`) writes `db=<hex>` into each store's `META`
  and `tier_be_open_from_tiers` (`src/tier.c`) checks `id` and `db_id` on every non-`LOST` store at open (mutants
  `dbidskip`, `lostopen`), refusing foreign/missing stores and never creating stores at open (E58); `tsdb_tier_add`
  checks path nesting and `st_dev` isolation against `/`, root, volumes, and existing stores unless
  `TSDB_TIER_ALLOW_SHARED_DEV` (`--allow-shared-device`); `storage.tiers` (`--tier`, `server/tsdbd.c`
  `check_storage_tiers`) verifies path and class against `TIERS`'s active stores and never adds one. **Handle and
  geometry (`src/tier.c`):** one reference-counted `struct tier` per `tsdb` owns the chunk backend (opened from `TIERS`
  with strict non-`LOST` presence, or `min_up = stores - m` under legacy `TSDB_TEST_TIER`), the cache
  (`storage.tier.cache` / `tsdb_tier_set_cache_bytes`, default 10% RAM), the settle thread, the gc worker,
  `tier_health`, `tierctl`, and `tierscrub`; default geometry (`tier_default_geom`) is `1+0` (`k'=1`, `m=0` in
  `src/chunk.c`) when all active stores are `--single-copy`, `1+1` at 2 stores, `(n-1)+1` at 3–5, `4+2` at 6+.
  `TSDB_TEST_TIER` (with `TSDB_TEST_TIER_I_KNOW=1`) is a test-only hook: beside `TIERS`, `dirs=`/`k=`/`m=` are refused
  and only timing/cache/reencode-threshold test overrides apply. **Tier worker (`src/tierctl.[ch]`):** one nice-19
  background thread per writer handle polls `TIERS` every second (brief `VOLUMES` OFD `F_RDLCK`, no chunk I/O under it),
  applies live store adds/settings/state changes, runs `tier_health` queued attaches, drives paced replacement rebuilds
  (`chunk_be_replace_open` at `rebuild_mb_s` with durable `<store>/REBUILDING` crash-resume marker), drives `--shrink`
  re-encodes (`eng_reencode`) onto remaining active stores until marking `REMOVED`, and runs `tierscrub_step` when idle
  (mutants `lostnoreplace`, `rebuildfast`, `shrinkearly`). **Salvage (`src/tiersalv.[ch]`, `src/ecswap.c`):** past `m`
  `LOST` stores, reads answer `TSDB_ERR_IO` naming the partition while statistics still answer; `tier salvage`
  (`tiersalv_eng`/`tiersalv_cli`, refused while any non-`LOST` store is `DOWN` unless `--force`, mutant `salvagedown`)
  first restores any lost `.ec` part with an intact local `settled_*.part` copy (0 rows lost), then retires truly
  unrecoverable `.ec` parts via `ec_swap_salvage_at` (intent v5 `X <pX.ec> <retired_pX.ec>`), invalidating the latest
  table (`lt_salvage_marks` + `lgen` bump, mutant `salvagelatest`) and keeping all young parts. The
  open of a volume writes `vuuid=` and `requires=tier` to META (tmp, fsync, rename) and raises every store's epoch to the
  constant 1 (D4); it refuses `TSDB_TEST_TIER` on a read-only open or a follower when no `TIERS` file is present (with `TIERS`, writer timing overrides are ignored and only `cache_mb` applies), a `requires=cluster|replica` volume (D1, D7) and a
  build without `TSDB_EC`; read-only opens and followers of a `TIERS` database open a read-only tier (R15 D13, `CHUNK_OPEN_RDONLY`: no flock, no `EPOCH` write, no `tmp_*` cleanup, no write/delete/heal; every non-`LOST` store is required with `store_id` and `db_id` checked, `.ec` parts are read through the follower's own `eccache`, the store set from open is kept until reopen without a health/attach worker, and `ecgc` keeps retired chunks for `obsolete_part_lifetime_s`); a store without META is a lost disk (DOWN, never remade) once any volume exists. `tier_writable`
  turns false, with one line, once a store is not UP, failed in service or did not take the volume's epoch at open (mutant `tierfence`): settles and chunk deletes pause while any store is DOWN (`DOWN_IOERR` / `DOWN_STALLED`) and resume once all stores recover to UP (a fence halt stays sticky until reopen); reads go on. `src/tier_health.c` (R15 D8): per-store detached `O_DIRECT` probe threads (`<store>/PROBE.tier`, default 10 s stall bound), runtime `chunk_be_set_down(be, i, reason)` on refcounted `chunk_store`s, a dedicated attach/heal worker (never on the probe thread: verifies META `id`/`db_id`, runs `chunk_be_attach`, sweeps missed-delete orphan chunks, reopens cached handles, resumes settles/GC), `--health-domain` prefix matching over tier stores in `tsdbd` without quiescing volumes (`STATUS` reports `tier.stores` and `tier.store.<i>.{state,path,domain}`), abandon-flag checks in `src/chunkread.c` and `src/eccache.c` returning `TSDB_ERR_UNAVAILABLE`, and mutants `downnoread` and `attachnoheal` in `test_tier`. `src/tierfill.[ch]` (R15 r15-full, E53, §15.7, D7): per-engine atomic `full` flag (enters at integer fill % >= `young_high_pct`, clears at `< young_high_pct - 2`), seeded synchronously at `tier_engine_ready` and kept fresh every 1 s by a per-volume detached-capable sampler thread (never holds `t->eng_active` across `statvfs` I/O, never blocks other volumes or close on an NFS hang); `src/volumes.c` `route_now` / `tsdb_insert` refuse inserts, appends, and non-empty replaces with `TSDB_ERR_UNAVAILABLE` (deletes including `tsdb_replace_range` with `n == 0` and drops pass; mutant `fullnoflag`); `src/chunkstore.c` 95% regular-put cap scoped to single-server tiers via `chunk_be_set_put_cap` (`CHUNK_ERR_FULL`, rebuild/heal puts pass, cached store bytes for `/metrics` without syscalls; mutant `storeput96`); `server/metrics.c` tier metrics (`tsdb_tier_bytes`, `tsdb_tier_settles_waiting`, `tsdb_tier_store_state`, `tsdb_volume_full`, `tsdb_tier_salvaged_*`, `tsdb_tier_scrub_*`), `server/tsdbd.c` standalone `TSDB_WHY_FULL` / `STATUS` / `TOPOLOGY`, and `dist/alerts/tsdb.rules.yml` checked by `tests/test_alert_rules.sh`. `src/tierscrub.[ch]` (R15 r15-scrub, E25, §15.7, D12, D20): background chunk scrubber on `tierctl`'s nice-19 worker (skipped on read-only followers and opt-in for non-`TIERS` `TSDB_TEST_TIER` harnesses via `TSDB_TEST_TIER_SCRUB=enable=1`); scrubs active UP stores oldest-first every `scrub_days` (default 14) paced at `scrub_mb_s` (default 50 MB/s) via `chunk_be_heal(scrub=true)` against live `.ec` records (never repairing non-live objects), immediately reopens cached handles on repair (`eccache_reopen`), reports single-copy (`m=0`) damage without modifying chunks, pauses/yields for active rebuilds or shrinks, skips unready/quiesced volumes without re-listing finished ones, persists progress atomically in `<store>/SCRUB` (`tsdb-tier-scrub 1` + `xxh64` checksum via tmp + fsync + rename + dir fsync) for mid-pass restart resume, and exposes counters/ages in `tsdb DIR tier status` and `/metrics`; `tests/test_tierscrub.c` and `make tierscrub-mutants` (`scrubnorepair`, `scrubnopace`). `src/ecpart.c`: the `.ec` file (`p<K>_<A>_<B>_<L>.ec`, the name and block range of its source,
  D2): the source's header, granule index, tombstones and footer verbatim (so `gx_*` read the index in place, unchanged),
  then the object record (oid, geometry, `object_len`, `object_xxh64`, the source's per-cell sums, `writer_epoch`,
  `settle_ms`, the class check, `positions` (R9 E10: 0 everywhere, or on cluster EC volumes all `k'+m` bits or, when `m >= 2`, `k'+m-1` bits for a degraded settle; single-server tiers still refuse non-zero), `ppos` and `stripe_version` (R8, cluster EC only)) and a
  64-byte trailer that hashes both; `part_open_ec` refuses a granule that does not lie inside the object's data in index
  order (a fuzz finding: a count alone let a 536-byte file walk 10^8 granules); the open fails on an `.ec` and a `.part` of
  one name with no intent, an `.ec` without `requires=tier`, and a record whose class check failed. `tests/test_ecpart.c`
  (mutants in the Makefile), `tests/fuzz/fuzz_ecpart.c`. `src/eccache.c`, the read seam: `ec_granule_read` (reached from
  `granule_read`, the only door to granule bytes of a settled part) takes a granule's bytes from a cache entry keyed
  (oid, offset), filled by one read of the object's byte range and CHECKED THERE against the record's sums, whatever
  `verify_checksums` says, then decoded from the pinned entry with `verify=false`; a hit whose length or crc differs from
  the granule's is CORRUPT; a damaged cell is rebuilt from the other positions (a crc mismatch reads once more as whole
  cells); an error with a store DOWN and fewer than k' positions left is `TSDB_ERR_UNAVAILABLE`, a lost object CORRUPT naming
  the granule. A byte budget (`cache_mb`, 0: 10% of RAM) with LRU, an LRU of open objects under an fd budget (pinned ones
  never closed); the cache mutex is a leaf, never held across I/O. Statistics count an `.ec` part's bytes
  (`eccache_part_bytes`) and its residency (`eccache_resident`). `src/ecswap.c`: the swap, intent v4, below under "Settled
  parts". `src/ecskip.h`: `part_merge_barrier` (an `.ec` or a `settling` part). `src/eckeep.c`: `settled_*.part`, the source
  a swap renamed, is a graveyard kind (`GY_SETTLED`) kept for `keep_s` counted from the `.ec` record's `settle_ms` (never
  an mtime: a rename keeps it, and a restart would find every file due) and until its digest matched. The digest (one thread
  per engine, nice 19, `eckeep_digest_mb_s`) reads the object whole, every cell checked, and compares its xxh64 and the
  `settled_` file's with the record's; every `settled_` file is digested again at each open before any is released; a store
  that is not UP holds it, never "matches" by reading around. A mismatch sets `db->diverged`, and the `route()` family
  (`eng_refused`) answers `TSDB_ERR_UNAVAILABLE` for the volume until a restart, an in-process reopen carrying the flag
  (D5). `tests/test_tier.c`, `test_seam.c`, `test_ecskip.c`, `test_ecswap.c`, `test_keep.c`, `test_ecnames.c` (every R7
  file name against every predicate, `make NO_EC=1`), `test_settle.c`, `test_settle_oracle.c`, `test_ecgc.c`, each with
  its planted bugs (`--mutant NAME`, a Makefile loop that requires each to fail). A test that cannot run without the codec
  prints that it is skipped. A reader resolves a listed name (`open_listed_part`, `src/manifest.c`) as itself, `retired_` or, for a
  `.part`, `settled_` (a swap renames before it publishes MANIFEST); listed parts under no name at every attempt for one
  follower patience are `TSDB_ERR_CORRUPT` (an open fails, a follower keeps its view), never an empty view
  (`test_tier --only rosettle`, mutants `rosettledfallback roemptyview rogonereset`).
- `src/scrub.[ch]`, `server/scrubd.[ch]` (R12 `r12-young`; E25, §5.9, D4, D7, D27): cluster-only young-part and `.ec`
  scrubber. `eng_scrub_step` (`src/scrub.c`) verifies every granule checksum, index hash, footer hash, and `.ec` object
  record/trailer via `pread` (never touching `p->map`, so EIO never raises `SIGBUS`), holding a part reference and no
  engine lock across reads, skipping merged-away parts. `server/scrubd.c` runs one background thread per server walking
  held volumes paced to `scrub_mb_s` (live-updated via `cluster_add_settings_watch`), persisting advisory progress in
  `v<N>/SCRUB` (tracks `(st_dev, st_ino)` so snapshot installs/resets clear stale damage; re-scrubs a previously damaged
  part first on restart), calling `part_mark_payload` + setting `CL_HEALTH_DAMAGED` (lock-free `dmg_map` / `min_isr_held`
  atomics), leaving the ISR in `server/repld.c` only when remaining ISR `>= min_isr`, and exporting
  `tsdb_young_scrub_*` metrics via `creport`. `tests/test_scrub.c`, `test_cluster youngscrub`, `make scrub-mutants`
  (`youngskipgranule`, `youngmmap`, `youngleavebelow`).
- `src/disk.[ch]` (R13 `r13-disk`, `r13-adopt`; E47, E58, §15.1, D11): block-device class detection (`disk_detect` via
  `/sys/dev/block`, recursing dm/md `slaves/`, PCIe `nvme*` -> `nvme`, `queue/rotational` 0 -> `ssd`, 1 -> `hdd`; refuses
  anonymous/mixed/loop/btrfs/remote devices asking for explicit `:CLASS`), 100×4 KiB `fdatasync` latency probe (warns
  above 2 ms on fast classes), `<disk>/DISK` metadata (encode/parse with checksum, atomic `disk_init2`, `disk_bind`,
  `disk_rebind_locked` via `DISK.tmp -> fsync -> rename -> dir fsync` under exclusive `flock`), and `tsdb disk
  init|show` in `tools/tsdb-cli.c`. `tests/test_disks.c` (against `tests/data/fake-sys/` + `crashfs` sweeps),
  `tests/fuzz/fuzz_disk.c`, `make disk-mutants` (`rotationalflip`, `bindtwice`).
- `src/ecsalvage.[ch]` (R14 `r14-salvage`; E15, §5.8, D26): cluster EC volume salvage. `ec_salvage_leader` inspects
  listed `.ec` parts via `pos_fn`, refuses `OUT` holders or parts with a local `settled_*.part` copy unless `--force`,
  serializes with `MK_UNSETTLE` via `jr_serial` and `unsettle_hold_pos`, commits `MK_DROP_OBJ = 15`, retires lost `.ec`
  parts via `ec_swap_salvage_at` (`ecgc_retire_locked_at` gated on all replicas applying past `MK_DROP_OBJ`, logging a
  warning when a dropped part shadowed lower blocks), and `ec_salvage_apply` applies committed `MK_DROP_OBJ` on
  followers and replay. Crash point `CP_SALVAGE_AFTER_MARKER` (`salvage-after-marker`); `CLUSTER_OP_VOLUME_SALVAGE = 27`
  (`tsdb cluster volume salvage`); `test_cluster salvage`, `make salvage-mutants` (`salvageheard`, `salvagenotlost`,
  `salvagestop`).
- `server/creport.[ch]` (R14 `r14-report`, `r14-progress`; §14.4, D22, D23): cluster heartbeat-section registry
  (`creport_section` / `creport_sec_encode_all` / `creport_sec_decode_into`) and cluster Prometheus metrics registry
  (`creport_metric_collector`, rendering immutable snapshots off cluster locks in `server/metrics.c`, exporting 55
  cluster families documented in `docs/metrics.md`), plus `HBS_PROGRESS` (per-volume snapshot/stripe-fill bytes done
  and total, 15-minute stall detection, settle backlog count/oldest age, scrub age, and per-store drain bytes). Compiled
  twice (`creport.o` pure registry; `creport_drv.o` with `-DCREPORT_DRV_ONLY` for `creport_repld_lag`). `test_cluster
  metrics progress`, `make report-mutants` (`metricstale`, `sectionsdrop`), `make progress-mutants` (`progressfrozen`,
  `progressnototal`).
- `src/chunkscrub.[ch]` (per-store background chunk scrubber; R12, r12-chunk, E25, E26, §5.9): walks every volume's
  chunks per store verifying header/size/sums/footer and every cell's xxh64 (`chunk_rd_scrub_ex`), paced to `scrub_mb_s`
  (default 50 MiB/s) within `scrub_days` (default 14 d), paused during heals/fills (`sfill`), remote chunk reads
  (`CHUNKR`), and put bursts (`CHUNKB`). Advisory `<store>/SCRUB` cursor persisted via tmp/fsync/rename/dir-fsync on an
  independent store dirfd; missing or corrupt `SCRUB` logs and restarts cleanly. Damaged chunks (including EIO, never
  clean) are reported once per pass via `CS_OP_DAMAGED` on R8's `CHUNK` link to the volume leader
  (`server/chunksrv_cluster.c`, `server/chunkpeer_cluster.c`; leader-side cell repair orchestration belongs to the
  separate repair track); UTC-day damage above `scrub_out_count` (default 8) marks
  the store `CHUNK_STORE_DOWN_DAMAGED` locally (`chunk_be_mark_down`, `chunk_be_open_store` returns NULL so reads decode
  around it and puts/lists/deletes/heals skip it) and suspends further walking of the failing store. Heartbeat section `CREPORT_SEC_CHUNKSCRUB` (9) and Prometheus metrics
  `tsdb_chunk_scrub_*` (`docs/metrics.md`). Test knobs `TSDB_CHUNKSCRUB_TEST` and `TSDB_CHUNKSCRUB_MUTANT`
  (`TSDB_TEST_HOOKS`). `tests/test_chunkscrub.c`, `make chunkscrub-mutants`
  (`scrubskipcell scrubeioclean scrubrestart`), `test_cluster scrub`.
- `server/chunkrepair.[ch]` (volume-leader chunk repair; R12, r12-repair, E11, E14, E25, E26, §5.9, D5, D9): bounded,
  deduped `(volume, oid, pos)` repair queue with per-target-node serialization, exponential-backoff retries on
  transient `UNAVAILABLE`/`FAILED`, and a bounded post-failure cooldown per `(volume, oid, pos)` (default 30 s) so
  repeated read/scrub hits on a broken chunk do not storm peers; fed by `CS_OP_DAMAGED` (`cp_damaged_srv`) and
  read-path bad survivors (`chunkpeer.on_damaged`, skipping `META_STRIPE_FILLING` positions). Verifies live /
  not-retired / not-pending-`MK_GC` (`ecgc_oid_is_live`) before decoding and again right before the replace-put under
  `ecgc_oid_lock` (shared with `ecgcmk` `delete_cluster_object`, D9; both `oid_mu` and the engine ref are released
  before `net_put`). Decodes from `k` sum-verified survivors via `iso_rs`, checks every rebuilt cell against the object
  record's `sums` (E26; `< k` good with damaged survivors counts `unrecoverable`, emits a health log line, and writes
  nothing), and sends a v2 replace-put (`CS_PUT_MAGIC_V2`, `CS_PUT_F_REPLACE`: preserves `hdr_epoch = writer_epoch`
  under leader's pinned `fence_epoch`, refuses open/commit unless the target chunk file still exists under `st->mu` so
  late puts never resurrect deleted chunks or duplicate across stores, and runs `chunk_rd_scrub` read-back before
  `PUT_OK`). Exports
  `tsdb_chunk_repairs_total{result}`, `tsdb_chunk_repair_bytes_total`, and `tsdb_chunk_repair_queue_depth`. Test hooks
  `TSDB_REPAIR_MUTANT` and `TSDB_REPAIR_TEST=pause_before_put=PATH` (`TSDB_TEST_HOOKS`). `tests/test_chunkrepair.c`,
  `test_cluster scrubrepair`, `make repair-mutants` (`repairnolive repairnosums repairownepoch`).
- `server/chunksrv.[ch]`, `server/chunksrv_cluster.c` (R8 D9-D11, E14, E26, E27): the chunk server, a peerlink of its own on
  every cluster member with kinds `PL_KIND_CHUNK` (6, requests and answers, worked by 4 FIFO workers) and `PL_KIND_CHUNKB`
  (7, puts as bulk files under `--chunk-rate-mb-s`; the link's callbacks only queue, a put thread per peer does the store
  I/O (peerlink.h:24-26), and the put queue is bounded per peer at 16 MiB, with a 32 MiB shared request queue). Every epoch-bearing request raises the volume's fence first
  (E14; read-only `CS_OP_LIST` with `epoch == 0`, as sent by `sreconcile` and `ecgc`, skips `cs_see` so listing does not raise an unsure `EPOCH` as a side effect); an unsure store is raised only from `chunksrv_epoch_source` (`chunkpeer_epoch_source`, D9), and then to
  max(source, backend fence, every sure store's epoch), never from a request. LIST pages never split the copies of one
  (oid, pos). `chunksrv_cluster.c` opens the chunk stores selected by `server/disks.[ch]` (`<disk>/chunks/` of capacity
  disks, or of fast disks on servers without capacity disks unless `--role compute`; ordered by `<state-dir>/DISKS` with
  a `NULL` `CHUNK_STORE_DOWN_MISSING` slot for temporarily missing configured chunk disks so `hash % n` placement stays
  stable and reads answer `UNAVAILABLE`), listens once a member, follows the
  members (`chunksrv_keep_peers` stops those that left); EC cluster volumes are production in 0.11.0 (no `--ec-experimental`
  flag). `TSDB_CHUNKSRV_TEST` is its test hook for `test_cluster chunksrv`. `tests/test_chunksrv.c` (mutants
  `chunknofence chunkselfraise putokearly nocellcheck storeforeign nometacheck sumsonly noreqcheck noopmatch norespcheck
  nogiveup listnograce`; in tsdbd `TSDB_CHUNKSRV_MUTANT`), `test_peerlink chunk`, fuzz-replframe mode 9. The client side:
  a call or a remote put gives up once its thread's abandon flag is up (`call_over`: `cur_abandon`, looked at every 50 ms,
  since nobody signals it), and READ, SUMS, EPOCH, LIST, DEL and DEL_REL (`op_fails_fast`) wait for a dead link only a
  short grace counted from the drop (`CS_READ_DOWN_MS`), never their whole timeout; a new op whose caller must not hang on
  one dead member belongs there. Open: a store that hangs (not fails) in
  fdatasync holds the backend's fence mutex and stalls every request (R13's health domains).
- `src/chunkmove.[ch]` (R13 `r13-lmove`; E50, §15.3, D18): local chunk moves between two stores of one backend
  (`chunk_move(be, id, from, to, opts)`): raises the volume's fence on `to` first (refuses `CHUNK_ERR_EPOCH_UNSURE`),
  copies cells paced to `balance_mb_s` (falling back to `rebuild_mb_s`, then 50 MiB/s) into `tmp_*` on `to`, writes
  tail and fsyncs `tmp_*` outside the per-`(volume, oid)` stripe lock (`oid_mu`), then under `oid_mu` verifies source
  `(st_dev, st_ino)` unchanged (aborting on concurrent `MK_GC` delete, retrying on `r12-repair` replace-put), commits
  rename + dir fsync (`defer_loc`), verifies every cell on `to` against its sums (unlinking corrupt target on failure),
  updates the local off-primary index (`loc_tab`), and unlinks the source + fsyncs its directory. Start-time dedupe in
  `src/chunkstore.c` (`be_open_dedupe`, enabled when `chunk_be_opts.store_pref` is set) verifies duplicate copies at
  open, keeps the whole copy on the preferred store (capacity over fast / drain target), drops damaged copies, and
  leaves all-damaged copies intact. Background local drain driver in `server/disks.c` (`disks_drain_start`/`stop`,
  `disks_mark_draining`) drains E50 fast-disk chunk stores when capacity disks are present (and prepares runtime drain
  for `r13-dev`), skips draining stores for new puts in `server/chunksrv.c` and `server/sfill.c`, reports
  `drain_bytes_left` via `r14-progress`'s `HBS_PROGRESS` callback, emits `warn=drain_no_space` in `HBS_DISKS` and
  `tsdb_disk_drain_*` / `tsdb_chunk_peerlink_bytes_total` / `tsdb_chunk_srv_bytes_total` metrics (`docs/metrics.md`),
  and skips unsure-EPOCH volumes with exponential backoff instead of stalling other volumes. Test knobs:
  `TSDB_LMOVE_MUTANT` (`moveunlinkfirst`, `movekeepwrong`) and `TSDB_DRAIN_RATE_BPS` (`TSDB_TEST_HOOKS`).
  `tests/test_chunkmove.c`, `make lmove-mutants`, `test_cluster hddadd`.
- `server/disks.[ch]` (R13 `r13-start`; E47-E49, E58, D11-D13): `--disk PATH[:CLASS]` (repeatable, `storage.disks`),
  `--role compute|storage|both` (`cluster.role`), `--allow-shared-device` (`cluster.allow.shared.device`, warns on health
  and `tsdb_disk_shared_device`), replacing `--chunk-dir` and `tsdb chunk-store init`. In cluster mode `--dir` is a disk
  too (uses its `DISK` metadata class without `/sys` detection, with a warning; missing `DISK` on `--dir` refuses the
  start). Two-phase startup: `disks_prepare()` checks `st_dev` against `/`, `--state-dir` and sibling `--disk` paths,
  probes `flock` and `<state-dir>/NODE` ownership before `tsdb_open`, loads `DISK` (`src/disk.h`) and `<state-dir>/DISKS`
  (pinning the primary disk when `--dir` is omitted, and reporting known missing secondary stores `DOWN` instead of new);
  `disks_start()` verifies cluster/node ownership and non-`DESTROYED` state against `DISK` and the initial metadata copy
  (`cluster_initial_disk_lookup`), refuses explicit `:CLASS` mismatches naming both, logs/counts `/sys` detection
  disagreement (`tsdb_disk_class_mismatch`), binds unbound disks (`disk_bind`), and exports metrics. `disks_creport_register()`
  registers `HBS_DISKS` (`creport` section 12) in `cluster_start()` for all members including witnesses. The Raft leader
  proposes `STORE_ADD` for unknown `UP` store ids and `MEMBER_ROLE` on role change.
  `test_cluster disks`, `make disks-mutants` (`TSDB_DISKS_MUTANT`: `nodevcheck classsilent missingasnew
  syncrefuses`).
  R13 `r13-fault` (E57, `docs/design-cluster-data.md` §15.6, `PLAN.md` D16): `disk_probe_*` runs one `health.c`
  `O_DIRECT` probe domain per present `--disk` (`down_ms` tracks `disk_stall_s` via `tsdb_health_set_down_ms`,
  `probe_hold_locked`/`probe_users` drain active probe callers before `disk_probe_stop` closes `probe_h`); a `DOWN`
  fast disk deposes/quiesces only the volumes on that disk (`repld_disk_down`) without exiting the process, and
  `DOWN -> RECOVERING` reopens them from disk (`cvol_disk_reopen`, `cvol_disk_reopen_refused` for disk-down refusals
  only) to rejoin ISR; chunk stores mark `DOWN_IOERR`/`DOWN_STALLED` on EIO/ENOSPC or probe `DOWN`, route new puts to
  surviving UP stores, and serve `PL_KIND_CHUNK` through bounded per-store worker pools scaled by disk class (`:hdd` 2 /
  2 MiB, `:ssd` 8 / 16 MiB, `:nvme` 16 / 16 MiB, legacy 4 / 4 MiB; routing non-UP stores to the shared pool so hung
  disks never starve other stores or pause the shared link) backed by a bounded refcounted LRU cache (`rdc_mu` leaf) of
  verified filesystem `chunk_rd` handles; `HBS_DISKS` carries live per-store
  state and `tsdb_disk_state{store,class}` is exported via `creport`.
  Tests: `test_chunksrv` (`test_spool_fallback`), `test_cluster diskstall diskeio`, `make diskfault-mutants`
  (`TSDB_DISKS_MUTANT`: `stallexit stallnoresign storeeioexit`).
  R13 `r13-fill` (E30, E50, E53, `docs/design-cluster-data.md` §15.4, `PLAN.md` D17): `disk_usage_*` runs one
  refcounted, detachable 256 KiB worker per present UP disk (skipping non-UP/stalled disks, bounded 500 ms stop)
  sampling bytes by use (`young`, `retained`, `retired`, `local`, `index`, `chunks`; O(1) `statvfs` for chunks on
  dedicated disks) every 10 s (`TSDB_DISK_USAGE_MS` / `TSDB_DISK_USAGE_FILE` supporting `<pct> <pct>`, `bytes`,
  `phantom`, `size` under `TSDB_TEST_HOOKS`), reporting `HBS_DISKS` v3 with 7-day young peak and fill flags
  (`75%` `warn=filling`, `80%` `warn=move_needed` + placement exclusion, `90%` `warn=full` with hysteresis `< high - 2`
  scoped ONLY to volumes on the full disk via `disks_vol_full` / `RW_ACK_FULL` -> `TSDB_WHY_FULL`, while volumes on
  other disks of the same server write on). At `>= 90%`, `eng_set_disk_full` releases matched retired settle copies
  immediately (`src/eckeep.c`), holds non-shrinking merges while allowing TTL rewrites and tombstone merges
  (`src/merge.c`) and lets `src/ecpolicy.c` settle unmerged/level-0 keys out of FULL; chunk stores past the cluster
  fill mark / shared young reserve soft-refuse regular puts with `CHUNK_ERR_FULL` (store stays `UP`) while local
  rebuilds (`server/sfill.c`) and remote repairs (`CS_PUT_F_REPLACE`) stay allowed up to 95%. Exports
  `tsdb_disk_bytes{store,class,use}`, `tsdb_disk_size_bytes{store,class}`, `tsdb_volume_full{volume}`, local
  `disk.<id>.*` / `vol.<N>.early_releases` / `vol.<N>.merges_held` and Raft leader `cluster.disks.<class>.*` in STATUS.
  Tests: `test_chunksrv` (`test_fill_mark`), `test_cluster diskfill`, `make diskfill-mutants`
  (`TSDB_DISKS_MUTANT`: `waldecimal fullall fullmergeon fullnorelease`).
  R13 `r13-dev` (E12, E27, E54, `docs/design-cluster-data.md` §5.5, §15.6, `PLAN.md` D6/D19): per-disk `DOWN`/`OUT`
  timers on the Raft leader (`server/cluster.c` `propose_disks`, respecting `hold_until_ms`, mass-OUT guard,
  `failstop_out_s`, `rebuild_after_s`, and immediate `OUT` on `HBS_DISK_DF_DAMAGED` from `r12-chunk` daily damage >
  `scrub_out_count`, carried in `HBS_DISKS` v3 `dev_flags` byte `e[94]`); returning stores before `OUT` attach via
  `chunk_be_attach_cluster` (`src/chunkheal.c`, fences raised durably before `CHUNK_STORE_REPLACING`) and promote to
  `UP` via `chunk_be_promote_up` once `sreconcile` completes cleanly; capacity store `OUT` rebuilds chunks locally onto
  sibling UP capacity stores below fill mark via `sfill_enqueue_obj_store` (never onto fast disks, E50; parks on
  `waiting_room` and lets `place.c` evict off-node when no local capacity room exists); fast-disk `OUT` or class change
  to `hdd` rebuilds log replicas (`dev_fast_rebuild_duty`, endangered-first, `CL_VOLCMD_DROP_MEMBER` nomove +
  `REPLICA_RESET` onto a sibling fast disk with room, or `cmove_start_auto` off-node, never lowering ISR below
  `min_isr`); operator admin ops `CLUSTER_OP_DISK_OUT=23` (readable chunk stores drain locally via `r13-lmove`),
  `CLUSTER_OP_DISK_REPLACE=24` (marks `DESTROYED` and adopts newly initialised replacement disk on a background worker),
  `CLUSTER_OP_DISK_CLASS=25` (`STORE_CLASS`, triggering drains/rebuilds) exposed as `tsdb cluster disk out|replace|class`
  in `tools/cluster-cli.c`. `disk replace` refuses an OUT store whose node, heard fresh, still reports a local drain (`HBS_DISK_DF_DRAINING`) or
  has not yet reported the store OUT (`cl_disk_drain_busy`): destroying it would drop the chunks not copied yet; `--force`
  (a flags word, body 24 bytes; `cluster_disk_replace_encode`) destroys it anyway, a DOWN or unheard store is replaced at
  once; `test_cluster diskout` (steps 5b, 7b, mutant `replacenodrain` in `make diskout-mutants`). Tests: `test_cluster diskout`, `test_sreconcile` (`test_out_no_room_parking`),
  `test-cluster-cli`, `make diskout-mutants` (`TSDB_DISKS_MUTANT`: `devoutnohold rebuildtofast damagenoout`).
  R13 `r13-adopt` (E54, `docs/design-cluster-data.md` §15.6, `PLAN.md` D20): `tsdbd --adopt OLD` (`cluster.adopt` in
  `server/tsdbd_keys.h` and `docs/config.md`) accepts `OLD`'s disks at startup as pending adoption (holding their
  exclusive `flock`, serving zero chunk stores or log replicas, never writing to them or pinning them as engine root —
  pinning `<state-dir>/engine` via `primary state-engine` in `<state-dir>/DISKS` when all disks are pending — and
  advertising `adopt_old`/`adopt_chunk_stores` in `HBS_DISKS` v4 while emitting v3 when `adopt_old == 0`); `cnode.c`
  refuses `node replace OLD NEW` while `OLD` is still heard (`adoptheard`), `place.c` skips pending-adoption members,
  and `cl_member_adopt_pending` blocks replace completion until `NEW` is heard fresh with `adopt_old == 0` and every
  adopted `store_id` transferred via `META_OP_STORE_ADD` (`server/meta.c`, guarded by `MUT(73)` `storeadoptany` and
  `meta_check_step`). Once `node replace OLD NEW` commits, `disks_try_adopt` atomically rebinds each `DISK` via
  `disk_rebind_locked` (`src/disk.c`, `DISK.tmp -> fsync -> rename -> dir fsync`, crashfs-swept in `test_disks`),
  sets aside `OLD`'s `v<N>`/`.old`/`.snap` log dirs as `v<N>.stale-<rid>` before `cvol` sees the disk (gap 14, also
  recovered pre-`cvol_start` in `disks_start` after `TSDB_ADOPT_CRASH_AT=after_rebind`), attaches chunk stores raising
  fences before install (`chunk_be_see_epoch_for_attach`, `src/chunkstore.c`/`src/chunkheal.c`, tested in
  `test_chunk_heal`), and reconciles via `sfill`/`sreconcile` (`CHUNK_LIST`) with `< 1%` peer chunk copy.
  Tests: `test_disks` (`disk_rebind` + crashfs), `test_chunk_heal` (`attach_cluster_all_null`), `test_meta` +
  `meta_mutants.sh` (`67`/`73`), `test_cluster adopt`, `make adopt-mutants` (`TSDB_DISKS_MUTANT`: `adoptheard
  adoptlogdir adoptnorebind`).
- `server/chunkpeer.[ch]`, `server/chunkpeer_cluster.c` (R8 r8f/r8k): `coldops_peer`, the `cold_ops` implementation for
  cluster EC volumes (`requires=tier,ec` set by `chunkpeer_cluster_prepare` before `cvol` open). `put_stream` stages each
  position as an unlinked temporary (`mkstemp` + `unlink`, sums then cells), writes the leader's own position locally
  and sends others over `CHUNKB`, comparing every `PUT_OK`'s `cs_put_answer_hash` (no degraded settle in R8: E10 is
  R9's); `obj_open`/`obj_read` fan out per position on detached threads (`k' + 200 ms` grace, `UNAVAILABLE` vs `CORRUPT`
  per E15); `del` (R7 queue/sweep) refuses on cluster volumes while `del_gc` sends `CHUNK_DEL` only with a committed
  `MK_GC` position (`mk_pos > 0`); `see_epoch` / `writable` re-check unfenced or unsure members at most once a second.
  Epoch provider: `coldvol.lead_epoch` when leading (set at attach and `wal_open`, so a deposed leader with a current
  copy still puts/deletes at its own epoch and is fenced), else `chunkpeer_epoch` (copy's epoch); `chunkpeer_epoch_source`
  answers only while `cluster_copy_caught_up_at()`. `chunksrv_cluster_hold`/`release` guard shutdown. R9 (r9-whole, D10)
  adds `obj_open_ver` (reads pre-barrier `< V` objects at a `FILLING` position from UP `prev` A, else treats as
  `CHUNK_ST_DOWN` erasure unless B reported the object filled for `(pos, set_ver)`; `eccache_reopen_vol` and filled-table
  purge run on stripe transitions), `CS_OP_DEL_REL` with server-side `cp_rel_guard`, and `CP_WHOLE_PROPOSED` /
  `CP_RELEASE_GC`. `tests/test_chunkpeer.c`
  (mutants `ownepoch nosumcmp staleraise delbeforegc sticky unsuredown hedgeall noavoid hedgecorrupt readfromfilling
  putnoflag`: a put's pool threads take over the settle's abandon flag and give it back), `tests/test_sfill.c`
  (mutants `fillnocheck fillfewerk fillsurvivortrust wholeearly`), `test_cluster ecbasic|ec16|ecwhole`,
  `make chunkpeer-mutants` (`ownepoch staleraise`), and `make whole-mutants` (`wholeearly releasenomark readfromfilling`).
- `src/ecdiverge.[ch]` (R8 r8i; D8, D23, E26): durable `DIVERGED` file in the volume directory (48-byte offset-bound
  xxh64 records, torn tail cut after `tail_confirm`, damage fails open, `fdatasync` + `eng_sync_dir` on first record
  before `db->diverged` is visible, fail-stop on write/sync error), read by `ecdiverge_open` before any engine thread
  starts. `tsdb DIR volume diverged [--clear]` prints or clears it (refused with `TSDB_ERR_LOCKED` while open, and with
  `TSDB_ERR_INVALID` on cluster volumes `META_REQ_CLUSTER`; use `tsdb cluster replica reset` to rebuild the replica instead). In `server/tsdbd.c`, one path
  `vol_diverged()` (`tsdb_volume_diverged` OR `dom.vol[v].diverged`), checked first in `vol_health`, drives `STATUS`,
  `UNAVAILABLE` (`TSDB_WHY_DIVERGED`, 60 s retry), `TOPOLOGY` and `tsdb_volume_diverged` metric (root volume included);
  `server/repld.c` stops a diverged replicated volume (`vol_fail`, leaves ISR, leader deposed) and `server/cvol.c`
  `on_report` sets `CL_HEALTH_LOCAL_FAULT` from the first heartbeat. `tests/test_diverge.c` (mutants `nocorrupt seed0
  nocut notailconfirm readerrend nofail nodirsync nofdatasync metaopen`), `fuzz_diverge`, `test_keep` (`divergemem`,
  `clearcluster`), `test_cluster diverged` (`TSDB_REPLD_TEST=plantdiverge`, `repld_mutants` `divergeisr`),
  `test_cli_diverged.sh`.
- `server/margins.[ch]` (R8 r8o; E15, E24): `margins_of` computes `young_margin` (`nisr - 1`, omitted for shared volumes)
  and, for EC volumes, `settled_margin` (present stripe positions minus `k`, counting UP/DRAINING members not declared
  destroyed) and `settled_state` (`ok`, `unavailable`, `corrupt`, `lost`). Exposed in `STATUS` and metrics
  (`tsdb_volume_young_margin`, `tsdb_volume_settled_margin`, `tsdb_volume_settled_state`, `tsdb_volume_margins_missing`;
  TOPOLOGY waits for protocol 16). `TSDB_WHY_LOST` = 18 (`TSDB_RETRY_MAX_MS`, never retried by the four clients).
  `tests/test_margins.c` (mutants `marginoff youngrep lostasdown sharedcopies corruptfirst jepsenlost`), `test_cluster
  margins`, `make margin-mutants` (`marginoff youngrep lostasdown lostnowait youngcorrupt`).
- `connectors/pulsar/`: Apache Pulsar 5 IO sink (Java, a NAR) over the Java client; `mvn test` there needs
  build/tsdbd, `connectors/pulsar/test/integration.sh` runs Pulsar 5.0.0 in Podman with faults.
- `.claude/`: shared Claude Code setup. `settings.json` runs `hooks/guard-bash.sh` (refuses `pkill -f`,
  `killall`, `kill` with pid -1 or 0, `docker`) and `hooks/guard-push.sh` (refuses a push while unpushed
  commits carry a session link, or match a line of a private pattern file kept outside the repository,
  `~/.config/claude-private-patterns`: internal hosts and the like never reach GitHub); `skills/tsdb-tracks/` is how changes are built, reviewed, gated and merged
  with subagents; `skills/subagent-economy/` keeps those subagents cheap (detached runs, a waiter, checkpoints; build machines: one `SE_REMOTE`, or a fleet
  `SE_REMOTES="user@hostA:3 user@hostB:8:tag"` in its config.sh that bgrun.sh picks a free slot from, `make test-se-fleet`;
  copy it to `~/.claude/skills/` to use it in other projects); `skills/jepsen-review/` is the adversarial
  review of durability, recovery and failover code in the Jepsen style (claims, faults, histories, a checker,
  evidence); `skills/job-watchdog/` (with `agents/job-watchdog.md` and `subagent-economy/scripts/watchdog.sh`) checks the detached jobs hourly for ones that died or hang, stops a hung one by its own process group, fixes harness causes and reruns it; `agents/iso-waiter.md` waits on detached runs.
  A full test run and its failures: `skills/full-test-run/` (with `agents/gate-runner.md`) starts, follows and reports the weekly
  gate on Haiku: the scripts judge (`tools/gate-report.py`), and that agent may report a failure but never call one harmless or
  leave one out. `skills/debug-test-run/` sorts the failures of a red run into groups with one cause; `skills/debug-test-failure/`
  (a check that failed, a surviving mutant, a build), `skills/debug-crash/` (crash, sanitizer report, hang) and
  `skills/debug-jepsen/` (a violation, or a run that said INCONCLUSIVE three times) find the cause of one, on Opus, and end with
  one of four verdicts and the proof `debug-test-run/PROOF.md` asks for: made to happen at will, and gone with the change. Each
  runs as an agent of its own (`context: fork`) and hands over a patch; it never commits. Personal settings go in the ignored
  `.claude/settings.local.json`. `.githooks/commit-msg`: the commit rules for everyone (`make hooks`).
- `.github/workflows/release.yml`: a pushed tag `vX.Y.Z` (or Actions -> release -> Run workflow with an existing tag)
  builds the tarball from exactly the tag (`.github/scripts/release-build.sh`: make dist, dist-test,
  dist-check-sandybridge, dist-check-almalinux10), attests its provenance (only in a run from the tag: the
  attestation names the run's ref) and attaches it and its `.sha256` to the GitHub release
  (`.github/scripts/release-publish.sh`: curl and GITHUB_TOKEN, never gh; a draft until the assets are up, and left
  a draft when the runner had no AVX-512; a published release's files are replaced only with `replace`). The
  text is `docs/releases/vX.Y.Z.md`, else the CHANGELOG section (`tools/release-notes.sh`). `make test` runs
  `tests/test_release_notes.sh` and `tests/test_release_publish.py` (the API calls against a local mock).
- `tools/dump.c`: `tsdb export` / `import` (public API only), the stream of `docs/export-format.md`, which every
  later version must keep reading (`tests/data/export-v1.tsdbdump`, `tests/test_export.c`).
- Configuration files (`docs/config.md`): `tools/props.[ch]` is the `.properties` parser, `tools/cfg.[ch]` the table
  layer, `server/tsdbd_keys.h` the keys of tsdbd (one row per option of `opts[]` in `server/tsdbd.c`; a new option
  needs a row, with a key or with the reason it has none) and `cli_keys` in `tools/tsdb-cli.c` those of the CLI. The
  file's settings are spliced into argv in front of the real command line, so the program's own option parser stays the
  only reader and the command line wins. The tables of `docs/config.md` between the `keys:` markers are what
  `tsdbd --config-keys` and `tsdb --config-keys` print (`tests/test_config.sh` compares them; paste the output after
  a change). `tests/test_props.c` and `tests/fuzz/fuzz_props.c` test the parser. `storage.disks` (`--disk`),
  `cluster.role` (`--role`), `cluster.allow.shared.device`, and `cluster.adopt` are built in R13, and `storage.tiers`
  (`--tier`) and `storage.tier.cache` in R15.
- `src/compat_triple.h`, `server/statever.h`, `server/cupgrade.[ch]`, `server/cprepare.[ch]`, `tools/check-compat.sh`
  (`tests/data/compat.txt`, `tests/test_statever.c`, `tests/test_check_compat.sh`; P1): folded compat triple
  `(FORMAT_VERSION, META_SNAP_VERSION, PL_CL_VERSION)` (`13 15 15`, `tsdbd --compat`), `HELLO` v12 + `F_HELLO_REJECT`,
  `HBS_BUILD` (section `13`), `CLUSTER_VERSION` (`META_LEVEL` via `upgrade finish`), `tsdb_cluster_builds_mixed_seconds`,
  resumable `node prepare` Raft-leader duty (margin and voter-majority check, re-checked for READY with `prepared_unsafe` in `UPGRADE_STATUS` byte 3, hold, leadership/Raft hand-off, `balance.c` exclusion; mutants `preparenoquorum`, `make prepare-mutants`), `META_OP_COMPAT` (`upgrade finish` records the triple every member runs after an in-place window: the recorded triple changes by nothing else, and the op clears any prepare; `tests/upgrade/inplace.sh`, peer and level+peer builds; `make upgrade-window-mutants`: `finishnounheard finishnocompat`),
  read-only per-server state-file version preflight (`STATEVER_WINDOW_MSG`), and `tests/data/meta-snap-v15.bin`.
- `src/bkcut.[ch]`, `src/bkstore.[ch]`, `src/bkrenc.[ch]`, `server/bkcopy.[ch]`, `server/cbackup.[ch]`,
  `server/restore.[ch]`, `tools/bkexport.[ch]` (`tests/test_bkcut.c`, `tests/test_bkstore.c`, `tests/test_bkexport.c`,
  `tests/test_cbackup.c`: the Raft leader's side alone, the cluster around it faked; `tests/test_netimport.sh`; P2/P3): hard-linked cuts at commit point `P` (`CUT`), `BACKUP_PIN` + `ecgc_set_pinned_cb`
  suppressing `MK_GC` while pinned, content-keyed target store (`files/<xx>/<xxh64>-<size>` + decoded
  `objects/<oid>.part`, `MANIFEST` last), paced copy worker (`backup_max = 1`, `backup_mb_s = 100`), Raft-leader
  orchestrator (`backup`, `list`, `verify`, `delete`), disaster-recovery `restore-data` + `bkrenc_restore_vol`
  re-encoding into the target EC stripe before epoch-1 install, offline `backup export`, and `tsdb import --server`.
  Target format `BKS_VERSION` 2: every volume manifest and the metadata snapshot are content-named
  (`v<N>.<xxh64>.man`, `meta.<xxh64>.snap`, hash in `MANIFEST`), never overwritten, so a late attempt of a replaced worker
  cannot damage a finished backup (no lock on NFS); `bks_find_vol_man` picks the newest intact one whose files are on the
  target. A worker whose volume another node leads and whose copy made no step for `CB_SUPERSEDE_NS` is superseded (its PIN, resent
  with every command, carries bytes and a step counter from `bkcopy_progress`; one that goes on is left alone; `tsdb cluster backup status|abort PEER`); the CLI gives up only on 300 s of silence.
  An abort taken belongs to its proposal, not to the active backup: adopting that backup never clears it, a Raft
  leader acts on a backup only once an entry of its own term is applied, and only the finalizer of the current term
  writes `MANIFEST` (an abort is refused while one runs). Whether a cut can hold settled parts is `db->ec_cluster`,
  never the record's redundancy (an EC volume in REENCODE to replicas still has them; `test_cluster backupconv`). An
  install that answers UNAVAILABLE is dispatched again, `RESTORE_INSTALL_TRIES` in all (`test_cluster restore2`).
  A content file is copied only if it is a regular file of exactly the manifest's size, and the copy never reads past that
  size + 1 byte (the target may be written to after its verify; `test_cluster restorecopy`; `TSDB_BKEXPORT_TEST=nolink`
  makes `bkexport` copy instead of hard link; `bkexport_test_after_verify` grows target files between verify and copy, `test_bkexport` `grow`).
  `restore-data` takes volumes from
  the backup's `MANIFEST` (a partial backup needs `--id`; the others are named; `RESTORE_BEGIN` carries the source's
  `next_volume`, so a left-out number is never reused), and restores objects of a volume that is
  a replicas volume in the metadata as plain parts. Stale `v<N>.bkwork.bk-<id>` cut directories are swept at start.
- `server/clockinfo.[ch]` (`HBS_CLOCK` section `14`, read-only `adjtimex`, min-RTT 60 s peer offset estimator;
  `tests/test_clock.c`; P4), `tools/check-alerts.sh` (`dist/alerts/tsdb-cluster.rules.yml`, `tests/alerts/`), and
  `tools/release-gates.sh` (single-commit manifest runner + `--soak`; P6; an exit 1 of a jepsen or soak run is never rerun and
  stays failed until `--waive`d, a pass needs the planned `--seconds` and no `TSDBD`/`TSDB_CLI` override, run scratch under a short
  `/var/tmp/tsdb-rg-<uid>` path for the outagefs sockets, an exit 1 under any run id of the manifest fails every later `--status`, three harness
  errors lock a run until `--waive`; `tests/test_release_gates_rules.sh` (in `make test`) on a stub repository, `tests/test_release_gates.sh` the real runs).
  The soak (`jepsen_cluster --soak`, `tests/cluster/soak.sh`, `make soak-selftest`) checks more than its 32-key oracle: stream and bulk
  rows have values that are a function of (seed, series, ts) and the worker's ring of operations (acked, failed, in flight)
  says what a window of them may hold (`soak_rows_verify_vol`; windows stay above the retention cutoff and above what a
  forward clock jump raised `soak_clock_ceiling_ms` to), the `arch` series (no retention, written once) is read back whole
  and is what the restore comparison compares, and `TSDBD_TEST_DROP_INSERTS=N` (tsdbd drops acknowledged insert frames of 16
  rows or more) must fail it; the soak refuses to run with faults unless power and slow are eligible (`--crashfs`,
  `--outagefs`; soak.sh passes them);
  a scheduled operation that came due 3 s before the end or earlier gets its first turn even past the end (they share one
  thread; `tests/test_soakops.sh` 1b). The rows check reads below the worker's `tick_floor`, requires only rows above the
  retention cutoff of the end of the read, keeps a ring for the whole retention window and fails when a volume's check
  read no window; the soak's RSS check runs under crashfs too, whose directory-operation records are an arena compacted by
  `compact_dops` (its comment argues which records a power loss can still need: a durable rename only where an operation
  that is not durable, or a truncation not yet synced, lies behind it; `tests/test_crashfs.c` `manyops-rss`, and
  `differential`: random sequences must leave the same tree with compaction at every operation and with none, mutants
  `dropdir dropfile nochain droptsave droplive` via `CRASHFS_MUTANT`; TSDB_CRASHFS_SEQS=N for a longer run), its file
  records are reused, and a full table aborts the process loudly. The shim hooks glibc's fortified names too (`__openat_2`,
  `__open_2`, `__read_chk`, `__pread_chk`: what Ubuntu's compiler, `_FORTIFY_SOURCE` by default, calls for an open with
  flags known only at run time); without them CLOCK, LOSSY and TIERS were outside every power loss and EIO on such a
  machine, and inside them on AlmaLinux (`test_crashfs` `fortified`, mutant `nofort`; outagefs has them as well): a new
  hook needs its fortified twin. The `rebuild` fault's refused volume is excused for its member and volume only
  (`rebuild_excuse_*`), and its round is void, counted beside the rebuilt ones, when the metadata record no longer
  names the replica the round took (the cluster moves replicas by itself after a server was OUT); a member held down
  10 minutes or more must be OUT and then UP. The drift check (`soak_check_csv_internal`, `--soak-check-csv`) compares
  only samples of one server with the same roles (the last column of `resources.csv`: volumes held, volumes led, the
  metadata group's lead, counted from the first time in a life on), gives runs below 300 s 8 MiB, 32 descriptors and
  40 threads or 10%, whichever is more, and where the machine's transparent huge pages are `always` the soak's servers
  run without them. The rows check requires nothing within 2.2 s of the retention cutoff: a new leader's retention clock
  may run 2 s ahead (`RET_CLOCK_FAILOVER_MARGIN_MS`). Soak mutants: `leakseries` (tsdbd loses 4 MB a second,
  `TSDBD_TEST_LEAK_KB_S`), `lostwrite`, `noretention`, `nowindow`, honest `slowwrite`, `slowread`, `smallring`,
  `onlyrebuild`, `rebuildmoved` (its first rebuild round loses the replica to a move).
- `tools/`: CLI and benchmarks. `tests/`: tests; `tests/jepsen/`: the
  fault-injection harness and the `crashfs` LD_PRELOAD power-loss simulator.

## Invariants that are easy to break

- **Last write wins.** Among parts, a higher block number is newer; memtables
  are newer than every part. Block numbers are assigned, files renamed and parts
  listed in one step under `publish_lock` (`parts_publish`, `mt_flush`), the
  numbers from `block_take` and nowhere else.
  Allocating a block number anywhere else lets a merge span a part that is
  still in flight and resurrect older values. Because memtable rows rank above
  parts, a large insert, replace or delete registers its keys (`lw_fence`: a
  timestamp range per bucket of series) with `lw_enter` in the step that decides
  whether to flush the memtable, and leaves (`lw_leave`) as soon as its parts are
  published or failed; `mem_insert` waits on the cv of a fence that a row of its
  batch is inside, then checks `eng_check` before it appends (the large write's
  own publish may have failed the engine; `test_failstop`). Otherwise a small
  write acknowledged before the large write was visible would win over it
  (jepsen check 5; `test_lww_realtime`). The wait is reported through
  `tsdb_set_write_wait_hook` (the waiter, and once the large write's thread), so
  tsdbd starts extra workers (`test_fence_workers` in test_server). Never let a
  small write pass a fence registered after it began waiting: that fence's flush
  has run, and the anomaly is back (no ticket order; a stream of overlapping
  large writes can delay a small write as long as it lasts).
- **Merges** only combine adjacent block ranges within a partition. On equal
  keys the newest source wins.
- **Range tombstones** (deletes, replaces) live only in parts, never in the WAL
  or a memtable. A part's tombstones hide rows of lower block numbers in the
  same partition, never its own rows or memtable rows. Deletes flush the
  memtable first and commit their parts under `publish_lock` like a large
  insert; a replace commits tombstones and rows in one `parts_commit`. A
  granule a tombstone touches is decoded, never answered from its statistics.
  A merge output with no rows is kept as an empty part: its `wal_seq` stops a
  stale WAL segment from replaying deleted rows back. It goes (with a partition
  left with nothing else) only once every segment up to its `wal_seq` is
  unlinked and the directory synced (`wal_removed_synced`).
  A drop never overlaps a merge of its partition: `eng_drop_before` waits on `merged_cv` while a part of a partition
  it drops is `merging` (the merge names its output before it takes `db->lock`, so a drop between the two would
  acknowledge with the output still to be listed), and `ttl_select_locked` skips a partition with a merging part.
  `merge_commit_locked`'s dropped branch is a backstop: it retires the output by rename and directory fsync.
- **Retention** limits live in the append-only `RETENTION` file (beside
  `SERIES`). Retention "now" (`eng_now_ms`) never goes back, across opens too: the floor is `CLOCK` (src/retention.c,
  FNO's two-slot scheme), kept `RET_CLOCK_LEAD_MS` (10 s) ahead by the flusher (`ret_clock_tick`; never synced on the
  query path), stored exactly by a clean close (`ret_clock_close`, after every clock reader is joined), loaded at open
  (`clk_load` in `ret_open`, before recovery writes; both slots bad fail it); a writer's `eng_now_ms` never passes
  `clk_durable` (the clamp, wall clock; `ret_clock_clamp_test` under a test clock), so a slow flusher round or a clock
  step only delays expiry, and a failed store is logged, never fail-stop (now waits for the next store); the flusher
  reads the clock itself (an idle writer's CLOCK follows it); a replica stores its log clock exactly, flagged as log
  time, and never takes a writer's CLOCK; a cluster leader clamps `eng_now_ms` to its last committed `MK_NOW` bound
  (margin on wall clock, never on floor, so rapid failovers never drift) and backup cuts/restore/bkexport carry `CLOCK`
  (docs/tasks/retention-clock.md) (`tests/test_retclock.c`, crashfs at every step, mutants `noload nosync lower
  noclamp leadonfloor noheadroom fatal noexact nofailoverclamp failoverdrift`, plus `restorenoclock` in
  `restore-mutants`); queries clamp to
  the cutoff, merges drop expired rows, the merge thread drops whole expired
  partitions by retiring them. A query that reads before its start (TWA's
  carried-in reading) stops at the cutoff as well.
- **Snapshot windows.** Readers use the per-part entry windows of their
  snapshot (`sn.gi`/`sn.gj`, `snap_find`), also to step to granules outside
  their range; never `part_find` on `sn.parts`: granules a tombstone touches
  were moved to mem runs with their live rows, and a direct lookup sees them
  twice, deleted rows included. New granule statistics must be computed by the
  part writer (merges re-encode every granule a tombstone touched) and read only
  through these windows.
- **Inserts are all or nothing.** All parts of one insert are written pending,
  then committed through an intent file (`parts_commit`). Never publish them one
  by one. The open's roll-forward (`intents_recover`) fsyncs the directory after an intent it rolls forward, renamed
  by this open or not (final names seen at open may be in the page cache only), and before it unlinks the intent:
  unsynced directory operations reach the disk in any order, and an unlink kept with a rename lost leaves the insert
  half there (`tests/test_intents.c`, crashfs with `CRASHFS_TEAR`; mutant `unlinkfirst`).
  **Another process may have the same pid** (always 1 in a container), and `tmp_<pid>_<counter>` and
  `txn_<pid>_<counter>` count from 0 in each. So an open syncs the directory once it has removed the old temporaries and
  intents and before it names anything (the end of `load_parts`), and the roll-forward never renames a temporary over a
  final name that is there: that intent has published its part, and the temporary is another process's. The recoveries of a
  settle, a re-encode, a cold apply and an unsettle (`foreign_tmp`, src/ecswap.c) look at the `retired_` name as well. A
  lookup of a recovery that fails is never "not there", and a leftover that cannot be removed fails the open, unless it is a
  directory (mutants `noopensync`, `eioasgone`; `overwrite` in `test_intents` and `test_ecswap`).
  **Drops are atomic too** (`drop_retire_parts_locked`, part.c "atomic drops"): `tsdb_drop_before`, the TTL drop of the
  merge thread (one intent per pass) and a replica's DROP write a drop intent (`tsdb-drop 1 <n>`, the part names, under
  a `txn_` name) and sync it and the directory before the first `retired_` rename, unlink it only after the directory
  fsync that follows the renames, and `intents_recover` rolls a whole one forward (an `.ec` name to `retired_<name>.ec`,
  before the listing and ecgc's sweep) in a second pass, after every insert and settle-swap intent: a drop does not wait
  for a settle, and a swap rolled forward hands the drop its `.ec` (a listed source found `settled_` is retired through
  its `.ec`); a torn one retired nothing; one whose checksum holds but names no part (MANIFEST, a path), or an existence
  check that fails with EIO, fails the open. The renames still go in block order, oldest first
  (the TTL drop went newest first): a prefix keeps every key at its newest value. `drop_retire` prepares the intent
  (write, `fdatasync`, and pre-rename directory `fsync`) outside `latest_rw` and `db->lock` (`drop_intent_prepare`)
  after waiting for in-flight merges, re-encodes, and active standalone publishers touching partitions `<= ts`
  (`db->drop_settled` blocks new standalone publishers touching those partitions while readers, writes to newer
  partitions, and R7 1-to-1 settle swaps run unblocked), then takes `latest_rw` and `db->lock` for the part-set check
  and renames (retrying on a concurrent settle swap); `ttl_select_locked` still runs `drop_retire_parts_locked` under
  `db->lock`. A failed intent write (a full disk: a drop of two parts or more
  needs a new file) fails just the call, except for `tsdb_drop_before` on a leader or a replica (the DROP marker is in
  the log, `drop_marker_logged`): fail-stop; a retention pass logs no marker and is never fail-stop there.
  `tests/test_drops.c` (kill, crashfs for the drop, the open and the retention drop, beside a swap intent, bad names,
  EIO, a full disk; mutants `nointent nosync unlinkfirst ttlreverse skipec dropfirst nosettled two ttlunlinkfirst
  novalidate eioasgone ttlfailstop`).
- **Durability.** A new file is durable after fsync of the file and of its
  directory; a rename after fsync of the directory. In sync mode
  (`wal_sync_ms = 0`) a memtable row is visible to queries only once the WAL is
  synced up to it (`mt_collect` with `visible`).
  **What a start finds is not durable because it can be read** (`src/ondisk.[ch]`): a process killed before its sync
  left dirty pages, one that stopped on a failed sync left clean ones that no later sync writes or reports. Every file
  that a writer's or a replica's open, or tsdbd's own start, reads and relies on goes through `ondisk_file` first
  (fdatasync, then `posix_fadvise(DONTNEED)`, then the caller reads), every directory whose names it relies on through
  `ondisk_dir` or `ondisk_parent`; a failure is `TSDB_ERR_IO` with a line naming the file and fails the open. Only one
  failure does not: a `--disk` that this server knows and whose directory cannot be synced at the start is that disk's
  fault alone (E57): its store is DOWN, one line, and tsdbd starts (`disks_prepare`; the engine root's disk and a disk
  never used before still refuse; `test_cluster disks`, mutant `syncrefuses`). A two-slot file (FNO, CLOCK, FEEDSLOTS,
  REPL, EPOCH) needs the drop most: a newest slot that only the cache has sends the next store over the last good one.
  An intent's directory is synced before the first rename (`intents_recover`), or a power loss keeps some renames and
  loses the intent. `wal_tail_true` (memtable.c) does it for the segments a replica or a feed keeps, and stores the
  cached valid prefix anew when the disk differs (a hole before records that did get through is damage to every
  loader). `ID` must also be whole (`id_read`): cut short with no volume in VOLUMES it is a first open that died and
  is written again, with volumes it is `TSDB_ERR_CORRUPT` (every volume's `ROOT_ID` is a copy). Exempt: read-only
  opens and followers and `fsync = 0` (they sync nothing, TIERS and the tier's poll of it included), what is always
  stored anew before it is relied on (a plain writer's WAL, replayed into parts; MANIFEST; SCRUB cursors; `tmp_*`),
  and `src/raft`, which has the rule itself (`settle()` in raft_log.c; cluster.c syncs its directories). **A new file
  that an open relies on needs the helper, a case in `tests/test_ondisk.c` (three lives under crashfs: one killed at,
  or failing in, the sync; one that builds on what it finds; one after the power loss) and a label of its own, FILE or
  FILE@WHERE, for every call, in the `skip:` mutant list** (`TSDB_ONDISK_MUTANT=nosync|nodrop|nowalanew|skip:SITE`:
  two calls under one label hide each other); a backup worker follows it on its
  target (`src/bkstore.c`, sites `*target`: what a killed worker left there; `test_bkstore` case power); `test_cvolfs`
  has `v<N>`'s name (`skip:parent@vN`), `test_cluster killpower` the metadata log's. crashfs carries what is unsynced from one process to the next with
  `CRASHFS_STATE=FILE` (`CRASHFS_MODE=kill`, and `eio` that goes on lying), and to one that writes and dies beside a
  running one with `crashfs_give` / `crashfs_take` (a case marked `beside`); its header lists what a real page cache
  does and it does not. Limits: **a directory after a failed fsync** (nothing drops its names from the cache, and a
  later fsync can return 0 over names that are not on the disk; fail-stop and the file system's journal are all there
  is); and an append of more than a page in SERIES, CLASSES and the like whose sync failed after some pages got
  through opens as damage, as after a power loss in the middle of it.
- **Fail-stop** ("fsyncgate"). A failed write or sync whose data an
  acknowledgement may already rely on (the WAL, a directory fsync after names
  became visible, MANIFEST, SERIES, STATES) calls `eng_fail`: after it
  the engine acknowledges nothing, names no new file (a merge in flight drops
  its output), and `tsdb_failed` reports it;
  tsdbd exits with status 1, except for a volume under a `--health-domain` (ha.md 15; the root, USERS and every
  volume outside a domain still end the process): that volume is quiesced, answers `TSDB_ERR_UNAVAILABLE`, and
  `dom_recover` reopens it in the process once its domain is not DOWN (the section on **Storage outages** below).
  A cluster volume that replicates (`server/repld.c`, D13) is the other exception: its driver stops it (a writer is
  deposed), it is quiesced and reported LOCAL_FAULT in the heartbeat, tsdbd serves its other volumes and its vote and
  exits 0 on SIGTERM (the failed volume is closed before `tsdb_close`, whose errors still set status 1).
  A retried fsync can return 0 after the kernel
  dropped the dirty pages, so it proves nothing; only a reopen, which replays
  from what is on disk, is safe. Every directory fsync goes through
  `eng_sync_dir`: they share one fd, which reports a writeback error once, so
  they take turns and none succeeds after the engine failed. That covers a replica's stage workers
  (`replica_stage`, `replica_stage_spilled`), RETENTION's creation (`tsdb_set_retention`) and a replica's RSTATE save
  (`rs_save`) too: a failed one fails the engine and the callers queued behind it return `TSDB_ERR_IO`, never a 0 from
  their own next fsync (`test_failstop`). Older callers that still fsync `db->dirfd` themselves (the intent and swap
  paths of `part.c`, `ecswap.c`, `snapshot.c`) are not converted yet and can take the one report of a failed
  group-committed fsync. Errors on files nothing relies on yet (a
  `tmp_*` part, a merge output before it is named) fail just the call; the
  directory fsync after naming a merged part is fail-stop. A dictionary marks
  itself `broken` under its own lock before the engine fails, so a creator
  waiting for that lock cannot append behind a torn record. ENOSPC on the WAL,
  MANIFEST or a dictionary is fail-stop too. A failed flush leaves its
  memtable in `flushing` for a retry, and the next `mt_flush` must still flush
  the active memtable after it, or a large insert lands under older memtable
  rows. Parts already listed are never discarded after a failure
  (`db_add_parts` cannot fail). `test_failstop` and `jepsen --nemesis eio` (which files may fail and leave the server
  running: `eio_fails_call_only` in jepsen.c: `tmp_*`, `txn_*` and `CLOCK`).
- **After a leader's marker there is no plain error** (`leader_marked`, src/replica.c). Once the marker of an operation is
  committed every replica carries it out, whatever the leader does. A leader whose own step then fails (the publish of a
  large insert, delete or replace, a drop's retire, the record or table of RETENTION or CLASSES) fails its engine and
  answers `TSDB_ERR_INDETERMINATE` (tsdbd closes the connection), never NOMEM, IO or ABANDONED, which say "nothing
  happened": a leader that went on answers otherwise than its replicas, and its next RETENTION or CLASSES record names an
  offset where they have something else (they stop as CORRUPT). A function that stops the engine itself (SERIES, STATES
  and LOSSY do, on a failed write) turns its IO into INDETERMINATE with `leader_outcome`. So whatever can fail for want
  of memory or a descriptor comes BEFORE the marker (`ret_open_locked`, `cls_open_locked`, `append_locked`'s buffer),
  where a failure is a plain refusal. A MANIFEST that could not be built for want of memory after the change is durable
  and in force is no failure of the change (`manifest_publish_done`: 0; followers see it with the next one).
  `lead_pos`, the marker's position kept for the publish on the same thread, belongs to one operation: `jr_intent`
  clears it, or a delete that matches no part records another volume's position as `done` and a later replica skips
  COMMITs silently. The same holds when `leader_drop`'s `mt_flush_held` fails after `MK_DROP` is logged (`fno != 0`, e.g.
  `tmp_` part ENOSPC/EIO where `mt_flush_do_inner` still syncs and ships the marker) or when `leader_commit` / `jr_cold_ex`'s
  WAL `fdatasync` fails after `jr_ops.bytes` handed the marker to replicas: unless deposed, the leader fail-stops via
  `leader_marked` and returns `TSDB_ERR_INDETERMINATE` (never raw `TSDB_ERR_IO`, so `tsdbd` closes the connection; `test_cluster writerfailcommit`).
  `leader_rs_kept` and `lk_unlink_upto` never advance `RSTATE.kept` or unlink a segment past an unpublished `COMMIT`/`COLD`
  marker (`!keep && fno > rs->done` in `db->lf`), draining deferred segments in `jr_commit`/`jr_cold_commit`;
  `replica_open_log` refuses (`TSDB_ERR_CORRUPT`) an `RSTATE.kept` that skips an unapplied `COMMIT`/`COLD` marker
  (`case_kept_unpub_commit`, `TEST_REPLICA_KEPT_ONLY=1`, mutants `leaderkeptunpub ropenskipcm`).
  The same holds for a call over several cluster volumes (`insert_slots`): once one volume has its
  rows, a refusal of the next that means "send it again" (UNAVAILABLE, READONLY) is INDETERMINATE. `test_replica`
  `case_leader_marked`, `case_lead_pos_left` (`TEST_REPLICA_MARKED=1` alone; mutants `leadposleft markedgoeson markedrc
  preparelate manifestrc dropflushrc commitsyncrc`; hook `eng_test_fails`), `test_cvol` `test_split` (mutant `splitrefused`).
- **Below `min_isr` a leader works on and holds its answers** (`src/memtable.c`; design-cluster.md 5.1). Two points: the
  commit point (`lead_commit`: what the whole ISR holds) drives everything in the engine, as on every replica (visible
  rows, flushes, dictionary records, drops, a snapshot's cut); the answer point (`lead_ack`) is how far a client may be
  told "done", and stays behind while the ISR is short (`eng_leader_commit_held`; `eng_leader_commit` moves both), or
  while the record names another leader or epoch than the core's, whose ISR says nothing about this log
  (`may_answer_locked`; `test_cluster forceheld`, mutant `heldanyleader`), or while a member of that ISR lacks the held
  position (`force-leader` adds its replica in a record of the old epoch, before the promotion: `forcedown`,
  `forceback`, mutants `heldanymember heldnorecheck`; looked at again in every round of `vol_main`, for an ACK brings no record, but
  never before the core has the driver's record: mutant `heldearly`). A call
  that saw its records committed notes the position (`leader_owe`) and passes its result through `leader_answer` as its
  LAST step (an inline test of `db->jr`: every one-row insert of a plain engine passes it), **with no engine lock held**:
  the ISR may come back only through a snapshot, whose cut and barrier take `flush_lock` and every dictionary's lock, so a
  wait under one of them stops the volume for good. A new operation that appends a marker for a client needs both
  (`leader_outcome` does the second for the dictionaries); an idempotent write keeps its session locked until it is
  answered, and one whose session record says "done" is answered by `leader_seen`, never "done" below `min_isr`.
  A write that finds nothing to change and logs nothing (a delete of no rows without a session, a lossy setting that is
  there already) is answered by `leader_unlogged`, asked after the look at the data: like a read, only under a lease that
  counts for the volume (`jr_ops.read_probe`), since no replica vouches for it (`test_cluster leadlate`).
  `jr_markers` notes by itself; `jr_markers_append` / `jr_markers_wait` do not, because their callers work in the
  background, but for a salvage, whose operator is told "dropped" or "restored" (`salv_answer` in src/ecsalvage.c).
  Whatever a server's stop joins before `repld_stop` must not wait for either point by itself: nothing moves them once
  the cluster thread is gone (`repld_end_waits`, called by `cvol_stop` while a salvage runs and by `conv_stop` for a
  conversion's step).
  `test_replica` `case_leader_answers` (`TEST_REPLICA_ANSWERS=1` alone; every kind of operation; mutants `onepoint
  answerheld batchanswer seenheld unloggedok`), `test_eccold --case salvage` (mutant `salvageanswer`), `test_cluster minisr`,
  `divergeheld`, `salvage` (step 11: the stop; mutant `salvagestop`).
- **Volumes** are added only by an operator (`tsdb <dir> volume add`, `tsdb_volume_add[_dir]`) or by embedded
  `tsdb_series_at` with `create_volumes` (tsdbd and the CLI set it to 0: a client naming an unknown path gets
  `TSDB_ERR_NOTFOUND`, and no directory or file is made). Every add checks the path (`path_valid`: absolute, no
  control bytes, no `.`/`..`; not in or around the root or another volume; not another database's directory) and
  appends to VOLUMES under an OFD write lock, which a writer's open also takes (not held while the directory is
  made; its parent is synced before the line is appended); a running writer picks new lines up when a request names
  a path it does not know (`volume_resolve`), having resolved the client's path before `create_lock`. A volume's
  `META` holds its number (`volume=N`, 0 in the root), written by the add before its VOLUMES line (tmp, rename,
  directory fsync) and checked at every open against the line the directory is on (`TSDB_ERR_CORRUPT` naming both):
  the number is inside ids that clients keep, so one directory reached by two paths must not pass.
- **Series ids** are `tsdb_sid`, a `uint64_t`: `(volume + 1) << 32 | local` (`TSDB_SID`, `TSDB_SID_VOLUME`,
  `TSDB_SID_LOCAL`, `TSDB_SID_NONE`), so every id is in [2^32, 2^48) and 0 is never one. `local` is the index in the
  volume's `SERIES` (below 2^31). Inside a volume only local ids exist: every file (WAL, parts, granule index,
  `CLASSES`, `RETENTION`, `SERIES`) and the engine's per-series arrays hold the 32-bit local id, and `src/volumes.c`
  turns an id into (volume, local) by shifting; there is no CATALOG and no table to route with. Ids are not dense:
  never loop `0 .. tsdb_series_count() - 1` or build an id from an index; list with `tsdb_series_foreach` (or
  `TSDB_SID(v, 0 .. tsdb_volume_series_count(db, v) - 1)`) and find ids by name. An id with a zero volume field, bits
  48-63 set or a volume or local number that does not exist is an unknown id (`TSDB_ERR_INVALID` for writes,
  `TSDB_ERR_NOTFOUND` for lookups). A 32-bit variable, `%u`, Java `int`, Rust `as u32` or Python `"I"` that holds an
  id is a bug that tests with ids above 2^32 find; row files of the benchmarks keep a u32 series NUMBER that indexes
  the bench's table of ids, never an id. Ids are never reused and mean nothing in another database (export and
  import name series, not ids). `tsdb_abi_version` (3 in 0.9.0 and 0.9.1, 7 in 0.10.0: 4 and 6 the statistics, 5 the latest table, 7 `tsdb_latest_stats`; 9 in 0.13.0, 10 on main: the value filter, first and last, resampling, the feed's reader) changes when the C structs or signatures the bindings use change.
- **Log numbers (`fno`) never go back.** Every WAL record (format 9: a 32-byte header with `fno` and `commit_ms`) takes
  numbers (rows: one per row; a marker: `span`), assigned in `wal_buffer` under `buf_lock`. They must never be
  handed out twice across opens, whatever was removed in between (a segment after its flush, a part by retention,
  an empty merge output). The durable bound is the volume's `FNO` file (`src/fno.c`: two checksummed slots on
  separate 4 KiB pages, the older generation overwritten and `fdatasync`ed, fail-stop on any failure): before a WAL
  segment is unlinked (`wal_unlink_upto` after a flush, the replay at open, the empty segment at close) `FNO` holds
  at least the segment's end (`fno_require`), and a clean close stores the exact next number. At open `fno_next` =
  max(the slot with the higher generation, the end of the valid records of every segment, 1 + the largest part
  `fno_hi`); one bad slot is a torn store or damage to the newest slot (they look alike), so the other is used and the
  numbers skip ahead by `FNO_BELT` (2^40: a gap, never a repeat); both bad or no file in a format-9 or 10 volume is
  `TSDB_ERR_CORRUPT` (a volume that never held a record, 0.9.0's add leaves one, gets its `FNO` at the first open).
  Bounds at or above `FNO_BOUND_MAX` (2^62 minus two belts) fail the open, and the writer fails the engine rather than
  number past it. **MANIFEST
  cannot be the bound**: the writer never reads it at open and it is rewritten in place without a sync, so a power
  loss tears it; its `fno_next` line is information for followers, and followers never read `FNO`. A part's
  `fno_lo, fno_hi` cover the rows records it holds, never markers (0, 0 for a large insert, replace or delete), an
  extra lower bound only. A replay and a follower skip markers and count their numbers; a marker is never rows.
  `tests/test_fno.c` (power loss at every step; damage to the newest slot; numbers going back inside a segment or
  across two; the limit; `requires=`; mutations: numbers restarting from parts, the bound from MANIFEST, a segment
  unlinked before `FNO` holds its end, a marker replayed as rows). The jepsen rot nemesis leaves `FNO` alone: no
  workload there sees a number handed out twice.
- **A number in a file name is used once**, whatever a drop removed before a restart (`src/fno.c`). The names
  `p<key>_<block>_<block>_<level>.part` and `wal_<seq>.log` outlive their files in others' memory: a follower holds the
  dropped part open under it, the report after an outage asks whether "that part" is there, a settle's recovery takes
  `settled_<name>` for its own rename. Up to 0.13.0 an open counted both numbers from the files it found, so they went
  back. Now each slot of `FNO` carries a floor for both, in the same disk sector behind the 32 bytes that 0.13.0 reads:
  - Blocks: `block_take`, under `publish_lock`, stores the floor 4096 ahead (`FNO_BLOCK_LEAD`), so one `fdatasync` serves
    that many parts and a crash leaves a gap; a writer's clean close stores the exact number.
  - Segments: `fno_require`'s second number, in the store that comes before a segment goes anyway; exact. A replica's
    segments are numbered by its leader and are never recorded or taken from there.
  - An open that begins above what `FNO` says stores that at once (`fno_open_floors`): what told it (a file's name, a
    damaged slot, the engine before a reopen) need not be there the next time. It runs once nothing can refuse the open any
    more. For a directory that 0.13.0 wrote last (it zeroes the floors it does not know) `load_parts` also counts the numbers
    in the names of `retired_*` and `settled_*` files and of the change feed's links, and `wal_open_numbers` what a drop's
    marker in the feed tells: before the replay, whose parts must lie above it (`drop_redo`).
  - Until `fno_open_floors` has run the engine is not `fno_ready`: no number is handed out, no close writes `FNO`, and
    `graveyard_purge` removes nothing. So an open that is refused, or cut, leaves the next one everything it needs to find
    out the same: the names of the old files, and a damaged slot (by which a feed knows that it needs a new `feed_id`).
  - One damaged slot: blocks and log numbers skip 2^40, segments 1024 (`FNO_SEQ_BELT`), counted from the highest number
    that anything on the disk names. 1024 is enough only while the slots are not further apart, so an open leaves the floors
    in both, not further apart than those skips (`slot_behind`): where one slot alone has them (0.13.0 wrote the other),
    `fno_open_floors` stores at once, over the slot without them, unless the log numbers of the two lie further apart than
    that skip (then over the other, and again); where one is far behind (an outage took the storage back) it stores again.
  - A store after one that failed is refused under `fno_lock` (`eng_check`): the thread that waited for the lock would
    otherwise sync again, get a 0 that proves nothing, and remove a segment or name a part.
  - No number reaches `FNO_BOUND_MAX` (segments: `FNO_SEQ_MAX`, above those of a cluster's last epoch): the store that
    would record it fails the engine, and a file name with a number beyond it is not counted.
  - `eng_reopen` hands the old engine's numbers to the new one (`open_min_block`, `wal_seq_min`): the storage may have lost
    the newest `FNO` too.
  `tests/test_names.c` (every case above, followers, the outage report, power lost at every step with each unsynced
  directory operation undone alone; mutants `noload noblock offone closeseq noseq nobelt nonames nomarker markeralone
  noreopen behind noopen oneslot farslot keepnewest onecopy afterfail earlypurge`; `test_feedstore` and `test_replica --mutant earlyready`).
  `eng_test_no_floors` gives the old numbering, for the rules that must hold on directories of older releases.
- **Retained segments** (change feed, `docs/design-cdc.md` 2.2, 2.6, 2.13; `src/feed.h`). With a feed on (a `FEED` file and
  `requires=feed` in META; both are made by `tsdb DIR feed enable` or `tsdb_feed_enable`, root volume first, FEEDSLOTS between)
  a WAL segment the engine is done with is renamed `fwal_<seq>.log` (flush, open, close) instead of unlinked; with it off
  every byte is as before. The order that keeps this safe: at open a replayed segment gets the two-read check, the cut of its
  torn tail, an `fdatasync`, then `fno_require`, then the rename (a `fwal_` is whole or does not exist); a failed unlink or
  rename at open stops there and holds `wal_removed` behind it; `wal_close` never unlinks a segment that was written to (a
  marker is not a row); a new segment's seq counts `fwal_` names (`wal_open`), or a rename could overwrite one (it is
  `RENAME_NOREPLACE` where the file system allows). The cleaner (one thread per engine, `src/feedclean.c`) makes its floor
  durable in `FEEDSLOTS` (scratch half, `fdatasync`, picked by `gen`) before any unlink, never removes the newest segment, and
  takes `feed_lock` only for the index; its `eng_sync_dir` runs after that lock is released. An open brings each volume to the
  root's state (`feed_open_reconcile`); disable removes FEED first. The renewal of `feed_id` (torn FNO at open, `feed new-id`)
  writes the new FEED before FNO is raised. Tests: `tests/test_feedstore.c`, `tests/test_cli_feed.sh`, `jepsen --feed`
  with `tests/jepsen/feedcheck.c`.
- **The change feed's log and reader** (docs/design-cdc.md "F2 to F7 as built", docs/feed.md; `src/feedlog.[ch]`,
  `src/feedread.c`). With the feed on, everything that changes what a reader sees has a marker in the WAL, at the place
  of its effect. A direct commit: links `f<L>_<part>`, the intent (v6, a `feed` line; the commit point), the renames
  and their directory fsync, then the COMMIT marker synced under `publish_lock` inside the write's fence, then the
  intent's unlink; so no part is listed (merged, dropped) before its event is durable. `drop_before` and
  `set_retention` log their marker first under `flush_lock` and are redone at the open. **A replayed segment is sealed
  (`fwal_`) only after what its markers ask for is redone** (`feed_replay_pending`, `wal_open_retire`): the open looks
  at `wal_` segments only (mutant `sealfirst`). A new operation that changes rows needs a marker or a line in
  feedlog.c's list of what makes no event. An event's number is a function of its record, never of the reader's selection:
  stored positions depend on it. The reader delivers only below `wal_durable`, compares the floor after it opened the
  next segment, and takes no lock a writer waits for while it reads. The cleaner removes a commit's links before its segment.
  **A feed that starts at now** takes `flush_lock` and `publish_lock` for the moment it reads the number (`feed_now`): a
  direct commit holds `publish_lock` from before its marker until its parts are listed, a drop and a retention change
  `flush_lock` until they are done, so nothing is behind the position that queries do not show yet (mutant `nowearly`).
  Each volume's position stands from `tsdb_feed_open` on, and a volume that a reader's cursors do not name begins at its first event
  or ends with FEED_GONE, never silently at now (`unknownnow`; `latefirst`: but one that holds none of the ids asked for
  does start at now). A cursor's check stands from the open on, also while its volume is away (`novcheck`). The turn passes
  at the end of each record (`turn`, `hog`).
  **A segment of markers alone** (large writes only) is sealed by the flusher once a minute, or when the cleaner asks
  (`wal_seal_markers`, `feed_seal_want`), else no limit reaches it (`noseal`); retained_bytes counts the parts that only the
  feed's links hold. A record-less segment is unlinked (`keepempty`). **A re-log** (`wal_relog`, a reopen after an outage)
  loses the markers, so the volume gets a new `feed_id` (`relogsame`); `feedlog` goes from META before the first segment is
  replaced, else a crash after that leaves a log without its commits' markers under the old `feed_id` (`reloglate`).
  `requires=feedlog` says the log has all this; a volume with `feed` alone gets a new `feed_id`. tsdbd serves a stream on
  a parked worker (`worker_waits`), checks the rights of every record (`feed_accept`), and a client never resends
  FEED_SUBSCRIBE. Once a login ended, no position and no event may follow (what it was refused is behind them: `latepos`),
  the first positions included (`earlypos`).
  FEED_INFO answers from the cleaner's index, never from a directory: one on storage that hangs would hold a worker
  (`test_unavailable`). No feed on cluster volumes, followers and read-only handles. Tests: `tests/test_feed.c`
  (`TSDB_FEED_ONLY=events|positions|edges|selection|upgrade|copy|volumes|bounds|empty|failed|live|power|cleaner`, crashfs at
  every step, 28 mutants), `tests/test_server_feed.c` (`TSDBD_FEED_MUTANT` `norights staleauth nocap nocancel nopark latepos
  nofirstpos nomidpos posgroup earlypos`, and `nomem` and `slowopen`, faults that the test plants itself; `TSDBD_TEST_FEED_POS_MS`).
- **Crash recovery** relies on each part's `wal_seq`: a WAL segment is replayed
  only into partitions without a part from that segment: a replicated leader keeps its flushed
  segments for the replicas (`eng_leader_keep`): one goes only once its last position is at or below min(the driver's
  keep bound, the commit point), after `fno_require`, by its own name (`lk_unlink_upto`: kept numbers jump at a promotion,
  so never through `wal_unlink_upto`'s run of consecutive ones); `wal_removed` never passes one still on disk.
  A replica keeps its flushed segments as well, past its saved commit floor, under the same caps (`replica_keep_cap`,
  `replica_keep_next` before its open; `unl_cap_bound` counts from the newest back), so that, promoted, it can serve a
  member that was away (`test_cluster failoverkeep`, mutant `replicadropsfloor`); never one above the floor.
  The files of the committed COMMIT markers in kept segments stay with them on every member as `keep_<pos>_<key>.part`
  (a replica's apply and open rename the stage_ file; a leader serves them from its attach, by position, never by name
  alone; `test_replica keepfiles`, mutant `replicadropsfiles`).
  **A replica stages a file under its name in the marker** (`stage_<xxh64 of the name>.part`), so two markers that name
  their files alike share one staged file. A COMMIT's names are its leadership's own: `p<partition>_<commit_tag>_<n>_0.part`,
  the tag drawn at random by `eng_leader_attach` (it was the pid, which a container has again after every restart, with `n`
  from 0). A COLD's are block numbers of the leader's directory and can repeat at the next leader, older logs hold pid
  names, and two COLDs of one leader name the very same file when both carry a late part (Y) along unchanged (a settle,
  then a re-encode under the same Y). So whoever forgets a marker leaves a staged file that another one still needs
  (`stage_other_needs`): a cut, an apply and the open's `open_keep_done` (these two make keep_ a second link, never a rename,
  then), and the leader's `leader_links_drop`. Without that a position acknowledged on the strength of the file is gone
  with it, or the replica stops at the second marker. A stager records its file (`stage_record`) only where the name
  still is that file, looked at under the same hold of `rp->mu`: a cut takes `rp->mu`, not `stage_mu`; and before it
  replaces a file its record goes (`stage_forget`), or a marker that arrives meanwhile is acknowledged for the old one. On
  the leader a COLD's names are pending (`leader_links_pend`) from before its links are made until its marker is noted, so
  the drop of an earlier marker's segment leaves them; whether a link is still used and its unlink are one hold of
  `links_mu`; a link that is this very file already is never made anew (`leader_link_make`). A marker in the log without its
  link stops every snapshot while its segment is kept. `test_replica` `case_commit_names`, `case_stage_shared`,
  `case_stage_cut_race`, `case_stage_stale`, `test_ecapply` `sharedy`, mutants `namepid`, `cutshared`, `stageunseen`,
  `stagestale`, `applyshared`, `openshared`, `dropshared`, `droppending`, `relink`,
  `pendlate`.
  Kept segments (a leader's flushed ones, a promoted replica's, and a replica's flushed ones at or below its saved
  floor, `kept_save` by the applier under `apply_mu`, never `rp->mu`) are named in RSTATE (`kept`, saved before a drop
  can take their rows out of parts): a writer's open neither replays nor removes a segment at or below it, a replica's
  open neither those at or below its floor (one above the floor, a deposed leader's, is replayed: a new leader may cut
  there). The replay start (D17, `replica_replay_start`, the ACK's `replay`, the leader's replay floor) is the first
  position any open of the member may replay: past the durably saved `kept` only, and on a leader past a kept segment
  only once the commit floor the driver saved covers its end (`lrq`, `leader_replay_floor`): the same directory
  reopened as a replica at that floor replays it (`test_replica` LR and PL, mutants `replayleadnofloor replayopennone
  replayopennofloor`).
  **Whether a COMMIT's parts got their names is asked at the open and nowhere else.** Up to 0.13.0 an open counted on from
  the highest listed block, so a publish that a crash cut short left its numbers to whatever was published next; `FNO`'s
  floor ends that, but not at the first open of a directory that such a release wrote. RSTATE's `doing` (a COMMIT's
  position, first block and number of parts, saved before its parts are named, by a leader and a replica alike) is
  therefore settled by the open itself (`rs_settle_doing`, src/replica.c): after the parts are listed and before anything
  can publish, the directory synced (at the end of `load_parts`) before `done` is saved. Never ask later, in the replay, whether "that block is listed":
  a flushed segment's part had taken it, and the replica passed an acknowledged large write it did not have
  (`test_replica` case BR, `TEST_REPLICA_BLOCK_ONLY=1`; mutants `doingnosave doingnoclear doingnodirsync
  doingfirst`).
- **Opt-in error-bounded lossy compression** (`src/quant.[ch]`, `src/lossy.[ch]`, `docs/design-lossy.md`,
  `docs/lossy-compression.md`). Every standard series creation API/CLI/client method defaults to 100% lossless
  (`TSDB_LOSSY_NONE`) and never creates `LOSSY` or writes `requires=lossy` into `META`; when `has_lossy` is false,
  write and encode paths pay only a relaxed atomic load. Float32/float64 series may opt into `TSDB_LOSSY_STEP10`
  (`step = 10^-exp`), `TSDB_LOSSY_STEP2` (`step = 2^-exp`), `TSDB_LOSSY_MANTISSA` (keep `exp` stored mantissa bits,
  rel error `2^-(exp+1)`), or Option B `TSDB_LOSSY_BOUND` (arbitrary `±band` using adaptive `arb-q` + integer-slope
  PLA, encoded losslessly via `BLK_QUANT_STEP`, block kind 21, `FORMAT_VERSION` 13). Values are rounded/smoothed once
  on write before the WAL (never on flush/merge; `TSDB_WRITE_EXACT` bypasses rounding for repair/exact import).
  Per-volume append-only `LOSSY` (32-byte checksummed records) stores per-series monotonic timestamp histories; `META`
  records `requires=lossy` before `LOSSY` is created (M1) and `META` -> `LOSSY` -> `SERIES` ordering ensures a crash
  never leaves a lossy series marked lossless (orphan create remnants are cut on writer reopen). Replication uses a
  single atomic `MK_LOSSY` marker (S5 `MK_LOSSY_CREATE` carries series metadata + full history with zero `MK_SERIES`
  ahead of it; W12 refuses finer changes with `TSDB_ERR_UNAVAILABLE` while leader replay floor `< wtail_from`; W11
  maintains `wtail` entries whenever `cls_on || has_lossy`; W15 caps query bounds and follower reloads against finer
  entries installed after a view). Lock hierarchy (never inverted):
  `create_lock` > `VOLUMES` OFD WRLCK > `flush_lock` > `cls_rw` > `series.append_lock` > `lossy_lock` > `meta_lock` >
  `lossy_rw` (`lossy_rw` is a pure leaf lock). `TSDB_ABI_VERSION` 9 adds `max_abs_error`, `max_rel_error`, and
  `lossy_flags` to `tsdb_query_stats` (folded via atomic max/OR, A1); Protocol 17 adds ops 55–63 (series lossy ops
  55–60 plus rule-based lossy defaults `LOSSY_RULE_ADD|DROP|LIST` ops 61–63, stored in `LOSSY` as
  `LOSSY_REC_RULE`/`LOSSY_REC_RULE_DROP`, replicated via `MK_LOSSY_RULE`/`MK_LOSSY_RULE_DROP`, exposed via
  `tsdb_lossy_rule_*`, `tsdbc_lossy_rule_*`, CLI `lossy rule add|drop|list`, and Rust/Python/Java bindings),
  `TSDB_WRITE_EXACT` (requiring write + `TSDB_RIGHT_RETENTION`), and 128-byte `LAST_STATS`; `PL_CL_VERSION` 14 widens
  `FWDR_TAIL` to 136 bytes; export/import emits optional `REC_LOSSY` (kind 6, X2–X6) while keeping stream version 1.
  Offline crash-safe historical requantization is provided by `tsdb_requantize()` and `tsdb DIR requantize
  [SERIES | --all] [--spec SPEC] [--dry-run] [--force]` (exclusive writer lock, D19 >10% guard unless `--force`,
  never double-rounds, preserves rules in causal order, skips settled `.ec` parts).
  Phase E adds declared client-side filters (`TSDB_LOSSY_DEADBAND`, `TSDB_LOSSY_SWINGDOOR`, `max_gap_ms`,
  `TSDB_LOSSY_F_DEADBAND`, `TSDB_LOSSY_F_SWINGDOOR`, `requires=lossyfilter` in `META`, 40-byte
  `LOSSY_FILTER_REC_SIZE` records on disk, 32-byte `TSDB_LOSSY_WIRE_REC` on the wire, A3 time-span bounds incl.
  empty trailing ranges, X5 export/import). The server never filters rows itself; Apache-2.0 client/spool/sink
  filters live in `client/tsdb_filter.[ch]` + `client/tsdb_spool.c`, `client/rust/src/filter.rs`,
  `client/python-common`, `client/java/.../SeriesFilter.java`, `client/java-native`, and `connectors/pulsar`
  (`filterMode`, `filterBand`, `filterMaxGapMs`), sharing `tests/data/lossy_filter_vectors.json`.
  Phase D adds age-based downsampling via `GT_SUMMARY` summary granules (`FORMAT_VERSION` 13; zero-length row blocks,
  canonical summary stats, and the interval's 2 real end rows, D7), policies/rules stored in `LOSSY`
  (`LOSSY_REC_SUMMARY`), instant logical view + background physical age rewrite, D6 horizon guards
  (`TSDB_ERR_SUMMARIZED`, Pulsar dead-letter reason `"below_summary_horizon"` /
  `tsdb_dead_lettered_below_summary_horizon`), leader-made summary replication (`MK_COLD` with `MK_COLD_SUMMARY`),
  `MK_DIGEST` and R10 re-encode coverage, non-optional `REC_SUMMARY` export/import (record kind 7, `REC_F_OPTIONAL == 0`;
  `tools/dump.c` includes `src/summary.h` and `src/lossy.h`), Protocol 17 ops 64–68 (`SERIES_SUMMARY_SET|GET`,
  `SUMMARY_RULE_ADD|DROP|LIST`), `TSDB_QOPT_APPROXIMATE` (wire `TSDB_QFIELDS_APPROX`, `TSDB_TWA_F_APPROX`,
  `TSDB_MULTI_WIRE_APPROX`), `rows_from_summary`/`granules_from_summary` on 128B `LAST_STATS`, CLI `summarize` +
  `query --approximate`, and C/Rust/Python/Java bindings.
  Phase D adds age-based downsampling via `GT_SUMMARY` granules (`FORMAT_VERSION` 13, `GF_SFIRST..GF_SLNNVAL`),
  orthogonal summary policies & rules in `LOSSY` (`LOSSY_REC_SUMMARY`, 40B per-series + rule add/drop, replicated via
  `MK_LOSSY`, with per-series `locked_interval_ms` immutable once set to a non-zero interval across disables/reloads),
  and the canonical streaming summary function + logical view in `src/summary.[ch]` (`tests/test_summary.c`,
  `summarycrosspart` mutant). Milestone D3 adds `TSDB_ERR_SUMMARIZED` (`-20`, final/non-retryable across C/Rust/Python/Java
  and Pulsar sink dead-letter reason `"below_summary_horizon"` + metric `tsdb_dead_lettered_below_summary_horizon`), D6
  write/replace/partial-delete horizon guards (allowing whole-interval deletes), and standalone physical age rewrite
  alongside `ttl_select_locked` (`summary_select_locked` taking `flush_lock` > `db->lock` > `buf_lock`, with `lossy_rw`
  remaining a pure leaf under `buf_lock` and `db->lock`; planted mutants `sumopen`, `sumlate`, `sumtwa`, `sumpartialdel`
  in `make lossy-mutants`).
  Tests: `tests/test_quant.c` (`make quant-mutants`), `tests/test_lossy.c` (incl. `crashfs` `META -> LOSSY -> SERIES`
  sweep and rule persistence/requantize interaction), `tests/test_requantize.c` (incl. `crashfs` sweeps and CLI e2e),
  `make lossy-mutants` (incl. `filterrowsonly`), `tests/test_filter.c`, `client/rust/tests/filter.rs`,
  `client/python/tests/test_filter.py`, `SeriesFilterTest`, `FilterSinkTest`, `tests/jepsen/lossy_workload.h`
  (`jepsen --workload lossy`), `tests/jepsen/cluster_lossy.h` (`jepsen_cluster --workload meta,lossy`),
  `tests/jepsen/mutant-lossy.sh` (`quantafterwal`, `gennocheck`, `replicaquant`), `tests/test_export.c`,
  `tests/test_bkexport.c`, `tests/test_replica.c`, `tests/test_server.c`, `tests/test_auth_ops.c`, and
  C/Rust/Python/Java client suites.
- **Snapshots** (R4; `src/snapshot.c`, `server/rsnap.c`, `server/snapinst_run.c`; design-cluster.md 8.1). A leader's
  snapshot is its **crash image at the cut P** (its commit point): what a restart of the leader at P would find, taken
  without stopping writes. The cut reads memory only, under `flush_lock` then `publish_lock`, and lets go of both before it
  touches a file; the files are hard links (a part a merge renamed meanwhile by its `retired_` name; neither: the make
  retries, never CORRUPT), then **the lock barrier**: STATES, RETENTION and CLASSES are copied each after taking its own
  lock alone, while SERIES and LOSSY are sized together under `series.append_lock` then `lossy_lock` (C2, matching
  create lock order; retries via `SNAP_RETRY` / `BK_RETRY` if `lossy_gen` advanced during the cut per W15), so every
  record whose marker is at or below P is in the copy and later ones are applied again harmlessly. A new file
  that records something a marker names must be copied under that rule or be one of the files the cut lists.
  **The install never lowers a promise and never invents one:** the new directory's fence is the old one's raised to P's
  epoch, never lowered; its `led` is never raised; an unsure REPL stays unsure (with the open generation's belt carried);
  FNO is P + 1; the old directory's REPL is read only after its driver has stopped saving it (a FENCE between the read and
  the close would be lost); a snapshot whose P is at or below the log end of the receiver, or whose epoch is below its
  fence, is not installed (stale), checked again after the close; and the swap is `v<N>` -> `v<N>.old`, `v<N>.snap` ->
  `v<N>`, root fsync, remove (`snap_leftovers` decides every crash state; neither release `v<N>.snap` nor open `v<N>`
  before it ran). A rebuilt copy needs twice the volume's space meanwhile: the receiver checks free space first, so a
  rebuild never runs a live volume's WAL into ENOSPC (fail-stop). `src/snapshot.c` is in the embedded bindings' copy of
  `src/*.c` and builds without `TSDB_EC`. While a leader builds/sends a snapshot at cut P and the receiver installs it,
  `server/rsnap.c` pins `eng_leader_snap_pin(db, P + 1)` (immune to `repl_retain_s` and excluded from
  `eng_leader_keep_excess`, while `repl_retain_mb` stays a hard cap; `RS_PIN_INSTALL_MS` scaled by snapshot size up to
  `RS_PIN_MAX_MS`, `RS_PIN_STALL_MS`, sliding forward with peer ACKs and cleared on ISR join; `pin_dirty` retries if
  quiesced). On replica open (`replica_open_log`), trailing empty 0-byte WAL segments above `MAX(parts_seq, kept_seq)`
  left by a crashed pre-open are unlinked and dir-fsynced so tail appends to the prior segment succeed. Disk replacement
  adoption (`server/disks.c`) calls internal `tsdb_health_reset_up` (`tools/libtsdb.map` local) to reset a `DOWN` domain
  to `UP` with fresh flap/raw state. Tests `test_snapshot` (windows, merges during the links, random writers,
  power loss at every step), mutants in the Makefile's `test_snapshot` loops (`snapafterp` ... `snapinstnodirsync`, `snapnoreserved`; `snapinstnoppos` ...
  `snapecnoppos` with `--only ec`).
- **Replica set versions** (R4; `server/meta.c`, `src/repl.c`, `server/rset.c`). A volume's `set_version` is raised by
  exactly REPLICA_ADD, REPLICA_REMOVE and REPLICA_RESET and by nothing else; every replication message carries it and a
  receiver drops (and counts) another version's (a FENCE excepted); the driver adopts a new version only on the volume's
  thread, with the core's actions drained (`REPL_E_PENDING`), remapping its per-index state by node AND rid in the same
  step, and hands the core only records of the core's own version (`repl_dropped_meta`); a leader that hears of a later
  epoch and a set change in one record (it was cut off) steps down before the set change, which its core would refuse
  (`test_cluster setcutoff`, mutant `setnodepose`); a leader whose change removes a
  member of its record's ISR commits nothing until it adopts the new record. A removed or reset member's directory is
  set aside by rename (`.removed-<rid>`, `.stale-<rid>`, `.lost-<rid>`) with a root fsync before anything relies on it;
  a `v<N>` the record does not name is never opened, and one that is missing while the group recorded an open of it is
  refused, never made again by itself. One move per volume; a move's shrink never takes the ISR below the size it had
  before the new member joined (`repl_leave`, `min_isr`).
  **"Not named" is a removal only in a state that is not older than one handed out before** (`hand_out`, `server/cluster.c`):
  a member made a voter while it runs starts its Raft core and builds `C.sm` again from the snapshot or from nothing, batch
  by batch, and a state from before a replica was placed here names it nowhere, so the manager deleted a `v<N>` that the group
  counted (Specular MC-8). Whatever leaves the cluster thread (the published copy, the volume watch; the settings watch
  takes the published copy's; the users watch has the same rule of its own, `users_push`) compares (`restore_gen`,
  `applied`) with the newest it gave out, and waits; only a restore goes back. A new consumer of `C.sm` in another thread
  needs `hand_out` or the published copy. `test_cluster voterreplay` (hook `push_every_apply=1`), mutants `copyrebuild
  volrebuild bothrebuild` in `make rset-mutants`.
- **Cluster failure handling, stripe rebuilds, and backpressure (R9)** (`server/meta.c`, `server/pout.c`, `server/place.c`,
  `server/sfill.c`, `server/sreconcile.c`, `server/repld.c`, `server/tsdbd.c`, `src/ecgcmk.c`, `server/chunksrv.c`):
  - **Every chunk delete is a committed `MK_GC`, releases included** (E14, D12): partial fills on a displaced
    replacement and chunks on a replaced holder are never deleted on `STRIPE_SET` alone; `src/ecgcmk.c` commits
    `MK_GC_RELEASE` (`CP_RELEASE_GC`) only after the current holder is `WHOLE` and its `CHUNK_LIST` matches `OBJLIST`
    on a caught-up copy, deletes via guarded `CS_OP_DEL_REL` (`rel_guard` in `server/chunksrv.c`), and commits
    `MK_GC_RELEASE_DONE` (mutants `releasenomark`, `partialdelnow`).
  - **Whole only at the current version** (D10): `stripe_version` `V` is the barrier; `server/sfill.c` reports
    `whole = 1` only after every committed object with `stripe_version < V` is durably written and sum-verified
    (mutant `wholeearly`), and `server/meta.c` `META_OP_STRIPE_WHOLE` refuses any `sv != v->stripe_version` with
    `META_ERR_STALE` (mutant `wholeanyversion`).
  - **`OUT` is reversible, `DESTROYED` is final** (D2): `server/meta.c` permits `OUT -> UP` only on a strictly higher
    incarnation (`inc > mb->incarnation`) while keeping peer address and identity reserved, permits `DESTROYED` only
    from `OUT` (operator `node destroyed`, refused while still heard), and rejects every transition out of `DESTROYED`
    (mutants `outfinal`, `destroyedback`).
  - **`FULL` refuses before anything is appended** (E30, D17): `server/repld.c` `op_admit` checks `vol_full_locked`
    before `repl_write` / WAL append for client writes and `MK_COMMIT` (while `MK_COLD`, `MK_GC`, `MK_DIGEST`, drops,
    and `MK_NOW` pass so young data drains; mutant `fullafteradmit`), and `server/tsdbd.c` refuses large writes before
    `lw_enter` with definite `TSDB_ERR_UNAVAILABLE` (`TSDB_WHY_FULL`, `retry_after` 1000 ms). Replica FULL travels in
    every ACK (`RW_ACK_FULL` bit 1, `RW_VERSION` 3).
- **Scrub, disk fault domains, and cluster reporting (R12–R14)** (`src/scrub.c`, `src/chunkscrub.c`, `src/chunkmove.c`,
  `src/disk.c`, `src/ecsalvage.c`, `server/scrubd.c`, `server/chunkrepair.c`, `server/cheal.c`, `server/disks.c`,
  `server/creport.c`):
  - **Scrub never deletes or resurrects** (D9): `src/chunkscrub.c` and `src/scrub.c` are strictly read-only verifiers
    (`pread`, never `mmap`, so EIO never raises `SIGBUS`); `server/chunkrepair.c` verifies `ecgc_oid_is_live` before
    decoding and again under `ecgc_oid_lock` before putting, and `server/chunksrv.c` `CS_PUT_F_REPLACE` refuses when
    the target chunk file no longer exists under `st->mu`, so a late repair never resurrects a `MK_GC`-deleted object
    (mutant `repairnolive`).
  - **Repair at the object's epoch** (D5): `server/chunkrepair.c` reconstructs damaged chunks from `k` sum-verified
    survivors, checks every rebuilt cell against the `.ec` record's sums (mutant `repairnosums`), and sends
    `CS_PUT_MAGIC_V2` with `CS_PUT_F_REPLACE` writing `hdr_epoch = writer_epoch` under the leader's pinned
    `fence_epoch` (never writing the leader's own epoch into the chunk header; mutant `repairownepoch`), verified on
    disk by `chunk_rd_scrub` before `PUT_OK`.
  - **A disk is a fault domain** (E57, §15.6): every present `--disk` runs its own `src/health.c` `O_DIRECT` probe at
    `disk_stall_s` and every chunk store runs its own bounded per-store worker pool scaled by disk class (`:hdd` 2,
    `:ssd` 8, `:nvme` 16, legacy 4 in `server/chunksrv.c`). A `DOWN` fast disk deposes and quiesces only the volumes on that disk (`repld_disk_down`)
    without exiting `tsdbd`, reopening on recovery (`cvol_disk_reopen`); a chunk-store EIO/ENOSPC marks only that store
    `DOWN_IOERR` and falls back puts to surviving UP stores; only `--state-dir` or `USERS` fail-stop exits the process
    (mutants `stallexit`, `stallnoresign`, `storeeioexit`).
  - **FULL per disk** (E53, §15.4): per-disk detachable 256 KiB workers (`server/disks.c` `disk_usage_*`) sample bytes
    by use (`young`, `retained`, `retired`, `local`, `index`, `chunks`) and enforce 75/80/90% marks per fast disk;
    `disks_vol_full` / `RW_ACK_FULL` refuse inserts with `TSDB_WHY_FULL` only for volumes with a replica on the full
    disk while volumes on sibling disks keep writing, while `eng_set_disk_full` releases matched retired settle copies
    immediately and holds non-shrinking merges (mutants `fullall`, `fullmergeon`, `fullnorelease`).
  - **R12–R14 mutant targets** (all run through `tools/mutants.sh`): `scrub-mutants`, `chunkscrub-mutants`,
    `repair-mutants`, `heal-mutants`, `disk-mutants`, `disks-mutants`, `cvolfs-mutants`, `placeclass-mutants`,
    `diskfault-mutants`, `diskfill-mutants`, `lmove-mutants`, `diskout-mutants`, `adopt-mutants`,
    `sim-place-class-mutants` (plus `make sim-place-soak-classes`), `report-mutants`, `progress-mutants`,
    `settings-mutants`, and `salvage-mutants`.
- **Settled parts** (R7 single-server, R8-1 cluster EC, R10 single-server re-encode; `src/ecpart.c`, `src/ecswap.c`,
  `src/settle.c`, `src/eccold.c`, `src/ecapply.c`, `src/ppos.c`, `src/ecdigest.c`, `src/ecdiverge.c`, `src/eckeep.c`,
  `src/ecgc.c`, `src/ecgcmk.c`; `docs/design-cluster-data.md` §2.3). On one server (R7, D2) a settle turns
  `p<K>_<A>_<B>_<L>.part` into `.ec` of the same name and block range (no gate, cut, marker or `ppos`); on a cluster
  EC volume (R8-1) the leader settles whole keys at a cut `Z` with `MK_COLD`, `PPOS`, `MK_DIGEST`, `MK_GC`, and durable
  `DIVERGED`. Every path that takes a part out of the list must respect that:
  - **Never a merge input (except R10 re-encode).** An `.ec` part and a `settling` one are barriers in merge selection,
    rewrites, `tsdb_optimize` and the TTL rewrite (`part_merge_barrier`), never a source of `pw_copy_granule`; an `.ec`
    part is not counted in `partition_parts` (a settling part still counts: it is a `.part` until the swap), and in
    `db_wait_merges` (backpressure) it is a wall, not a pair, so an insert never waits for a 1-to-1 settle in flight when
    no pair is left. **R10 re-encode behaves as a merge for the latest table, drops, and backpressure:** `eng_reencode_ex`
    (`src/settle.c`) decodes `.ec` and young `.part` sources through `merge_parts_reencode` (`src/merge.c`, never
    `pw_copy_granule`; DOWN/CORRUPT `.ec` reads abort without marking damaged or bumping `merge_fail_seq`), sets
    `p->reencoding`, counts `p->reencoding` in `db_wait_merges` (`src/db.c`: keeps inserts waiting while an active
    re-encode lowers part count, waking `db->merged_cv` on swap or abort) and in `drop_settle_locked` (drops wait for
    in-flight `p->reencoding` parts before `drop_intent_prepare` runs unlocked), and calls `lt_merge_marks` in
    `ec_swap_reencode`'s `latest_rw` > `db->lock` write section (`src/ecswap.c`). A drop retires 1-to-1 settling parts
    without waiting for the settle. On a cluster EC leader (`db->ec_cluster`), `ttl_select_locked` (`src/merge.c`) also
    skips a key with a settling part (mutant `ttlsettling`).
  - **The swap checks its inputs under `db->lock`, in the hold of its renames** (`ec_swap_commit`): every source still
    listed, not dropped, not merging; else `TSDB_ERR_STOPPED`, nothing renamed, the temporaries unlinked and the objects
    handed to r7-gc. On a failed engine the answer is `TSDB_ERR_IO` and nothing is renamed or removed: the next open
    decides (only 0 means the `.ec` parts are listed; after IO a caller must not treat them as never listed). A drop takes no `publish_lock` (`drop_retire` takes `latest_rw` and
    `db->lock`), so a check made before those locks would list an `.ec` for a part the drop retired and bring its rows
    back (mutant `swapnodropcheck`). The swap is **intent v4** (`tsdb-intent 4 n`, n `L tmp final` lines, n `R part
    settled_part` lines, a hash); **R10 intent lines** are: (1) single-server and cluster leader re-encode
    (`ec_swap_reencode`, `src/ecswap.c`) writes **intent v4** `tsdb-intent 4 1 <nin>` with 1 `L <tmp> <out>` line (`.ec`
    or empty `.part`), `R <p.ec> retired_<p.ec>` for `.ec` inputs, `R <p.part> settled_<p.part>` for young `.part`
    inputs, `lt_merge_marks` in its write section, and `L` directory-synced before retiring `.ec` sources; (2) cluster
    replica `MK_COLD` re-encode apply (`src/ecapply.c`) writes **intent v5** (`N`, `Y`, `R <own.part> settled_<own.part>`,
    and `R <own.ec> retired_<own.ec>`); (3) reverse unsettle (`ec_swap_unsettle_at`, `src/ecswap.c`, used by `MK_UNSETTLE`
    and `volume diverged --clear`) writes **intent v5** (`L <settled|tmp> <P.part>`, `U <P.ec> retired_<P.ec>`). Every
    intent is written and synced with its directory before any rename. Recovery asks one question:
    did the swap rename anything? Any `.ec` (under its name or `retired_`) or `settled_` name on disk means the check
    passed and the swap stands (a drop after it retires only the `.ec` parts), and a missing source then proves nothing;
    nothing renamed with every tmp and source present rolls forward, with one missing rolls back; damage (a sealed
    intent that breaks the name rules, an `.ec` under no name while its source is still `.part`, a source under
    `retired_` and not `settled_` although the swap renamed, a lookup error that is not ENOENT) fails the open with the intent kept.
    So no `settled_<P>.part` may exist when a swap that renames `P.part` writes its intent (an unsettle that a crash cut
    short, or a block number that a release up to 0.13.0 used twice, left one, perhaps under a name that only a later merge
    makes): after a drop of `P` and a power cut the next open would take it for the swap's own rename and bring the dropped
    rows back, or fail. `ecswap_settled_clear_locked` removes it and syncs the directory first, in the settle, the re-encode
    and a replica's cold apply (`test_settle --case oldsettled` and `reencode`, `test_ecapply --case recover`; mutants
    `oldsettled`, `oldnosync`). The directory is synced before the intent is unlinked, as every
    rolled-forward intent now is (`tests/test_intents.c`). On a cluster EC volume (R8) `ecapply_swap_pre` sets
    `*logged` (so a refusal from there on fails the engine and never hands objects to `r7-gc` or the caller: mutant
    `swaploggedgc`), records `PPOS` for every `.ec` name at `Z` (`src/ppos.h`, never after the renames: mutants
    `pposswapnone`, `pposswapafter`), and records leader RSTATE `doing` (`jr_cold_precommit`) before the intent's commit
    point, then `ecapply_swap_post` writes `done` (`jr_cold_commit`) after the renames (`test_eccold swappower`,
    `test_ecapply`, mutant `leaderswapnors`).
  - **`PPOS` (R8, `src/ppos.[ch]`; D2, D3).** Cluster EC volumes (`db->ec_cluster`) keep a per-volume checksummed
    append-only `PPOS` file (32-byte records `{name xxh64, ppos, flags, 0, offset-seeded xxh64}`, torn tail cut at open,
    bad record before a valid one fails open, compacted via `PPOS.tmp` when > half dead). Every listed part (`.ec` too)
    must have a record at open (`TSDB_ERR_CORRUPT` otherwise); `PPOS_UNKNOWN` (`UINT64_MAX`) marks parts of unknown
    position. Appended and `fdatasync`ed before the part name is visible: a flush gets each part's `ppos` from a
    per-memtable map `base_partition -> highest fno` fed under `buf_lock` at all three append sites (`mem_insert`, replay,
    `apply_rows` via `eng_ppos_rows`; fallback `fno_hi` if map lost), `parts_commit` uses `jr_part_pos(db)`, merges take
    the max `ppos_of` over inputs, and settles use `Z`. `tests/test_ppos.c` (crashfs at every step, mutants `pposafter
    pposnosync pposflushhi pposreplay pposunknown0 pposfallback0 pposnofail pposnobadgood pposflags`).
  - **The leader's settle cut (R8, `src/eccold.[ch]`, `src/ecpolicy.c`; D4, D18, D21).** The cluster policy settles
    whole keys only of any class (no per-part, coarse or eager settle) once `phi + grace_s <= now` (by `MK_NOW`), no
    merge is selectable (unless `merges_held` under E53 `disk_full`), no row expires within `keep_s + retain_s + 1 h` (`expires_within`), `p->level > 0` (D18; or `level == 0` when `merges_held` drains `FULL`), never
    on a diverged engine, waiting for natural flushes until `grace_s + force_s`, and capped per marker (`MK_FILES_MAX`).
    `eccold_settle`: (1) pin `I` (`settling`); (2) encode & put objects outside every lock (epoch `coldvol_epoch()`,
    `sv0`), waiting for positions only if they dropped during puts (up to `settle_wait_max_s`, never under the gate;
    gives up at once if a position is down before the first put, unless entering R9 E10's degraded-settle wait for
    exactly 1 position down with `m >= 2`); (3) close gate `lw_enter` (`jr_serial` + fence over
    all `MK_BUCKETS` series buckets of key's time range), `L = log_end`, rotate/flush memtable if overlapping P (`F =
    wal_flushed`), `eng_leader_wait(L)`, `Z = log_end`, re-check stripe; (4) `Y` = listed non-.ec parts of P not in `I`
    (merging -> `STOPPED`); (5) write `.ec` files (`ppos = Z`, `stripe_version = sv0`) and append/wait `MK_COLD` via
    `jr_cold` (crash point `cold-after-marker` right after append; `INDETERMINATE` if deposed: engine runs on); (6)
    `ec_swap_commit` (non-zero after committed marker fails the engine), then `lw_leave`. Degraded settle (R9, E10): after
    `ec.settle_wait_max_s` with exact 1 position DOWN and `m >= 2` (never 2: logs once and waits; wait clock restarts when
    the down mask changes or goes stale), writes `k'+m-1` positions, records `positions`, verifies every written position
    is UP in the current epoch right before `MK_COLD` (`TSDB_ECCOLD_TEST=pause_pre_marker=PATH` test hook), and notifies
    `sreconcile_note_missing` after `lw_leave`. `tests/test_eccold.c` (mutants
    `cutnogate cutnowait ttlsettling cutnorotate fencekeyonly stripewaitfenced pposswapnone pposswapafter jrbarge degtwo degnoupcheck degnopositions
    noadmitprobe salvageanswer`), `test_cluster ecdegraded`, `make degsettle-mutants`.
  - **Startup and return chunk reconciliation** (R9, r9-reconcile; `server/sreconcile.[ch]`, `server/sfill.[ch]`,
    `server/chunksrv.[ch]` `CS_OP_GCPENDING` (op 9) / `CS_OP_RECONCILE` (op 10), `server/chunkpeer_cluster.c`;
    design-cluster-data.md §5.2, E10, E14, E27, E28; D14, D15): on every member start and return (`DOWN -> UP`,
    `OUT -> UP`, or lease-lapse reconnect), hands work off the fill watch thread to `reconcile_main`, checks local
    chunk store ids against `<state-dir>/chunk_stores` (protected by an `XXH64` trailer; read/format/checksum errors
    log loudly and refuse to overwrite; a writable store answering with another store id is logged once with path and
    both ids, refilled completely, and its new id persisted only after affected positions reconcile cleanly; a
    non-writable DOWN or live-vs-disk diverged store is logged once and waits for store recovery/restart without
    re-streaming `OBJLIST`), streams the leader's full `OBJLIST` (`max_version = 0`) page-by-page against local
    `CHUNK_LIST` (re-checking `vol_view` per page), enqueues missing/damaged/replaced-store chunks onto `sfill` at the
    volume's margin priority (`sfill_enqueue_obj` with a cancellation predicate when a position moves away, progress
    merged into `HBS_FILL` at the current `stripe_version`), checks extra local chunks against `CS_OP_GCPENDING`
    (wire-flagged truncation; leaving committed `MK_GC` oids to r8k and reporting confirmed orphans without deleting),
    and drains `sreconcile_note_missing` off the watch thread via `CS_OP_RECONCILE`. Like r9-fill's `OBJLIST`/`REOPEN`,
    chunk ops 9 and 10 are added without a `PL_CL_VERSION` bump. `tests/test_sreconcile.c`,
    `test_cluster ecback ecbackempty ecbackgc`, `make reconcile-mutants` (`backfullcopy backskipmissing`).
  - **Returning server during rebuild** (R9, r9-return; `server/place.[ch]` `place_return`, `server/cluster.c`,
    `server/cmove.c` `cmove_cancel_auto`, `server/repld.[ch]` `repld_log_bounds`, `server/cvol.c`,
    `server/chunkpeer.c`, `server/chunkpeer_cluster.c`; design-cluster-data.md E28, §5.4; D12, D13, D16):
    `HBS_VOLUMES` carries trailing per-volume `(log_start, log_end)` (backward-compatible). The cluster thread tracks
    OUT/DOWN evictions across all voters (`apply_entry` fast-pathed via `meta_entry_has_op_mask` for `STRIPE_SET` /
    `REPLICA_ADD`). When an evicted member returns UP with intact chunk store ids, `place_return` proposes
    `STRIPE_SET` back to it (firing `CP_RETURN_SET`, `"return-set"`) for any position whose replacement is still
    `META_STRIPE_FILLING` (never after `WHOLE` or a `whole == 1` fill report, and never breaking E9 rack survivability);
    reads during return fall back from partial `prev` to the active holder before reporting `CHUNK_ST_ABSENT`, and
    partial fills on the displaced replacement are released only via committed `MK_GC_RELEASE` once the returned holder
    reaches `WHOLE`. For an unjoined log move whose returning replica is UP, healthy, and covered by retained segments
    (`log_start <= 1 || log_end >= log_start`), `place_return` emits `PLACE_PROP_MOVE_CANCEL` (`cmove_cancel_auto`).
    A server that dies for good while it fills a copy (Specular's D-16, D-17): a move's target goes OUT like any other
    server, `place_cancel_gone` then cancels the move (target OUT or DESTROYED, not in the ISR; an operator's move too),
    and a learner that moves in for nobody (`replica reset`) counts as a move only while its server is in the cluster
    and its copy has not failed for `failstop_out_s` (`rep_filling`; D-42: `test_cluster resetfault`, mutant `faultlearner`
    in `test_place`), else the volume stayed a copy short for ever (`test_cluster gonetarget`; mutants `targetkept` in
    `test_pout`, `deadtarget deadlearner` in `test_place`, the first two in `sim_place` as well, all three in
    `make return-mutants`). A move whose new copy has been LOCAL_FAULT for `failstop_out_s` is cancelled the same way
    (D-37; mutant `faulttarget`, `test_cluster movefault`), the Raft leader remembers the pair (volume, server) in `g_bads`
    (`cmove.c`, not in the record; rules in `place.c` `place_bad_*`, `place_in.bads`; D-41: another server while there is one,
    else again after a pause that doubles; a new caller that picks a log target by itself must ask `place_bad_rank`;
    `test_cluster badserver`, mutants `badagain balancebad`), and a DAMAGED one is reset by `cheal.c` and the move goes on
    with the new copy (mutant `healskipmove`, `test_cluster movedamaged`). A third copy that is lost while the move
    waits to shrink the ISR (D-18): lost for good, `cmove.c`'s `shrink_min` does not wait for it (never below the
    volume's `min_isr`, but for a cancel that gives up a damaged or lost copy; mutants `movekeeplost movecancelsmall`); damaged and out of the ISR, `cheal.c` resets it once the copy that moves
    in has joined (mutant `healwaitsmove`, `test_cluster movethirddamaged`). Never let the repair of a copy wait for a
    move that waits for that copy. A cancel gives way by the same `copy_lost` of the old copy (`movecancelfault`):
    judged apart, the shrink would drop the good new copy for the lost old one. A move that waits because the copies
    that would stay are damaged gives the order to take the damaged one out of the ISR itself (`wait_with_out`): the volume
    leader's own removal (`damaged_leader_sync_locked`) stands back while a move runs, and `cheal.c` resets only a
    copy out of the ISR.
    `tests/test_place.c` (`--mutant takebackwhole`), `tests/sim_place.c` / `tests/sim_place.sh` (`takebackwhole
    partialdelnow`), `test_cluster ecbackduring ecbackafterwhole logbackduring`, and `make return-mutants`
    (`takebackwhole partialdelnow`).
  - **Cluster balancer** (R9, r9-balance; `server/balance.c`, `server/place.[ch]`, `server/cluster.[ch]`,
    `server/meta.[ch]`, `server/sfill.[ch]`, `server/rsnap.c`, `server/chunkpeer_cluster.c`, `tools/cluster-cli.c`;
    design-cluster.md §3.2, design-cluster-data.md §6.2–6.3, E9, E51, D18–D20):
    `balance_plan()` / `balance_plan_ex()` / `balance_plan_summary()` are pure greedy planners (no I/O, no clock,
    no locks) over log replica lists (even replicas across compute-capable UP members, preferred-leader `rep[0]`
    preference, pair spread, E9 rack survivability never broken, R13 fast-log/role/fill respected), EC stripe
    positions (chunk byte utilization per capacity when >=5% imbalanced and capacity-weighted position counts within
    the same storage disk class, never exceeding the fill mark), and leaders via R4 planned transfers (when
    `leader_balance_s == 0`, leaving R4's `ctransfer.c` untouched when `> 0`). Bounds: <=5% of positions moving at
    once (min 1, per group and cluster-wide), automatic plans moving >25% of cluster positions stop and log
    (override via `CLUSTER_OP_BALANCE = 22` / `tsdb cluster balance [--apply]`, cleared on term change or new
    rebuild), never runs while any rebuild/drain/OUT/DOWN/fault/conversion is active, and never lowers any margin
    (add-before-drop for log moves, `FILLING -> WHOLE` + 1x copy from UP `prev` before `MK_GC` release for stripe
    moves). Controlled by live-changeable `balance` setting (`on|off`, default `on`, `META_SNAP_VERSION = 12` /
    `"TME9"`); balancer transfers pace under `PACE_MARGIN_BALANCE` (`balance_mb_s`, yielding whenever any rebuild is
    active). `tests/test_place.c` (`--mutant balanceunbounded`), `tests/sim_place.c` / `tests/sim_place.sh`
    (`balanceunbounded`), `tests/test_sfill.c` (balance yields to rebuild without worker-pool deadlock),
    `test_cluster posbalance`, and `make balance-mutants` (`TSDB_PLACE_MUTANT=balanceunbounded`,
    `TSDB_SFILL_MUTANT=balancedecode`).
  - **A replica applies a committed MK_COLD** (R8, r8h; `src/ecapply.c`, design-cluster-data.md 2.3 step 6): it checks the
    marker (every object record names its oid, the key and the marker's Z; one `.ec` file per object; each Y's header
    check), stages the files, numbers the `.ec` parts in the leader's block order with Y above them (never the marker's
    order), records PPOS for every new name at Z (Y too, which design 2.3 lets keep the leader's ppos: at Z is
    conservative for the `<= Z` rule) and RSTATE `doing` before the intent, then under `publish_lock`, `latest_rw` and
    `db->lock` checks its own parts of the key (any with a ppos above Z, or with no PPOS record, which is unknown: nothing
    retired, durable `DIVERGED`; none listed: the key was dropped, nothing listed) and writes **intent v5** (`N tmp final` per
    `.ec`, `Y tmp final`, `R part settled_part` per own part, a hash), fdatasyncs it and the directory, renames N, Y, R and
    syncs the directory. A merge of its own parts in flight finds them `dropped` and drops its output. Recovery
    (`ecapply_recover`, first pass of `intents_recover`): any new name on disk means the apply stands; nothing renamed
    with every tmp and source there rolls forward; a tmp gone rolls back (the replay applies again); an own part gone
    rolls back DIVERGED; the directory is synced before the intent is unlinked. A v5 intent torn into its head line is
    reported by the generic path with insert wording. `ecapply_cold_decide` (RSTATE `doing` at a replay, on a leader too:
    its swap records the COLD): every oid listed is done, none is not, some or one twice is damage. Crash points
    `cold-before-apply`, `cold-mid-intent` (after the `.ec` renames), `cold-mid-reencode` (the same step, only for a COLD that retires objects). `tests/test_ecapply.c` (power loss at every step
    of the apply and of the recovering open, a tampered marker, several objects, a second COLD of a key; 17 mutants in the
    Makefile: `recnodirsync v5nodirsync coldnoflushthrough ycold ecabovey pposignored leaderswapnors pposafterswap
    mergekept notfoundzero noorder checkz seenskip noyhcheck decidesome recrollmissing recnodiverge`).
  - **The settle reads each byte once.** `eng_settle` checks the granule crcs, the footer hash and the class judgement on
    the stripe copy it then encodes (`chunk_be_put_stream`): a check on a second read could pass on bytes that differ
    from the encoded ones (mutant `settletwopass`). A CORRUPT check marks the part damaged and writes no chunk.
  - **The read seam always checks**, with `verify_checksums` off too (above): an `.ec` granule is never decoded from
    bytes nobody checked, so a damaged chunk is an erasure and never wrong values (mutants `seamnoverify`, `cachekeyoff`).
    `src/eccache.c` also runs sequential granule prefetch (R8 D19, `r8p-prefetch`): a miss continuing a walk in 16
    per-cache stream slots reads `N` = 4..32 granules in one RAW range read (bounded by `budget/4` and 4 MiB, pinned
    entries never evicted, falling back to single demand reads on range failure; `test_seam` mutants `prefetchnocheck
    prefetchevictpinned prefetchnodouble prefetchdupkey prefetchforgetlive prefetchnofallback`).
  - **The source stays for `keep_s` from the record's `settle_ms`**, and for as long as its digest has not matched.
    On one server (and for a cluster leader's own `settled_` files), `src/eckeep.c` runs R7's byte digest; in a cluster
    (R8, `src/ecdigest.[ch]`, `src/eckeep.c`; E26, D6, D7, D25), the leader computes `ec_logical_digest` of `I ∪ Y`
    (rows per series in `(series, ts)` order visible under the retention cutoff at `now_ms` without clamping, plus
    canonical per-series tombstone union clipped to `[max(cutoff, key start), key end)` when `MKD_TOMBS` is set under
    `ret_lock`) and appends `MK_DIGEST` (`now_ms`, `MKD_TOMBS`, oids, digest). A replica's COLD apply binds its retired
    `settled_` files in an unarmed `digest_<key>_<z>` job file, `ecdigest_apply` arms it (`ECDJ_ARMED`, superseding
    earlier unarmed jobs of the key below `z` as `ECDJ_SUPERSEDED`), and `eckeep`'s thread verifies granule checksums
    and digests: a match writes `ECDJ_MATCHED` before release at `settle_keep_s` (unlink + `eng_sync_dir`, job file
    removed after its last copy). Whoever writes a job file calls `ecdigest_jobs_ready` first, with no engine lock held
    (`cold_apply` before `publish_lock`, the leader's prebind): the one listing of the directory's jobs removes every
    `digest_*.tmp` as a crash's rest, and run beside a write it took that write's file and failed the engine
    (`test_ecapply --case jobsweep`, mutant `digestnotready`). For **D25 rot** (`ECKEEP_ROT`: logged, `eckeep_copies_lost++`, `.ec` served, released
    at deadline), leader/single-server byte-digest checks (`digest_part`) trigger it when the chunk object matches its
    record while the kept `settled_` copy fails its checksums, whereas replica `MK_DIGEST` jobs (`ecdigest_job_check`)
    verify the retired copies' checksums against `MK_DIGEST` without re-reading the chunk object (failing checksums or a
    missing copy without `ECDJ_MATCHED` -> `ECKEEP_ROT`). A digest mismatch (or unreadable rows) with intact checksums
    triggers durable `DIVERGED` (`ec_diverge`, `src/ecdiverge.[ch]`): `DIVERGED` file is synced before `db->diverged` is
    set, read at every open so restarts keep refusing the volume (`TSDB_ERR_UNAVAILABLE`, `LOCAL_FAULT` in cluster
    heartbeats, `tsdb_volume_diverged` = 1), until `tsdb DIR volume diverged --clear` (refused on cluster volumes, D23;
    use `tsdb cluster replica reset` to rebuild the replica instead). On a single server (`src/ecunsettle.[ch]`, R15
    `r15-reverse`, D14), `volume diverged --clear` calls `ec_unsettle_diverged_cli` -> `eng_unsettle(db, key)` to restore
    every `.ec` part `P` of each diverged key to its exact local `P.part` (preserving block range and level; Source 1:
    verified `settled_P.part`; Source 2: decoded from the tier with cell-sum, `object_xxh64` byte digest, and full part
    granule/footer verification into `tmp_*.part`) and retire `P.ec -> retired_P.ec` through **intent v5** reverse lines
    (`L <settled_P.part|tmp_*.part> <P.part>`, `U <P.ec> <retired_P.ec>`, `ec_swap_unsettle` / `unsettle_recover` in
    `src/ecswap.c`), clearing durable `DIVERGED` only after every unsettle swap is durable. `ec_swap_unsettle` serializes
    with `tsdb_drop_before` via `db_pub_begin`/`db_pub_end` (and `ttl_select_locked` in `src/merge.c` skips keys with a
    `settling` `.ec` part), `drop_name_recover` in `src/part.c` maps a drop intent naming an
    unsettled `P.ec` onto `P.part`, `eckeep_unsettle_locked` clears keep/graveyard state on both fast and decode paths,
    and both `ec_swap_commit` and `eng_unsettle` refuse a part whose `retired_<P>.ec` is still awaiting GC.
    `tests/test_ecunsettle.c` (crashfs power-loss sweeps on both sources, `make ecunsettle-mutants`:
    `unsettlenodecodecheck`, `unsettlerank`), `tests/test_ecdigest.c` (mutants `digestbytes digestnotomb
    digestnoretention digestbelowtrue digestnots digestfreezerows digestlocalbelow`), `test_ecapply --case digest|digestpower`
    (mutants `digestnocompare digestanyz digestnosupersede digestnocrcwalk digestrotmatches digestnojobremove
    digestjobnosync keepnoclock`), `test_keep` (mutants `divergemem clearcluster releasenosync rotdiverges`). A copy's
    deadline is counted through `keep_until` (`src/eckeep.c`), never from `eng_now_ms` directly: jobs load, and the
    digest thread runs, before `ret_clock_init` has set a replica's clock.
  - **Chunks are deleted at the last reference.** A retired `.ec` keeps its `retired_` name until every chunk of its
    object is gone, and nothing is deleted while any `.ec` part of the object is open (`part_open_ec` -> `ecgc_hold`,
    `part_unref` -> `ecgc_last_unref`, O(1) holds in the tier keyed by part pointer and `(volume, oid)`). On a single
    server the open sweeps orphans (`ecgc_open_sweep`, D6) before any engine thread starts; on a cluster EC volume both
    R7's purge and open sweep are skipped and deletes go solely through committed `MK_GC` (`src/ecgcmk.c`, E14, D13).
    Never put chunks in a single-server store before the sweep without `ecgc_test_nosweep`. No engine lock is held
    across an encode, a put or a chunk delete.
  - **Refused where unbuilt**: parts without granules and v8 parts are never settled (a settle must also never take a
    part `rewrite_alone` would still take, `src/ecskip.h`: single-server `settleable` checks it only through
    `merge_selectable`, while the cluster branch of `ecpolicy_pick_locked` (`db->ec_cluster`) and `eng_settle` explicitly
    require `p->level > 0`, D18); a non-leader replica, a
    follower or read-only open (R15 D13: followers of a `TIERS` database open a read-only tier and read `.ec` parts
    through their own `eccache`; a follower without a tier that meets an `.ec` name still stops with one line per D7),
    a build without `TSDB_EC` and a
    tier with a store that is not UP settle nothing. Single-server tiers from `TIERS` (`requires=tier`) and cluster EC
    volumes (`requires=cluster,tier,ec` via `chunkpeer_cluster_prepare`) are production in 0.11.0; `TSDB_TEST_TIER`
    (with `TSDB_TEST_TIER_I_KNOW=1`) is a test-only override (refusing `dirs=`/`k=`/`m=` beside `TIERS`). From
    `requires=tier` on, every open with no tier configured (including a read-only or follower open without `TIERS`) and
    every build without `TSDB_EC` fails. On x86-64 (unless `NO_EC=1`), the embedded bindings (`client/rust-sys/build.rs`,
    `vendor.sh`, Python/Java embedded) compile `src/ec` with `TSDB_EC` so tiered databases open embedded; non-x86-64
    and `NO_EC=1` builds refuse `requires=tier` at open.
  - **Late rows** go to young parts above the object and settle again as further objects of the key (E6); `eng_reencode` /
    `ecpolicy_pick_reencode` (R10) combines them (`> ecpolicy_objects_max` or `> 10%` tombstones) on both single-server
    tiers and cluster EC leaders (`r10-crepl`, D24). On a cluster EC leader (`eccold_reencode`), re-encode enforces the
    suffix LWW invariant (no `.ec` above `I`, no young part below `I`), merges/verifies pre-put, puts to the stripe group,
    gates and cuts at `Z`, appends `MK_COLD` naming both the new object (or empty `.part` as `Y`) and the retired oids
    (`nretired`/`retired`), swaps via `ec_swap_reencode` with `ecapply_swap_pre/post` and `need_digest` GC gating, verifies
    the post-swap read-back logical digest (`ecdigest_leader_reencode`), commits `MK_DIGEST`, and only then releases retired
    objects to `MK_GC` (`need_applied = digest_pos`) and young sources to `eckeep`. Replicas apply `MK_COLD` in `ecapply.c`
    (retiring named `.ec` parts as `retired_*.ec` and own non-`.ec` parts `<= Z` as `settled_*` under intent v5, diverging
    on parts `> Z`, with `ecapply_cold_decide_ex` handling empty-output recovery) and verify `MK_DIGEST` synchronously on
    jobs with `retired_*.ec` before advancing `applied` (with bounded transient-`UNAVAILABLE` retry, never acknowledging on
    transient unavailability or digest mismatch/`ECD_REFUSED`; per D25, permanent chunk absence or rot across UP stores
    after bounded retry sets `ECDJ_ROT`/`ECKEEP_ROT`, counts copies lost, and releases unchecked so historical WAL
    catch-up after GC or stripe rebuild does not fail-stop). Test hooks `TSDB_REENCODE_HOLD` (a conversion's REENCODE too), `TSDB_ECCOLD_TEST=pause_before_digest=<path>`,
    `TSDB_ECCOLD_MUTANT=retiredunnamed`, `TSDB_ECGC_MUTANT=gcbeforedigest`; tests `test_ecapply --case reencode`,
    `test_cluster reencode` (in `CLUSTER_SCEN_3`), and `make reencode-mutants` (`retiredunnamed`, `gcbeforedigest`).
    Cluster unsettle (`r10-unsettle`, `MK_UNSETTLE = 14`, §6.4, D14, D27) converts settled keys back to plain `.part`
    files on all log replicas: `eng_ec_keys` lists settled keys, `eng_unsettle_key` prepares local `.part` files unlocked
    (Source 1 `settled_` or Source 2 cluster chunk decode with sum/digest/granule checks), takes `jr_serial`, arms
    `db->unsettle_hold_pos` before appending `MK_UNSETTLE{key, oids[]}`, waits for commit, and swaps via
    `ec_swap_unsettle_at(..., pos)` (recording PPOS durably before intent v5, clearing `unsettle_hold_pos` under
    `publish_lock` after post-rename dir fsync, and cleaning up stale `digest_<key>_<z>` jobs via
    `eckeep_unsettle_cleanup_jobs`). While `unsettle_hold_pos > 0` (including after an `INDETERMINATE` depose when
    `pos != 0`), `REPL_A_SAVE` clamps `REPL.floor` and `keep_floor` below it regardless of `rv->mode`, and `snap_make`
    (loading `lead_commit` before checking the hold under `publish_lock`) returns `SNAP_RETRY`. Replicas apply
    `MK_UNSETTLE` in `ec_unsettle_apply` (dropping `rp->mu` across decode with bounded transient-`UNAVAILABLE` retry,
    swapping durably before acknowledging). Every peer's `REPL_M_ACK` reports `r->applied` in its `commit` field
    (`repl_applied_floor` tracks the minimum across all log replicas, resetting on `rid` change or `repl_reconfig`),
    and `ecgc` gates cluster `MK_GC` of unsettled objects (`need_applied`, plus `ecgc_eng_ready` failover gating for
    `loaded_from_disk` retired `.ec` objects not referenced by a live `.ec`) until every log replica has applied
    `MK_UNSETTLE`. Progress counters export via `ecunsettle_get_progress`. Crash points `unsettle-mid-apply` and
    `unsettle-after-marker`; test hooks `TSDB_ECUNSETTLE_TEST=trigger=<path>[,after_marker_ms=<N>]` and
    `TSDB_ECUNSETTLE_MUTANT`; tests `test_ecapply --case unsettle`, `test_repl` (`applied_floor`), `test_cluster unsettle`
    (in `CLUSTER_SCEN_3`), and `make unsettle-mutants` (`unsettleleaderonly`, `unsettlenogcgate`, `unsettlenofloorclamp`,
    `unsettlesnapnohold`). Cluster salvage (`r14-salvage`, `MK_DROP_OBJ = 15`, E15, §5.8, D26; `src/ecsalvage.[ch]`):
    `cnode_destroyed_admin` refuses while target is still heard (`cl_heard_fresh`) and `META_OP_MEMBER_STATE` ->
    `META_DESTROYED` marks all disks `META_STORE_DESTROYED` and recomputes capability; `CLUSTER_OP_VOLUME_SALVAGE = 27`
    (`tsdb cluster volume salvage PEER VOLUME [--force]`) reports whole-log-group loss on the Raft leader or dispatches
    asynchronously on the volume leader (checking `cluster_copy_caught_up_at`, refusing OUT holders without `--force`),
    commits `MK_DROP_OBJ` under `jr_serial` with `unsettle_hold_pos` armed before append and retires via `ec_swap_salvage_at`
    (with `ecgc_retire_locked_at` gated on all replicas applying past `MK_DROP_OBJ`, and `ec_salvage_apply` on replay/followers).
    `server/margins.c` counts `META_STRIPE_FILLING` with destroyed `prev` as lost until `WHOLE`; `server/chunkpeer.c`
    fast-fails `CP_NODE_DESTROYED` peers (`TSDB_ERR_IO`); `server/tsdbd.c` refuses writes on `tier=lost` with `TSDB_WHY_LOST`
    while `cvol_vol_has_lost_ec` (cached on `parts_gen`/`applied`/`stripe_version`) holds and resumes after salvage;
    `eccache_set_corrupt_hook` + `agg_worker`/`multi.c` cold-error propagation cover `sched.c` helpers. Crash point
    `salvage-after-marker` (`CP_SALVAGE_AFTER_MARKER`); tests `test_cluster salvage` (in `CLUSTER_SCEN_4`) and
    `make salvage-mutants` (`salvageheard` via `TSDB_CLUSTER_MUTANT`, `salvagenotlost` via `TSDB_SALVAGE_MUTANT`,
    `salvagestop` via `TSDB_CVOL_MUTANT`).
    Answers do not change (`tests/test_settle_oracle.c`).
- **NFS followers.** MANIFEST is rewritten in place with a checksum, never
  renamed. Replaced parts are renamed to `retired_*` and deleted after
  `obsolete_part_lifetime_s`, never unlinked at once: a follower on another
  host may still have them mapped. A follower knows a part by its name and a
  segment by its number, so neither is ever used again (`FNO`'s floors).
- **The granule index** is read in place from the part's mapping: readers use `gx_count`, `gx_ts`,
  `gx_series`, `gx_load(p, i, GW_*, &g)` (only the groups they need) or `granule_read_at`, never a
  `struct granule` array on disk (that 192-byte struct is the decoded form; there is no `p->g`). A new
  statistic needs a `GF_` field, its `field_value` in gindex.c and a `GW_` group in `gx_load`, and cases in
  `tests/test_gindex.c`. The encoding is integer and compiled once: every CPU decodes the same bits.
- **Granules** never span series, and in class 1-3 partitions never a base partition (day) edge either
  (`GRANULE_CUT`, `pw_add`; a merge copies a granule verbatim only inside one day): day and coarser buckets then
  answer from statistics as in day partitions, bit for bit. Nor does a granule span a UTC hour edge where its series
  is dense (hour cuts, `HOUR_CUT_MIN` = 3000, compile-time; `hour_lim`, `hk_cut`): at least 3000 rows of the series,
  as given to that writer, lie in the hour before the edge. Hours and the days of whole-hour zones then answer from
  statistics too. The rule counts the rows of the hour, never the rate of the last few (a burst is as fast as 1 Hz
  while it lasts: a bursty series below 3000 rows an hour keeps its 8192-row granules) nor the class (a short
  retention keeps slow series in class 0). A writer counts only the rows it was given, so a part that begins less
  than 3000 rows before an edge (a flush, the first edge of an insert) does not cut there; the merges that see the
  hour do. A merge copies a granule verbatim only where one writer given its rows would cut them the same way
  (`pw_copy_fits`): no cut inside it, and a short one must end where the writer ends it (an hour cut, a day cut, or
  the series' last row in the merge) with nothing of the series before that end left (in another source or later in
  its own run); the counts come from the granule's count, window and longest gap between rows (`tw_gap`), and from
  its decoded timestamps where those do not decide. Pending rows of the series go out before a copy only where a day
  or hour cut lies between (`pw_hcut_before`). These rules shape the layout only: what makes a copy correct is
  `before_rest` and no tombstone or retention filter. Readers take any granule boundaries, so hour cuts are not part
  of the format; a database written before keeps its granules until merges rewrite them. `test_classes hourcut`
  checks it (the hook `hour_cut_min`, 0: off, gives a database without them). Answers do not depend on the layout,
  but for the last bits of float sums (float32 values too are summed in doubles per granule: exact only while their
  range and count fit 53 bits), variances and TWA areas, which combine per granule.
  Their count/nulls/sum/min/max, and m2 (floats) or the sum of squares (integers), must match the rows exactly,
  because aggregates use them instead of decoding.
- **Value types.** A series' type is fixed at creation and lives in the SERIES
  dictionary, not in the parts. Values travel as slots of `type_width(type)`
  bytes (4: float32, bool, state; 8: float64, int64); the memtable and the WAL
  hold 8-byte slots for every type. Null is a reserved value per type
  (`type_null`), so a null written later replaces an older value like any
  other write. Aggregates skip nulls; integer sums are exact (128 bits).
- **Rounding mode.** The float codecs keep an integer only when it rebuilds the value bit for bit, so their blocks and
  decoded values depend on the CPU's rounding mode, which is per thread (a host application may set it; the engine never
  does). The five block entry points that do such arithmetic (`block_encode_f32`, `block_encode_vals`,
  `block_decode_f32`, `block_decode_vals`, and `block_encode_ts`, whose entropy estimates pick a transform) run with
  round-to-nearest and put the caller's mode back (`src/fpmode.h`, `fp_nearest` / `fp_restore`, around a noinline body:
  GCC does not model MXCSR). A new entry that reaches the codecs another way needs the same; `tests/test_levels.c`
  (`rounding_modes`) encodes and decodes under every mode. "The mode" is MXCSR's rounding, flush-to-zero and
  denormals-are-zero bits (a `-ffast-math` host sets the last two) and the x87 word's rounding and precision (the long
  double of `int_variance`; glibc's `fesetround` sets both units); on arm64 FPCR's rounding and flush-to-zero (and
  FEAT_AFP's FIZ and AH); the restore keeps the exception flags. The same wrapper covers the part writer's granule
  statistics and TWA areas (`pw_stats` in `pw_emit`), the index's derived areas and float32 forms (`gix_encode_parsed`),
  a merge's copied entries (`pw_copy_load`, `tsdb_optimize` merges on the caller's thread), the latest table's build on
  the opening thread (`latest_build`), a series' class decisions from its rate (`decide_fresh_ex`, `cls_flush_guard`,
  `cls_observe` in `src/classes.c`), the bucket, spread, TWA and LTTB queries (`eng_query_group`, `eng_query_spread`,
  `eng_query_twa`, `eng_query_lttb`, `eng_query_first_last`, `eng_query_resample`; the bounds forms and
  `tsdb_query_multi` reach them; the host callback of LTTB and of resampling runs in the host's mode again), and the value
  filter's comparisons in every query that takes one (`src/vfilter.c`, `src_no_match`). Each entry sets the mode itself, on whatever thread runs it: that is what the tests prove.
  Every engine thread under `src/` starts at the defaults (`tsdb_thread_create`, `tsdb_thread_create_attr` in
  `src/compat.h`; never a bare `pthread_create`; the vendored `src/rawcs/` keeps its own two: scrub and collector
  pacing, no stored or answered value): the scheduler's helper jobs (`agg_worker`, `dense_worker`, `twa_worker`) and
  `latest_build`'s threads have no wrapper of their own and rely on it; for the rest it is defence in depth. A SIGBUS
  caught by `bg_run` inside such an entry puts the caller's whole control state back (MXCSR and x87 word, FPCR on
  arm64). A new entry that computes stored or answered float arithmetic needs its own wrapper. Out of scope on purpose:
  the statistics' integer estimates (`hll_estimate`, the residency scaling: a mode moves one only at an exact half) and
  merge selection (`log1p` in `src/merge.c`; layout depends on timing anyway). `tests/test_threads.c` (answers bit for
  bit under every mode, at 1 and 32 threads, the database opened in the mode or not; `restore_keeps_flags`: the inexact
  flag in MXCSR (or FPSR) itself; mutants `twanofp spreadnox87`, and `lttbnohost`: LTTB's callback left at nearest) and
  `test_levels` (`parts_under_modes`: parts byte-identical, a regular grid and float32 subnormals among them, merged
  twice so that granules are copied, and the latest table an open in the mode builds; `classes_under_modes`: the classes
  chosen and CLASSES written, on the edges of a fresh series, the flush guard (a `tsdb_flush` on the caller's thread)
  and an observed part (`tsdb_test_observe`); mutants `pwnofp ixnofp clsnofp guardnofp obsnofp copynofp ltabnofp`).
  `block_encode_ts`'s wrapper is a guard without a test that fails without it (no near tie can be built). The FZ cases
  on arm64 are compiled but have not run there (docs/tasks/macos.md).
- **Partition classes** (`src/classes.c`). A series' rows go to partitions of 1, 7, 28 or 364 base partitions by
  its class; the key is `4 x first base partition + class` (`partition_classes = 0`: the base number). A switch
  (series, T, class) never rewrites rows: T is past every row of the series in parts and memtables and every row
  of a flushed memtable whose WAL segment may still replay (`db->wtail`, per series, kept until
  `wal_removed_synced` passes its segment; on a replica until that or its replay start, RSTATE `kept` as saved, the
  start its ACK sends; an entry is sorted only when a fold past the cap or a switch needs it, under `flush_lock`), so a replay maps each WAL row to the key its flush used: a deleted row
  merged away cannot come back under another key. A segment counts as gone only when it was unlinked before a
  directory fsync (`eng_sync_dir` moves `wal_removed_synced` to the `wal_removed` it read before the fsync); a
  failed unlink holds `wal_removed` back until a later flush removes it. A T more than 366 days ahead of now is not
  written (the series keeps its class until the far row is gone).
  **One (series, ts) is never in two keys**: queries rank rows by part `max_block`, which is right only within a
  key (a merge in one key can span another key's tombstone and let an older copy win). So **every placement reads
  one frozen history**: a large insert, a replace and a flush hold `cls_rw` for reading (`cls_freeze`/`cls_thaw`)
  from their first class lookup until their parts are listed, never while waiting for a merge or a flush, and a
  switch takes it for writing; never re-read the live history in the middle of a placement. Backstops: the part
  writer refuses rows out of (series, ts) order (`TSDB_ERR_CORRUPT`, nothing written), and the open checks every
  part against CLASSES (`cls_check_parts`; a granule that spans a switch is decoded and judged by its rows). A
  replace classifies a fresh series like a large insert. `CLASSES` is append-only (24-byte checksummed records),
  synced (and its directory, when new) before anything relies on a record, fail-stop on error, torn tail cut,
  loaded before the WAL replay.
  On a replicated volume (design-cluster 5.4) a replica takes the leader's T exactly, so the leader's T lies past every
  row any member may still replay (its WAL tails are pruned by the members' replay floor, never by its own removed
  segments, and a replica checks that T against its tails up to its replay start, never its removals alone, and a switch waits while that floor is unknown or below its open), and the CLASS marker precedes the
  CLASSES record inside the switch.
  `tsdb_part_info.partition` stays the base partition number (where the partition starts); `cls`, `start_ms`,
  `end_ms` say the rest. Tests that count parts per base partition or name `p<N>_` files set
  `partition_classes = 0`.
- **Login and rights** (`server/auth.c`, `docs/design-auth.md`). Every op needs a row in `auth_ops` (who may send
  it, the rights, where its series are: a name, an id, an id per row, QUERY_MULTI's ids); a new op in `TSDB_OPS`
  without one is refused and fails `tests/test_auth_ops.c`. Ids that only an op's case finds (a row per series of a
  packed insert, QUERY_MULTI) are checked in that case. Grants name series (`all`, `prefix:`, `name:`, `glob:`), so
  an id is checked through its name (`tsdb_series_name`) and the answer cached in the user's rights map: names never
  change and ids are never reused, which keeps the cache right until the user's grants change (then the map goes
  with the user's state, marked stale; a request already running finishes under its old rights). An id that resolves
  to no name is DENIED and not cached. **Denied and missing look alike**: a name outside the user's grants, and any
  id the user holds no right on, is `TSDB_ERR_DENIED` whether the series exists or not; a missing id is DENIED for
  every user without the needed right on `all`. A missing name inside the user's grants is `TSDB_ERR_NOTFOUND` (the
  clients and the sink rely on it: look up, NOTFOUND, then create), as is anything missing for a user with the
  right on `all`; QUERY_MULTI
  answers DENIED per series, an insert frame with one denied row is refused whole. Before login only HELLO,
  AUTH_START and AUTH_CONTINUE pass; every failed login is `TSDB_ERR_AUTH` with no body, an unknown user included.
  Passwords never travel (clients send a verifier) and never appear in argv or logs. USERS keeps the rules of the
  other append-only files (checksummed records, OFD write lock, torn tail cut, damage fails the open), and a failed
  write or fdatasync of it is fail-stop (tsdbd exits with status 1 before acknowledging): an acknowledged revoke
  must not come back after a power loss. `--no-auth` checks nothing and refuses the user admin ops.
  On a `--cluster` server (design-auth.md §12, A30-A33) the users are the metadata group's: auth builds its snapshot
  from the users watch (users.c's group store, no file), a root holding USERS is refused at start naming
  `tsdb cluster user import`, logins answer UNAVAILABLE until `cluster_users_caught_up()`, the admin ops propose
  through `cluster_user_propose` and answer once committed and back in the local copy (a failed proposal changes
  nothing); one the copy finds a no-op or refuses is answered only after a read barrier (`cluster_user_sync`: the
  leader's commit index under its lease, this copy's users through it; a no-op also waits for the members) and a check
  again, never from a lagging copy; `users_push` keeps the last list while a promoted member's copy is rebuilt
  (`core_boot`), so logins and sessions there go on; and `tsdb DIR user` refuses a root marked `CLUSTER_USERS`.
  `test_cluster login|userimport|volrefuse|userstale|userpromote|userreplay|userlease`, `make auth-mutants`.
- **Storage outages** (ha.md 15, N1; `src/health.c`, `server/domains.h`, `src/revalidate.c`). A volume on NFS that is
  down must refuse fast while the other volumes go on, and come back without losing or resurrecting anything.
  `tsdb_health_*` (probe threads with `O_DIRECT`, no engine call) gives each domain UP, DEGRADED, DOWN, RECOVERING.
  Every `route()`-family lookup in `volumes.c` takes a reference on the engine (`refs`, the `EREF` cleanup attribute)
  and refuses a quiesced volume with `TSDB_ERR_UNAVAILABLE`; `tsdb_volume_quiesce`, `_idle` (waits for refs to reach
  0, with no deadline when asked: a call stuck in NFS cannot be interrupted), `_reopen`, `_resume`. A reopen halts the
  old engine (`eng_halt`: joins the flusher and merges, no flush), checks what is on disk against what it remembers
  (`tsdb_volume_report`: WAL tail by checksum through a fresh `O_DIRECT` read, then a re-log of the memtables into their own
  segments when it does not match, below; SERIES and STATES repaired from memory; parts gone and not merged into others are
  `lost_parts`, as is a RETENTION or CLASSES shorter than the engine's, `lost_log_bytes`; a merge the storage took back
  counts as lost too; the volume is left quiesced, DIVERGED, until `tsdb_volume_resume`, and tsdbd keeps it so until a
  restart), opens a new engine on a dup of
  the old lock fd (the flock is never released) and swaps it under the wrlock; the old engine is retired, never
  freed with its name strings (`kept_names`). Never retry the failed fsync of the old fds: only a reopen that replays
  from disk is trusted. The re-log writes rows up to `wal_durable` in sync mode (rows past it were never acknowledged)
  and every memtable row with `wal_sync_ms > 0` (acknowledged by contract). **A row is in one segment only, at every
  moment** (`wal_relog`): each memtable's segment is written again under its own number into `wal_<seq>.relog`, and
  SESSIONS (the idempotent writes, whose records go with the old segments) into `SESSIONS.relog`; all of it and the
  directory is synced, and then **`RELOG`**, a list of them, gets its name: the one commit point. Before it the old
  files are the log (an open removes the new ones), after it the new ones are: each is renamed over the old one, the
  directory synced, `RELOG` unlinked, the directory synced again. A writer's open finishes a `RELOG` before it reads
  SESSIONS or any segment (`wal_relog_finish`, which syncs the directory first: the name it found may be in the page
  cache only); it checks every file of the set before the first gets its name, and damage fails the open with nothing
  changed. The next attempt of the same process never needs the last one's files: it writes all of them again from
  memory (always, once one attempt has: `relogging`), each under a `.relog.tmp` name until it is whole and synced, so
  that a `RELOG` that stands lists whole files at every moment. Never rows in a further segment beside the old ones,
  which a power cut between the two steps replays both (a counter then counts twice, a series with several rows per
  time holds them twice; so it was up to 0.13.0), and never SESSIONS on its own: before the rows it calls a write
  applied whose row is gone, after them a resent one is applied twice. The number stays because of the parts: a flush
  that failed after its renames is skipped by the replay only through its segment's number. The records keep to the
  segment's range of `fno`, a marker (`MK_NOW`) ends it, so the numbers never go back; a follower compares the first
  record of a segment it has read from (`tail_segment_fd`) and reads on in a replaced one only after the next
  MANIFEST, or at once when it has shown no row of it (one whose start cannot be read is an error, never "unchanged";
  another inode is another file, whatever it begins with). SERIES and STATES are repaired before (rows of an id that
  no file names do not open); SESSIONS is added to the one on the disk (a reopen that failed may have replayed a write
  that was refused here), which is `SESSIONS.relog` where an NFS rename over SESSIONS ended halfway. A Linux NFS
  client replaces a file it has open in two requests (to `.nfsXXXX`, then the rename): the engine closes its own
  descriptor first, and `RELOG` covers a crash in between. With the feed on, a reopen that failed after its replay has
  renamed the segments: the `fwal_` name goes, or it stays for ever. A segment without a row starts with a marker at
  its first number, from where the open looks for the links of commits that are gone. A leader refuses a re-log; a
  replica has none to write (`wal_enabled` is off). **A halted engine never comes back and never flushes**
  (`eng_halt`, `halted`, `eng_hands_off`): a reopen that failed may have replayed its rows into parts, so
  `tsdb_volume_resume` refuses it and `tsdb_close` writes what only the memory holds into the log
  (`volume_save_last`), or returns an error. `tests/test_relog.c`: a power loss at every step of a reopen
  (`--no-cuts`: all but that), mutants `newseg nosync nodirsync noendsync noend readon headguess standstill nofinish
  keepopen latedicts sealforget refused nosess oldsess sessfirst keepfwal nofirst direct cached dropbad sessbad
  sessgone once sameino haltflush haltnosave haltresume`. A request
  parked on a stuck volume is
  abandoned through `tsdb_set_abandon_flag` (a thread-local pointer set by the request's thread): `mem_insert` checks it
  before the WAL append (after the fence wait), `parts_publish` and `delete.c` check it under `publish_lock` before
  `parts_commit` (never inside `parts_commit`: a flush carries other writers' acknowledged rows); a helper thread that
  one day publishes must be given the flag explicitly. The same flag ends the waits of the engine's own workers at a stop
  (the clean-up's round and a settle's put, above). `tests/jepsen/outagefs.c` (`liboutagefs.so`, stacks with
  crashfs) is the fault shim; `test_outage` and jepsen's `outage` nemesis use it. mmap page faults are not gated by
  the shim. Not built yet: mountinfo discovery, parking and BUSY, a per-volume bounded queue, SIGTERM with a stuck call,
  metrics, the volumes cache, parallel open.
- **Statistics are never on the append path** (`src/stats.c`). Nothing is added to a write, the WAL, the memtable, the
  part writer or a merge: the functions that change a part list (`db_parts_insert_locked`,
  `db_parts_remove_locked`, and R7's swap `ec_swap_commit` in `src/ecswap.c`, which replaces a part by its `.ec` in place)
  push one event into a bounded ring under the `db->lock` they hold, and a nice-19
  sweeper thread (throttled to `stats_sweep_mb_s`, a hard cap) walks each added part's granule index once. A full
  ring drops events and the sweeper reconciles its records with the part list (never before the open has finished:
  `load_parts` changes the list without `db->lock`; an overflow stays set until `stats_open_done`), so the totals are
  the sum of the records and cannot drift. Statistics never write a file, never call `eng_fail` and keep answering after the engine
  failed; a failed allocation means "not counted" (`stats_parts_counted < stats_parts_listed`), never a failed
  query or write. Query counters are one block per (thread, handle), written without a read-modify-write
  (`qs_end`, about 10 ns); a thread that outlives `tsdb_close` holds a reference on the registry, not on the handle.
  A new number that is kept per part goes into `part_walk` and must make the four byte columns add up to the part's
  file (`test_stats`: `bytes == sum of tsdb_foreach_part`). **Tenant totals are the sum of the partition vectors**
  (`src/stats_tenant.c`): a total changes only together with the vector it comes from, under `es->mu`, so it cannot
  drift or go negative; a merge or a delete marks its partition stale and the recount replaces the vector whole; a
  list change moves only the series whose tenant changed, and never costs more than counting the partition again
  (`move_pv` compares the two). **The tenant side never fails the engine**: an allocation that fails there calls
  `tenants_fail` (no `abort`), the tenant numbers of that volume stop and read PARTIAL until a reopen, and every entry
  point returns at once while `tdead` is set. `tsdb_set_tenants` and a volume's catch-up with its listing
  (`volume_open`, `volume_reopen`) take `set_mu` (below `create_lock` and `layout_lock`, above the `tsdb` rwlock), so a
  list is never freed while another call pushes it and no volume misses a list set while it was being listed. A
  tenant read is PARTIAL while the engine's applied list (`es->applied`) is not the handle's. Per-tenant numbers are
  never put on the metrics port (no login there; design-stats.md section 10).
- **The latest table** (`src/ltab.c`, `docs/design-latest.md`). Per series it holds the newest non-null row in the
  parts, or a bound on it (unknown); it is read and written only under `latest_rw` (`lt->rw`), and every write section
  bumps the volume's `lgen`. Writers: publishers (in the write section that lists their parts, after `parts_commit`,
  folding each part's newest non-null row and null range; a flush of 50,000 series or more goes through the window:
  its unlocked stores only ever store the flush's own row, the rest is noted and applied in the closing section while
  `pending` makes every other writer wait), retention lengthening, `tsdb_drop_before` (the floor), a merge that lists
  across a retention change (`ret_gen`), and the warmer, the only filler, which stores a parts-only search only if
  `lgen` is unchanged since its cut and no window is open. Lookups never write it. Whoever makes an entry unknown gives
  it a correct bound and hints its id to the warmer. A new listing point must fold there, nulls included; anything else
  that removes live rows (other than rows hidden by a tombstone of a later block, rows a later write overwrote or rows
  already expired) must bump `lgen` in a write section and make the entries it may affect unknown. The table must
  always give the slow path's answer (`tests/test_latest.c` compares both after every random step). Entry words are
  loaded and stored with relaxed atomics (lookups race the window's stores on purpose); test hooks go through atomics.
  `latest_rw` is held across no I/O but `tsdb_drop_before`'s renames of the partitions it retires
  (`drop_retire_prepared_locked`, in its write section; `db->lock` is held across them too, while `drop_intent_prepare`'s
  write, `fdatasync`, and pre-rename directory `fsync` run outside both locks except on the retry-cap fallback), the settle swap's 2n renames (`ec_swap_commit`,
  `src/ecswap.c`: its input check and renames are one step against a drop, which takes no `publish_lock`; on NFS,
  snapshots and lookups of the volume wait for those round trips) and a replica's cold apply (`src/ecapply.c`: its
  check of its own parts, the v5 intent's write and fdatasync, two directory fsyncs and n + nown renames, one step
  against a drop or merge; reads of a replica volume wait for them once per COLD), and never across a lookup's reads of granules. Followers have no table.
- **Selective huge pages (Linux):** `tsdb` requests 2 MiB huge pages only on large, long-lived working sets so Linux
  THP (`enabled = madvise`, `defrag = defer` — never `defer+madvise` or `always`, which do synchronous direct
  reclaim/compaction on `MADV_HUGEPAGE` faults) and optional static HugeTLB cut dTLB walks and RDMA MR tables without
  bloating small allocations:
  - `src/compat.h`: `tsdb_thp_advise_ok()` reads `/sys/kernel/mm/transparent_hugepage/defrag` once and enables
    `MADV_HUGEPAGE` only when the host is in `[defer]` or `[never]` (so stock RHEL/AlmaLinux hosts with
    `enabled=[always], defrag=[madvise]` still get 2 MiB-aligned VMAs without synchronous compaction stalls under
    `buf_lock` / `latest_rw`). `tsdb_mmap_huge(sz)` (`#ifdef __linux__`) over-maps `map_sz + 2 MiB` when `sz >= 2 MiB`,
    trims the unaligned head and tail with `munmap`, and advises `MADV_HUGEPAGE` when `tsdb_thp_advise_ok()` (caller
    unmaps with plain `munmap(p, sz)`); `tsdb_madvise_huge(p, sz)` advises whole kernel pages inside `[p, p + sz)` when
    both `sz` and the interior span are `>= 2 MiB` and `tsdb_thp_advise_ok()`; `tsdb_zap_slices_pg(p, n, pg)` aligns
    interior `MADV_DONTNEED` slices to `TSDB_FREE_BIG_SLICE` (2 MiB) boundaries so `tsdb_free_big` zaps whole 2 MiB
    THPs without splitting PMDs when `p` is unaligned.
  - `src/ltab.c` / `src/internal.h`: `LT_PAGE_BITS = 17` (`131,072` series per page, so `lt_page.e[]` is an exact 2 MiB
    slab followed by 16 KiB `unk[]`, 128 KiB page table); `lt_page_alloc` uses `tsdb_mmap_huge(LT_PAGE_BYTES)` on Linux
    so `e[]` starts on a 2 MiB boundary and promotes to a single 2 MiB THP while staying lazily zeroed under
    `latest_rw`.
  - `src/series.c`: `series_tab_alloc` / `series_tab_free` and `series_slot_alloc` / `series_slot_free` use
    `tsdb_mmap_huge` + `tsdb_zap_slices` + `munmap` on Linux for tables `>= 2 MiB` (and `malloc`/`calloc`/`free` below
    2 MiB), avoiding `madvise` on glibc heap blocks and preserving `M_MMAP_THRESHOLD` without splitting heap VMAs.
  - `src/memtable.c` and `src/rawcs/common/bigbuf.c`: `memtable.c` intentionally stays on plain 4 KiB pages (`mt_s_grow`
    is sparse and direct-indexed by local id, so `MADV_HUGEPAGE` would risk 512x RSS blowup on sparse writes and 2 MiB
    zero-fills under `buf_lock`; `mt_blk_alloc` chunks are short-lived `malloc` arenas); `bb_mmap` (non-ASan Linux)
    over-maps, trims to 2 MiB, and advises `MADV_HUGEPAGE` when `defrag` is `[defer]` or `[never]` for raw-disk buffers
    `>= 2 MiB`.
  - `server/plrdma.c` (`plr_pool_mmap`) and `client/tsdb_rdma.c` (`crd_pool_mmap`): server RDMA pools `>= 2 MiB` try
    `MAP_HUGETLB | MAP_HUGE_2MB` (with `(21 << MAP_HUGE_SHIFT)` fallback, length rounded up to 2 MiB, and server
    opt-out `TSDB_RDMA_HUGETLB=0`) first to shrink HCA MTT/MR tables by 512x, falling back automatically to 2 MiB
    `tsdb_mmap_huge` + unconditional `MADV_HUGEPAGE` (safe exception: mapped once at startup outside engine locks, then
    pinned by `ibv_reg_mr`) both when static huge pages are unavailable and when `ibv_reg_mr` rejects HugeTLB; client
    RDMA pools default to 2 MiB-aligned `MADV_HUGEPAGE` (keeping client connections `fork()`-safe and preserving
    `tsdbd`'s static huge-page reserve) with opt-in static HugeTLB via `TSDBC_RDMA_HUGETLB=1` (and the same `reg_mr`
    fallback). Both keep `mmap_bytes` alongside `bytes` so `munmap(base, mmap_bytes)` always passes a 2 MiB-aligned
    length for `MAP_HUGETLB` (otherwise `munmap` fails with `EINVAL`).
- **Lock order:** (a leader of a replicated volume, `db->jr`: `jr_serial` first, held by a large write from `lw_enter` to `lw_leave` and by `eng_drop_before` across its marker and retire, so marker order is effect order; it is a ticket lock (`jr_serial_lock`, taken in arrival order: a plain mutex let a thread writing back to back starve the settle's gate and the other large writers for tens of seconds, `test_eccold ticket|turns`, mutant `jrbarge`; `lw_leave` lets go of it by `lw_enter`'s decision, `lw_fence.serial`, never by `db->jr` again, which `eng_leader_attach` sets while the engine runs: a turn never let go of, or let go of twice, stops every later large write, drop and settle of the volume, `test_eccold jrpair`; TSan's lock-order checks do not see it); that drop also holds `flush_lock` under `jr_serial` across its marker, flush and retire, so no flush lists rows written after the marker before the retire; a replica's `apply_mu` (one applier) is outermost of the replica's own locks, then `stage_mu`, then its `mu`, which the applier lets go of across a COMMIT's flush and staging and a CLASS marker's purge, and checks `cut_gen` after) `feed_rw` (`src/feedlog.h`: read by a large write from before its fence and by a retention change, written by a drop with the feed on, an enable, a disable and a `new-id`) > `flush_lock` > `cls_rw` > `class_lock` > `publish_lock` > the WAL writer role (a direct commit takes it there, `feed_commit_log`: whoever holds the role never takes `publish_lock`; `wal_off` belongs to the role, not to `buf_lock`) and, beside it,
  `manifest_lock` > `db->lock` > `buf_lock` > `dir_sync_lock` > `fail_lock`;
  R8 additions: a leader's settle (`src/eccold.c`, `src/settle.h`, `src/settle.c`) takes `jr_serial` (from `lw_enter`)
  > `flush_lock` > `cls_rw` (when rotating a memtable) > `lead_mu` (`eng_leader_wait`) > the WAL writer role and
  `buf_lock` (`jr_cold`) > `publish_lock` > `ppos_mu` / `latest_rw` > `db->lock` (the stripe check and bounded wait run
  before `lw_enter`, never under the fence; no engine lock is held across chunk puts); a leader's unsettle
  (`src/ecunsettle.c` `eng_unsettle_key`) decodes unlocked and then takes `jr_serial` > `db->lock` > `buf_lock` (briefly
  to arm `unsettle_hold_pos`), then `jr_markers_append`/`jr_markers_wait` and `ec_swap_unsettle_at` (`publish_lock` >
  `ppos_mu` / `latest_rw` > `manifest_lock` > `db->lock`); R10 conversion driver (`server/credund.c`): `credund_admin`
  and `credund_duty` run strictly on the cluster thread (single-threaded Raft/metadata loop, holding no mutexes of their
  own; `cluster_versions_mixed()` takes leaf `g_vm_mu` briefly under `TSDB_TEST_HOOKS` and releases it before `access()`);
  on the volume leader, `conv_main` / `chunkpeer_conv_cmd` (`server/chunkpeer_cluster.c`) takes `CONV.mu` as a leaf
  mutex only to enqueue/dequeue `struct conv_req` or read `CONV.stop` (never held across `tsdb_cvol_ref`, engine calls,
  chunk I/O, or `publish_live_objs`), and each key's `eng_reencode` / `eng_unsettle_key` follows the leader settle /
  unsettle lock order above (`ret_lock` > `db->lock` for freeze; merge/encode/put/decode unlocked; `ecgc_live_by_sv` in
  `publish_live_objs` takes `db->lock` > `ecgc_tier.mu` leaf and `g->mu` leaf); `PPOS` (`src/ppos.h`) takes
  `publish_lock` > `ppos_mu` (its append, `fdatasync` and creation `eng_sync_dir`) > `ppos` map mutex (a leaf, never
  held across I/O; `ppos_of` takes only it), and `ppos_mu` is never taken under `db->lock`, `latest_rw` or `buf_lock`
  (records go out before those are taken); `DIVERGED` (`src/ecdiverge.h`) takes its mutex > `dir_sync_lock` > `fail_lock`
  under no engine lock; `GCMK` (`src/ecgcmk.c`) takes `apply_mu` > `rp->mu` (or leader GC worker `wmu`) > `oid_mu`
  (`ecgc_oid_lock`, 64-stripe mutex array on `ecgc_tier` serializing `ecgcmk` `delete_cluster_object` against
  `cp_repair_check_and_put`'s `ecgc_oid_is_live`; `delete_cluster_object` holds `oid_mu` across `cv->ops->del_gc`
  (`server/chunkpeer.c` `p_del_gc` -> `CS_OP_DEL` -> `server/chunksrv.c` `chunk_be_del`) or `cv->ops->del`
  (`src/coldops_dir.c` `d_del` -> `chunk_be_del`), whereas `cp_repair_check_and_put` releases `oid_mu` and its engine
  ref before `net_put`, never holding either across network I/O) > `db->lock` / `g->fmu` > `g->mu` (leaf), and
  `latest_rw` > `db->lock` > `ecgc_tier.mu` (a leaf: never held across I/O or another lock).
  `cls_mu` (the class history map)
  is a leaf, and so are the granule cache's mutex (`src/eccache.c`: never held across I/O, an open or close, a decode or
  another lock: a fill waits on its entry, not on the mutex), the digest's (`src/eckeep.c`), the tier's gc mutex (`src/ecgc.c`: the purge takes it under `db->lock`; never held across I/O), the tier's registry of
  cold volumes (`t->cmu`, `src/tier.c`: only around the array and `eng_active`/`eng_cv` drain; the last put, which frees a context, and any store I/O stay outside it), the chunk backend's `be->oid_mu[64]` > `be->mu` > `st->mu` > `be->st_mu` (and `be->oid_mu[64]` > `be->loc_mu`) (`src/chunkstore.c`, `src/chunk_priv.h`: `st->mu` calls `store_fail` -> `be->st_mu`, `be->st_mu` is a pure leaf under `be->mu` / `st->mu` also taken briefly by `chunk_be_set_ioerr_cb`/`ioerr_cv` drain, `be->loc_mu` is a pure leaf under `be->oid_mu[64]`, and on chunk servers `cs->rel_mu[64]` wraps `cp_rel_guard` + `cs_see` + `chunk_be_del`), the tier scrub mutex `sc->mu` (`src/tierscrub.c`: never held across chunk I/O or engine locks; `tierctl_scrub_should_yield` may take `th->mu` / `ctl->mu` and `stat` `TIERS`) > the tier health mutex `th->mu` (`src/tier_health.c`: `th->mu > be->st_mu` via `chunk_be_store_ref` in `probe_main` and `th->mu > ctl->mu` via `th_wake_locked` -> `ctl_wake_from_health`, never held across I/O, `be->mu`/`be->oid_mu`, or engine locks),
  and the statistics' `es->mu` (`stats.c`: never held across I/O or an allocation of a part; the
  sweeper takes `db->lock` only with it released). R7/R15 tier and settle lock rules: `TIERS` (`src/tiers.c`) shares
  `VOLUMES`'s OFD lock (`F_WRLCK` for appends and torn-tail cuts, brief `F_RDLCK` in `tierctl`'s 1 s re-read; never
  held under an engine lock or across chunk I/O, and `tsdb_tier_lost` does not hold `create_lock` across
  `tierctl_lost_impl`); the tier worker (`src/tierctl.c`) holds no engine lock across chunk I/O (`chunk_be_replace_open`,
  `chunk_be_attach`, `chunk_be_heal`, `tierscrub_step`) and never holds `ctl->mu` across I/O or `tier_health_*` (to pin an engine for
  `--shrink` re-encode, `ctl_shrink_pin_eng` takes `t->cmu` > `ctl->mu` and releases both before `db->lock` and
  `eng_reencode`); salvage's write section (`src/ecswap.c` `ec_swap_salvage_at`, `src/tiersalv.c`) matches a drop's
  (`publish_lock` > `latest_rw` via `lt_begin`/`lt_salvage_marks`/`lt_end` bumping `lgen` > `db->lock`, with
  `db_pub_begin`/`db_pub_end` serializing against concurrent drops and the intent write/fsync running under
  `publish_lock` outside `latest_rw` and `db->lock`); FULL at the route (`src/tierfill.[ch]`, `src/volumes.c`
  `route_now`/`tsdb_insert`) is a lock-free, syscall-free atomic read (`tierfill_is_full`) under `t->lock` read lock,
  and the per-volume 1 s `statvfs` sampler (`tierfill_worker` `w->mu`: pure leaf) holds no engine lock, `t->cmu`, or `t->eng_active` across `statvfs`. The settle
  policy's `ps->pmu` (`src/ecpolicy.c`: its fail list and eager count, taken under
  `db->lock` while the settle thread picks) is a leaf; the tier's settle mutex `st->mu` (`src/settle.c`) is never held
  across an engine call (the thread lets go of it around a settle), and `eng_halt`/`eng_close` wait on its cv with no
  engine lock held; no engine lock is held across a single-server settle's encode or put, a chunk delete, a cache fill or a digest read (they
  run on the settle thread, the gc worker, the digest thread or the reader's own thread, with the part pinned by a reference; a cluster leader's settle holds `jr_serial` only from the gate `lw_enter` through the swap).
  The feed readers' `w_mu` (`src/feedread.c`) is a leaf, and so is `feed_lock`. A seal (`wal_seal_markers`) takes
  `flush_lock` > `publish_lock` > the WAL writer role.
  A leader's snapshot (`src/snapshot.c`) adds no edge: its cut takes `flush_lock` > `publish_lock` (and inside them
  `db->lock`, `buf_lock`, `lead_mu` briefly), and after releasing them its barrier takes each dictionary's `append_lock`,
  `ret_lock` and `class_lock` one at a time, alone, under no other engine lock.
  `creport` / R12–R14 lock rules: `src/scrub.c` (`eng_scrub_step`) holds a part reference and takes no engine lock
  across `pread`; `server/scrubd.c` `S.mu` is a leaf (hot cross-lock callers read lock-free `dmg_map`/`min_isr_held`
  atomics, and `tsdb_cvol_ref` is held only per bounded slice); `src/chunkscrub.c` `sc->mu` and `server/chunkrepair.c`
  `cr->mu` are leaves never held across disk or network I/O (repair releases `ecgc_oid_lock` and its engine ref before
  `net_put`); `src/chunkmove.c` writes and fsyncs `tmp_*` outside `oid_mu[64]` (outermost per-`(volume, oid)` stripe
  lock in `src/chunkstore.c` serializing `chunk_move`, `chunk_be_del`, and `replace_only`), then takes `oid_mu` only
  across source-inode verification, rename + dir fsync, read-back verify, `loc_tab` update, and source unlink;
  `server/disks.c` uses `g_probe_mu` + `probe_users` refcount (never recursive locks) so `disk_probe_stop` drains active
  callers before closing `probe_h`, and `disk_usage_*` detachable workers hold no engine lock or `G.mu` across `statvfs`
  or directory walks (using `flush_cv` on the engine flush thread for FULL-entry `graveyard_purge`); `server/creport.c`
  takes its section/metrics registry locks only to copy descriptors or snapshots, never across scrapes or under cluster
  locks (`cheal.c` uses a private leaf lock for its blocked-volume snapshot); and `src/ecsalvage.c` (`ec_salvage_leader`)
  takes `jr_serial` > `db->lock` > `buf_lock` briefly to arm `unsettle_hold_pos`, then `ec_swap_salvage_at` matches
  drop lock order (`publish_lock` > `latest_rw` > `db->lock`).
  The latest table (design-latest.md section 10): `publish_lock` > `latest_rw` > `manifest_lock` > `db->lock` >
  `buf_lock` (a publisher's write section); `ret_lock` > `latest_rw` > `db->lock` (a limit change); `tsdb_drop_before` and a merge
  that lists across a limit change take `latest_rw` (write) > `db->lock` (a merge lets go of `db->lock` to take it); lookups and
  the warmer take `latest_rw` (read) > `db->lock`, a lookup then `buf_lock` in sub-holds. The window's `pmu`/`pcv` (a writer
  waits there with no other lock, `lt_end` takes `pmu` under `latest_rw`) and the warmer's hint mutex are leaves. A leader's
  `lead_mu` (its commit point, `eng_leader_wait`; src/memtable.c) is a leaf: `eng_fail` takes it last to wake the
  waiters; a wait for the commit point may hold `flush_lock`, `cls_rw` or `jr_serial`, because the commit point moves on
  positions already appended and needs no engine lock (a wait for the answer point, `leader_answer`, holds none). A
  leader's `links_mu` (the links of its markers' files,
  src/replica.c) comes below every other lock and above `lead_mu` only; it is held across unlinks. A driver's `jr_ops.admit` runs under `buf_lock`, so `buf_lock` >
  the driver's core mutex > `lead_mu`, `fail_lock` (under its mutex the driver may call `eng_leader_commit`,
  `eng_leader_depose`, `eng_fail`, which take only those; `eng_leader_depose` takes no `buf_lock`: admit may call it).
  A small write waiting for a large write's publish (the fence's cv, on `buf_lock`) holds no other lock and has
  not yet appended anything, so nothing a registered large write waits for (a flush, the WAL writer role,
  `publish_lock`, `cls_rw`) waits for it. The write wait hook (`tsdb_set_write_wait_hook`) is a leaf: its +1 and
  the waiter's -1 run with no engine lock, the large write's -1 (`lw_leave`) with `cls_rw` held for reading; tsdbd's
  takes only `work_lock`. Series creation (`volumes.c`): a reserved name (`name_reserve`; its `name_mu` is a leaf) >
  `create_lock` (only around `volume_resolve` and volume adds) or, in a follower, `layout_lock` (only around the
  opens of new volumes in `volume_at`; a lookup or a route to a volume already open never takes it, and a lookup
  reads SERIES of the open volumes before it opens new ones) > the `tsdb` rwlock (never held across I/O: a new
  volume is opened first and listed under it, by `volume_open`, one at a time under `create_lock` or
  `layout_lock`; should two ever open one, the first to list it wins). `create_lock` and `layout_lock` are held
  across a new volume's whole open, so they come before every engine lock. An engine's `refresh_lock` > a
  dictionary's `append_lock` (held across its write and fdatasync, or a follower's
  read of it in `series_reload`) > its `lock` (never held across I/O), and `broken` is set under `lock` before
  `append_lock` is released (also when a durable record could not be added in memory). The `crashfs` lock in tests is innermost. The scheduler's mutex (`sched.c`) and a multi call's (`multi.c`) are leaves: never held while a job's
  `fn`, a query or the callback runs, nor while an engine lock is taken. A job's `fn` waits only for the items of its
  own nested jobs (a fork/join tree), never for a lock another job's worker may hold while waiting for helpers.
  tsdbd's login (`server/auth.c`): on a cluster server the cluster thread's `uw_mu` (`server/cluster.c`, held across
  the users watch's call) comes first, and `cluster_user_propose` is never called under `users_mu` or `auth_mu`; then
  `users_mu` (the USERS state; held across USERS's I/O and its OFD lock, so on NFS
  as long as a server is away) > `auth_mu` (the published snapshot of the users and the registry of logged-in
  users; never held across I/O) > `tn_mu` (`server/tenants.c`: the tenant list, its slots and the pending list; auth_mu takes
  it to find a user's tenant (`tn_slot_user`) and a failed login to count under one, and USERS's publish calls `tn_offer`
  with `users_mu` held; a leaf, never held across I/O or an engine call: the tick thread lets go of it around
  `tsdb_set_tenants`), `blk_mu` (the registry of the counter blocks, a leaf that a counting thread never takes), and
  `conn_mu` of `tenants.c`. Logins and requests take only `auth_mu`, never `users_mu`, and no engine
  lock is taken under either; a user's rights index is built before it is shared and read without a lock.
- **Directory scans** of a cached directory fd that another thread may scan too open their own description:
  `fdopendir(openat(dirfd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC))` (`dir_open_own` in src/chunkstore.c). A
  `fdopendir(dup(dirfd))` shares its offset with `dirfd` and every other dup of it (it then needs `rewinddir`), so two
  such scans at once each miss or repeat entries without an error (the orphan sweep and a heal listing of one store
  volume did: `test_chunk` `test_list_nested`). The older dup scans of `db->dirfd` and others are not yet audited
  (docs/tasks/dir-scan-dup.md).
- **Backup pins and restore:** a backup cut is links at P, pinned objects get no MK_GC, restore keeps volume numbers under a new uuid (no change to the format rule, E40).
- **Versions.** The release version is the file `VERSION` (0.11.0); `tools/check-version.sh` compares it with
  `include/tsdb.h`, the binaries and the manifests of the clients and the connector. A release is cut by
  `docs/release.md`; what 0.9.x and 1.0 promise is `docs/compatibility.md`; the notes are `CHANGELOG.md`.
  `make dist` names the tarball `tsdb-VERSION-x86_64-linux.tar.gz`.
- The on-disk format is version 13 (`FORMAT_VERSION`; earlier versions including 8, 9, 10, 11, and 12 are refused at open
  with a message naming both versions, export with the release that wrote the database and import here;
  `EXPORT_ONLY_FORMAT_VERSION` = 9 names 0.10.x; `test_damage` `test_format_version` tests format refusal, refusal of
  legacy 24-byte format-8 part headers naming 0.12.x / `optimize` / export-import, and `TSDB_V010_CLI`
  for 0.10.1 refusing a columnar WAL). Part headers are always 48 bytes (`sizeof(part_header)`). Granule entries carry
  typed, time-weighted and spread statistics, bit-packed per part (about 32 bytes each), a checksum over each
  part's header, index and footer, checksummed WAL, SERIES/STATES, VOLUMES and intent records. Until
  1.0 (the format freezes there; decided on 2026-10-25) older formats need not stay readable: a
  layout change bumps `FORMAT_VERSION` and goes in the changelog with a way to carry data over, and a database
  of another version is refused at open with a message that names both versions. Value blocks name their codec, so new
  codecs need no version bump; a new flag or variant inside an existing block kind, or a new WAL record kind, does (an
  older binary must refuse the database at open, not call the block damage or cut the record as a torn tail: format 10).
  Tests use `FORMAT_VERSION` rather than a literal where C allows it, so a bump touches few of them.
- **Damage is never silent.** A torn tail of an append-only file is cut; a bad
  record with a valid one after it, a read error or a broken part fails the open
  (`TSDB_ERR_CORRUPT` / `TSDB_ERR_IO`) with a log line. Never treat a read error
  as end of file, skip a part or drop a WAL record quietly. The one exception:
  granule payloads are hashed only with `verify_checksums` (default off), so
  without it a damaged granule decodes to wrong values; decoders must therefore
  be safe (no UB, no overread) on any bytes. Wrong timestamps are refused all the same, with or without the
  checksum: `granule_decode` fails a granule (`TSDB_ERR_CORRUPT`) whose decoded timestamps do not strictly increase
  within its entry's [ts_min, ts_max], because every reader takes that as given: `src_fill` clips a query's range by
  the entry's ends, and the bucketers index their arrays by each row's bucket (`fold_into` wrote outside them;
  `test_damage` `test_ts_damage`, `test_ts_verified`). The order is checked inside the timestamp decoders
  (`block_decode_ts_sorted`: one overflow test per DoubleDelta run of unchanged deltas, a compare per other row while
  it is in a register; `test_tsdb` `test_ts_sorted`, `fuzz_codec` against the plain decoders), the window at the two
  ends; `GW_LOC` loads them. A new timestamp transform needs its `_sorted` form. With `fsync = 0` a power loss looks
  like damage and fails the open.
- **A read of a part's mapping is guarded** (`src/busguard.[ch]`): a SIGBUS there (a bad sector, a file cut short or
  failing on NFS) fails the call with `TSDB_ERR_IO` and marks the part (`part_mark_fault`: `damaged` and `faulted`,
  counted in `st_broken_parts` by the next `part_count_fault`), never the process.
  `bg_run(p, what, fn, arg)` / `bg_copy` wrap leaf calls: `granule_read_map`'s decode, `part_index_intact`,
  `pw_copy_granule`, the first index search of a query, a latest search and a delete or replace (`part_find_g`,
  `gx_bounds_g`, `gx_load_g` in query.c), the statistics' `part_walk`, residency samples (`res_pick_walk`), series
  statistics (`sscx_part`: a call that meets the fault fails every series it asked), tenant counts and the granule
  cache's residency count (`eccache_resident`), the retention
  pass (`ttl_walk`: a marked part never expires, so it is never dropped), the settle's stripe and index copies. The jump
  unwinds only `fn`'s frames, so a guarded `fn` takes no lock, makes no allocation its caller does not own and leaves
  nothing half-updated; its caller's locks stay held and are released as usual. Only BUS_ADRERR inside the frame's
  mapping jumps; every other SIGBUS goes to the saved handler or the default; the caller's MXCSR and x87 control word
  are put back after a jump (the kernel resets them for the handler). The handler is installed by tsdbd
  (`tsdb_sigbus_guard_install`), never by `tsdb_open`, and never under TSan (which a jump out of a handler breaks). A new read of `p->map` goes through `bg_run`/`bg_copy`, or is
  added to the unguarded list: index reads after `part_find` inside one query (bucket, LTTB, TWA statistics, a latest
  search's reads after `part_activate`; `find_g` reads one byte of every index page of [gi - 1, gj + 1) under its guard
  first, so only a page dropped and failing again between the two is left), a merge's cursor reads after its re-hash (its
  verbatim copies are guarded and stop the merge), the digests
  of `ecdigest`/`eckeep`/`ecunsettle`, the latest table's warmer, folds and marks (`ltab.c`), class drops, switches
  and checks (`classes.c`), the settle policy's hidden-rows estimate (`ecpolicy.c`), salvage's overlap check
  (`ecswap.c`), the granule cache's index lookups and prefetch (`eccache.c`; its residency count is guarded), a
  replica's ship hash (`replica.c`) and a snapshot install's verify (`snapshot.c`); a fault there still ends the process.
  A part's tombstones never stay in the map: `part_own_tombs` copies them to the heap at every open (`t_owned`) unless
  `icopy` holds them. The young scrub reports a faulted part as news once (`fault_scrubbed`); `bg_set_fault_hook` wakes
  tsdbd's scrubd at the first mark (`scrubd_fault_wake`, `S.mu` a leaf under any engine lock) and the faulted part
  becomes the cursor's priority (`fault_priority`), so its pread verify, `CL_HEALTH_DAMAGED` and cheal's transfer or
  reset follow in seconds, not at the next pass (`test_cluster youngfault`). Open: a replicated volume's faulted read
  answers IO, not UNAVAILABLE, and `BUS_MCEERR_AR` (a poisoned page) is not caught. `tsdb_sigbus_guard_install` called
  again finds out whether a later handler took SIGBUS over (`TSDB_ERR_INVALID`, never reinstalled). `bg_cur` has the
  default TLS model (`tests/test_dlopen.c`: libtsdb.so loaded by dlopen). `tests/test_busguard.c` (mutants `noguard
  leavearmed nomark nofp noadrerr tombsinmap nowindow`; test binaries set `handle_sigbus=0` in `__asan_default_options`),
  `test_scrub` `fault_news` (mutants `youngnofaultnews`, `youngfaultasrestart`: only a restart's re-scrub decides a
  volume's state when its priority part is gone, `scrub_prio_done`), `TSDB_SCRUB_MUTANT=youngnofaultwake` in `make
  scrub-mutants`, `tests/test_busguard_server.sh` in `test-net`.
- **Protocol.** Until 1.0 (0.9.0 is the first release, 2026-11-05) the wire protocol may change
  without keeping old clients working (decided on 2026-10-24; the changelog of the release that moves it names
  the new version and the floor): no legacy paths for earlier protocol versions in new designs. Every change must
  reach the C, Rust, Python and Java clients in the same commit, with
  `make test-clients` green. History so far: version 2 typed operations, 3
  packed inserts, 4 QUERY_BOUNDS (the server knows UTC only), 5 LTTB, 6 TWA,
  7 range delete, replace and retention, 8 the spread in bucket replies, 9
  order and limit for LTTB (and early-stopping limits on bucketed queries), 10
  QUERY_MULTI (many series in one request, one snapshot) and CANCEL, 11 u64 series
  ids (`tsdb_sid`; QUERY_AGG and QUERY_GROUP removed; HELLO floor 11: tsdbd refuses a
  client below 11 and a client a server below 11, `TSDB_ERR_INVALID`), 12 login and
  access control (HELLO's reply says whether login is required and lists the mechanisms;
  AUTH_START and AUTH_CONTINUE run SCRAM-SHA-256; WHOAMI, the user admin ops,
  `TSDB_ERR_DENIED` and `TSDB_ERR_AUTH`; the op list is the X-macro `TSDB_OPS`; HELLO floor 12).
  13 the HA bodies (include/tsdb_wire.h, docs/ha.md 15.4): `TSDB_ERR_MOVED` -10, `UNAVAILABLE` -11, `PARTIAL` -12 and
  `DROPPED` -13 with their bodies, the ops TOPOLOGY (48) and STATUS (49); floor still 12. The four clients retry
  UNAVAILABLE after `retry_after` and follow MOVED within a time budget (`tsdbc_set_retry`, 30 s by default), and
  connect to a list of nodes; tsdbd sends UNAVAILABLE and MOVED (PARTIAL and DROPPED are still unused).
  14 QUERY_LATEST (39). 15 statistics (STATS_SERIES 46, STATS_TENANTS 47; docs/design-stats.md 5; `server/tenants.[ch]`:
  tsdbd's tenant list and per-caller counters; floor still 12). 16 is the floor since 0.12; 17 lossy series and summaries. 18 (unreleased, floor 16): the filter
  record, FIRST_LAST and FILTER bits, QUERY_RESAMPLE (69), and the change feed's FEED_SUBSCRIBE (40) and FEED_INFO (41); 42 to
  45 are kept for its slots. A client sends a form of 18 only to a server that said 18 and answers `TSDB_ERR_INVALID`
  itself otherwise; servers forward them to each other, so 18 raised the peer protocol too (`PL_CL_VERSION` 15).
  All four clients speak 18 and no call is gated on a version below the floor;
  the embedded bindings (Rust `tsdb_embedded::Db`, Python `tsdb_embedded.Db`, Java `EmbeddedDb`) have the
  same operations, and their tests compare them with tsdbd's answers.

- **CPU levels.** `make dist` compiles for x86-64-v2 and compiles codec.c,
  codec_alp.c, codec_typed.c, codec_xor.c, quant.c and values.c again for v3 and v4;
  `cpu.c` picks one set at startup. A function exported by those files needs
  an entry in `src/levels.h` (the linker complains otherwise); a new hot path
  elsewhere stays at v2 in the tarball unless it moves into one of them. Every
  level, and every simd.c kernel, must give byte-identical blocks and identical
  values and aggregates, since parts move between CPUs: no FMA contraction
  (`-ffp-contract=off`), no libm functions glibc dispatches by CPU (log2, exp,
  pow...: write the arithmetic out, as `log2_portable`), the f32 kernels sum in
  one order (32 lanes), NaN sums are canonical (`canon_nan`). Those files must
  not have constructors or other startup code: a v3/v4 copy's would run on
  every CPU before the dispatch (SIGILL on a CPU without AVX); use constant
  tables. `tests/test_levels.c` compares all of it and checks the dispatch;
  add new codecs and edge cases there. `tools/check-isa.sh` (run by `make dist`)
  checks the rest from the objects. The normal `make` (-march=native) has no levels.

## Conventions

- **An atomic member under 8 bytes (`_Atomic T`, `atomic_bool`, ...) shares its 8-byte word with no plain member**:
  `union { atomic_bool x; uint64_t x_word_; };` (accesses stay `p->x`), or several atomics together in a struct inside
  such a union (`struct part`'s flags). A compiler may test plain members beside it with one load of the word: GCC 13
  and 14 read `cluster_req || replica_req` as one 8-byte load over `eng.feed_on`, and TSan reported a race with its
  atomic store (CI units 2f, 2026-12-05; GCC 15 does not, so only the runner saw it). `make check-atomic-words`
  (tests/check_atomic_words.py: readelf over the DWARF of tsdbd, tsdb, test_tier and test_cluster, every struct and
  union of every unit, and of every other test binary, the structs of its own tests/ units; in `make test`) names any
  that breaks it; a byte array named `pad...` and a union's `..._word_` are padding.
- **An object that includes `src/internal.h` names it in its Makefile rule** (`make check-header-deps`,
  tests/check_header_deps.py, in `make test`): tsdbd's objects did not, and an incremental build after a change of
  `struct eng` linked old layouts with new ones: settled parts read as damaged, volumes reopened without end.
- Match the surrounding code: 4-space indent, lines up to about 120
  characters, `snake_case`, errors as negative `TSDB_ERR_*` codes.
- Comments say why, not what; file headers describe the design of the file.
- **A test never retries and never excuses a failure by the load of the machine** (the `tests/busy.h` mechanism is gone).
  A correctness check and a timing check both fail when they fail; a bound on a time is what tsdb documents or promises
  (the 60 s flapping rule, `--send-timeout`, a client's retry budget), a state that is only promised to come is a
  condition wait with a generous bound, never a tuned number. The watchdog (`tests/watchdog.h`) has a fixed deadline
  (`TH_WATCHDOG_SCALE` gives a CI job more). A red run on an overloaded machine is investigated; CI runs the timing-heavy
  groups with fewer jobs at once. A cost that must not depend on the input is checked as a ratio of CPU times in one build
  (`test_users` `globs_linear`), never in milliseconds. The record of a new cluster volume names a leader before
  anyone leads, and a follower that opens the volume more than a second late moves the lead once, as designed: a
  `test_cluster` scenario that names the leader once, or relies on server 0 leading, takes the record from `await_led`
  (it waits until someone leads and hands a lead that moved back to the preferred leader; for the setup of a volume
  only, never after a failover of the scenario's own). `TC_SLOW_OPEN_MS=1500 build/test_cluster DIR NAME...` makes every
  server but the first that late and shows the scenarios that do not. A failing one prints the end of every server's log.
  A replica answers reads there (`TSDB_REPLICA_READS=1`) and may lack rows acknowledged milliseconds before: count rows
  on the leader, or set `strict_reads`. Many network tests at once can fill the kernel's connection tracking
  table of a machine with a firewall (`nf_conntrack: table full` in dmesg): connections on localhost then go unanswered for
  tens of seconds; `jepsen_cluster` prints how many packets the kernel dropped during its run (`th_conntrack_drops`), as a
  pointer and never as an excuse. The jepsen nemesis is judged (`nemesis_check` in
  `tests/jepsen/jepsen.c`, right after the run, before the final state and the history check) from the faults it issued, each
  with its time (a kill, an EIO the shim logged in its mark file, a plug the shim logged in its pull file, a pause...):
  a floor from the time a server was listening (at least a third of an honest rate, never below 3; the 60 s for which tsdbd
  holds a flapping domain down are not the outage nemesis's to fill: `nem_held_ns`), one in each third of
  the run, and from a watcher thread that polls the server pid every 50 ms on its own clock: no server dead for more than
  250 ms, the final stretch up to the end of the run included; and no time idle inside its fault step. A failed
  check of that kind is INCONCLUSIVE (exit 3), never a violation: a machine that stalls a thread makes an honest run fail
  it once in a few dozen, so `tests/jepsen/rerun.sh` repeats the run with the next seed (twice at most, three in a row
  fail the gate) and no excuse is taken off a bound for time a thread waited for a CPU (a spinning nemesis and a starved
  one look alike to the kernel); only a wrong answer of tsdb is a violation, and a violation is never repeated.
  `make jepsen-selftest` plants the idle nemeses (once, a burst and then asleep, naps that do not look, steps and waits that
  sleep or spin, a nemesis that never restarts the server, a shim that ignores SIGUSR2, clients that write nothing) and
  requires each to end in the three-INCONCLUSIVE gate failure with its check named, the honest odd ones (a late last pull,
  a slow mark) to end valid, and a hung server, or data lost beside a lazy nemesis (`tests/jepsen/mutant-loss.sh`), to be a
  violation at once.
- New behaviour comes with a test, and with numbers if it is about speed or size
  (`build/codec-bench`, `build/tsdb-bench`, `build/insert-bench`, `build/tsdbc-bench`).
- Comparisons with ClickHouse run it in **Podman** (never Docker), bound to
  127.0.0.1, with data on the same filesystem as tsdb's.
- **Licences** (`LICENSING.md`; from 0.11.0): the server, the engine, the tools, the tests, the benchmarks and the
  embedded bindings are `AGPL-3.0-only`; the client libraries and what only they use (`client/tsdb_{client,crypto,
  calendar,pack}.{c,h}`, `include/tsdb.h`, `tsdb_protocol.h`, `tsdb_wire.h`, `tsdb_calendar.h`, `examples/client.c`,
  `client/rust`, `client/python`, `client/python-common`, `client/java`, `connectors/pulsar`) are `Apache-2.0`.
  Every source file starts with an `SPDX-License-Identifier:` line (the second line after a `#!`) naming the licence of its
  directory; `tools/check-spdx.sh` (in `make test`, `tests/test_check_spdx.sh` tests it) fails on a file without one, on
  the wrong one, on a wrong `license` field in a manifest, and when an Apache-2.0 file includes, imports or depends on an
  AGPL-3.0-only one (the other way round is fine). A new directory defaults to AGPL; one that must be Apache-2.0 needs a
  line in `expected()` of the script and in `LICENSING.md`. A new package carries `LICENSE` and `NOTICE` (an Apache
  package `LICENSES/NOTICE.apache`, an AGPL one the root `NOTICE`; and the Apache
  text when it is AGPL and packs Apache files): `tools/check-package-licenses.sh`. Outside contributions need the grant
  of `CONTRIBUTING.md`. Never move code from an AGPL directory into an Apache one (the owner decides that).
- Never commit `build/` or benchmark data. Commits carry a DCO
  `Signed-off-by` as the last trailer (`git commit -s`) and no links to agent
  sessions.

## Benchmarks

The README keeps one comparison table; the full results live here. Rerun what
a change could move, on a quiet machine, and update the numbers.

The generated data (`tools/datasets.h`) has seven sensor kinds, each with its own sample interval and clock jitter
(uniform, plus or minus the value, so timestamps stay strictly increasing: the jitter is below half the interval,
which `tests/test_types.c` checks):

| kind | interval | jitter |
|---|---:|---:|
| `hdd_temp` | 60 s | none: regular on purpose, the one constant-interval series (DoubleDelta, about 0.03 bits per row) |
| `cpu_temp` | 1 s | 20 ms |
| `tank_bar`, `tank_psi` | 10 s | 50 ms |
| `vibration` | 1 ms | none: at millisecond resolution a 1 ms clock has no room for jitter without duplicate or reordered timestamps |
| `flow_rate`, `flow_total` | 1 s | 5 ms |
| `random` | 1 s | 5 ms |

The real hydraulic rig data (`bench/hydraulic`) has no timestamps; it gets regular generated ones. Before the jitter
change of 2026-10-29 (a deliberate change) `tank_bar`, `tank_psi` and `random` were regular as well, so the size and
timing numbers below that include timestamps (bytes per row, the mixed data sets) predate it; the value-only codec
tables do not depend on it. The next full run measures the jittered data.

**One command for all of tsdb's own benchmarks** (for a fresh clone on another machine): `tools/bench-tsdb.sh`
(`--quick` to see that it works, `--standard` the default, `--full`; `--reps N`, `--dir SCRATCH`, `--out DIR`,
`--portable` for the `make dist` build, `--cpu-compare` to add `bench/cpu-compare`). It checks the prerequisites,
builds an optimized copy from scratch in `build-bench/` (never a debug or sanitizer build; `CFLAGS`/`ARCH` from the
environment are dropped), records the machine (CPU, memory, disk, governor, git commit, compiler and flags) and
warns when it is not quiet. It then runs codec-bench, type-bench and decode-bench, `tools/fold-bench.sh`,
tsdb-bench, tsdbd (started with `--port 0 --port-file`) with tsdbc-bench, insert-bench and, in `--full`, scale-bench
(the size picked from the free disk and memory), each `--reps` times (5), and writes `summary.md` and
`summary.json` (mean, sd and lowest-highest run of every number) and the raw logs to `bench-results/HOST-DATE/`
(`tools/bench-summary.py` parses them). Rough time: `--quick` 3 to 5 minutes, `--standard` about 40 minutes (plus the build),
`--full` about 1.5 hours. The dbcmp comparisons and the 100 B run are separate (see below).

| tool | measures |
|---|---|
| `tools/bench-tsdb.sh` | all of the below except dbcmp and hydraulic, repeated, with a summary; see above |
| `tools/bench-cluster.sh` | cluster benchmarks per mode (`replicas=3`, `ec=4+2`, `8+2`, `8+4`, `16+4`, `--reps`, `--quick`, `--lossy`): load, settle throughput & fence length, logical digest cost per GiB, peer-link network bytes/row, warm/cold/1-down/m-down query suite, 1-node rebuild against foreground p50/p99, durable cluster inserts; summarized by `tools/bench-summary.py` |
| `build/dropcache` | drops OS page cache over files/directory trees without root (`posix_fadvise(POSIX_FADV_DONTNEED)`) and verifies remaining residency with `mincore()` (D31) |
| `tools/auth-bench.sh` | what login and grants cost: main before, main without auth and the auth build (`--no-auth`, a superuser, 8 prefix, 5,000 name and 64 glob grants), each built from `git archive`; queries, QUERY_MULTI, inserts and logins on 1 and 32 connections, repeated and interleaved (`--quick`, `--reps N`, `--lock FILE`); `tools/auth-bench-client.c` has the insert and login workloads |
| `build/codec-bench` | float32 value codecs per sensor type: bits per value, speed; `--file F` for raw float32 values from a file; `--quantize STEP` / `--mantissa M` for L0 lossy measurements |
| `build/type-bench` | the float64, int64, bool and state codecs; `--file F float32\|float64` for raw values from a file; `--quantize STEP` / `--mantissa M` for L0 lossy measurements |
| `build/lossy-bench` | Track L0 lossy compression experiments (`--self-test` in `make test`, `--datasets`, `--hydraulic DIR`, `--dividing-probe`, `--summary-entries`, `--wal`); [`bench/lossy`](bench/lossy) runs the full L0 comparison suite |
| `build/decode-bench` | bit unpacking per width (loops, the AVX2 kernel, PDEP) and the int_bp and float64 decimal codecs, for comparing CPUs; [`bench/cpu-compare`](bench/cpu-compare) has the Hyper-Threading and threshold sweeps |
| [`bench/hydraulic`](bench/hydraulic) | the codecs on real sensor data (UCI hydraulic test rig, 17 sensors): `get.sh`, `convert.py`, `run.sh` |
| `build/tsdb-bench` | load, compression and queries on 100 M rows; `--type float64` or `int64` stores another value type; `--lossy` / `--quantize STEP` / `--mantissa M` for L0 lossy runs; `--export` writes the rows for ClickHouse |
| `build/insert-bench` | durable inserts on a real disk, 1 row to 1 billion rows per call |
| `build/tsdbc-bench` | the server: loading, queries, 10,000 connections; `via --via ADDR --volume NAME`: the cost of the forwarding hop (direct to the leader against through another member, repeated; `test_cluster viabench`) |
| `build/scale-bench` | 100 billion rows: load, then a query suite, with the same queries as SQL for ClickHouse |
| [`bench/dbcmp`](bench/dbcmp) | tsdb against ClickHouse, QuestDB, TimescaleDB and InfluxDB 2 and 3 on 100 M rows; its README has the steps |

```sh
build/codec-bench
build/tsdb-bench --dir /tmp/b --series 100 --points 1000000
build/insert-bench --dir /var/tmp/b
build/tsdbd --dir /tmp/srv & build/tsdbc-bench query --conns 32
build/scale-bench load --dir /var/tmp/big --series 10000 --points 10000000 --threads 8
build/scale-bench query --dir /var/tmp/big --threads 32 --sql /tmp/sql
tools/scale-bench-ch.sh /tmp/sql scale.big            # the same queries in ClickHouse
```

ClickHouse runs in Podman, bound to 127.0.0.1, with its data on the same
file system as tsdb's:

```sh
podman run -d --name ch --network host -v /var/tmp/ch:/var/lib/clickhouse \
    -v ./listen.xml:/etc/clickhouse-server/config.d/zz-listen.xml docker.io/clickhouse/clickhouse-server
build/scale-bench export --from 0 --to 1250 | clickhouse client -q "INSERT INTO scale.big FORMAT RowBinary"
```

## Benchmark results

These comparisons were measured before the changes of 2026-10-24 (compressed
client inserts, fail-stop, the epoll backend, the portable build). The plan
is to rerun the full comparison against the other databases, and the 100 B
run against ClickHouse, only when a release is near; `bench/dbcmp/README.md`
has the steps, Prometheus included. Internal benchmarks (flags, float32 vs
float64, io_uring vs epoll, clients) are rerun whenever the machine is quiet.

Machine: AMD Ryzen 9 7950X (16 cores / 32 threads, AVX-512), 64 GB RAM,
WD SN720 NVMe (LUKS, ext4). ClickHouse 26.8.2.7.

### 100 billion rows, tsdb and ClickHouse

10,000 series x 10 million samples: the seven sensor types below, mixed, all
stamped at 1 Hz (115.7 days from 2024-01-01). Both load exactly the same rows
in the same order: 8 streams, each sending 100 series 100,000 samples at a
time. ClickHouse: `MergeTree PARTITION BY toDate(ts) ORDER BY (series, ts)`,
`Delta, ZSTD(1)` on time and value (its best codecs on this data), default
settings otherwise; tsdb with its defaults (1-day partitions, 8192-row granules).
The data set is two to three times the RAM, so large scans read from disk.

| | tsdb | ClickHouse |
|---|---:|---:|
| size on disk | **116,113 MB** (1.161 bytes/row) | 170,098 MB (1.701 bytes/row) |
| of which timestamps / values / index, bits per row | 2.00 / 7.22 / 0.07 | 2.54 / 11.03 / 0.02 series, plus marks |
| load, 8 streams | **880 s** (114 M rows/s) | 1,107 s (90 M rows/s) |
| until background merges settled | **900 s** (1,035 parts) | 2,676 s (868 parts) |

ClickHouse with 10 M-row insert blocks ran out of memory (its limit here was
25 GiB) in one of the 8 streams; the numbers are with its default blocks of
1 M rows, which made 91,000 parts to merge.

Queries: results read in full. Random windows on random series, mean of 20
to 1,000 queries; whole-table and 100-series queries, median of 2 or 3.
Second of two runs. ClickHouse gets each query over one connection and runs it
on 32 threads; tsdb answers a query over many series with one query per
series on 32 threads (32 connections to tsdbd). The results agree: count, sum
(to 1e-14), min and max of the whole table are the same in both.

| query | rows | ClickHouse | **tsdbd** (TCP) | tsdb embedded | ClickHouse / tsdbd |
|---|---:|---:|---:|---:|---:|
| a random single row | 1 | 2.68 ms | **0.29 ms** | 0.30 ms | 9x |
| aggregate a random window of one series | 100 K | 5.78 ms | **0.57 ms** | 0.63 ms | 10x |
| | 1 M | 11.3 ms | **0.58 ms** | 0.66 ms | 20x |
| | 10 M (all of it) | 43.3 ms | **0.23 ms** | 0.17 ms | 190x |
| aggregate 100 series | 1 G | 738 ms | **2.1 ms** | 2.1 ms | 350x |
| aggregate the whole table | 100 G | 58.7 s | **0.17 s** | 0.16 s | 340x |
| one series by hour | 10 M | 49.1 ms | **16.3 ms** | 19.4 ms | 3x |
| one series by minute | 10 M | 63.2 ms | **27.2 ms** | 20.3 ms | 2.3x |
| 100 series by series and day (Europe/Oslo) | 1 G | 959 ms | **172 ms** | 273 ms | 5.6x |
| 100 series by series and hour | 1 G | 982 ms | **344 ms** | 365 ms | 2.9x |
| whole table by series and day (UTC) | 100 G | 96.7 s | **0.18 s** | 0.15 s | 540x |
| whole table by series and day (Europe/Oslo) | 100 G | 95.7 s | **37.6 s** | 27.9 s | 2.5x |
| whole table by series and hour | 100 G | 100.7 s | **46.8 s** | 47.0 s | 2.2x |

Where the answer lies in the granule statistics (every bucket covers whole
granules), tsdb reads one index entry per 8192 rows: whole-table aggregates
and UTC days take milliseconds. Hours, minutes and local days that do not line up
with granules have to decode them, and then both systems read the data from
disk; tsdb reads less of it.

### 100 million rows, seven databases

The same 100 M rows (100 series x 1 M samples of the seven sensor types at
their own rates, `tsdb-bench --export`) in each system, one at a time, data on
the NVMe, every server in Podman on 127.0.0.1, each set up as its docs
recommend for time series. Every query's answer was checked against tsdb's:
no differences.

| | version | setup |
|---|---|---|
| tsdb | this repository | defaults; loaded through tsdbd, 4 connections |
| ClickHouse | 26.8.2.7 | `PARTITION BY toYYYYMM(ts) ORDER BY (series, ts)`, `DoubleDelta`/`Gorilla` + `ZSTD(1)`; one RowBinary insert |
| QuestDB | 10.1.0 | `series SYMBOL`, `PARTITION BY DAY WAL`; line protocol, 8 connections |
| TimescaleDB | 2.31.0, PostgreSQL 17.11 | hypertable, 1-day chunks, compressed (`segmentby series, orderby ts`); `timescaledb-parallel-copy`, 16 workers |
| InfluxDB | 2.7.12 | one measurement, tag `series`; line protocol, 8 writers |
| InfluxDB 3 Core | 3.12.1 | line protocol, 16 writers; SQL |

float32 values are stored as 4-byte floats where the system has them, as
doubles in InfluxDB. tsdb, PostgreSQL and InfluxDB sync to disk before they
acknowledge a write; ClickHouse and QuestDB by default do not.

| | load | rows/s | background work until settled | size | bytes/row |
|---|---:|---:|---|---:|---:|
| **tsdb** (tsdbd) | **1.21 s** | **82.6 M** | none needed | **119 MB** | **1.19** |
| ClickHouse | 2.31 s | 43 M | merges, 26 s to 45 parts, then 45 min more | 221 MB | 2.21 |
| QuestDB | 3.08 s (5.9 s to queryable) | 32 M | WAL apply 2.8 s | 1,657 MB (no compression in open source) | 16.6 |
| TimescaleDB | 29.6 s | 3.4 M | compressing 696 chunks: 12.3 s | 404 MB (7,198 MB before) | 4.04 |
| InfluxDB 2 | 28.2 s | 3.6 M | 11 min (10 of them its snapshot wait) | 315 MB | 3.15 |
| InfluxDB 3 Core | 99.6 s | 1.0 M | Parquet only an hour later: 100,001 files | 723 MB (plus 2.8 GB of WAL) | 7.6 |

Whole range, all 100 series, one client (tsdb: one query per series, on 1
or on 16 connections), median of 5:

| | count/sum/min/max per series | buckets of 3600 samples | buckets of 60 samples (1.67 M buckets) |
|---|---:|---:|---:|
| **tsdbd, 16 connections** | **5.2 ms** | **18.3 ms** | **40.7 ms** |
| tsdbd, 1 connection | 45.7 ms | 63.6 ms | 158 ms |
| tsdbd, 1 connection, partitions merged | 5.0 ms | 23.7 ms | 116 ms |
| ClickHouse | 51 ms | 187 ms | 368 ms |
| QuestDB | 36 ms | 282 ms | 1,288 ms |
| TimescaleDB | 479 ms | 3,270 ms | 3,827 ms |
| InfluxDB 2 (Flux; InfluxQL was slower) | 2,294 ms | 2,371 ms | 6,937 ms |
| InfluxDB 3 Core | 3,199 ms | 45,059 ms | 45,364 ms |

Random windows on random series, queries per second with 1 / 32 clients
(15 s each, the same 10,000 queries per class for every system):

| | raw rows, 3600 samples | 86400 samples into 288 buckets | 604800 samples into 168 buckets | a single row |
|---|---:|---:|---:|---:|
| **tsdbd** | **14,574 / 88,029** | **6,468 / 56,631** | **2,490 / 13,835** | **20,192 / 127,187** |
| tsdbd, partitions merged (1 client) | 16,719 | 8,604 | 5,860 | 24,543 |
| ClickHouse | 687 / 9,567 | 317 / 3,415 | 167 / 1,025 | 862 / 12,095 |
| QuestDB | 799 / 10,745 | 188 / 562 | 92 / 177 | 4,122 / 75,208 |
| TimescaleDB | 978 / 15,018 | 172 / 2,923 | 25 / 390 | 3,482 / 70,412 |
| InfluxDB 2 (faster of InfluxQL and Flux) | 421 / 4,402 | 188 / 929 | 112 / 409 | 3,127 / 31,590 |
| InfluxDB 3 Core | 170 / 444 | 13.8 / 23.5 | 3.3 / 4.0 | 607 / 5,052 |

tsdb was measured with the parts its background merges left a minute after
the load (1,009 in 696 partitions). Batches from 4 connections arrive
interleaved in time, and the parts merged from them overlap, so some granules
had to be decoded rather than answered from their statistics; the "partitions
merged" rows are the same data after `tsdb_optimize`. Background merges now
do that by themselves once a partition has had no new rows for 5 minutes
(`merge_idle_s`). Notes on the others: Flux was only fast written as separate
pipelines (a shared source disables its pushdown, and the whole-range query
then ran influxd out of memory); InfluxDB 3 Core keeps 10-minute Parquet files
without compacting them; TimescaleDB ran the whole-range aggregates without
parallel workers; a symbol index in QuestDB doubles point lookups at 32
clients and slows its aggregates up to 4x.

**Embedded: tsdb and DuckDB.** DuckDB (1.5.6) is a library too, so it is
compared with tsdb embedded: both in one process, through their C APIs, the
same rows and queries, every answer checked against tsdb's (no differences).
DuckDB: one table `(series INTEGER, ts TIMESTAMP_MS, value FLOAT)`, the rows
sorted by series and time before loading (0.77 s, not counted) so its min/max
indexes prune, loaded through 4 appenders, then `CHECKPOINT`; 32 threads.
It has no primary key, so it lacks tsdb's last-write-wins (with one, every
append would pay a key check).

| | load | size | bytes/row |
|---|---:|---:|---:|
| **tsdb** (4 threads, unsorted input) | **0.99 s** (101 M rows/s), then `tsdb_optimize` 1.2 s | **119 MB** | **1.19** |
| DuckDB (4 appenders, sorted input) | 3.58 s (28 M rows/s), `CHECKPOINT` 0.03 s | 307 MB | 3.07 |

| | count/sum/min/max per series | buckets of 3600 samples | buckets of 60 samples |
|---|---:|---:|---:|
| **tsdb**, 1 calling thread | **1.8 ms** | **21.2 ms** | **40.5 ms** |
| DuckDB, one query on 32 threads | 59.5 ms | 141 ms | 181 ms |

| queries/s, 1 / 32 threads | raw rows, 3600 samples | 86400 samples into 288 buckets | 604800 samples into 168 buckets | a single row |
|---|---:|---:|---:|---:|
| **tsdb** | **36,410 / 490,572** | **14,261 / 83,229** | **7,633 / 15,470** | **59,891 / 637,288** |
| DuckDB (prepared statements) | 1,189 / 3,474 | 271 / 3,038 | 175 / 793 | 1,301 / 3,555 |

Some of the build and test work behind this README ran on the machine while
the DuckDB numbers were taken, which can only have slowed both sides; the
margins are 4 to 150 times.

### Durable writes

On a real disk: `build/insert-bench`, fsync on, ext4 on a WD
SN720 NVMe drive (LUKS), 1000 series of the mixed sensors arriving the way
collectors send them (every series at time t, then t + 1). One `fdatasync` on
this drive takes about 0.7 ms.

| how | rows per call | calls / s | rows / s | p50 latency | p99 latency |
|---|---:|---:|---:|---:|---:|
| `tsdb_append`, WAL fsync on every call, 1 thread | 1 | 1,441 | 1,441 | 0.68 ms | 0.79 ms |
| same, 16 threads (group commit) | 1 | 12,356 | 12,356 | 1.39 ms | 1.60 ms |
| same, 64 threads (group commit) | 1 | 42,464 | 42,464 | 1.51 ms | 1.68 ms |
| `tsdb_append`, WAL fsync every 10 ms, 1 thread | 1 | 9.9 million | 9.9 million | < 1 us | < 1 us |
| `tsdb_append`, WAL fsync every 50 ms, 1 thread | 1 | 10.0 million | 10.0 million | < 1 us | < 1 us |
| `tsdb_append`, WAL fsync every 100 ms, 1 thread | 1 | 10.0 million | 10.0 million | < 1 us | < 1 us |
| `tsdb_insert`, 1 row written as its own part (no WAL) | 1 | 557 | 557 | 1.56 ms | 2.50 ms |
| `tsdb_insert` through WAL + memtable | 10 | 1,371 | 13,708 | 0.71 ms | 0.83 ms |
| | 100 | 1,361 | 136,087 | 0.72 ms | 0.80 ms |
| | 1,000 | 1,293 | 1.3 million | 0.75 ms | 1.22 ms |
| | 10,000 | 1,047 | 10.5 million | 0.89 ms | 1.99 ms |
| `tsdb_insert` straight to parts | 100,000 | 73 | 7.3 million | 13.8 ms | 19.2 ms |
| | 1 million | 30 | 29.6 million | 33 ms | 46 ms |
| | 10 million | 4 | 38.8 million | 255 ms | 275 ms |
| | 100 million | | 41.3 million | 2.4 s | |
| | 1 billion | | 42.2 million | 23.7 s | |

Durability options: with `wal_sync_ms = 0` (the default) every write returns
after its own fsync, shared by concurrent writers (group commit). A periodic
sync of 10 ms costs no measurable throughput against 100 ms and bounds what a
power failure can lose to the last 10 ms of acknowledged writes.

### Value codecs

float32, bits per value after ZSTD(1) (`build/codec-bench`):

| sensor (bits per value, codec + ZSTD) | Gorilla | Chimp | Chimp128 | Patas | tsdb AUTO |
|---|---:|---:|---:|---:|---:|
| SMART disk temperature, 0.1 degC, 60 s | 2.66 | 2.33 | 5.93 | 3.39 | **1.35** |
| CPU temperature, spikes to 100 degC, 1 s | 10.82 | 11.34 | 11.86 | 10.75 | **3.60** |
| tank pressure, 0.001 bar, 10 s | 9.09 | 8.85 | 8.79 | 7.45 | **2.01** |
| tank pressure in psi (converted, unrounded) | 23.77 | 19.57 | 19.62 | 27.24 | **17.49** |
| vibration, 16-bit ADC at 1 kHz | 21.51 | 23.58 | 30.78 | 27.87 | **14.70** |
| pipeline flow rate, 0.01 m3/h | 23.08 | 20.85 | 19.94 | 17.76 | **11.41** |
| pipeline flow totalizer, m3 | 8.68 | 6.07 | 6.10 | 8.40 | **1.67** |
| uniform random floats | 32.32 | 32.90 | 32.90 | 39.91 | **28.95** |

The other types (`build/type-bench`), bits per value with ZSTD(1), and
decoding speed on one core:

| data | type | bits / value | vs raw | decode, M values/s | codec |
|---|---|---:|---:|---:|---|
| SMART disk temperature, 0.1 degC | float64 | 0.88 | 73x | 749 | fixed point |
| CPU temperature, spikes to 100 degC | float64 | 3.10 | 21x | 722 | fixed point |
| tank pressure, 0.001 bar | float64 | 1.82 | 35x | 421 | fixed point |
| tank pressure in psi (unrounded) | float64 | 48.87 | 1.3x | 1,032 | byte split |
| vibration, 16-bit ADC | float64 | 14.03 | 4.6x | 620 | fixed point (binary) |
| pipeline flow rate, 0.01 m3/h | float64 | 10.80 | 5.9x | 903 | fixed point |
| pipeline totalizer, m3 | float64 | 1.56 | 41x | 397 | fixed point |
| uniform random | float64 | 59.24 | 1.1x | 526 | byte split |
| totalizer in whole liters | int64 | 1.18 | 54x | 431 | bit-packed deltas |
| a rate, random 50,000 - 70,000 | int64 | 16.01 | 4.0x | 1,076 | bit-packed deltas |
| an event sequence | int64 | 0.04 | 1,680x | 963 | bit-packed deltas |
| a door, a few changes an hour | bool | 0.06 | 130x | 1,118 | bit-packed deltas |
| coin flips | bool | 1.29 | 6.2x | 794 | bit-packed deltas |
| a machine mode of 5 states | state | 0.13 | 245x | 896 | bit-packed deltas |

### Query statistics

Every query reports what it read, as ClickHouse's client does
(`tsdb_last_query_stats`, or `LAST_STATS` over TCP). One series of the
100-billion-row benchmark, by day in UTC and then in Oslo (before the server
became UTC-only; the CLI now sends the Oslo days as bounds), where the granules
around local midnight have to be decoded:

```
116 buckets in set. Elapsed: 0.000366 sec. Processed 10.00 million rows, 120.00 MB (27.32 billion rows/s, 327.80 GB/s)
116 parts, 1273 granules (1273 from their statistics); 0 rows decoded from 0.00 B, 0 in memory
116 buckets in set. Elapsed: 0.001737 sec. Processed 10.00 million rows, 120.00 MB (5.76 billion rows/s, 69.08 GB/s)
116 parts, 1273 granules (1158 from their statistics); 608001 rows decoded from 692.52 KB, 0 in memory
```

### Erasure codec throughput (v0.11.0, `ec-bench`, 2026-11-29)

1-core Reed-Solomon (`GF(2^8)`) throughput in **MB/s of stripe data (`k × shard`)**, `build/ec-bench --rounds 7 --ms 300`; full 4-CPU tables in [docs/benchmarks-cluster.md](docs/benchmarks-cluster.md).

| CPU (widest kernel) | `4+2` `1 MiB` (enc / dec / reb) | `8+2` `1 MiB` | `8+4` `1 MiB` | `16+4` `1 MiB` | `16+4` `4 MiB` (mem-bound) |
|---|---:|---:|---:|---:|---:|
| **Zen 4** (`v4 gfni512`) | **80,253 / 86,571 / 86,795** | **105,596 / 104,347 / 105,257** | **57,423 / 60,733 / 60,922** | **55,914 / 56,364 / 57,011** | **18,636 / 18,790 / 18,825** |
| **Raptor Lake** (`v3 gfni256`) | 42,582 / 42,565 / 42,644 | 51,019 / 51,697 / 51,657 | 33,192 / 33,038 / 33,015 | 34,346 / 32,849 / 32,383 | 28,435 / 27,639 / 27,654 |
| **Skylake-SP** (`v4 avx512`) | 16,512 / 17,401 / 17,459 | 17,604 / 18,569 / 18,604 | 13,370 / 12,962 / 13,127 | 14,728 / 14,338 / 14,386 | 9,459 / 9,630 / 9,656 |
| **Broadwell** (`v3 avx2`) | 12,339 / 12,359 / 12,412 | 15,291 / 15,293 / 15,348 | 8,138 / 8,125 / 8,142 | 8,368 / 8,413 / 8,341 | 7,114 / 7,290 / 7,287 |

### Cluster modes (v0.11.0, one machine, 2026-11-29)

100M rows (`100` series × `1,000,000` points, mixed 7-sensor dataset, `12` raw B/row, `1.407 B/row` 1-copy settled `.part`), all `5` to `21` `tsdbd` processes on **one machine** (`n = 5`, `replicas=3` at `5a1c83af`, EC modes at `c1f262e6` with the reconnect-grace fix). Statistics-lookup queries (`agg` whole range in one bucket) are excluded; full 4-CPU data and hardware sizing formulas live in [docs/benchmarks-cluster.md](docs/benchmarks-cluster.md) and [docs/sizing.md](docs/sizing.md).

| Metric (Zen 4, **one machine**) | `replicas=3` | `ec=4+2` | `ec=8+2` | `ec=8+4` | `ec=16+4` |
|---|---:|---:|---:|---:|---:|
| **Steady-state settled disk** (vs `replicas=3`, vs 12 B raw) | `4.22 B/row` (`1.00x`, `2.84x`) | `2.14 B/row` (`0.51x`, `5.60x`) | `1.79 B/row` (`0.42x`, `6.70x`) | `2.16 B/row` (`0.51x`, `5.55x`) | `1.81 B/row` (`0.43x`, `6.62x`) |
| **Post-load disk (incl. `keep_*`, vs `replicas=3`, vs 12 B raw)** | `10.334 B/row` (`1.00x`, `1.16x`) | `8.114 B/row` (`0.79x`, `1.48x`) | `7.752 B/row` (`0.75x`, `1.55x`) | `12.111 B/row` (`1.17x`, `0.99x`) | `11.734 B/row` (`1.14x`, `1.02x`) |
| **Peer network (`repl` + `chunk`, B/row)** | `4.078` (`4.078+0`) | `6.768` (`3.967+2.801`) | `6.773` (`3.959+2.814`) | `11.114` (`7.922+3.191`) | `10.894` (`7.897+2.997`) |
| **Cluster load (4 conns, M rows/s)** | `23.78` | `20.76` | `23.52` | `16.59` | `22.71` |
| **Settle throughput (MiB/s) / fence p50 / p99 (ms)** | `—` | `104.1` / `13.6` / `33.4` | `106.4` / `13.6` / `24.3` | `79.3` / `14.8` / `40.3` | `96.2` / `15.4` / `27.1` |
| **Logical digest (`s/GiB` / `MiB/s`)** | `—` | `5.035 / 203.4` | `5.059 / 202.4` | `5.163 / 198.4` | `5.165 / 198.3` |
| **Warm `raw 3600` (`1` / `32` conns, q/s)** | `25,994 / 226,265` | `17,890 / 222,224` | `16,454 / 228,915` | `14,290 / 225,919` | `9,099 / 228,535` |
| **Cold `raw 3600` (`1` / `32` conns, q/s)** | `23,076 / 197,709` | `8,827 / 219,936` | `7,167 / 230,182` | `6,906 / 229,248` | `4,530 / 217,363` |
| **`1-down` `raw 3600` (`1` / `32` conns, q/s)** | `23,834 / 208,737` | `7,324 / 227,507` | `2,756 / 231,873` | `2,643 / 225,850` | `2,125 / 215,814` |
| **`m-down` `raw 3600` (`1` / `32` conns, q/s)** | `24,425 / 207,733` | `3,617 / 229,907` | `2,081 / 230,090` | `1,606 / 224,361` | `1,001 / 222,693` |
| **Warm `agg 300` (1d / 5m, `1` / `32` conns, q/s)** | `13,831 / 90,657` | `13,320 / 86,608` | `13,260 / 86,838` | `12,993 / 86,406` | `12,502 / 85,470` |
| **1-node rebuild (s) / fg p99 before/during/after (us)** | `4.808` (`80.0/81.4/76.6`) | `1.994` (`62.8/57.0/58.4`) | `1.962` (`61.8/57.6/56.6`) | `2.155` (`63.6/61.2/58.4`) | `1.543` (`65.6/63.2/67.2`) |
| **Durable insert 1,000 rows/call, 4 conns (`rows/s` / `p50 ms`)** | `1.201 M / 2.688` | `1.312 M / 2.693` | `1.296 M / 2.702` | `1.227 M / 2.757` | `1.203 M / 2.787` |
| **Durable insert 10,000 rows/call, 4 conns (`rows/s`)** | `7.009 M` | `6.839 M` | `6.836 M` | `6.340 M` | `6.140 M` |

Other CPUs (**one machine**, full tables in [docs/benchmarks-cluster.md](docs/benchmarks-cluster.md)): cluster load `20.37–22.88 M rows/s` on Raptor Lake, `6.68–9.88 M` on Skylake-SP, `3.52–6.26 M` on Broadwell; 1-node rebuild `1.68–2.71 s` (EC) vs `4.99–6.09 s` (`replicas=3`) with `0` foreground errors.

### Single-server local tier (v0.11.0, `tier-bench`, 2026-11-29)

`build/tier-bench` (`n = 5` at `5a1c83af`, except Zen 4 `digest`/`cold` `n = 1` and Skylake-SP `digest`/`cold` omitted after the `5a1c83af` 100k orphan-sweep race fixed in `748154de`; full table in [docs/benchmarks-cluster.md](docs/benchmarks-cluster.md)). Without `--hdd PATH`, `cold decode` runs over `outagefs` (`slow=4 ms`, `rate=150 MB/s`) and is labeled **shim, not hardware**.

| Metric | Zen 4 | Raptor Lake | Skylake-SP | Broadwell |
|---|---:|---:|---:|---:|
| **Settle `4+2` (`132.98 MiB`, `MiB/s` / `CPU s/GiB`)** | `357.8 / 0.746` | `377.7 / 0.705` | `169.1 / 1.229` | `45.23 / 2.004` |
| **Settle `1+0` (`MiB/s` / `CPU s/GiB`)** | `733.8 / 0.478` | `754.2 / 0.473` | `404.1 / 0.712` | `74.07 / 1.213` |
| **Settle `4+2` peak memory (`RSS` / `anon MiB`)** | `141.7 / 3.35` | `141.7 / 3.34` | `141.4 / 3.28` | `141.5 / 3.36` |
| **Re-encode (`4+2`, 4 objs -> 1, `80.64 MiB`, `MiB/s` / `CPU s/GiB`)** | `40.98 / 20.06` | `36.45 / 26.02` | `26.81 / 36.27` | `14.28 / 42.48` |
| **Orphan sweep `10,000` objs (`ms` / `objs/s`)** | `46.17 / 216,600` | `29.21 / 342,400` | `44.72 / 223,600` | `47.59 / 210,300` |
| **Digest unlimited (`132.9 MiB`, `MiB/s` / `CPU s/GiB`)** | `1,262 / 0.292` *(n=1)* | `1,250 / 0.333` | `—` | `207.4 / 0.944` |
| **Cold decode 100 series, 116d hourly, shim, not hardware (`pf off -> on`: `ms` / `reads`)** | `125,319 / 46,400` -> `112,734 / 23,200` *(n=1)* | `126,679 / 46,400` -> `114,027 / 23,200` | `—` | `127,091 / 46,400` -> `114,014 / 23,200` |
