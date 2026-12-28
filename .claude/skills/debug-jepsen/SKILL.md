---
name: debug-jepsen
description: Find and prove the cause of a VIOLATION or an INCONCLUSIVE run of tsdb's fault-injection harnesses - jepsen (one server), jepsen_cluster (3 to 22 servers), the soak - or of a failed seed of the simulators (test_meta, sim_repl, sim_place). Keeps the evidence, checks the history, builds the timeline from the fault to the wrong answer, replays it, and turns it into a scenario that fails every time. Use for lost, stale, returned or wrong rows, a dead or silent server, or a cluster gate cell that failed.
argument-hint: "LOG or cell name, the revision, the seed"
context: fork
agent: general-purpose
model: opus
effort: high
---

# Debug a jepsen violation or a failed simulator seed

Your arguments: `$ARGUMENTS`

Work from the top of the repository. First read `.claude/skills/debug-test-run/PROOF.md` (the verdicts, where to work, what to hand over),
`.claude/skills/jepsen-review/SKILL.md` (the method) and in AGENTS.md the invariants that the wrong answer touches.

A violation may mean that a customer loses data. Treat it so until you have proved something else.

## 1. Read the exit status first

| Exit | In a log (make turns every code into 2) | Meaning | What to do |
|---|---|---|---|
| 1 | `FAILED: N violations`, or `FAIL:` in a cluster cell | VIOLATION: a wrong answer, or a server that ended by itself, stopped answering, or went on where it had to stop | this page. **Never run it again to see it pass.** |
| 2 | `harness error`, or a server that did not start | the harness itself failed | the server's log; then debug-test-failure |
| 3 | `INCONCLUSIVE` | the run tested less than it says | section 6 |

## 2. Keep the evidence

Copy the log and the kept directory before anything else runs: a new run with the same `--dir` deletes it. In the cluster gate the line
`KEPT DIR LOG` names both, on the machine that ran the lane (`rx.sh -j JOB cat FILE`, see debug-test-run).

**Which run was it, and with which seed?** A cell of the cluster gate prints its seed. A step `jepsen-run` does not: its `seed_base` is not
the seed. Count the finished runs above the failure against `make -n jepsen-run`. A run without `--seed` uses 1, and `tests/jepsen/rerun.sh`
raises it only after an INCONCLUSIVE run.

## 3. Is the answer wrong, or the judge?

Take the key or series and write its history: every write with its result (acknowledged, failed, **indeterminate**: a timeout may or may not
have happened), then every read. Which rule does the answer break? Then check the judge:

- Did the client talk to the servers of this run (port and pid)?
- Does production read this way? `TSDB_REPLICA_READS=1` is a switch of the tests.
- Does the harness expect something tsdb does not promise? It once called it a violation that a server went on after an I/O error on
  `CLOCK`, a file that may fail. The proof was in the code that writes CLOCK and in its documentation, not in the harness.

**A violation about the server itself** (it went on after an I/O error, ended by itself, hung) has no wrong row. Find the message in
`tests/jepsen/jepsen.c` and the condition that prints it. Read what docs/design.md and AGENTS.md promise for the file or fault it names, and
`git log -S'words of the promise'`. A promise that changed without the harness is a bug in the test; a server that broke it is a bug in
tsdb.

## 4. The timeline

Put these on one clock: the faults (`JEPSEN_TRACE=1` for jepsen_cluster, `JEPSEN_FAULT_TRACE=1` for jepsen), the servers' log lines about
leader, epoch, ISR, leases and opens, and the operations on the key. Find the **first moment at which a state was wrong**, not the moment
when a client noticed. Write it as a list: time, server, what happened, what should have happened.

## 5. Make it happen again

- The same command with the same seed, in your own directory. `JEPSEN_KEEP=1` keeps the servers' logs and the history of a failed run
  (jepsen); `TSDB_REPLD_TRACE=1` logs the replication core's state every 2 s. The seed fixes the faults, not the timing of threads, so it
  may take several runs: count them.
- `JEPSEN_KEEP=1` keeps only failed runs; `JEPSEN_KEEP_LOG=1` keeps the server's log of a valid one.
- One server: aim the fault. `CRASHFS_EIO_ONLY=NAME` puts every I/O error on that file; `JEPSEN_TSDBD`, `JEPSEN_TSDB` and `TSDBD_IO` choose
  the programs and the event loop. Show that the fault hit (PROOF.md). With `--tier` the aiming itself causes a second violation ("0 faults
  on a file of a store"): ignore that one only.
- Then make it smaller, one thing at a time: only the nemesis that matters, only one workload, fewer servers, a shorter run.
- **Then without chance**, for a cluster: a scenario of `tests/test_cluster.c` that brings the servers into the state of the timeline, step
  by step, with the hooks for it: crash points (`TSDB_CRASH_AT`, `server/crashpt.h`), files that hold a step (`TSDB_CLUSTER_TEST`,
  `TSDB_REPLD_TEST`), the proxies that cut a link, `crashfs` for a power loss. For one server: a unit test under crashfs, or a case of `make
  jepsen-selftest` through `tests/jepsen/expect.sh` (`valid` or `violation`). This is the proof and becomes the regression test.
- `git bisect` only with the scenario that fails every time.

Simulators have no real time: a failed seed fails every time. `./build/test_meta DIR --seeds 1 --first SEED --seconds 30` (the seconds of
the failed run), `./build/sim_repl --seed SEED --trace`, `./build/sim_place --seed SEED --trace`. Look for a failing seed with few steps
(`--ticks N` where there is one), and read its trace. Then ask whether the real code has the same path: the simulators run the real core
with a made-up world around it.

## 6. INCONCLUSIVE

It says nothing about tsdb, so it is neither good nor bad news, and three in a row fail the gate. Read which check failed (the nemesis too
slow, a server dead for too long, a workload that wrote too little). Then find what took the time: one thing that waits (a disk, a lock, a
full table of network connections in the kernel: the harness prints packets that were dropped) or a harness that expects too much. A server
that comes up slowly can be a bug of tsdb. Do not lower the bound to make it pass.

## 7. Finish

Verdict, proof and patch as PROOF.md says. A bug in tsdb needs: the scenario that fails without the fix; a planted bug for it (cluster: the
table of `tests/*_mutants.sh`; one server: `tests/jepsen/mutant-*.sh`, one case with `CASES="name-*"`; these scripts build with `make -j8`,
so run nothing beside them); and the original command with the original seed, run again after the fix as often as it took to fail before,
times three (for a failure too rare for that, see PROOF.md). Say plainly whether rows could be lost or stale in production, since which
release (`git tag --contains COMMIT`), and under which faults.
