---
name: debug-test-failure
description: Find and prove the cause of one failing tsdb test - a unit test, a test_cluster scenario, an integration, server, CLI or client test, or a planted bug (mutant) that survived. Reproduces it on the failing revision, makes it fail every time, and ends with a verdict (bug in tsdb, bug in the test, machine, or open) with its proof and a patch. Use for a check that failed; for a crash, sanitizer report, hang or killed run use debug-crash, for a jepsen violation debug-jepsen.
argument-hint: "LOG or test name, the revision, the seed"
context: fork
agent: general-purpose
model: opus
effort: high
---

# Debug one failing test

Your arguments: `$ARGUMENTS`

Find out why this test failed, and prove it. Work from the top of the repository. First read
`.claude/skills/debug-test-run/PROOF.md` (the verdicts, where to work, what to hand over), then the parts of AGENTS.md about the code
under test.

## 1. What failed, exactly

- `tools/gate-report.py --explain LOG` shows the lines. Find the check in the test's source and write down: what it compares, what it got,
  and what must have happened before for it to be right.
- Find the command: the Makefile's target prints it into the log above the test's output, and `--explain` shows the nearest one (with
  `make -j` it can be another test's). Note the environment in front of it, the sanitizer, the event loop (`TSDBD_IO`, `--io`), and the machine's
  line (`nproc`, load) at the top of the step.
- `test_cluster` prints the STATUS of every server after a failed scenario (leader, epoch, ISR, `isr_version`, roles). It is often the best
  evidence there is. The servers' own logs stay in the scenario's directory, on the machine that ran it.

## 2. Run only that

| Test | Command (after `make -j6 build/...` in your own tree) |
|---|---|
| unit test | `./build/test_X DIR`, many take a name, `--only NAME` or `--case NAME` (read the end of its `main`) |
| cluster scenario | `TSDBD=$PWD/build/tsdbd TSDB_CLI=$PWD/build/tsdb CRASHFS_SO=$PWD/build/libcrashfs.so OUTAGEFS_LIB=$PWD/build/liboutagefs.so TSDBC_BENCH=$PWD/build/tsdbc-bench ./build/test_cluster DIR SCENARIO` (`TSDB_KEEP_SCRATCH=1` keeps the directory) |
| ThreadSanitizer | `make -j6 B=build-tsan TSDBD=build-tsan/tsdbd ARCH= CFLAGS="-O1 -g -fsanitize=thread -fno-omit-frame-pointer" build-tsan/test_X`, run with `TSAN_OPTIONS="halt_on_error=1 second_deadlock_stack=1"` |
| AddressSanitizer, UBSan | `make -j6 B=build-asan TSDBD=build-asan/tsdbd ARCH= CFLAGS="-O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer" LDFLAGS="-fsanitize=address,undefined" build-asan/test_X`, run with `UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1` (compare both with the rules `asan` and `tsan` of the Makefile: those count) |
| planted bug | the `$(MUT)` line of the target in the Makefile with one name: `MUTANT_JOBS=6 tools/mutants.sh --tmp DIR --name test_X --list "NAME" -- ./build/test_X @D@ --quick --mutant @M@`; or `tests/X_mutants.sh` for the server's tables |
| integration | `make integration-tests INTEG_ARGS="--only matrix --io epoll"` |
| simulator | see debug-jepsen: the seed gives the same run every time |

Use the revision of the run, not the newest one. If it is fixed since, find out by what, and say so.

## 3. If it does not fail here

Read the code around the check first. If it shows a gap between two steps, make that gap wider now (PROOF.md) and leave the loops alone.
Only when you have no idea yet, change one thing at a time towards the machine where it failed:

- the sanitizer; the event loop; fewer CPUs (`taskset -c 0-1`); a loop of 20 runs;
- followers that open late: `TC_SLOW_OPEN_MS=1500` (every scenario of test_cluster must stand that);
- a slow disk for the metadata log: `TSDB_CLUSTER_TEST=sync_delay_ms=150` for the servers;
- the disk (memory file system or a real one), huge pages (`/sys/kernel/mm/transparent_hugepage/enabled`: `always` on AlmaLinux), the length
  of the scratch path, the compiler (`gcc --version` in the log), a program that is missing there.

## 4. Find the cause

Go backwards from the failed check: which state did it read, who writes that state, what can come between. Write a short timeline from the
log. Test one idea at a time, and write down the ones that turned out wrong.

What it was in this repository before, to look for and not to assume:

- The test waited for one sign and then read, once, another state that the same thread changes a moment later (a link is down but still
  counted). It must wait for the state it checks, not for its neighbour.
- The harness demands what tsdb stopped promising. Look the promise up in docs/ and AGENTS.md, then `git log -S'a word of it'`: did it
  change without the harness?
- The test asked once who leads and used that later; the lead moves when a follower opens late.
- It compared a name or number of two different servers. Each replica names its files itself.
- It read from a follower: test_cluster sets `TSDB_REPLICA_READS=1`, which production does not have.
- A crash point was armed from the start and was passed during the setup already.
- A hook that holds a server also held something else. This looked like a broken failover.
- A fixed bound in milliseconds that nothing in tsdb promises.
- And real ones: a clean-up that ran while its file was being written; a lock held across slow work; a pool shared by too many links.

## 5. A planted bug that survived

The check for a bug we planted did not notice it. Run the planted bug alone and look at its log:

1. **It was noticed, under other words.** The table names a line that the test no longer prints. Correct the table or the message.
2. **It was not noticed because its moment did not come.** The bug shows only in a short window. Make the test open that window every time
   (hold a step, fill the queue), not more often by chance.
3. **The check is gone, or the code around it changed so that the bug does no harm any more.** Find the commit. If the check is gone, it
   must come back. If the bug is harmless now, show why, and plant one that is not.

A survivor is never closed by taking it off the list.

## 6. Finish

Verdict, proof and patch as PROOF.md says. The corrected test must fail with the bug and pass without it, both shown by a run. Run the
test's neighbours (the same binary, its planted bugs) before you hand over, in the background: the 42 planted bugs of test_peerlink take 7
minutes.
