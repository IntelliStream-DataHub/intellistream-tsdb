# Proof: rules for debugging a failed test of tsdb

Read by the skills debug-test-run, debug-test-failure, debug-crash and debug-jepsen.

## A failure is a bug of tsdb until something else is proved

The full runs of December 2026 (six rounds, the last one green) had 51 failed jobs. Among them were real bugs that first looked like noise
(a memory pool that ran out with five servers, a clean-up that deleted a file in use), and test bugs that looked just like data loss (a
client that read from a follower, a hook that held a leader). The first impression was wrong in both directions.

A verdict needs its proof. Without it the verdict is OPEN.

| Verdict | What you must show |
|---|---|
| **BUG IN TSDB** | A scenario that fails on this revision, and passes when only the suspected cause is removed. The promise it breaks, in one sentence. |
| **BUG IN THE TEST** (or in a harness) | 1. What the test takes for granted, and why tsdb never promised it. 2. With the suspected gap made wider, the old test fails every time. 3. With the same wide gap, the corrected test passes. 4. A planted bug is caught **at the corrected check itself**: look at the line. If none fails there, plant one and add it to the list in the Makefile. If the correction lets something through, plant both sides: what must still fail and what must now pass. 5. Why a client in production cannot see the same thing. |
| **MACHINE** | The missing thing, by name, with evidence from that machine at that time (a line in the log, `command -v`, the kernel's log, a limit). The test passes where the thing is there and fails where you take it away. |
| **OPEN** | Everything else. Say what is known, what was tried and how often, and what to try next. |

"Flaky", "the machine was busy", "it passed the second time" and "a timing problem" are not verdicts. If the machine was slow, ask what did
not happen in time and who promised that it would. Either tsdb promises it (a bug in tsdb) or the test assumed it (a bug in the test).

A pass proves little. N passes in a row only show that it fails in fewer than about 3 of N runs: after 20 passes it can still fail
one time in seven. A failure that you can make happen every time is worth more than a hundred runs.

**Making the gap wider** is the best tool. Two things happen one after the other, and the failure needs something in between. Put a sleep of
5 to 500 ms there, in the code or through a test hook. As soon as the code shows you such a gap, do this first: 680 runs in a loop once
showed nothing where a sleep of 1 ms failed 20 of 20.

- It fails every time: do the control. The same sleep just **behind** the second step must pass. Otherwise you only showed that the test
  cannot stand slowness.
- It fails far more often, but not always: the test does not bring about the state that the gap needs. Arrange that state (hold one side in
  the middle, let the other go on) until it fails 20 of 20. That is also your regression test.
- It fails no more often than before: the idea is wrong.
- A fault that you aim (an I/O error on one file, a crash point) counts only if you can show that it hit: the shim's mark, a line in the
  server's log. A run in which it missed looks just like "not reproduced".

Take the sleep out again at the end.

**A failure too rare to see again without help** (once in a full run, on another machine): the aimed run before and after the change is the
proof. A few runs of the original command only show that nothing else broke. Say so.

## Is it the same code?

- Build the revision of the failed run. A log may say `rev 000000000000`; a sanitizer report names a `BuildId`: compare it with
  `readelf -n build-tsan/test_X`. Equal means the same code and flags.
- Who last changed the lines in question? `git log -3 -- FILE`, `git blame -L A,B FILE`, then `git show COMMIT -- FILE`. Read the change,
  not its title.
- The compiler of the other machine may differ. Ubuntu's sets `_FORTIFY_SOURCE` by itself and turns `open` into `__open_2`, which a fault
  shim must also catch. `ARCH="-march=native -U_FORTIFY_SOURCE" B=build-nf` builds without it.

## Where to work

- In a tree of your own, never in the user's:
  `git worktree add --detach /var/tmp/tsdb-dbg-NAME REVISION`. Not under `/tmp` (it can be memory).
- `git status` before you change anything: what is there already is not yours and does not belong in your patch.
- Scratch directories of tests: absolute paths that exist, on a disk. `tools/mutants.sh` takes one with `--tmp DIR`. Remove what you made
  when you are done, and only that.
- Keep the first failing log and its directory. Never overwrite them with a second run.
- `git show COMMIT -- FILE | git apply -R` takes a change out for a trial. Never `git stash`: all worktrees share it.
- A server for a test: `--port 0 --port-file FILE`, and check that the pid in the file is the one you started.

## The machine

- Look first: `free -g`, `df -h /var/tmp`, `cat /proc/loadavg`. Leave 10 GB of memory free. Build with `make -j6 build/THE_TEST`, never
  everything.
- One heavy thing at a time: a build, a cluster test, a jepsen run, whatever needs more than one CPU or 1 GB. A small unit test in a loop
  may run beside it.
- If you share a lock with others, use `flock -E 75 -w SECONDS`: without `-E` a lock that did not come ends with 1, which looks like a
  violation.
- A command that takes longer than a few minutes goes to the background (`.claude/skills/subagent-economy/scripts/bgrun.sh`, `await.sh`).
- Stop only what you started, by its pid. Never `pkill -f`, `killall`, or `kill` with pid 0 or -1.
- Timing: AGENTS.md. Containers: Podman.

## What you hand over

Your result goes to the session that called you. It has not seen what you saw.

1. **Verdict**, in one line, with the word from the table.
2. **Cause**, in at most five sentences a new colleague understands, with `file:line`.
3. **Proof**: each command, how often it ran and how often it failed, before and after.
4. **The fix**, if you have one: as a patch file in your work tree (`git diff -- FILES > fix.patch`, only your files), with a test that
   fails without it, and a planted bug for a new check. Not committed, not pushed, not merged. If the change can lose or corrupt data, or
   changes a promise, a file format or the protocol, say so: it needs its own track with a review (skill tsdb-tracks).
5. **What never ran.** make stops at the first failure: name the tests and planted bugs of that step that come after it. They are untested,
   not green, and the whole step has to run again after the fix.
6. **What is still open**, also what you noticed beside the way.
7. The paths of your work tree and of the kept logs.

No names or addresses of machines and no home directories in a patch, a test or a comment.
