---
name: debug-test-run
description: Take a full test run of tsdb that ended red (or a CI log, or any set of failing test logs), read every failure, group them by likely cause, put them in order and say which debugging skill to use on each group (debug-test-failure, debug-crash, debug-jepsen). Use after full-test-run reported failures, or when several tests fail at once and it is unclear what belongs together. It sorts and does not fix.
argument-hint: "NAME of the run | a log file | a directory of logs"
context: fork
agent: general-purpose
model: opus
effort: high
---

# Sort the failures of a test run

Your arguments: `$ARGUMENTS`

You get the failures of a test run and turn them into a short list of causes to look into. Work from the top of the repository. First
read `.claude/skills/debug-test-run/PROOF.md`: what counts as a proof, and how to use the machine. You change no code and start no long
test here.

## 1. Get every failure

- A run: `tools/gate-report.py NAME`. It lists every job that did not pass, with the log and the lines that matter, and writes the
  same as a table (`NAME.failures.tsv`). Results in another place: `--results DIR`.
- A log file of anything else (CI, a terminal): `tools/gate-report.py --explain FILE`.

The number after "did not pass" is the number you must account for at the end. The kind and the lines are hints from a pattern
search. Open the log and check.

## 2. Read each one at its source

For each failure, find the first line in the log where a check failed, and what ran at that moment.

- `make -j` mixes the output of many tests. The line above `make: ***` is often from another test, and normal lines of a scenario can stand
  below its FAIL. Search the log for `FAIL`, the name of the test binary, and the summary line of that binary.
- The seed of a step is the gate's base (`seed_base`), not always that of the run that failed. A cluster cell prints its own.
- A planted bug prints failures on purpose. `mutant X: caught` is a pass. `mutant X: SURVIVED` is a failure.
- A ThreadSanitizer report of a "thread leak" after a failed check is an echo of that check (exit status 66).
- `test_cluster` prints the STATUS of every server after a failed scenario. Epoch, ISR and roles are often the best evidence there is.
- The job ran on another machine if `host` lies beside its `out`. Read files there with `.claude/skills/subagent-economy/scripts/rx.sh -j
  JOB cat FILE` (a command and its arguments; `bash -c '...'` for more than one). JOB is the name of the directory that holds `out`:
  `NAME-s-STEP` or `NAME-cluster-LANE`. A failed step keeps its whole tree there, and a failed cluster cell the directory of its `KEPT`
  line.
- **Copy what you will need** (logs, kept directories) before anyone runs the step again: a new run of a step deletes the old tree.
- **What never ran?** make stops at the first failure. Note what the step still had to do (its target in the Makefile, or the same step of a
  green run): that is untested, not green.

## 3. Group by cause, not by job

- The same check under plain, ASan, TSan and epoll is one group.
- Two failures belong together only if you can name what they share: the same check, the same function, the same missing program.
  "Both are cluster tests" is not enough.
- For each group, look at what changed: `git log --oneline LAST_GREEN..REVISION -- FILES` for the code and the test. LAST_GREEN is the `rev`
  of the newest run that `tools/gate-report.py` calls GREEN; without one, `git log -5 -- FILES`. A failure in code that nobody touched is no
  less real; it may be old.

## 4. Order

Go by what the log says, not only by the exit code. What fits in two places goes to the higher one.

1. Wrong answers: lost, stale, returned or wrong rows, a violation of jepsen, a checksum or DIVERGED message that nobody planted. A
   violation without a wrong row (a server that went on, or stopped answering) comes last among them.
2. Crashes, sanitizer reports, hangs.
3. Checks that failed in one test.
4. Planted bugs that survived: a check that no longer checks.
5. Steps that tested nothing: a missing program, a job that died, a skip. They hide what they would have found, so they come last
   only because they are quick.

## 5. Report

One entry per group:

- a name, the jobs in it (with seeds), and the failing line;
- which test and which promise of tsdb it is about (AGENTS.md, "Invariants that are easy to break");
- what you know from the logs, and separately what you suspect;
- what never ran because of it;
- the next step, ready to paste: `/debug-jepsen ...`, `/debug-crash ...` or `/debug-test-failure ...` with the log path, the revision and
  the seed; or, for a step that tested nothing, what is missing and the command that runs only that step (`tools/weekly-gate.sh --detach
  --rev REVISION --only '^STEP$'`), or only that cluster cell (`tools/cluster-gate.sh --rev REVISION --seed BASE --only '^CELL$'`;
  `--manifest` shows every cell with its arguments).

End with the count: `N failures in M groups, none left out.` Check it against the number of step 1. You may not write that a group is
harmless, flaky or a problem of the machine: PROOF.md says what it takes to say that, and it takes a debugging run.
