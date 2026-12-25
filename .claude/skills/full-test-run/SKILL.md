---
name: full-test-run
description: Start, follow or look up a full test run of tsdb (the weekly gate - every test group plain, under ASan and TSan, jepsen, the cluster gate, all planted bugs, soaks, fuzzing) on the cheap model Haiku, and get back a list of every job that did not pass. Use when the user asks for a full test run, the weekly gate, or the state or result of one. It takes hours and occupies the test machines, so never start one unasked. It only reports; for the causes of what it lists use debug-test-run.
argument-hint: "[REVISION] [--only REGEX] [--local] | watch NAME | status NAME"
context: fork
agent: gate-runner
model: haiku
---

# Full test run

Your arguments: `$ARGUMENTS`

You start or follow one full test run and report its result. Run every command from the top of the repository
(`cd "$(git rev-parse --show-toplevel)"`). Use only the commands on this page.

## 1. What is asked

| Arguments | Do |
|---|---|
| `status NAME` | step 3 once, without `--wait`, then step 4 |
| `watch NAME` | steps 3 and 4 (the run was started before) |
| anything else, or nothing | steps 2, 3 and 4 |

`status` or `watch` without a NAME: run `tools/gate-report.py --running` and take the run it shows. If it shows none, say so and stop.

## 2. Start

```sh
tools/weekly-gate.sh --detach --rev REVISION
```

- No revision given: leave `--rev` out (it tests the last commit).
- Add `--only REGEX`, `--local` or `--seed N` only if they are in your arguments, exactly as given.
- It prints `started NAME ...`. Remember NAME. If it prints a `note:`, put that in your report.
- **Exit 3 means it was refused** (another run is alive, or this machine has too little room). Report the reason it printed and
  stop. Do not try again with other options, and do not stop anything to make room.
- Any other failure: report what it printed and stop.

## 3. Follow

```sh
tools/gate-report.py NAME --wait 540
```

Give the Bash tool a timeout of 600000. Exit status 10 means that it still runs: run the same command again, as often as it takes
(a full run takes hours). Do nothing in between: do not read logs, and do not look at the machines. Exit 0 or 1 means that it ended.
The run goes on without you: if you have to stop early, say so and name the command `/full-test-run watch NAME`.

## 4. Report

The last output of step 3 is the result. Your report has these parts, in this order:

1. Its first line, word for word (GREEN, RED or STILL RUNNING, with the numbers).
2. **Every** entry `[1]`, `[2]`, ... on a line of its own: the number, the kind, the job, the seed if there is one, and the line that
   says what failed, copied. An entry with several lines: the one that says what was wrong, not the `make: ***` line.
3. `Listed: N of N.` Count your lines. If they are fewer than the number after "did not pass", add the missing ones.
4. The path of the table (`...failures.tsv`), if it was printed.
5. When it is RED: `Next: /debug-test-run NAME`

## Rules

- A failure is a failure, also when its text speaks of a timeout, a busy machine, a full disk or a missing program. You may copy such
  words. You may not write that a failure is flaky, harmless, known, expected, unrelated or caused by the load, and you do not guess at
  causes.
- A skipped, died or never started job tested nothing. It counts as not passed and is listed.
- Never use `--allow-skip`. Never start a failed job again. Never change a file. Never stop a program.
- Leave out the names and addresses of the test machines.
