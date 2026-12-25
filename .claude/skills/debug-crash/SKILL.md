---
name: debug-crash
description: Find and prove the cause of a crash (SIGSEGV, SIGABRT, SIGBUS, failed assertion), an AddressSanitizer, UBSan or ThreadSanitizer report, a hang (watchdog, exit 124) or a killed run (exit 137 or 143) of a tsdb test or server. Reads the report and the core, gets stacks of a hung process, makes the race or the hang happen every time, and ends with a verdict and its proof. Use when a test log holds such a report; for a check that failed use debug-test-failure.
argument-hint: "LOG or test name, the revision"
context: fork
agent: general-purpose
model: opus
effort: high
---

# Debug a crash, a sanitizer report, a hang or a killed run

Your arguments: `$ARGUMENTS`

Work from the top of the repository. First read `.claude/skills/debug-test-run/PROOF.md` (the verdicts, where to work, what to hand over).
Then find the report: `tools/gate-report.py --explain LOG`, and read all of it in the log. Build the same way as the run did (section 2 of
`.claude/skills/debug-test-failure/SKILL.md` has the commands) and check that it is the same code (PROOF.md, BuildId).

**A crash or a sanitizer report is never noise.** It stays a bug until you can show the faulty line, or show from the tool's own
documentation that the report is wrong. A suppression needs the user's yes.

## 1. Is it the first thing that went wrong?

Only the first report counts. What follows comes from memory that is already broken, or from a process that is ending. Two echoes to know:

- ThreadSanitizer "thread leak" with exit status 66 after a line `FAIL`: the test stopped at the failed check and left its threads.
  Debug the check (debug-test-failure).
- A client's "connection lost" after a server's crash: debug the server. Its log says how it ended.

A planted bug that crashes on purpose (`tools/mutants.sh`, "caught") is no report either.

## 2. AddressSanitizer, UBSan

- Read three stacks: the access, the free, the allocation. Name the owner of the memory and the rule that it broke.
- `heap-use-after-free` across two threads is a race about the end of an object: look for the reference count or lock that should have kept
  it, not at the line that crashed.
- "runtime error:" comes with a stack (`print_stacktrace=1`). Find where the value came from.
- `make asan` starts with `make clean`: only in your own tree.

## 3. ThreadSanitizer

- Read **both** stacks, and write down for each: the thread, the variable, the locks held (`mutexes:`). The SUMMARY line names only the
  access that was noticed last, which may be the correct side. The side without the lock is the suspect.
- Which lock should protect this variable? The header comment of the file and of the struct says so, and AGENTS.md ("Lock order") has the
  order.
- A variable that is atomic on one side only is a race.
- One known false friend, a real report with an odd cause: an `_Atomic` of less than 8 bytes that shares its word with a plain member. GCC
  13 and 14 read both at once. The rule and its check: `make check-atomic-words`.
- A lock order report: find both orders in the code. The one that is not in AGENTS.md is wrong.
- Make it happen every time: a sleep between the two steps that the race needs, and a test that brings the other thread there (PROOF.md).
- Then run the wide gap under AddressSanitizer and in a plain build too. That shows what the race does in production (a use after free, a
  crash, a wrong answer), and decides the verdict better than the race report.

## 4. A crash without a sanitizer

- `coredumpctl list --since today`, then `coredumpctl info PID` and
  `coredumpctl debug PID --debugger-arguments="-batch -ex 'thread apply all bt full'"`. The binary must be the same build.
- A core on another machine: `rx.sh -j JOB coredumpctl ...` (see debug-test-run).
- Run the same thing under ASan before you read much assembler.
- SIGBUS is a file that was cut short or a bad sector under a mapping: AGENTS.md, "A read of a part's mapping is guarded".

## 5. A hang

The watchdog ends a test at a fixed time and says "still running after N s" (exit 124).

- Get the stacks while it hangs. `gdb -p` is refused for processes that are not your child on many machines. Start the test yourself, wait
  until it hangs, then `kill -ABRT PID` (a pid you started) and read the core as in section 4. Without a core:
  `/proc/PID/task/*/{comm,wchan,syscall}`.
- For every waiting thread: what does it wait for, and who should wake it? Follow that to the end: a circle is a deadlock, an end at a
  sleeping thread is a lost wakeup, an end at I/O is a slow or dead disk.
- A test that waits for a state for ever: find out why the state did not come. That is debug-test-failure from here on.
- More time is no fix, unless you show that the test does honest work until the end, and how much.

## 6. A run that was killed

Exit 143 is SIGTERM, 137 is SIGKILL. `make: *** [...] Terminated` stands there in both cases, so look at make's own exit code (`rc=` of the
STEP line): 143 means that make was told to end, 2 that only its child was. Something that ends one child and not the group picked it out.

- Who did it? A time limit of the run (compare the `t=` of the STEP line with other runs), the kernel out of memory
  (`journalctl -k --since "..." | grep -i oom`), or a person.
- Killed at a time limit: it hung, or it was slow. Its last lines and their times tell which. If it was slow, measure where the time goes: a
  soak that ran its seeds one after the other on 40 CPUs was a real finding.
- Out of memory: which process, how big, and was it meant to be? tsdbd growing is a bug until shown otherwise.

## 7. Finish

Verdict, proof and patch as PROOF.md says. For a race or a hang the proof is the widened gap: it fails every time before the fix, never
after it, and the sanitizer is silent on the whole test binary.
