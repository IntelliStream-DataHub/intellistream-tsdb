#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""What a full test run (tools/weekly-gate.sh, tools/cluster-gate.sh) has come to: every job that did not pass, each with
its kind, its log and the lines that name the failure.

  tools/gate-report.py PREFIX [--wait SECONDS] [--results DIR] [--cluster-results DIR]
  tools/gate-report.py --running        the full runs that have a live job on this machine's list (exit 0: there is one)
  tools/gate-report.py --explain LOG    the kind and the lines of one log file (any output of a test)

Exit status: 0 every job passed (GREEN), 1 the run ended and something did not pass (RED), 10 it still runs, 2 no such run.

The gate scripts decide what passed, by exit codes; this program only sorts and shows. It never accepts a skip, never drops
a failure and has no word for "flaky": the skill full-test-run lets a small model run it and hand its output on, so there
must be nothing left to judge. A failure it cannot sort is listed as FAIL with the end of its log. Whatever `--summary` of
the gates calls failed and this program did not see is listed too: two readers of the same results, and the stricter one counts.

The log of a step is a whole `make -j` output, thousands of lines, with planted bugs that were rightly caught, and the real
failure is often hundreds of lines above the end (tests side by side). NOISE is what looks like a failure and is none; a line
that says FAIL in the form the tests use (PLAIN) is dropped only when it says itself that it was wanted (WANTED).
The kind is a hint which way to look first, not a verdict. PREFIX.failures.tsv, beside the results, is the same list for
the next reader (the skill debug-test-run). tests/test_gate_rules.sh holds the made-up results every rule here was broken with."""
import argparse
import collections
import glob
import os
import re
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))
SE = os.path.join(ROOT, ".claude/skills/subagent-economy/scripts")

SANITIZER = re.compile(r"(Address|Thread|Leak|Memory|UndefinedBehavior)Sanitizer: |: runtime error: |ThreadSanitizer:")
SIGNS = [  # kind, what its lines look like; the first kind with a line wins
    ("VIOLATION", re.compile(r"\bVIOLATION\b|FAILED: [1-9]\d* violations|LINEARIZABILITY|\bDIFFERS\b.*\backed\b")),
    ("SANITIZER", SANITIZER),
    ("HANG", re.compile(r"watchdog: still running|it is hung|\btimed out after \d+ s: the (whole )?(test|run)\b|ERROR: libFuzzer: timeout")),
    ("CRASH", re.compile(r"Segmentation fault|\bSIG(SEGV|ABRT|BUS|ILL|FPE)\b|core dumped|Aborted\b|killed by signal|"
                         r"Assertion .* failed|stack smashing|double free|malloc\(\): |ERROR: libFuzzer")),
    ("KILLED", re.compile(r"\*\*\* .*\b(Terminated|Killed)\b|: line \d+: +\d+ (Terminated|Killed)\b|ended by signal \d+")),
    ("INCONCLUSIVE", re.compile(r"\bINCONCLUSIVE\b.*(three times|3 times|in a row)|\bINCONCLUSIVE: ")),
    ("SURVIVOR", re.compile(r": mutant \S+: SURVIVED|\d+ of \d+ mutants SURVIVED|\bnot caught\b|the list is stale\)|"
                            r"stale EQUIVALENT")),
    ("BUILD", re.compile(r":\d+(:\d+)?: (fatal )?error: |undefined reference to|ld returned \d|collect2: error")),
    # the words of a check that failed, never the "failed" of a sentence: the logs of honest runs are full of those
    ("FAIL", re.compile(r"\bFAIL(ED|URE)?\b|:\d+: (CHECK|check) failed\b|^(\S+: )?(CHECK|check) failed: |"
                        r"^(\S+: )?[1-9]\d* (checks )?(failures?|failed)\s*$|\bpanicked at\b|\bcoverage floor failed\b|"
                        r"^(\w+\.)*\w*(Error|Exception)(: |$)|Traceback \(most recent call last\)|\[ERROR\].*(FAIL|Tests run)")),
    ("TOOL", re.compile(r"(^|: )(cargo|mvn|java|javac|podman|python3|maturin|node|npm|clang|cmake):? (is )?not found|"
                        r"command not found|sh: .*: not found$|No module named")),
]
ORDER = [k for k, _ in SIGNS] + ["DIED", "NEVER STARTED", "SKIPPED"]
# a failed check in the form the tests print it: "test_x [case]: FAIL: why", "FAIL t.c:12: why", "t.c:12: CHECK failed: why"
PLAIN = re.compile(r"(^|\]: |^[\w./-]+: )FAIL(ED|URE)?: |^FAIL \S+:\d+: |:\d+: (CHECK|check) failed: |^(\S+: )?(CHECK|check) failed: ")
WANTED = re.compile(r"mutant \S+: caught|: caught \(|(?<!not )\bcaught by\b|^\s*(ok|pass|PASS)\b|^(RERUN|ATTEMPT|KEPT) ")
# looks like a failure and is none: a planted bug that was caught, a check that a bad case fails, a compiler's command line
NOISE = re.compile(r"mutant \S+: caught|(?<!not )\bcaught by\b|: caught \(|^\s*(ok|pass|PASS)\b|^ok[: ]|\bplanted\b|is noticed at|"
                   r"\bas (it should|expected|it must)\b|must fail|expected to fail|expect_fail|-Wall|^\s*(cc|gcc|g\+\+|clang|rustc) |"
                   r"\bwarning: |^\s*\|| rc=0 |^RERUN |^ATTEMPT |^KEPT |(^|[ =])0 (failures?|failed|violations)\b|"
                   r"^\s*(for|if|set|while|test) |python3 -I tests/|^\s*tests/\S+\.sh |^make\[?\d*\]?: (Entering|Leaving)|"
                   r"SIGBUS guard is not installed|no SIGBUS guard|: skipped\b|^check_site: node not found|^jepsen reruns: |"
                   r"(^|[ /])tools/mutants\.sh\b")
# what the programs under test say of themselves: tests break disks, files and servers on purpose, and the words are the same
CHATTER = re.compile(r"^\s*(n\d+\| *)?tsdbd?: ")
# signs that the machine had a part in it. Shown beside a failure, never instead of one, and never a reason to drop it.
MACHINE = re.compile(r"No space left on device|Cannot allocate memory|Out of memory|oom-kill|Too many open files|ENOMEM|ENOSPC|"
                     r"RLIMIT_\w+|memlock|io_uring_(setup|queue_init)|Resource temporarily unavailable|"
                     r"nf_conntrack|packets? (was|were) dropped|Permission denied|limit 107", re.I)
COMMAND = re.compile(r"^\s*([A-Z_]+=\S+ )*(timeout \S+ )?(\./)?(build[\w.-]*|tests|tools)/\S+( |$)")
# an access or an owner in a sanitizer's report: the summary line names one side only, and it may be the innocent one
SIDE = re.compile(r"^\s*(Previous |Atomic |atomic )*(read|write|Read|Write|READ|WRITE) of size|^\s*(freed|previously allocated) by |"
                  r"^\s*Mutex M\d+ .*created|^\s*Location is |^0x\w+ is located ")
MAKE_ERR = re.compile(r"^make(\[\d+\])?: \*\*\* ")
NEXT = {"VIOLATION": "debug-jepsen", "INCONCLUSIVE": "debug-jepsen", "SANITIZER": "debug-crash", "CRASH": "debug-crash",
        "HANG": "debug-crash", "KILLED": "debug-crash", "SKIPPED": "tested nothing: say what is missing on the machine, then run the step again",
        "DIED": "no result: find out what ended it (debug-crash if it ended by itself), then run the step again",
        "NEVER STARTED": "tested nothing: see why the start stopped, then run the step again"}
SHOW = 7  # lines shown per failure; how many more there are is said
CRASHES = {4, 5, 6, 7, 8, 11}  # SIGILL, SIGTRAP, SIGABRT, SIGBUS, SIGFPE, SIGSEGV: the program did it, nobody ended it
BIG = 16 << 20  # a fuzz step logs 400 MB: of such a log only the lines that a rule here could want are kept in memory
GAP = "(a line of no interest, left out: the log is very long)"
BONES = re.compile(r"^(STEP|SKIPPED|MUTANTS|CELL|KEPT|LANE|ATTEMPT|== |valid$|FAILED: |make)")


def read(path):
    """the lines of a file (split at line feeds only, so that the numbers are those of grep and sed)"""
    try:
        with open(path, errors="replace") as f:
            if os.fstat(f.fileno()).st_size <= BIG:
                lines = f.read().split("\n")
                return lines[:-1] if lines[-1] == "" else lines
            lines, near = [], collections.deque(maxlen=4)
            for t in f:
                t = t.rstrip("\n")
                if MAKE_ERR.match(t):  # what stands right above an error or the end may be all there is to go by
                    for n, x in near:
                        lines[n] = x
                near.append((len(lines), t))
                wanted = not CHATTER.match(t) and (BONES.match(t) or SIDE.match(t) or MACHINE.search(t) or any(r.search(t) for _, r in SIGNS))
                lines.append(t if wanted else GAP)
            for n, x in near:
                lines[n] = x
            return lines
    except OSError:
        return []


def bones(path):
    """[(line number, text)] of the STEP and SKIPPED lines: all that counts in the log of a step whose exit code is 0"""
    try:
        with open(path, "rb") as f:
            return [(n, t.decode(errors="replace").rstrip("\n")) for n, t in enumerate(f, 1) if t.startswith((b"STEP ", b"SKIPPED"))]
    except OSError:
        return []


def first(path, default=""):
    lines = read(path)
    return lines[0].strip() if lines else default


def alive(pid, noted):
    """is the process that wrote its pid down in the file `noted` still there? A pid is used again after a restart of the
    machine, so a process that began after the file was written is another one."""
    try:
        with open(f"/proc/{int(pid)}/stat") as f:
            stat = f.read().rsplit(")", 1)[1].split()
        if stat[0] in "ZX":  # ended, and its parent never asked how
            return False
        ticks = int(stat[19])
        with open("/proc/stat") as f:
            boot = int(next(t for t in f if t.startswith("btime ")).split()[1])
        return boot + ticks / os.sysconf("SC_CLK_TCK") <= os.path.getmtime(noted) + 2
    except (OSError, ValueError, IndexError, StopIteration):
        return False


def noise(text):
    if CHATTER.match(text):
        return True
    return bool((WANTED if PLAIN.search(text) else NOISE).search(text))


class Reading:
    """what a log says of a failure: kind, lines [(number, text)] to show, how many more there are, main: the line that names it"""
    def __init__(self, kind, lines, more="", main=0):
        self.kind, self.lines, self.more, self.main = kind, lines, more, main


def make_errors(lines):
    """indexes of the lines in which a make says that a recipe failed, without those of the makes above it that only pass it on"""
    out, before = [], -1
    for i, t in enumerate(lines):
        m = MAKE_ERR.match(t)
        if not m or "Waiting for unfinished" in t:
            continue
        depth = int(m.group(1)[1:-1]) if m.group(1) else 0
        if depth >= before:
            out.append(i)
        before = depth
    return out


def sides(lines, at):
    """both accesses of a race, or the access and the owner of a bad pointer, each with its first two frames"""
    out = []
    for i in range(at, min(at + 120, len(lines))):
        if i > at and re.match(r"SUMMARY: ", lines[i]):
            break
        if SIDE.match(lines[i]) and len(out) < 12:
            out.append((i + 1, lines[i]))
            out += [(k + 1, lines[k]) for k in range(i + 1, min(i + 3, len(lines))) if re.match(r"\s*#[01] ", lines[k])]
    return out


def explain(lines, section=False):
    """the Reading of a log. section: the lines of one target that plants bugs, which are full of failures that are wanted: only
    what its helper calls a survivor counts, if there is one. A whole log is never read that way: beside a survivor another
    test may have failed."""
    hits = {}
    for n, text in enumerate(lines, 1):
        if text is GAP:
            continue
        if len(text) > 5000:
            text = text[:4000] + " " + text[-1000:]
        kind = next((k for k, sign in SIGNS if sign.search(text)), None)
        if kind and not noise(text):
            hits.setdefault(kind, []).append((n, text))
    if section and "SURVIVOR" in hits:
        hits = {"SURVIVOR": hits["SURVIVOR"]}
    kinds = [k for k, _ in SIGNS if k in hits]
    # A test that stops at a failed check leaves its threads behind, and ThreadSanitizer then reports them as leaked: the check
    # is the failure, the leak its echo.
    if "SANITIZER" in hits and "FAIL" in hits and all("thread leak" in t for _, t in hits["SANITIZER"]):
        kinds.sort(key=lambda k: k == "SANITIZER")
    kind = kinds[0] if kinds else ""
    errors = [(i + 1, lines[i]) for i in make_errors(lines)]
    last = next((i for i in range(len(lines) - 1, 0, -1) if not re.match(r"STEP |LANE ", lines[i])), 0) + 1  # above the gate's own line
    main = hits[kind][0][0] if kind else errors[0][0] if errors else last
    count = re.compile(r"^(\S+: )?[1-9]\d* (checks )?(failures?|failed)\s*$")
    named = [t for k in kinds for _, t in hits[k] if not count.match(t) and not MAKE_ERR.match(t)]

    # Every kind found is shown with its first line, whatever else there is; then the rest of the first kind, the failed checks,
    # the others, up to SHOW lines. The first ones are the cause more often than the last ones, and the end is worth a look too.
    must = [hits[k][0] for k in kinds] + errors[:3]
    for n, text in [h for k in kinds for h in hits[k]]:  # jepsen says what was wrong in indented lines above its count
        if re.match(r"FAILED: [1-9]\d* violations", text):
            back = n - 1
            while back > 0 and lines[back - 1] != "valid" and not re.match(r"== |FAILED: ", lines[back - 1]):
                back -= 1
            why = [(k + 1, lines[k]) for k in range(back, n - 1) if lines[k].startswith("  ")][:3]
            must += why
            main = why[0][0] if why and kind == "VIOLATION" and main == n else main
            break
    for n, text in hits.get("FAIL", [])[:3] + hits.get("CRASH", [])[:1]:  # a Rust panic and a Python traceback say why further down
        if re.search(r"panicked at .*:$", text) and n < len(lines):
            must.append((n + 1, lines[n]))
    must = sorted(set(must))
    rest = [h for k in kinds for h in hits[k] if h not in must]
    room = max(0, SHOW - len(must))
    if len(rest) > room:
        chosen = rest[: max(0, room - 1)] + rest[-1:] if room else []
    else:
        chosen = rest
    found = sorted(set(must + chosen))
    if not named:  # nothing but a count, an error of make or nothing at all: what stands above it is all there is to go by
        end = main - 1 if kind or errors else last
        found = sorted(set([(i + 1, lines[i]) for i in range(max(0, end - 4), end)] + found))
    if "SANITIZER" in hits:
        found = sorted(set(found + sides(lines, hits["SANITIZER"][0][0] - 1)))
    left = {}
    for k in kinds:
        n = sum(h not in found for h in hits[k])
        if n:
            left[k] = n
    if len(errors) > 3:
        left["errors of make"] = len(errors) - 3
    return Reading(kind or "FAIL", found, ", ".join(f"{n} {k}" for k, n in left.items()), main)


def tail(lines, n=4):
    return list(enumerate(lines, 1))[-n:]


def machine_signs(lines, found):
    """signs of the machine close to the lines that name the failure (elsewhere they are tests that fill a disk on purpose)"""
    near = {k for n, _ in found for k in range(n - 40, n + 3)}
    shown = {n for n, _ in found}
    seen, out = set(), []
    for n, text in enumerate(lines, 1):
        if n not in near or n in shown:
            continue
        m = MACHINE.search(text[:4000])
        if m and not noise(text[:4000]) and m.group(0).lower() not in seen:
            seen.add(m.group(0).lower())
            out.append((n, text))
    return out[:3]


class Entry:
    """one job, target or cell that did not pass. unit: the step or lane it belongs to; main: the line that names the failure"""
    def __init__(self, kind, unit, job, log, rc="", lines=(), more="", seed="", hints=(), main=0, live=False):
        self.kind, self.unit, self.job, self.log, self.rc, self.seed = kind, unit, job, log, rc, seed
        self.lines, self.more, self.hints, self.main, self.live = list(lines), more, list(hints), main, live

    def next(self):
        return NEXT.get(self.kind, "debug-test-failure")

    def named(self):
        return next(((n, t) for n, t in self.lines if n == self.main), self.lines[0] if self.lines else None)


def names_failure(lines):
    """does this log say by itself that something failed (an error of make alone does not count)?"""
    return any(sign.search(t[:4000]) and not noise(t[:4000]) and not MAKE_ERR.match(t) for t in lines if t is not GAP for _, sign in SIGNS)


def entry_of(lines, unit, job, log, rc="", seed="", shift=0, section=False):
    r = explain(lines, section)
    return Entry(r.kind, unit, job, log, rc, [(n + shift, t) for n, t in r.lines], r.more, seed,
                 [(n + shift, t) for n, t in machine_signs(lines, r.lines)], r.main + shift)


def ended_early(lines, unit, job, log, rc=""):
    return Entry("DIED", unit, job, log, rc, tail(lines), "", "", machine_signs(lines, tail(lines)), len(lines))


def states(paths, starter):
    """{path: 'done', 'running' or 'died'} of job directories. starter: the script that starts the jobs is alive."""
    def one(d):
        if os.path.exists(d + "/rc"):
            return "done"
        if os.path.exists(d + "/pid"):
            return "running" if alive(first(d + "/pid"), d + "/pid") else "died"
        return "running" if starter else "died"
    out = {d: one(d) for d in paths}
    if "died" in out.values():
        time.sleep(0.5)  # the exit code is written right after the process ended
        out.update({d: one(d) for d, s in out.items() if s == "died"})
    return out


def step_entries(name, d, state="done"):
    """what did not pass in the step `name`; of a running one, what is known already"""
    log, rc = d + "/out", first(d + "/rc")
    if rc == "0":
        found = bones(log)
        if any(re.match(r"STEP .* rc=0( |$)", t) for _, t in found):
            skips = [(n, t) for n, t in found if t.startswith("SKIPPED")]
            more = f"{len(skips) - 3} SKIPPED" if len(skips) > 3 else ""
            return [Entry("SKIPPED", name, name, log, rc, skips[:3], more, "", (), skips[0][0])] if skips else []
    lines, out = read(log), []
    # a batch of mutant targets: every failed one is a failure of its own, with the lines after its name
    for i, target in [(i, t.split()[1]) for i, t in enumerate(lines) if re.match(r"MUTANTS \S+ FAILED", t)]:
        end = next((j for j in range(i + 1, len(lines)) if re.match(r"(MUTANTS|STEP) ", lines[j])), len(lines))
        out.append(entry_of(lines[i + 1:end], name, f"{name}: {target}", log, rc, "", i + 1, True))
    if state == "running":
        for e in out:
            e.live = True
        return out
    seed = re.search(r"seed_base=(\d+)", " ".join(lines[:5]))
    whole = state == "done" and any(re.match(r"STEP .* rc=", t) for t in lines)
    if not out and (whole or names_failure(lines)):
        out.append(entry_of(lines, name, name, log, rc, f"{seed.group(1)} (the gate's base)" if seed else ""))
    if not whole:  # beside what its log already says: a job that died may have found something first
        why = "it ended without an exit code" if state == "died" else "no STEP line: the step did not reach its end"
        out.append(ended_early(lines, name, f"{name} ({why})", log, rc))
    return out


def lane_entries(lane, d, state="done"):
    """what did not pass in the lane `lane` of the cluster gate, how many cells passed, and how many of those only when repeated"""
    log, unit = d + "/out", f"lane-{lane}"
    lines, rc, out, passed, again = read(log), first(d + "/rc"), [], 0, 0
    tried = {t.split()[1] for t in lines if re.match(r"ATTEMPT \S+ .*rc=3", t)}
    for n, t in enumerate(lines, 1):
        if not re.match(r"CELL \S", t):
            continue
        head, _, why = t.partition(" ::")
        name = head.split()[1]
        if re.search(r" SKIP( |$)", head):
            out.append(Entry("SKIPPED", unit, f"{unit}: {name}", log, "", [(n, t)], main=n))
            continue
        if re.search(r" rc=0( |$)", head):
            passed += 1
            again += name in tried
            continue
        crc = re.search(r" rc=(\S+)", head)
        seed = re.search(r" seed=(\d+)", head)
        crc = crc.group(1) if crc else "?"
        kind = explain([why]).kind
        if crc.isdigit() and 128 < int(crc) < 160:  # a shell's word for "ended by a signal", the program's own or one from outside
            why += f" ended by signal {int(crc) - 128}"
            kind = "CRASH" if int(crc) - 128 in CRASHES else "KILLED"
        elif seed:  # a run of jepsen_cluster; without a seed it is a check of the machine or a make, whose exit codes mean other things
            kind = {"1": "VIOLATION", "3": "INCONCLUSIVE", "124": "HANG"}.get(crc, kind)
        above = [(m, lines[m - 1]) for m in range(max(1, n - 3), n)] if not seed and not why.strip() else []  # it says nothing itself
        kept = [(m, k) for m, k in enumerate(lines[n:], n + 1) if k.startswith("KEPT ")][:1]
        out.append(Entry(kind, unit, f"{unit}: {name}", log, crc, above + [(n, t)] + kept, "", seed.group(1) if seed else "", main=n))
    if state == "running":
        for e in out:
            e.live = True
        return out, passed, again
    if state == "died" or not any(re.match(r"LANE .* done", t) for t in lines):
        why = "it ended without an exit code" if state == "died" else "no LANE line: the lane did not reach its end"
        out.append(ended_early(lines, unit, f"{unit} ({why})", log, rc))
    elif not out and (rc != "0" or not passed):
        out.append(entry_of(lines, unit, unit if rc != "0" else f"{unit} (no cell ran: it tested nothing)", log, rc))
    return out, passed, again


def runs_dir():
    p = subprocess.run(["bash", "-c", '. "$0/se-env.sh" > /dev/null 2>&1; printf %s "${RUNS:-}"', SE],
                       stdout=subprocess.PIPE, text=True, check=False)
    return p.stdout


def places(args):
    """[(results of the steps, results of the lanes)]: the fleet's jobs, this machine's, and those of runs with a WG_WORK or
    CG_WORK of their own, which weekly-gate.sh notes in a file so that they are found without it"""
    uid = os.getuid()
    named = args.results or os.environ.get("WG_RESULTS")
    if named:
        return [(named, args.cluster_results or os.environ.get("CG_RESULTS") or named)]
    local = os.path.join(os.environ.get("WG_WORK") or f"/var/tmp/tsdb-weekly-gate-{uid}", "local")
    clocal = os.path.join(os.environ.get("CG_WORK") or f"/var/tmp/tsdb-cg-{uid}", "local")
    runs = runs_dir()
    out = [(runs, runs), (local, clocal)]
    out += [tuple(t.split("\t")) for t in read(os.environ.get("WG_PLACES") or f"/var/tmp/tsdb-weekly-gate-{uid}.places") if t.count("\t") == 1]
    return [x for x in dict.fromkeys(out) if x[0]]


def has_run(d, c, prefix):
    pats = (f"{d}/{prefix}.info", f"{d}/{prefix}.steps", f"{d}/{prefix}-s-*", f"{c}/{prefix}-cluster.expected", f"{c}/{prefix}-cluster-*")
    return any(glob.glob(glob.escape(p[: p.rindex("/")]) + p[p.rindex("/"):]) for p in pats)


def info_of(d, prefix):
    return dict(t.split("=", 1) for t in read(f"{d}/{prefix}.info") if "=" in t)


def jobs_of(d, c, prefix):
    """[(name, directory, is a lane)]: those the start wrote down, and any other that left a directory"""
    out = []
    for lane, p, listed, where in ((False, f"{prefix}-s-", f"{d}/{prefix}.steps", d),
                                   (True, f"{prefix}-cluster-", f"{c}/{prefix}-cluster.expected", c)):
        names = [x for t in read(listed) for x in t.split()]
        found = sorted(glob.glob(os.path.join(glob.escape(where), glob.escape(p) + "*")))
        names += [os.path.basename(x)[len(p):] for x in found if os.path.isdir(x) and os.path.basename(x)[len(p):] not in names]
        out += [(n, f"{where}/{p}{n}", lane) for n in dict.fromkeys(names)]
    return out


def look(d, c, prefix, seen):
    """(info, counts, entries, does it go on) of the run now. seen: what was read of the jobs that had ended at an earlier look"""
    info = info_of(d, prefix)
    starter = alive(info.get("pid", ""), f"{d}/{prefix}.info")
    jobs = jobs_of(d, c, prefix)
    began = int(info["start"]) if info.get("start", "").isdigit() else 0

    def is_old(path):  # a result from before this run began belongs to an earlier one of the same name
        return began and os.path.exists(path + "/rc") and os.path.getmtime(path + "/rc") < began - 2
    here = {path for _, path, _ in jobs if os.path.isdir(path) and not is_old(path)}
    state = states([path for _, path, _ in jobs if path in here], starter)
    count = collections.Counter(jobs=len(jobs))
    entries = []
    for name, path, lane in jobs:
        job = f"lane-{name}" if lane else name
        if path not in here:
            if starter:
                count["waiting"] += 1
            else:
                entries.append(Entry("NEVER STARTED", job, job + (" (its result is from an earlier run)" if os.path.isdir(path) else ""), path))
            continue
        st = state[path]
        key = (path, os.path.getmtime(path + "/rc")) if st == "done" else None
        if key not in seen:
            bad, passed, again = lane_entries(name, path, st) if lane else (step_entries(name, path, st), 0, 0)
            if key:
                seen[key] = (bad, passed, again)
        else:
            bad, passed, again = seen[key]
        entries += bad
        count["cells"] += passed
        count["again"] += again
        count[st] += 1
        count["passed"] += st == "done" and not bad
    if info.get("cluster") == "1" and not any(lane for _, _, lane in jobs):
        if starter:
            count["waiting"] += 1
        else:
            entries.append(Entry("NEVER STARTED", "cluster", "the whole cluster gate (tools/cluster-gate.sh)", f"{c}/{prefix}-cluster.expected"))
    # (a starter that only waits to print its summary holds nothing up)
    return info, count, entries, bool(count["running"] or count["waiting"] or (starter and not jobs))


def summary_says(d, c, prefix):
    """the gates' own judgement: the exit status and the output. No skip is accepted here, whatever the environment says."""
    env = {k: v for k, v in os.environ.items() if k not in ("WG_ALLOW_SKIP", "CG_ALLOW_SKIP")}
    env.update(WG_RESULTS=d, CG_RESULTS=c)
    p = subprocess.run([ROOT + "/tools/weekly-gate.sh", "--summary", prefix], env=env, stdout=subprocess.PIPE,
                       stderr=subprocess.STDOUT, text=True, errors="replace", check=False)
    return p.returncode, p.stdout.splitlines()


def overlooked(said, rc, prefix, d, entries):
    """the steps and lanes that the gates call failed and that are not among the entries, as entries"""
    have = {e.unit for e in entries}
    out = []
    for n, t in enumerate(said, 1):
        m = re.match(r"(?:FAIL ([\w.-]+) \(job rc|(?:RUNNING/DIED|NEVER STARTED) ([\w.-]+)(?: |$)|SKIPPED ([\w.-]+): )", t)
        lane = re.match(rf"(?:FAIL|SKIPPED) \({re.escape(prefix)}-cluster-([\w.-]+)\)|NOT FINISHED: {re.escape(prefix)}-cluster-([\w.-]+)|"
                        r"NEVER STARTED: lane (\S+)", t)
        unit = "lane-" + next(g for g in lane.groups() if g) if lane else next(g for g in m.groups() if g) if m else None
        if unit and unit not in have:
            have.add(unit)
            out.append(Entry("FAIL", unit, f"{unit} (only the gate's own summary says so)", f"{d}/{prefix}-*", "", [(n, t)], main=n))
    if rc and not entries and not out:  # a red run with nothing listed is a hole in this program
        out.append(Entry("FAIL", "summary", "the gate's own summary is red and no job below says why (read it)", f"{d}/{prefix}-s-*",
                         str(rc), [(n, t) for n, t in list(enumerate(said, 1))[-6:]]))
    return out


def cut(text, head=260, end=200):
    text = text.strip()
    return text if len(text) <= head + end + 7 else f"{text[:head]} [...] {text[-end:]}"


def show(entries):
    entries.sort(key=lambda e: (ORDER.index(e.kind), e.job))
    for i, e in enumerate(entries, 1):
        extra = "".join([f", rc {e.rc}" if e.rc else "", f", seed {e.seed}" if e.seed else ""])
        print(f"\n[{i}] {e.kind}: {e.job}{extra}\n    next: {e.next()}\n    log: {e.log}")
        for n, t in e.lines:
            print(f"    {n}: {cut(t)}")
        if e.more:
            print(f"    ... and more like these in the log: {e.more}")
        for n, t in e.hints:
            print(f"    also in the log (says nothing about the cause yet) {n}: {cut(t, 160, 0)}")


def table(path, entries):
    try:
        with open(path, "w") as f:
            f.write("kind\tjob\trc\tseed\tnext\tlog\tthe line that names it\n")
            for e in entries:
                line = "{}: {}".format(e.named()[0], cut(e.named()[1])) if e.lines else ""
                f.write("\t".join(x.replace("\t", " ") for x in (e.kind, e.job, e.rc, e.seed, e.next(), e.log, line)) + "\n")
        return True
    except OSError:
        return False


def running_gates(args):
    found = 0
    for d, c in places(args):
        for f in sorted(glob.glob(glob.escape(d) + "/*.info")):
            prefix = os.path.basename(f)[:-5]
            # an ended run costs no look at its logs: there may be dozens, of hundreds of MB
            if not alive(info_of(d, prefix).get("pid", ""), f) and not any(
                    not os.path.exists(p + "/rc") and alive(first(p + "/pid"), p + "/pid") for _, p, _ in jobs_of(d, c, prefix)):
                continue
            _, count, entries, goes_on = look(d, c, prefix, {})
            if goes_on:
                found += 1
                print(f"{prefix}: {count['done']} of {count['jobs']} jobs ended, {count['running']} running, {count['waiting']} waiting, "
                      f"{len(entries)} did not pass so far")
    if not found:
        print("no full run is running")
    return 0 if found else 1


def explain_one(path):
    lines = read(path)
    if not lines:
        print(f"gate-report: {path} is missing or empty", file=sys.stderr)
        return 2
    start = next(((n, t) for n, t in enumerate(lines, 1) if re.match(r"== \S+-gate (step|lane) ", t)), None)
    if start:
        print(f"the run: {start[0]}: {cut(start[1])}")
    if not names_failure(lines) and not make_errors(lines):
        print("nothing in this log looks like a failure to this program; its end:")
        for n, t in tail(lines):
            print(f"    {n}: {cut(t)}")
        return 0
    e = entry_of(lines, "", os.path.basename(path), path)
    show([e])
    above = next(((n, lines[n - 1]) for n in range(e.main - 1, 0, -1) if COMMAND.match(lines[n - 1])), None)
    if above:
        print(f"    the last command above {e.main} (tests of a make -j run side by side: check that it is this one)\n    {above[0]}: {cut(above[1], 700)}")
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0], epilog=__doc__.split("\n\n", 1)[1],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("prefix", nargs="?")
    ap.add_argument("--wait", type=int, default=0, metavar="SECONDS", help="wait this long for the run to end")
    ap.add_argument("--results", metavar="DIR")
    ap.add_argument("--cluster-results", metavar="DIR")
    ap.add_argument("--running", action="store_true")
    ap.add_argument("--explain", metavar="LOG")
    args = ap.parse_args()
    if args.explain:
        return explain_one(args.explain)
    if args.running:
        return running_gates(args)
    if not args.prefix or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", args.prefix):
        ap.error("the PREFIX of a run is needed (letters, digits, . _ -)")
    where = next(((d, c) for d, c in places(args) if has_run(d, c, args.prefix)), None)
    if not where:
        print(f"gate-report: no run {args.prefix} in {' or '.join(d for d, _ in places(args))}", file=sys.stderr)
        return 2
    d, c = where
    until, seen = time.monotonic() + args.wait, {}
    while True:
        info, count, entries, goes_on = look(d, c, args.prefix, seen)
        if not goes_on or time.monotonic() >= until:
            break
        time.sleep(min(5, max(1, until - time.monotonic())))  # (what has ended is not read again)
    head = f"FULL RUN {args.prefix}" + "".join(f", {k} {info[k][:12]}" for k in ("rev", "seed") if k in info)
    numbers = f"{count['done']} of {count['jobs']} jobs ended, {count['passed']} of them passed whole"
    if count["cells"]:
        again = f", {count['again']} of them only when an INCONCLUSIVE run was repeated" if count["again"] else ""
        numbers += f" (and {count['cells']} cluster cells passed{again})"
    if goes_on:
        print(f"{head}: STILL RUNNING. {numbers}; {count['running']} running, {count['waiting']} waiting; {len(entries)} did not pass so far")
        for e in entries:
            print(f"  so far: {e.kind}: {e.job}" + (" (the job itself goes on)" if e.live else ""))
        return 10
    rc, said = summary_says(d, c, args.prefix)
    entries += overlooked(said, rc, args.prefix, d, entries)
    print(f"{head}: ENDED, {'RED' if entries else 'GREEN'}. {numbers}; {len(entries)} did not pass")
    if not info and not any(lane for _, _, lane in jobs_of(d, c, args.prefix)):
        print("note: no cluster gate is among the results, and the start left no note that says whether one belonged to this run")
    show(entries)
    if entries:
        tsv = f"{d}/{args.prefix}.failures.tsv"
        print(f"\n{len(entries)} listed. Each one counts until its cause is proved."
              + (f" The same list as a table: {tsv}" if table(tsv, entries) else ""))
    return 1 if entries else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except BrokenPipeError:
        sys.exit(2)
