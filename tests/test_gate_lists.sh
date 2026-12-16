#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# The weekly gate lists everything it should (docs: tools/weekly-gate.sh, tools/cluster-gate.sh). A Makefile *-mutants target,
# a tests/*_mutants.sh or tests/jepsen/mutant-*.sh script, a nemesis or workload of tests/jepsen/jepsen_cluster.c (its
# dispatch table) or of tests/jepsen/jepsen.c that is in neither the gate nor its commented exclusion list FAILS this test:
# a new mutant suite or nemesis is not forgotten for months, the way most of them were before.
# The test shows its teeth: it plants an unlisted target, script, nemesis and workload in a copy of the tree and requires
# the check to fail naming each, and an exclusion without a reason. It also checks that tests/test_tls.sh fails, not skips,
# without openssl when TSDB_REQUIRE_TLS=1.
#
#   tests/test_gate_lists.sh [scratch dir]
set -u
# the gate scripts are bash 4.3+ (associative arrays, wait -n) and GNU tools: a developer Mac runs neither them nor this test
[ "$(uname -s)" = Darwin ] && { echo "test_gate_lists: skipped on macOS (the gates run on Linux)"; exit 0; }
cd "$(dirname "$0")/.." || exit 2
ROOT=$PWD
T=$(mktemp -d "${1:-${TMPDIR:-/tmp}}/tsdb-gate-lists.XXXXXX") || exit 2
trap 'command rm -rf "${T:?}"' EXIT
fails=0
bad() { echo "test_gate_lists: FAIL: $*" >&2; fails=$((fails + 1)); }

cat > "$T/check.py" <<'EOF'
import re, subprocess, sys, glob, os
root = sys.argv[1]
problems = []
def run(*a):
    return subprocess.run([os.path.join(root, a[0])] + list(a[1:]), capture_output=True, text=True, cwd=root).stdout.splitlines()
covered = set(run("tools/weekly-gate.sh", "--list-covered"))
excluded = {}
for l in run("tools/weekly-gate.sh", "--list-excluded"):
    k, _, why = l.partition("|")
    if not why.strip():
        problems.append("exclusion without a reason: %s" % k)
    excluded[k] = why
def ok(key):
    return key in covered or key in excluded
mk = open(os.path.join(root, "Makefile")).read()
# 1. every *-mutants target
targets = sorted(set(re.findall(r"^([A-Za-z0-9_-]+-mutants):", mk, re.M)))
for t in targets:
    if not ok("target:" + t):
        problems.append("Makefile target %s is in neither the weekly gate nor its exclusion list" % t)
# 1b. every harness selftest, soak and sanitized run: the weekly gate runs it, or an exclusion says why not
selftest = sorted(set(re.findall(r"^([A-Za-z0-9_-]+-(?:selftest|soak|sanitized)):", mk, re.M)))
for t in selftest:
    if not ok("target:" + t):
        problems.append("Makefile target %s (a selftest, soak or sanitized run) is in neither the weekly gate nor its exclusion list" % t)
# 1c. what the gate runs is what tests/data/gate-manifest.txt says: a step, lane, cell or nemesis of `make jepsen-run` dropped
# (or added) is a visible diff of a checked-in file, never a silent edit
want = os.path.join(root, "tests", "data", "gate-manifest.txt")
got = run("tools/weekly-gate.sh", "--manifest")
exp = open(want).read().splitlines() if os.path.exists(want) else []
if got != exp:
    import collections
    gs, es = collections.Counter(got), collections.Counter(exp)
    for l in sorted(es - gs)[:8]:
        problems.append("gate manifest: no longer in the gate: %s" % l[:150])
    for l in sorted(gs - es)[:8]:
        problems.append("gate manifest: new in the gate, not in tests/data/gate-manifest.txt: %s" % l[:150])
    if gs == es:
        problems.append("gate manifest: the order of the gate's steps differs from tests/data/gate-manifest.txt")
    problems.append("gate manifest differs: if the change is meant, regenerate it: tools/weekly-gate.sh --manifest > tests/data/gate-manifest.txt")
# 2. every mutant script: listed, and run by a recipe of a covered target
scripts = sorted(glob.glob(os.path.join(root, "tests", "*_mutants.sh")) + glob.glob(os.path.join(root, "tests", "jepsen", "mutant-*.sh")))
owner_of = {}
owner = []
for line in mk.splitlines():
    m = re.match(r"^([^\s#.=:][^:=]*|\.[A-Za-z]+[^:=]*|\$\([^)]*\)[^:=]*):(?!=)", line)
    if m and not line.startswith("\t"):
        owner = m.group(1).split()
    for s in set(re.findall(r"tests/(?:jepsen/)?[A-Za-z0-9_-]+\.sh", line)):
        owner_of.setdefault(s, set()).update(owner)
def target_covered(w):
    pat = re.escape(w).replace("%", ".+").replace(r"\%", ".+")
    return any(re.fullmatch(pat, c[len("target:"):]) for c in covered if c.startswith("target:")) or ("target:" + w) in excluded
for s in scripts:
    rel = os.path.relpath(s, root)
    if ("script:" + rel) in excluded:
        continue
    if ("script:" + rel) not in covered:
        problems.append("script %s is in neither the weekly gate nor its exclusion list" % rel)
        continue
    own = owner_of.get(rel, set())
    if not own:
        problems.append("script %s is listed but no Makefile recipe runs it" % rel)
    elif not any(target_covered(w) for w in own):
        problems.append("script %s is run only by %s, none of which the weekly gate runs" % (rel, sorted(own)))
# 3. jepsen_cluster: the dispatch table's nemeses and the workloads
jc = open(os.path.join(root, "tests/jepsen/jepsen_cluster.c")).read()
tab = jc[jc.index("nem_dispatch[] = {"):]
tab = tab[:tab.index("};")]
for n in re.findall(r'^\s*\{"([a-z0-9-]+)",\s*N_', tab, re.M):
    # only the cluster gate's own list covers a cluster nemesis (a single-node jepsen.c entry of the same name must not mask it);
    # an exclusion of either kind (nemesis:none) stands
    if ("cluster-nemesis:" + n) not in covered and not ok("cluster-nemesis:" + n) and ("nemesis:" + n) not in excluded:
        problems.append("jepsen_cluster nemesis %s is in neither the cluster gate nor the exclusion list" % n)
for w in sorted(set(re.findall(r'strcmp\(t, "([a-z-]+)"\)\)\s*\n?\s*want_', jc))):
    if ("cluster-workload:" + w) not in covered and not ok("cluster-workload:" + w) and ("workload:" + w) not in excluded:
        problems.append("jepsen_cluster workload %s is in neither the cluster gate nor the exclusion list" % w)
# 4. jepsen.c: the usage comment's nemeses and workloads
j = open(os.path.join(root, "tests/jepsen/jepsen.c")).read()
head = j[:6000]
m = re.search(r"--nemesis ([a-z|\n *-]+?)\]", head)
for n in re.sub(r"[\s*]", "", m.group(1)).split("|"):
    if not ok("nemesis:" + n):
        problems.append("jepsen nemesis %s is in neither the weekly gate (make jepsen-run) nor the exclusion list" % n)
    elif ("nemesis:" + n) in covered and not re.search(r"(^|[^A-Za-z0-9_-])" + re.escape(n) + r"([^A-Za-z0-9_-]|$)", mk):
        problems.append("jepsen nemesis %s is listed as run, but the Makefile never names it" % n)
m = re.search(r"--workload ([a-z|]+)\]", head)
for w in m.group(1).split("|"):
    if not ok("workload:" + w):
        problems.append("jepsen workload %s is in neither the weekly gate nor the exclusion list" % w)
for p in problems:
    print(p)
sys.exit(1 if problems else 0)
EOF

# a copy of what the check reads (the planted bugs go into the copy, never the tree)
mk_tree() {
    local d=$1
    mkdir -p "$d/tools" "$d/tests/jepsen" "$d/.claude/skills" || return 1
    mkdir -p "$d/tests/data" && cp "$ROOT/tests/data/gate-manifest.txt" "$d/tests/data/"
    cp "$ROOT/Makefile" "$d/Makefile"
    cp "$ROOT/tools/weekly-gate.sh" "$ROOT/tools/cluster-gate.sh" "$d/tools/"
    cp "$ROOT"/tests/*_mutants.sh "$d/tests/"
    cp "$ROOT"/tests/jepsen/mutant-*.sh "$ROOT/tests/jepsen/jepsen.c" "$ROOT/tests/jepsen/jepsen_cluster.c" "$d/tests/jepsen/"
    ln -s "$ROOT/.claude/skills/subagent-economy" "$d/.claude/skills/subagent-economy"
    # tools/weekly-gate.sh asks `make print-var`, which needs only the Makefile
}
check() { python3 -I "$T/check.py" "$1"; }
# psub FILE REGEX REPLACEMENT: one regex substitution (re.M, \n in the replacement is a newline, \1 a group); the plants use it
# instead of `sed -i`, whose syntax differs between GNU and BSD (macOS runs make test too)
mkdir -p "$T/bin"
cat > "$T/bin/psub" <<'PEOF'
#!/usr/bin/env python3
import re, sys
f, rx, rep = sys.argv[1:4]
s = open(f).read()
n, k = re.subn(rx, lambda m: m.expand(rep.replace("\\n", "\n")), s, count=1, flags=re.M)
if k != 1:
    sys.exit("psub: no match for %r in %s" % (rx, f))
open(f, "w").write(n)
PEOF
chmod +x "$T/bin/psub"
export PATH="$T/bin:$PATH"

# 1. the real tree passes
mk_tree "$T/real" || { bad "cannot copy the tree"; exit 1; }
out=$(check "$T/real") || bad "the tree itself fails its gate lists:
$out"

# 2. teeth: each planted omission must fail, naming the planted thing
plant() { # name, what to look for, then a command that changes the copy in $T/p
    local name=$1 want=$2; shift 2
    rm -rf "$T/p"; mk_tree "$T/p"
    ( cd "$T/p" && "$@" ) || { bad "planting $name failed"; return; }
    out=$(check "$T/p") && { bad "planted $name is not caught (the check passed)"; return; }
    case $out in *"$want"*) ;; *) bad "planted $name: the check failed without naming $want:
$out";; esac
}
plant "mutants target" zzplanted-mutants sh -c 'printf "\nzzplanted-mutants:\n\techo planted\n" >> Makefile'
plant "mutant script" zz_planted_mutants.sh sh -c 'echo "#!/bin/sh" > tests/zz_planted_mutants.sh'
plant "jepsen mutant script" mutant-zzplanted.sh sh -c 'echo "#!/bin/sh" > tests/jepsen/mutant-zzplanted.sh'
plant "cluster nemesis" zzplanted psub tests/jepsen/jepsen_cluster.c '^    \{"kill",       N_KILL,' '    {"zzplanted", N_KILL, 99, nem_kill, "x"},\n    {"kill",       N_KILL,'
plant "cluster workload" zzwl psub tests/jepsen/jepsen_cluster.c 'else if \(!strcmp\(t, "classes"\)\)' 'else if (!strcmp(t, "zzwl"))\n                    want_rep = 1;\n                else if (!strcmp(t, "classes"))'
plant "jepsen nemesis" zzplanted psub tests/jepsen/jepsen.c 'store-lost\|salvage\|fill\|single-copy\|none\]' 'store-lost|salvage|fill|single-copy|zzplanted|none]'
plant "script run by no covered target" zz_orphan_mutants.sh sh -c \
    'echo "#!/bin/sh" > tests/zz_orphan_mutants.sh; printf "\nzz-orphan:\n\ttests/zz_orphan_mutants.sh\n" >> Makefile; psub tools/weekly-gate.sh "^COVERED_SCRIPTS=\"" "COVERED_SCRIPTS=\"tests/zz_orphan_mutants.sh "'
plant "exclusion without a reason" "without a reason" psub tools/weekly-gate.sh '^EXCLUDED_TARGETS="integration-mutants\|.*"' 'EXCLUDED_TARGETS="integration-mutants|"'
# a nemesis removed from the cluster gate's table must be caught as well
plant "cluster nemesis dropped from the gate" rotparity psub tools/cluster-gate.sh ' rotparity ' ' '
# ... also one that jepsen.c's single-node gate runs under the same name (power, rot), and a workload likewise (classes)
plant "shared-name cluster nemesis dropped" power psub tools/cluster-gate.sh '^    done \| sort -u; echo upgrade; exit 0;;' '    done | sort -u | grep -vx power; echo upgrade; exit 0;;'
plant "shared-name cluster workload dropped" classes psub tools/cluster-gate.sh '^    done \| sort -u; exit 0;;' '    done | sort -u | grep -vx classes; exit 0;;'
# a step, a lane, a cell or a run of `make jepsen-run` dropped from the gate (the checked-in manifest names them)
plant "rdma step dropped" "step|rdma|" psub tools/weekly-gate.sh "^    step rdma ib .*\n" ''
plant "meta-soak step dropped" "step|meta-soak|" psub tools/weekly-gate.sh "^    step meta-soak .*\n" ''
plant "asan half of the sanitizer matrix dropped" "asan-" psub tools/weekly-gate.sh 'for n in asan tsan; do' 'for n in tsan; do'
plant "upgrade lane dropped" "lane|upgrade" psub tools/cluster-gate.sh '^EXTRA_LANES=\(selftest upgrade\)' 'EXTRA_LANES=(selftest)'
plant "backup selftest dropped" "jepsen-backup-selftest" psub tools/cluster-gate.sh ' && make jepsen-backup-selftest"; UPGRADE' '"; UPGRADE'
plant "rdma cells dropped" "rdma" psub tools/cluster-gate.sh '^    cell "epoll/rdma/on/rdma-qperr/pool64".*\n' ''
plant "misdirect run dropped from make jepsen-run" misdirect psub Makefile '--nemesis misdirect' '--nemesis kill'
plant "classes workload dropped from make jepsen-run" JEPSEN_WORKLOADS psub Makefile 'for wl in \$\(JEPSEN_WORKLOADS\)' 'for wl in kv'
plant "wal-sync lane dropped from make jepsen-run" wal-sync-ms psub Makefile '--wal-sync-ms 10 --nemesis power' '--nemesis power'
plant "harness selftest dropped" soak-selftest psub tools/weekly-gate.sh "'make soak-selftest soakops-selftest " "'make "
plant "unlisted selftest target" zz-selftest sh -c 'printf "\nzz-selftest:\n\techo planted\n" >> Makefile'

# 2b. what a `make test TEST_GROUPS=` (CI) leaks into the environment must not empty the group list the gate script reads
out=$(MAKEFLAGS=" -- TEST_GROUPS=" TEST_GROUPS= check "$ROOT") || bad "the check fails under a leaked MAKEFLAGS TEST_GROUPS=: $out"
# 2c. a revision that does not resolve is an error, never the working tree under another name
if [ -e "$ROOT/.git" ]; then
    out=$("$ROOT/tools/weekly-gate.sh" --step test --rev zz-no-such-rev 2>&1); rc=$?
    { [ $rc -ne 0 ] && case $out in *"does not resolve"*) true;; *) false;; esac; } || bad "weekly-gate --rev zz-no-such-rev did not fail with a message (rc $rc): $out"
    out=$("$ROOT/tools/cluster-gate.sh" --dry-run --rev zz-no-such-rev 2>&1); rc=$?
    { [ $rc -ne 0 ] && case $out in *"does not resolve"*) true;; *) false;; esac; } || bad "cluster-gate --rev zz-no-such-rev did not fail with a message (rc $rc): $out"
fi

# 3. TSDB_REQUIRE_TLS=1: no openssl is a failure, not a skip (a PATH with no openssl in it)
mkdir -p "$T/nopath"
for c in bash dirname mktemp rm; do ln -sf "$(command -v $c)" "$T/nopath/$c"; done
BASH_BIN=$(command -v bash)
env -i PATH="$T/nopath" TSDB_REQUIRE_TLS=1 "$BASH_BIN" "$ROOT/tests/test_tls.sh" "$T" > "$T/tls1.out" 2>&1; rc=$?
[ $rc -ne 0 ] && grep -q "FAIL" "$T/tls1.out" || bad "test_tls.sh with TSDB_REQUIRE_TLS=1 and no openssl did not fail (rc $rc): $(cat "$T/tls1.out")"
env -i PATH="$T/nopath" TSDB_REQUIRE_TLS=0 "$BASH_BIN" "$ROOT/tests/test_tls.sh" "$T" > "$T/tls0.out" 2>&1; rc=$?
[ $rc -eq 0 ] && grep -q "SKIPPED" "$T/tls0.out" || bad "test_tls.sh with TSDB_REQUIRE_TLS=0 and no openssl did not skip (rc $rc): $(cat "$T/tls0.out")"
# make test sets it
grep -q '^export TSDB_REQUIRE_TLS' "$ROOT/Makefile" || bad "the Makefile does not export TSDB_REQUIRE_TLS"

if [ $fails -ne 0 ]; then echo "test_gate_lists: $fails FAILED" >&2; exit 1; fi
echo "test_gate_lists: OK (the gate lists and the manifest are complete; every planted omission and the missing-openssl case caught)"
