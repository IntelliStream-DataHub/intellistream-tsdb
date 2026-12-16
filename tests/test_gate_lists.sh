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
    cp "$ROOT/Makefile" "$d/Makefile"
    cp "$ROOT/tools/weekly-gate.sh" "$ROOT/tools/cluster-gate.sh" "$d/tools/"
    cp "$ROOT"/tests/*_mutants.sh "$d/tests/"
    cp "$ROOT"/tests/jepsen/mutant-*.sh "$ROOT/tests/jepsen/jepsen.c" "$ROOT/tests/jepsen/jepsen_cluster.c" "$d/tests/jepsen/"
    ln -s "$ROOT/.claude/skills/subagent-economy" "$d/.claude/skills/subagent-economy"
    # tools/weekly-gate.sh asks `make print-var`, which needs only the Makefile
}
check() { python3 -I "$T/check.py" "$1"; }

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
plant "cluster nemesis" zzplanted sh -c "sed -i 's|^    {\"kill\",       N_KILL,|    {\"zzplanted\", N_KILL, 99, nem_kill, \"x\"},\n&|' tests/jepsen/jepsen_cluster.c"
plant "cluster workload" zzwl sh -c "sed -i 's|else if (!strcmp(t, \"classes\"))|else if (!strcmp(t, \"zzwl\"))\n                    want_rep = 1;\n                else if (!strcmp(t, \"classes\"))|' tests/jepsen/jepsen_cluster.c"
plant "jepsen nemesis" zzplanted sh -c "sed -i '0,/store-lost|salvage|fill|single-copy|none\\]/s//store-lost|salvage|fill|single-copy|zzplanted|none]/' tests/jepsen/jepsen.c"
plant "script run by no covered target" zz_orphan_mutants.sh sh -c \
    'echo "#!/bin/sh" > tests/zz_orphan_mutants.sh; sed -i "s|^COVERED_SCRIPTS=\"|COVERED_SCRIPTS=\"tests/zz_orphan_mutants.sh |" tools/weekly-gate.sh; printf "\nzz-orphan:\n\ttests/zz_orphan_mutants.sh\n" >> Makefile'
plant "exclusion without a reason" "without a reason" sh -c 'sed -i "s/^EXCLUDED_TARGETS=\"integration-mutants|.*\"/EXCLUDED_TARGETS=\"integration-mutants|\"/" tools/weekly-gate.sh'
# a nemesis removed from the cluster gate's table must be caught as well
plant "cluster nemesis dropped from the gate" rotparity sh -c "sed -i 's/ rotparity / /' tools/cluster-gate.sh"
# ... also one that jepsen.c's single-node gate runs under the same name (power, rot), and a workload likewise (classes)
plant "shared-name cluster nemesis dropped" power sh -c "sed -i 's/^    done | sort -u; echo upgrade; exit 0;;/    done | sort -u | grep -vx power; echo upgrade; exit 0;;/' tools/cluster-gate.sh"
plant "shared-name cluster workload dropped" classes sh -c "sed -i 's/^    done | sort -u; exit 0;;/    done | sort -u | grep -vx classes; exit 0;;/' tools/cluster-gate.sh"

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
echo "test_gate_lists: OK (the gate lists are complete; 11 planted omissions and the missing-openssl case caught)"
