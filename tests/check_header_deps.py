#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Every object file whose source includes src/internal.h, directly or through another header, has it as a prerequisite
in the Makefile, so that make compiles it again when the header changes.

src/internal.h holds `struct eng` and the other structs that the engine and tsdbd share. The rule for tsdbd's objects
(tsdbd_core_%.o) did not name it: after a change of the struct, make in an existing build directory compiled the engine
with the new layout and left repld.o, cvol.o, chunkpeer.o and others with the old one. Nothing warns of that. The
server started, and read its volumes' fields at the wrong offsets: settled parts looked damaged, and a volume was
reopened over and over (2026-12-23, four scenarios of test_cluster).

The prerequisites are make's own (`make -pn`, pattern rules resolved). The includes are followed in the text, whatever
the #if around them, so the answer does not depend on the options of one build.

Usage: tests/check_header_deps.py BUILDDIR TARGET...: the objects that make would use for these targets. --selftest
checks that a missing prerequisite is found. Exits 1 naming each object, 2 on a tool error, 0 when all is well.
"""
import os
import re
import subprocess
import sys

HEADER = "src/internal.h"
DIRS = ("src", "include", "server", "client", "tools", "tests", ".")  # the -I of the Makefile's rules
ASSIGNMENT = re.compile(r"^[^\s:=]+\s*[:?+!]*=")  # `target: CFLAGS += -include x.h` names no prerequisite
INCLUDE = re.compile(r'^[ \t]*#[ \t]*include[ \t]*"([^"]+)"', re.M)


def includes(path, seen, read):
    """adds to seen every file that path includes, and theirs"""
    for name in INCLUDE.findall(read(path) or ""):
        for d in (os.path.dirname(path),) + DIRS:
            f = os.path.normpath(os.path.join(d, name))
            if read(f) is not None:
                if f not in seen:
                    seen.add(f)
                    includes(f, seen, read)
                break
    return seen


def reader():
    files = {}

    def read(path):
        if path not in files:
            try:
                with open(path, encoding="utf-8", errors="replace") as f:
                    files[path] = f.read()
            except OSError:
                files[path] = None
        return files[path]
    return read


def offenders(database, build, read):
    """(objects judged, those that include HEADER without a prerequisite on it)"""
    rules = {}
    for obj, pre in re.findall(r"^(" + re.escape(build) + r"/[^ :=]+\.o): ([^|\n]*)", database, re.M):
        if not ASSIGNMENT.match(pre):
            rules.setdefault(obj, []).extend(os.path.normpath(p) for p in pre.split())
    judged, bad = 0, []
    for obj, pre in sorted(rules.items()):
        src = next((p for p in pre if p.endswith(".c")), None)
        if src and HEADER in includes(src, set(), read):
            judged += 1
            if HEADER not in pre:
                bad.append((obj, src))
    return judged, bad


def selftest():
    files = {"server/a.c": '#include "a.h"\n', "server/a.h": '# include "../src/internal.h"\n', "server/b.c": "int b;\n",
             "src/c.c": '#include "internal.h"\n', HEADER: "struct eng;\n"}
    rule = "b/a.o: CFLAGS += -include src/internal.h\nb/a.o: server/a.c server/a.h{}\nb/b.o: server/b.c\nb/c.o: src/c.c src/internal.h | b\n"
    good = offenders(rule.format(" " + HEADER + " | b"), "b", files.get)
    bad = offenders(rule.format(" | b"), "b", files.get)
    order = offenders(rule.format(" | " + HEADER), "b", files.get)  # order-only: make does not compile it again
    if good != (2, []) or bad != (2, [("b/a.o", "server/a.c")]) or order != bad:
        print("check_header_deps: selftest FAILED:", good, bad, order)
        return 1
    print("check_header_deps: selftest ok (a prerequisite left out, and an order-only one, are found)")
    return 0


def main(argv):
    if argv == ["--selftest"]:
        return selftest()
    if len(argv) < 2:
        print(__doc__)
        return 2
    env = {k: v for k, v in os.environ.items() if k not in ("MAKEFLAGS", "MFLAGS", "MAKELEVEL")}
    r = subprocess.run([env.get("MAKE", "make"), "-pn", "B=" + argv[0]] + argv[1:], capture_output=True, text=True, env=env)
    judged, bad = offenders(r.stdout, os.path.normpath(argv[0]), reader())  # make prints ./build/x.o as build/x.o
    if r.returncode != 0 or judged < 50:  # the engine alone has more: make failed, or its output looks different
        print("check_header_deps: make -pn ended with %d and names %d objects with %s\n%s"
              % (r.returncode, judged, HEADER, r.stderr[-2000:]))
        return 2
    for obj, src in bad:
        print("check_header_deps: %s is not compiled again when %s changes: %s includes it, its rule does not name it"
              % (obj, HEADER, src))
    if bad:
        return 1
    print("check_header_deps: ok (%d objects)" % judged)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
