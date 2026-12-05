#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""No atomic member under 8 bytes shares an aligned 8-byte word with a plain member, in any struct or union of the
object files and binaries given (read from their DWARF with binutils' readelf).

A compiler may test several small plain members with one load of the word that holds them: GCC 13 and GCC 14 compile
`db->cluster_req || db->replica_req` in ecpolicy_pick_reencode as one masked 8-byte load that also covered the atomic
`feed_on` beside them. The C program reads nothing it should not (the extra bytes are masked off), but TSan instruments
that load as a plain 8-byte read and reported a data race with eng_feed_enable's atomic store (CI "ThreadSanitizer
(units 2f)", test_tier, twice on 2026-12-05; GCC 15 loads each bool alone, so it never showed here). An atomic under
8 bytes therefore sits alone in its word: `union { _Atomic bool x; uint64_t x_word_; };` keeps every access as it was.

Every struct and union definition of every compilation unit is checked (tagged or not, file-local tags that other
files reuse, typedefs such as atomic_bool resolved to the atomic they name); nested structs, unions and arrays are
flattened to the bytes they cover, so a plain neighbor of any size counts; in a union that holds an atomic, a member
whose name ends in `_word_` is that atomic's padding and is no neighbor (several atomics may share one such word, in a
struct inside the union); a byte array named pad... is explicit padding and no neighbor either.

Usage: tests/check_atomic_words.py BINARY... [--tests TESTBINARY...]: the binaries before --tests whole, of those after
it only their tests/ units (they link the engine again), in parallel (make check-atomic-words: tsdbd, tsdb, test_tier
and test_cluster whole, and every test binary of make test). A struct aligned below 8 is judged at every start modulo 8
its alignment allows. --selftest checks it on planted structs (needs a C compiler). Exits 1 naming each offender, 2 on
a tool error, 0 when clean.
"""
import multiprocessing
import os
import re
import shutil
import subprocess
import sys
import tempfile

DIE = re.compile(r"^\s*<(\d+)><([0-9a-f]+)>: Abbrev Number: (\d+)(?: \((\w+)\))?")
ATTR = re.compile(r"^\s*<[0-9a-f]+>\s+(DW_AT_\w+)\s*:\s*(.*)$")
REF = re.compile(r"<0x([0-9a-f]+)>")
AGG = ("DW_TAG_structure_type", "DW_TAG_union_type")
WHERE = os.environ.get("CHECK_ATOMIC_WHERE") == "1"  # name each member with its declaration line (to find it)
PAD = re.compile(r"^_*pad")  # with a byte array: explicit padding (never read or written), no neighbor
QUAL = ("DW_TAG_typedef", "DW_TAG_const_type", "DW_TAG_volatile_type", "DW_TAG_restrict_type")


def aname(v):
    # a DW_AT_name value without its form: "(strp) (offset: 0x30be): eng" or "(string) eng" -> "eng"
    if not v:
        return ""
    if "):" in v:
        return v.split("):")[-1].strip()
    return v.split(")", 1)[1].strip() if v.startswith("(") else v.strip()


def num(v):
    v = v.split(")")[-1].strip() if v.startswith("(") else v.strip()
    m = re.match(r"(-?(?:0x[0-9a-f]+|\d+))", v)
    return int(m.group(1), 0) if m else None


def parse(path, unit_prefix=None):
    """DIEs of the file: offset -> dict(tag, depth, parent, attrs, kids); with unit_prefix only the compilation units
    whose source name starts with it (a test binary: its own tests/ units, not the engine it links again)"""
    r = subprocess.run(["readelf", "--debug-dump=info", "--wide", path], capture_output=True, text=True)
    if r.returncode:
        raise RuntimeError(f"readelf {path}: {r.stderr.strip()[:300]}")
    dies, stack, cur, cu, skip, units = {}, [], None, None, False, 0
    for line in r.stdout.splitlines():
        if skip:
            if "(DW_TAG_compile_unit)" not in line and "(DW_TAG_partial_unit)" not in line:
                continue
            skip = False
        m = DIE.match(line)
        if m:
            depth, off, tag = int(m.group(1)), int(m.group(2), 16), m.group(4)
            while stack and stack[-1][0] >= depth:
                stack.pop()
            if m.group(3) == "0" or not tag:  # the end of a sibling list
                cur = None
                continue
            parent = stack[-1][1] if stack else None
            cur = {"tag": tag, "depth": depth, "parent": parent, "a": {}, "kids": [], "cu": cu}
            if tag == "DW_TAG_compile_unit":
                cu = off
                cur["cu"] = off
            dies[off] = cur
            if parent is not None and parent in dies:
                dies[parent]["kids"].append(off)
            stack.append((depth, off))
            continue
        m = ATTR.match(line)
        if m and cur is not None:
            cur["a"][m.group(1)] = m.group(2)
            if cur["tag"] == "DW_TAG_compile_unit" and m.group(1) == "DW_AT_name":
                if unit_prefix and not aname(m.group(2)).startswith(unit_prefix):
                    skip, cur = True, None
                else:
                    units += 1  # units checked: a --tests binary with none of tests/ checked nothing, and fails
    dies["units"] = units
    return dies


class Layout:
    def __init__(self, dies):
        self.d = dies
        self.memo_size, self.memo_atomic = {}, {}

    def ref(self, die):
        v = die["a"].get("DW_AT_type")
        m = REF.search(v) if v else None
        return int(m.group(1), 16) if m else None

    def strip(self, off):
        """(the type under typedefs and qualifiers, whether an atomic qualifier was on the way)"""
        atomic, seen = False, 0
        while off is not None and off in self.d and seen < 64:
            t = self.d[off]
            if t["tag"] == "DW_TAG_atomic_type":
                atomic = True
            elif t["tag"] not in QUAL:
                return off, atomic
            off, seen = self.ref(t), seen + 1
        return off, atomic

    def size(self, off):
        if off in self.memo_size:
            return self.memo_size[off]
        base, _ = self.strip(off)
        s = None
        if base in self.d:
            t = self.d[base]
            s = num(t["a"]["DW_AT_byte_size"]) if "DW_AT_byte_size" in t["a"] else None
            if s is None and t["tag"] == "DW_TAG_array_type":
                n = self.count(t)
                es = self.size(self.ref(t))
                s = n * es if n is not None and es is not None else None
            if s is None and t["tag"] == "DW_TAG_pointer_type":
                s = 8
        self.memo_size[off] = s
        return s

    def count(self, arr):
        n = 1
        for k in arr["kids"]:
            sr = self.d[k]
            if sr["tag"] != "DW_TAG_subrange_type":
                continue
            if "DW_AT_count" in sr["a"]:
                c = num(sr["a"]["DW_AT_count"])
            elif "DW_AT_upper_bound" in sr["a"]:
                c = num(sr["a"]["DW_AT_upper_bound"])
                c = c + 1 if c is not None else None
            else:
                c = 0  # a flexible array member: no bytes of its own here
            if c is None:
                return None
            n *= c
        return n

    def align(self, off, depth=0):
        """the alignment of a type, at most 8: what an object of it may start at modulo 8"""
        base, _ = self.strip(off)
        t = self.d.get(base)
        if t is None or depth > 32:
            return 8
        if "DW_AT_alignment" in t["a"]:
            return min(8, num(t["a"]["DW_AT_alignment"]) or 8)
        if t["tag"] in AGG:
            al = [self.align(self.ref(self.d[k]), depth + 1) for k in t["kids"] if self.d[k]["tag"] == "DW_TAG_member"]
            return max(al) if al else 1
        if t["tag"] == "DW_TAG_array_type":
            return self.align(self.ref(t), depth + 1)
        s = self.size(base) or 8
        return min(8, s) if s & (s - 1) == 0 else 8

    def has_atomic(self, off, depth=0):
        if off in self.memo_atomic:
            return self.memo_atomic[off]
        base, atomic = self.strip(off)
        r = atomic
        if not r and base in self.d and depth < 32:
            t = self.d[base]
            if t["tag"] in AGG:
                r = any(self.has_atomic(self.ref(self.d[k]), depth + 1) for k in t["kids"]
                        if self.d[k]["tag"] == "DW_TAG_member")
            elif t["tag"] == "DW_TAG_array_type":
                r = self.has_atomic(self.ref(t), depth + 1)
        self.memo_atomic[off] = r
        return r

    def leaves(self, off, base_off, path, out, depth=0, pad=False, overlay=False):
        """(offset, size, atomic, path, padding) for every scalar byte range of the type at base_off; overlay: inside a
        union of two members or more, where another member may lie over any element of an array"""
        size = self.size(off)
        base, atomic = self.strip(off)
        t = self.d.get(base)
        if atomic or t is None or depth > 32:
            if size:
                out.append((base_off, size, atomic, path, pad))
            return
        if t["tag"] in AGG:
            mem = [k for k in t["kids"] if self.d[k]["tag"] == "DW_TAG_member"]
            union = t["tag"] == "DW_TAG_union_type"
            holds_atomic = union and any(self.has_atomic(self.ref(self.d[k])) for k in mem)
            overlay = overlay or (union and len(mem) > 1)
            for k in mem:
                m = self.d[k]
                name = aname(m["a"].get("DW_AT_name")) or "<anon>"
                if "DW_AT_data_bit_offset" in m["a"] or "DW_AT_bit_size" in m["a"]:
                    bo = num(m["a"].get("DW_AT_data_bit_offset", "0")) or 0
                    bs = num(m["a"].get("DW_AT_bit_size", "8")) or 8
                    lo = base_off + (num(m["a"].get("DW_AT_data_member_location", "0")) or 0) + bo // 8
                    out.append((lo, max(1, (bo % 8 + bs + 7) // 8), False, path + "." + name, False))
                    continue
                loc = num(m["a"].get("DW_AT_data_member_location", "0")) or 0
                line = num(m["a"].get("DW_AT_decl_line", "0")) or 0
                self.leaves(self.ref(m), base_off + loc, path + "." + name + (f"@{line}" if WHERE else ""), out,
                            depth + 1, pad or (holds_atomic and name.endswith("_word_")), overlay)
            return
        if t["tag"] == "DW_TAG_array_type":
            el = self.ref(t)
            es, n = self.size(el), self.count(t)
            if es and n and self.has_atomic(el):
                # small elements: one in every 8-byte word, so a plain member overlaying any part of it is seen; larger
                # ones repeat a layout: the first two (their boundary) and the last (the bytes after it), or every one
                # where a union's other member can overlay any of them
                if es < 8:
                    idx = set(range(0, n, max(1, 8 // es))) | {n - 1}
                else:
                    idx = set(range(n)) if overlay else {0, 1, n - 1}
                for i in sorted(idx & set(range(n))):
                    self.leaves(el, base_off + i * es, f"{path}[{i}]", out, depth + 1, pad, overlay)
            elif size:
                # a byte array named pad... is explicit padding (struct part's cache-line pads), no neighbor
                name = path.rsplit(".", 1)[-1].split("@")[0]
                out.append((base_off, size, False, path, pad or (es == 1 and bool(PAD.match(name)))))
            return
        if size:
            out.append((base_off, size, False, path, pad))


def name_of(dies, off, typedefs):
    t = dies[off]
    n = aname(t["a"].get("DW_AT_name"))
    if n:
        return ("union " if t["tag"] == "DW_TAG_union_type" else "struct ") + n
    if off in typedefs:
        return typedefs[off]
    line = num(t["a"].get("DW_AT_decl_line", "0")) or 0
    cu = dies.get(t.get("cu"))
    unit = aname(cu["a"].get("DW_AT_name")) if cu else ""
    return f"<anonymous {t['tag'][7:-5]} at line {line}" + (f" of {unit}'s unit>" if unit else ">")


def offenders(path, unit_prefix=None):
    dies = parse(path, unit_prefix)
    nunits = dies.pop("units")
    lay = Layout(dies)
    typedefs = {}
    for off, t in dies.items():
        if t["tag"] == "DW_TAG_typedef":
            r = lay.ref(t)
            if r in dies and dies[r]["tag"] in AGG:
                typedefs.setdefault(r, aname(t["a"].get("DW_AT_name")))
    found, nagg = set(), 0
    for off, t in dies.items():
        if t["tag"] not in AGG or "DW_AT_declaration" in t["a"]:
            continue
        if t["parent"] in dies and dies[t["parent"]]["tag"] in AGG:
            continue  # nested: judged with the bytes around it, as part of the outer one
        nagg += 1
        if not lay.has_atomic(off):
            continue
        out = []
        lay.leaves(off, 0, "", out)
        # an object of the struct starts at any multiple of its alignment: below 8, every such start modulo 8 (each
        # atomic reported once, at the first start that puts a plain member in its word)
        said = set()
        for start in range(0, 8, lay.align(off)):
            for o, s, atomic, p, pad in out:
                if not atomic or s >= 8 or p in said:
                    continue
                w = (start + o) // 8 * 8
                near = [f"{q[1:]} at {qo}" for qo, qs, qa, q, qp in out
                        if not qa and not qp and start + qo < w + 8 and start + qo + qs > w]
                if near:
                    said.add(p)
                    at = f" (the struct at {start} mod 8)" if start else ""
                    found.add(f"{name_of(dies, off, typedefs)}: atomic {p[1:]} at {o}{at} shares its 8-byte word with "
                              + ", ".join(sorted(set(near))))
    return found, nagg, nunits


SELFTEST = r"""
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
struct bad { _Atomic bool a; bool b; bool c; };
struct bad_typedef { atomic_bool a; bool b; };
typedef struct { atomic_int a; int b; } bad_anon;
struct inner { int y; _Atomic int z; };
struct bad_nested { uint64_t x; struct inner in; };
struct bad_union4 { union { _Atomic bool a; uint32_t a_word_; }; bool b; };
struct bad_array { char buf[9]; _Atomic bool a; };
struct bad_tail { struct { char c; _Atomic bool z; } in; bool after; };
struct good { union { _Atomic bool a; uint64_t a_word_; }; bool b; bool c; };
struct good_atomics { _Atomic int a; atomic_int b; };
struct good_wide { _Atomic uint64_t a; bool b; };
struct good_pad { char pad_pre[60]; _Atomic int refs; char pad_post[60]; };
struct good_group { bool plain; union { struct { atomic_bool x, y, z; }; uint64_t flags_word_; }; };
struct bad_align4 { uint32_t p1; uint32_t p2; _Atomic uint32_t a; };
struct bad_padname { uint32_t pad_len; _Atomic bool a; };
union bad_arrunion { _Atomic uint8_t a[24]; struct { uint64_t w0; uint32_t mid; } s; };
union bad_arrmid { struct { _Atomic uint8_t a; uint8_t pad_a[7]; } arr[4]; struct { char pad_0[16]; uint32_t mid; } s; };
int use(struct bad *a, struct bad_typedef *b, bad_anon *c, struct bad_nested *d, struct bad_union4 *e,
        struct bad_array *f, struct bad_tail *g, struct good *h, struct good_atomics *i, struct good_wide *j,
        struct good_pad *k, struct good_group *l, struct bad_align4 *m, struct bad_padname *n, union bad_arrunion *o,
        union bad_arrmid *p)
{ return a->b + b->b + c->b + d->in.y + e->b + f->buf[0] + g->after + h->b + i->a + j->b + k->refs + l->plain + m->p1
         + (int)n->pad_len + (int)o->s.mid + (int)p->s.mid; }
"""
WANT = {"struct bad", "struct bad_typedef", "bad_anon", "struct inner", "struct bad_nested", "struct bad_union4",
        "struct bad_array", "struct bad_tail", "struct bad_align4", "struct bad_padname", "union bad_arrunion", "union bad_arrmid"}


def selftest():
    cc = shutil.which(os.environ.get("CC", "cc")) or shutil.which("gcc")
    if not cc:
        print("check_atomic_words: FAIL: --selftest needs a C compiler")
        return 2
    with tempfile.TemporaryDirectory() as d:
        c, o = os.path.join(d, "t.c"), os.path.join(d, "t.o")
        with open(c, "w") as f:
            f.write(SELFTEST)
        if subprocess.run([cc, "-std=gnu11", "-g", "-O0", "-c", "-o", o, c]).returncode:
            print("check_atomic_words: FAIL: --selftest: the planted structs do not build")
            return 2
        got, _, _ = offenders(o)
    # a compiler may also report the unnamed struct inside bad_tail on its own (GCC puts its DIE at the unit's level)
    have = {g.split(":")[0] for g in got if not g.startswith("<anonymous")}
    if have != WANT:
        print(f"check_atomic_words: FAIL: --selftest flagged {sorted(have)}, want {sorted(WANT)}")
        for g in sorted(got):
            print("  " + g)
        return 1
    print(f"check_atomic_words: selftest ok ({len(WANT)} planted offenders found, the padded and all-atomic ones pass)")
    return 0


def check_one(job):
    path, prefix = job
    try:
        got, n, units = offenders(path, prefix)
    except RuntimeError as e:
        return path, None, str(e)
    if not units:
        return path, None, (f"{path}: no compilation unit under {prefix} to check" if prefix
                            else f"{path}: no debug info (build with -g)")
    return path, (got, n), None


def main(argv):
    if not shutil.which("readelf"):
        print("check_atomic_words: FAIL: needs readelf (binutils)")
        return 2
    if argv[1:] == ["--selftest"]:
        return selftest()
    args = argv[1:]
    full, tests = (args[:args.index("--tests")], args[args.index("--tests") + 1:]) if "--tests" in args else (args, [])
    jobs = [(p, None) for p in full] + [(p, "tests/") for p in tests]
    with multiprocessing.Pool(min(len(jobs), os.cpu_count() or 1) or 1) as pool:
        results = pool.map(check_one, jobs)
    bad, nagg = set(), 0
    for path, res, err in results:
        if err:
            print(f"check_atomic_words: FAIL: {err}")
            return 2
        got, n = res
        nagg += n
        bad |= got
    for line in sorted(bad):
        print(f"check_atomic_words: FAIL: {line}")
    if bad:
        print("  put each such atomic alone in its word: union { _Atomic bool x; uint64_t x_word_; };")
        return 1
    print(f"check_atomic_words: ok ({len(full)} binaries whole, the tests/ units of {len(tests)} more: "
          f"{nagg} struct and union definitions)")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
