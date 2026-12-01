#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""
Local Prometheus-compatible scraper, PromQL evaluator, and alert state engine for
tests/alerts/e2e.sh when Podman / Prometheus container is unavailable.

Also provides `--scale-rules` to produce a scaled copy of dist/alerts/tsdb-cluster.rules.yml
using tests/alerts/scale.txt (scaling only `for:` and range windows, never thresholds).
"""

import argparse
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
import http.server
import json
import math
import os
import re
import signal
import socketserver
import sys
import threading
import time
import urllib.error
import urllib.request


# ---------------------------------------------------------------------------
# YAML loader (requires PyYAML; dump_yaml falls back to JSON which is YAML 1.2)
# ---------------------------------------------------------------------------

def load_yaml(path):
    with open(path, "r", encoding="utf-8") as fh:
        text = fh.read()
    try:
        import yaml  # type: ignore

        return yaml.safe_load(text)
    except ImportError:
        pass
    raise RuntimeError(f"PyYAML is required to load {path}")


def dump_yaml(doc, path):
    try:
        import yaml  # type: ignore

        with open(path, "w", encoding="utf-8") as fh:
            yaml.safe_dump(doc, fh, sort_keys=False, default_flow_style=False)
        return
    except ImportError:
        pass
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, indent=2)


# ---------------------------------------------------------------------------
# Duration & Rule Scaling
# ---------------------------------------------------------------------------

_DUR_UNITS = {
    "ms": 0.001,
    "s": 1.0,
    "m": 60.0,
    "h": 3600.0,
    "d": 86400.0,
    "w": 7 * 86400.0,
    "y": 365 * 86400.0,
}


def parse_duration(s):
    if not s:
        return 0.0
    m = re.fullmatch(r"([0-9]+)(ms|[smhdwy])", s.strip())
    if not m:
        raise ValueError(f"invalid Prometheus duration: {s!r}")
    return int(m.group(1)) * _DUR_UNITS[m.group(2)]


def load_scale_map(scale_path):
    mapping = {}
    with open(scale_path, "r", encoding="utf-8") as fh:
        for lineno, raw in enumerate(fh, 1):
            line = raw.split("#", 1)[0].strip()
            if not line:
                continue
            parts = line.split()
            if len(parts) < 2:
                raise ValueError(f"{scale_path}:{lineno}: expected '<alert> <for> [range=scaled ...]'")
            name = parts[0]
            scaled_for = parts[1]
            parse_duration(scaled_for)
            ranges = []
            for tok in parts[2:]:
                if "=" not in tok:
                    raise ValueError(f"{scale_path}:{lineno}: invalid range mapping {tok!r}")
                orig_r, new_r = tok.split("=", 1)
                ranges.append((orig_r, new_r))
            mapping[name] = (scaled_for, ranges)
    return mapping


def scale_rules_file(rules_in, scale_path, rules_out):
    doc = load_yaml(rules_in)
    scale_map = load_scale_map(scale_path)
    if not isinstance(doc, dict) or not isinstance(doc.get("groups"), list):
        raise ValueError(f"{rules_in}: invalid rules YAML")
    seen = 0
    for grp in doc["groups"]:
        for rule in grp.get("rules", []):
            aname = rule.get("alert")
            if not aname:
                continue
            if aname not in scale_map:
                raise ValueError(f"{scale_path}: missing scaling entry for rule {aname!r}")
            scaled_for, ranges = scale_map[aname]
            rule["for"] = scaled_for
            expr = rule.get("expr", "")
            for orig_r, new_r in ranges:
                if orig_r not in expr:
                    raise ValueError(
                        f"{rules_in}: rule {aname!r} expected range {orig_r!r} not found in expr"
                    )
                expr = expr.replace(orig_r, new_r)
            rule["expr"] = expr
            seen += 1
    if seen == 0:
        raise ValueError(f"{rules_in}: no alert rules found")
    dump_yaml(doc, rules_out)
    return seen


# ---------------------------------------------------------------------------
# Prometheus Text Exposition Parser
# ---------------------------------------------------------------------------

_METRIC_LINE_RE = re.compile(
    r"^([a-zA-Z_:][a-zA-Z0-9_:]*)\s*(?:\{([^}]*)\})?\s+([^\s]+)(?:\s+([^\s]+))?$"
)
_LABEL_RE = re.compile(r'\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*"((?:\\.|[^"\\])*)"\s*(?:,|$)')


def _unescape_label(s):
    out = []
    i = 0
    while i < len(s):
        if s[i] == "\\" and i + 1 < len(s):
            nxt = s[i + 1]
            if nxt == "n":
                out.append("\n")
            elif nxt == "\\":
                out.append("\\")
            elif nxt == '"':
                out.append('"')
            else:
                out.append(nxt)
            i += 2
        else:
            out.append(s[i])
            i += 1
    return "".join(out)


def parse_labels_str(raw):
    labels = {}
    pos = 0
    n = len(raw)
    while pos < n:
        while pos < n and raw[pos].isspace():
            pos += 1
        if pos >= n:
            break
        m = _LABEL_RE.match(raw, pos)
        if not m:
            break
        labels[m.group(1)] = _unescape_label(m.group(2))
        pos = m.end()
    return labels


def parse_prom_text(text, extra_labels):
    samples = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        m = _METRIC_LINE_RE.match(line)
        if not m:
            continue
        metric = m.group(1)
        lbl_str = m.group(2)
        val_str = m.group(3)
        try:
            val = float(val_str)
        except ValueError:
            continue
        lbls = parse_labels_str(lbl_str) if lbl_str else {}
        for k, v in extra_labels.items():
            lbls.setdefault(k, v)
        samples.append((metric, frozenset(lbls.items()), val))
    return samples


# ---------------------------------------------------------------------------
# PromQL Lexer & Recursive-Descent Parser
# ---------------------------------------------------------------------------

@dataclass
class Token:
    kind: str
    val: str
    pos: int


_KEYWORDS = {
    "and", "or", "unless", "by", "without", "on", "ignoring",
    "group_left", "group_right", "bool",
}


def tokenize_promql(expr):
    tokens = []
    i = 0
    n = len(expr)
    while i < n:
        ch = expr[i]
        if ch.isspace():
            i += 1
            continue
        if ch == "#":
            while i < n and expr[i] != "\n":
                i += 1
            continue
        # Two-char operators
        if expr[i:i + 2] in ("==", "!=", "<=", ">=", "=~", "!~"):
            tokens.append(Token("OP", expr[i:i + 2], i))
            i += 2
            continue
        # Single-char punctuation / operators
        if ch in "(){}[],+-*/<>=":
            tokens.append(Token(ch, ch, i))
            i += 1
            continue
        if ch == ":":
            tokens.append(Token(":", ":", i))
            i += 1
            continue
        # Quoted string
        if ch in ('"', "'"):
            q = ch
            j = i + 1
            buf = []
            while j < n:
                c = expr[j]
                if c == "\\" and j + 1 < n and q == '"':
                    nxt = expr[j + 1]
                    buf.append({ "n": "\n", "t": "\t", "\\": "\\", '"': '"' }.get(nxt, nxt))
                    j += 2
                    continue
                if c == q:
                    break
                buf.append(c)
                j += 1
            if j >= n:
                raise SyntaxError(f"unterminated string at {i}")
            tokens.append(Token("STR", "".join(buf), i))
            i = j + 1
            continue
        # Number or duration (e.g. 0.75, 86400, 1m, 5s)
        if ch.isdigit() or (ch == "." and i + 1 < n and expr[i + 1].isdigit()):
            j = i
            while j < n and (expr[j].isdigit() or expr[j] == "."):
                j += 1
            if j < n and expr[j] in "eE":
                j += 1
                if j < n and expr[j] in "+-":
                    j += 1
                while j < n and expr[j].isdigit():
                    j += 1
            # Check duration suffix
            if j < n and expr[j].isalpha():
                k = j
                while k < n and expr[k].isalpha():
                    k += 1
                suf = expr[j:k]
                if suf in _DUR_UNITS:
                    tokens.append(Token("DUR", expr[i:k], i))
                    i = k
                    continue
            tokens.append(Token("NUM", expr[i:j], i))
            i = j
            continue
        # Identifier or keyword
        if ch.isalpha() or ch in "_:":
            j = i + 1
            while j < n and (expr[j].isalnum() or expr[j] in "_:"):
                j += 1
            word = expr[i:j]
            low = word.lower()
            if low in _KEYWORDS:
                tokens.append(Token("KW", low, i))
            else:
                tokens.append(Token("IDENT", word, i))
            i = j
            continue
        raise SyntaxError(f"unexpected character {ch!r} at {i} in {expr!r}")
    tokens.append(Token("EOF", "", n))
    return tokens


class PromQLParser:
    def __init__(self, tokens):
        self.toks = tokens
        self.pos = 0

    def cur(self):
        return self.toks[self.pos]

    def peek(self, off=1):
        idx = self.pos + off
        return self.toks[idx] if idx < len(self.toks) else self.toks[-1]

    def eat(self, kind=None, val=None):
        t = self.cur()
        if kind and t.kind != kind:
            raise SyntaxError(f"expected {kind}, got {t.kind} ({t.val!r}) at {t.pos}")
        if val is not None and t.val != val:
            raise SyntaxError(f"expected {val!r}, got {t.val!r} at {t.pos}")
        self.pos += 1
        return t

    def parse(self):
        node = self.parse_or()
        if self.cur().kind != "EOF":
            raise SyntaxError(f"unexpected token {self.cur().val!r} at {self.cur().pos}")
        return node

    # Precedence (lowest -> highest):
    # 1. or
    # 2. and / unless
    # 3. == != <= < >= >
    # 4. + -
    # 5. * /
    # 6. unary + -
    # 7. postfix [...] (range / subquery)
    # 8. primary (number, parens, aggr, func call, metric selector)

    def _parse_bin_modifiers(self):
        mods = {"bool": False, "match_kind": None, "match_labels": [], "group": None, "group_labels": []}
        while self.cur().kind == "KW" and self.cur().val in ("bool", "on", "ignoring", "group_left", "group_right"):
            kw = self.eat("KW").val
            if kw == "bool":
                mods["bool"] = True
            elif kw in ("on", "ignoring"):
                mods["match_kind"] = kw
                mods["match_labels"] = self._parse_label_list()
            elif kw in ("group_left", "group_right"):
                mods["group"] = kw
                if self.cur().kind == "(":
                    mods["group_labels"] = self._parse_label_list()
        return mods

    def _parse_label_list(self):
        self.eat("(")
        labels = []
        while self.cur().kind != ")":
            t = self.eat("IDENT")
            labels.append(t.val)
            if self.cur().kind == ",":
                self.eat(",")
            else:
                break
        self.eat(")")
        return labels

    def parse_or(self):
        left = self.parse_and_unless()
        while self.cur().kind == "KW" and self.cur().val == "or":
            op = self.eat("KW").val
            mods = self._parse_bin_modifiers()
            right = self.parse_and_unless()
            left = ("binop", op, mods, left, right)
        return left

    def parse_and_unless(self):
        left = self.parse_cmp()
        while self.cur().kind == "KW" and self.cur().val in ("and", "unless"):
            op = self.eat("KW").val
            mods = self._parse_bin_modifiers()
            right = self.parse_cmp()
            left = ("binop", op, mods, left, right)
        return left

    def parse_cmp(self):
        left = self.parse_add()
        while (self.cur().kind == "OP" and self.cur().val in ("==", "!=", "<=", ">=")) or (
            self.cur().kind in ("<", ">")
        ):
            op = self.eat().val
            mods = self._parse_bin_modifiers()
            right = self.parse_add()
            left = ("binop", op, mods, left, right)
        return left

    def parse_add(self):
        left = self.parse_mul()
        while self.cur().kind in ("+", "-"):
            op = self.eat().val
            mods = self._parse_bin_modifiers()
            right = self.parse_mul()
            left = ("binop", op, mods, left, right)
        return left

    def parse_mul(self):
        left = self.parse_unary()
        while self.cur().kind in ("*", "/"):
            op = self.eat().val
            mods = self._parse_bin_modifiers()
            right = self.parse_unary()
            left = ("binop", op, mods, left, right)
        return left

    def parse_unary(self):
        if self.cur().kind in ("+", "-"):
            op = self.eat().val
            return ("unary", op, self.parse_unary())
        return self.parse_postfix()

    def parse_postfix(self):
        node = self.parse_primary()
        while self.cur().kind == "[":
            self.eat("[")
            dur_tok = self.eat("DUR")
            dur_s = parse_duration(dur_tok.val)
            step_s = None
            if self.cur().kind == ":":
                self.eat(":")
                if self.cur().kind == "DUR":
                    step_s = parse_duration(self.eat("DUR").val)
            self.eat("]")
            if step_s is None and node[0] == "selector":
                node = ("matrix_selector", node[1], node[2], dur_s)
            else:
                node = ("subquery", node, dur_s, step_s or 1.0)
        return node

    def parse_primary(self):
        t = self.cur()
        if t.kind == "NUM":
            self.eat("NUM")
            return ("number", float(t.val))
        if t.kind == "(":
            self.eat("(")
            inner = self.parse_or()
            self.eat(")")
            return inner
        if t.kind == "IDENT":
            ident = t.val
            # Aggregations
            if ident in ("sum", "min", "max", "count", "avg"):
                # Could have by/without before or after (...)
                self.eat("IDENT")
                grouping_kind = None
                grouping_labels = []
                if self.cur().kind == "KW" and self.cur().val in ("by", "without"):
                    grouping_kind = self.eat("KW").val
                    grouping_labels = self._parse_label_list()
                self.eat("(")
                arg = self.parse_or()
                self.eat(")")
                if grouping_kind is None and self.cur().kind == "KW" and self.cur().val in ("by", "without"):
                    grouping_kind = self.eat("KW").val
                    grouping_labels = self._parse_label_list()
                return ("aggr", ident, grouping_kind, grouping_labels, arg)
            # Function call
            if self.peek().kind == "(":
                self.eat("IDENT")
                self.eat("(")
                args = []
                while self.cur().kind != ")":
                    args.append(self.parse_or())
                    if self.cur().kind == ",":
                        self.eat(",")
                    else:
                        break
                self.eat(")")
                return ("call", ident, args)
            # Vector selector
            self.eat("IDENT")
            matchers = []
            if self.cur().kind == "{":
                matchers = self._parse_matchers()
            return ("selector", ident, matchers)
        if t.kind == "{":
            matchers = self._parse_matchers()
            return ("selector", None, matchers)
        raise SyntaxError(f"unexpected token {t.kind} ({t.val!r}) at {t.pos}")

    def _parse_matchers(self):
        self.eat("{")
        matchers = []
        while self.cur().kind != "}":
            lbl = self.eat("IDENT").val
            op_tok = self.cur()
            if op_tok.kind == "=" or (op_tok.kind == "OP" and op_tok.val in ("!=", "=~", "!~")):
                op = self.eat().val
            else:
                raise SyntaxError(f"expected matcher operator, got {op_tok.val!r} at {op_tok.pos}")
            val = self.eat("STR").val
            compiled = re.compile(f"(?:{val})") if op in ("=~", "!~") else None
            matchers.append((lbl, op, val, compiled))
            if self.cur().kind == ",":
                self.eat(",")
            else:
                break
        self.eat("}")
        return matchers


def parse_promql(expr):
    return PromQLParser(tokenize_promql(expr)).parse()


# ---------------------------------------------------------------------------
# PromQL Evaluator
# ---------------------------------------------------------------------------

def _match_labels(labels_dict, matchers):
    for lbl, op, val, regex in matchers:
        actual = labels_dict.get(lbl, "")
        if op == "=":
            if actual != val:
                return False
        elif op == "!=":
            if actual == val:
                return False
        elif op == "=~":
            if regex.fullmatch(actual) is None:
                return False
        elif op == "!~":
            if regex.fullmatch(actual) is not None:
                return False
    return True


def _match_key(label_set, match_kind, match_labels):
    d = dict(label_set)
    d.pop("__name__", None)
    if match_kind == "on":
        return frozenset((k, d[k]) for k in match_labels if k in d)
    if match_kind == "ignoring":
        ign = set(match_labels)
        return frozenset((k, v) for k, v in d.items() if k not in ign)
    return frozenset(d.items())


def _drop_name(label_set):
    return frozenset((k, v) for k, v in label_set if k != "__name__")


def _apply_cmp(op, a, b):
    if op == "==":
        return a == b
    if op == "!=":
        return a != b
    if op == "<":
        return a < b
    if op == "<=":
        return a <= b
    if op == ">":
        return a > b
    if op == ">=":
        return a >= b
    raise ValueError(op)


def _apply_arith(op, a, b):
    if op == "+":
        return a + b
    if op == "-":
        return a - b
    if op == "*":
        return a * b
    if op == "/":
        if b == 0.0:
            return math.copysign(math.inf, a) if a != 0.0 else math.nan
        return a / b
    raise ValueError(op)


def _linreg(points):
    """Return (slope, intercept_at_t0) where t is relative to first point."""
    n = len(points)
    if n < 2:
        return None
    t0 = points[0][0]
    sx = sy = sxx = sxy = 0.0
    for t, v in points:
        x = t - t0
        sx += x
        sy += v
        sxx += x * x
        sxy += x * v
    denom = n * sxx - sx * sx
    if denom == 0.0:
        return (0.0, sy / n, t0)
    slope = (n * sxy - sx * sy) / denom
    intercept = (sy - slope * sx) / n
    return (slope, intercept, t0)


def eval_ast(node, t_eval, snapshot, history):
    """
    Evaluate AST at timestamp t_eval.
    snapshot: dict (metric, label_frozenset) -> float for active series at t_eval
    history:  dict (metric, label_frozenset) -> list/deque of (ts, float)
    Returns either ("scalar", float) or ("vector", [(label_frozenset, float), ...]).
    """
    kind = node[0]

    if kind == "number":
        return ("scalar", node[1])

    if kind == "unary":
        op, sub = node[1], node[2]
        rk, rv = eval_ast(sub, t_eval, snapshot, history)
        sign = -1.0 if op == "-" else 1.0
        if rk == "scalar":
            return ("scalar", sign * rv)
        return ("vector", [(lbls, sign * v) for lbls, v in rv])

    if kind == "selector":
        _, metric, matchers = node
        out = []
        for (mname, lbls), val in snapshot.items():
            if metric is not None and mname != metric:
                continue
            d = dict(lbls)
            d["__name__"] = mname
            if _match_labels(d, matchers):
                out.append((_drop_name(lbls), val))
        return ("vector", out)

    if kind == "matrix_selector":
        _, metric, matchers, dur_s = node
        t_start = t_eval - dur_s
        out = []
        for (mname, lbls), pts in history.items():
            if metric is not None and mname != metric:
                continue
            d = dict(lbls)
            d["__name__"] = mname
            if not _match_labels(d, matchers):
                continue
            win = [(ts, v) for ts, v in pts if t_start <= ts <= t_eval]
            if win:
                out.append((_drop_name(lbls), win))
        return ("matrix", out)

    if kind == "subquery":
        _, inner, dur_s, step_s = node
        t_start = t_eval - dur_s
        # Build step grid ending at t_eval aligned to step_s
        steps = []
        cur = t_eval - math.floor((t_eval - t_start) / step_s) * step_s
        while cur <= t_eval + 1e-9:
            steps.append(cur)
            cur += step_s
        # Collect per-label-set time series from history by evaluating inner at each step
        # Build snapshots from history at each step
        by_lbl = {}
        for ts in steps:
            step_snap = {}
            for key, pts in history.items():
                # Find latest sample in (ts - 300, ts]
                best = None
                for pts_t, pts_v in reversed(pts):
                    if pts_t <= ts + 1e-6:
                        if ts - pts_t <= 10.0:
                            best = pts_v
                        break
                if best is not None:
                    step_snap[key] = best
            rk, rv = eval_ast(inner, ts, step_snap, history)
            if rk == "vector":
                for lbls, val in rv:
                    by_lbl.setdefault(lbls, []).append((ts, val))
        return ("matrix", list(by_lbl.items()))

    if kind == "aggr":
        _, op, gkind, glabels, inner = node
        rk, rv = eval_ast(inner, t_eval, snapshot, history)
        if rk != "vector":
            raise ValueError(f"aggregation {op} expects vector, got {rk}")
        groups = {}
        gset = set(glabels)
        for lbls, val in rv:
            if gkind == "by":
                key = frozenset((k, v) for k, v in lbls if k in gset)
            elif gkind == "without":
                key = frozenset((k, v) for k, v in lbls if k not in gset)
            else:
                key = frozenset()
            groups.setdefault(key, []).append(val)
        out = []
        for key, vals in groups.items():
            if not vals:
                continue
            if op == "sum":
                agg = sum(vals)
            elif op == "min":
                agg = min(vals)
            elif op == "max":
                agg = max(vals)
            elif op == "count":
                agg = float(len(vals))
            elif op == "avg":
                agg = sum(vals) / len(vals)
            else:
                raise ValueError(op)
            out.append((key, agg))
        return ("vector", out)

    if kind == "call":
        _, fname, args = node
        if fname == "abs":
            rk, rv = eval_ast(args[0], t_eval, snapshot, history)
            if rk == "scalar":
                return ("scalar", abs(rv))
            return ("vector", [(lbls, abs(v)) for lbls, v in rv])
        if fname == "time":
            return ("scalar", float(t_eval))
        if fname == "clamp_min":
            rk, rv = eval_ast(args[0], t_eval, snapshot, history)
            mk, mv = eval_ast(args[1], t_eval, snapshot, history)
            if mk != "scalar":
                raise ValueError("clamp_min min must be scalar")
            if rk == "scalar":
                return ("scalar", max(rv, mv))
            return ("vector", [(lbls, max(v, mv)) for lbls, v in rv])
        if fname == "increase":
            rk, rv = eval_ast(args[0], t_eval, snapshot, history)
            if rk != "matrix":
                raise ValueError("increase expects range vector")
            dur_s = args[0][3] if args[0][0] == "matrix_selector" else 60.0
            out = []
            for lbls, pts in rv:
                if len(pts) < 2:
                    continue
                total = 0.0
                prev_v = pts[0][1]
                for _, v in pts[1:]:
                    if v >= prev_v:
                        total += v - prev_v
                    else:
                        # Counter reset
                        total += v
                    prev_v = v
                span = pts[-1][0] - pts[0][0]
                if span > 0 and dur_s > span:
                    # Prometheus-style bounded extrapolation when window is only partially filled
                    avg_step = span / (len(pts) - 1)
                    extrap_span = min(dur_s, span + avg_step)
                    total = total * (extrap_span / span)
                out.append((lbls, total))
            return ("vector", out)
        if fname == "deriv":
            rk, rv = eval_ast(args[0], t_eval, snapshot, history)
            if rk != "matrix":
                raise ValueError("deriv expects range vector")
            out = []
            for lbls, pts in rv:
                lr = _linreg(pts)
                if lr is not None:
                    out.append((lbls, lr[0]))
            return ("vector", out)
        if fname == "predict_linear":
            rk, rv = eval_ast(args[0], t_eval, snapshot, history)
            tk, tv = eval_ast(args[1], t_eval, snapshot, history)
            if rk != "matrix" or tk != "scalar":
                raise ValueError("predict_linear expects (range_vec, scalar)")
            out = []
            for lbls, pts in rv:
                lr = _linreg(pts)
                if lr is not None:
                    slope, intercept, t0 = lr
                    x_pred = (t_eval + tv) - t0
                    out.append((lbls, intercept + slope * x_pred))
            return ("vector", out)
        if fname == "vector":
            if len(args) != 1:
                raise ValueError("vector expects 1 scalar argument")
            sk, sv = eval_ast(args[0], t_eval, snapshot, history)
            if sk != "scalar":
                raise ValueError("vector expects scalar argument")
            return ("vector", [(frozenset(), float(sv))])
        raise ValueError(f"unsupported PromQL function: {fname}")

    if kind == "binop":
        _, op, mods, left_ast, right_ast = node
        lk, lv = eval_ast(left_ast, t_eval, snapshot, history)
        rk, rv = eval_ast(right_ast, t_eval, snapshot, history)

        is_cmp = op in ("==", "!=", "<", "<=", ">", ">=")
        is_arith = op in ("+", "-", "*", "/")
        is_set = op in ("and", "or", "unless")

        if lk == "scalar" and rk == "scalar":
            if is_arith:
                return ("scalar", _apply_arith(op, lv, rv))
            if is_cmp:
                return ("scalar", 1.0 if _apply_cmp(op, lv, rv) else 0.0)
            raise ValueError(f"set op {op} not valid on two scalars")

        if lk == "vector" and rk == "scalar":
            out = []
            for lbls, val in lv:
                if is_arith:
                    out.append((lbls, _apply_arith(op, val, rv)))
                elif is_cmp:
                    ok = _apply_cmp(op, val, rv)
                    if mods["bool"]:
                        out.append((lbls, 1.0 if ok else 0.0))
                    elif ok:
                        out.append((lbls, val))
            return ("vector", out)

        if lk == "scalar" and rk == "vector":
            out = []
            for lbls, val in rv:
                if is_arith:
                    out.append((lbls, _apply_arith(op, lv, val)))
                elif is_cmp:
                    ok = _apply_cmp(op, lv, val)
                    if mods["bool"]:
                        out.append((lbls, 1.0 if ok else 0.0))
                    elif ok:
                        out.append((lbls, val))
            return ("vector", out)

        # Vector-to-vector
        mk = mods["match_kind"]
        ml = mods["match_labels"]
        right_map = {}
        for rlbls, rval in rv:
            k = _match_key(rlbls, mk, ml)
            right_map.setdefault(k, []).append((rlbls, rval))

        if is_set:
            if op == "and":
                out = [(llbls, lval) for llbls, lval in lv if _match_key(llbls, mk, ml) in right_map]
                return ("vector", out)
            if op == "unless":
                out = [(llbls, lval) for llbls, lval in lv if _match_key(llbls, mk, ml) not in right_map]
                return ("vector", out)
            if op == "or":
                seen_keys = set()
                out = []
                for llbls, lval in lv:
                    seen_keys.add(_match_key(llbls, mk, ml))
                    out.append((llbls, lval))
                for rlbls, rval in rv:
                    if _match_key(rlbls, mk, ml) not in seen_keys:
                        out.append((rlbls, rval))
                return ("vector", out)

        out = []
        for llbls, lval in lv:
            k = _match_key(llbls, mk, ml)
            rmatches = right_map.get(k)
            if not rmatches:
                continue
            for rlbls, rval in rmatches:
                # One-to-one default (or group_left / group_right)
                out_lbls = llbls
                if mods["group"] == "group_left":
                    rd = dict(rlbls)
                    ld = dict(llbls)
                    for gl in mods["group_labels"]:
                        if gl in rd:
                            ld[gl] = rd[gl]
                    out_lbls = frozenset(ld.items())
                elif mods["group"] == "group_right":
                    rd = dict(rlbls)
                    ld = dict(llbls)
                    for gl in mods["group_labels"]:
                        if gl in ld:
                            rd[gl] = ld[gl]
                    out_lbls = frozenset(rd.items())
                if is_arith:
                    out.append((out_lbls, _apply_arith(op, lval, rval)))
                elif is_cmp:
                    ok = _apply_cmp(op, lval, rval)
                    if mods["bool"]:
                        out.append((out_lbls, 1.0 if ok else 0.0))
                    elif ok:
                        out.append((out_lbls, lval))
        return ("vector", out)

    raise ValueError(f"unknown AST node: {node!r}")


# ---------------------------------------------------------------------------
# Scraper & Rule Evaluator Engine
# ---------------------------------------------------------------------------

def render_template(tmpl, labels, val):
    if not tmpl:
        return ""
    def _sub(m):
        expr = m.group(1).strip()
        if expr == "$value":
            if float(val).is_integer():
                return str(int(val))
            return f"{val:g}"
        if expr.startswith("$labels."):
            k = expr[len("$labels."):]
            return labels.get(k, "")
        return m.group(0)
    return re.sub(r"\{\{\s*([^}]+?)\s*\}\}", _sub, tmpl)


class LocalEvaluator:
    def __init__(self, rules_path, file_sd_path, interval_s=1.0):
        self.rules_path = rules_path
        self.file_sd_path = file_sd_path
        self.interval_s = interval_s
        self.lock = threading.Lock()
        self.history = {}  # (metric, label_frozenset) -> deque[(t, val)]
        self.rules = self._load_rules(rules_path)
        self.active = {}  # (alertname, label_frozenset) -> dict
        self.alerts_snapshot = []
        self.targets_snapshot = []
        self.ready = False
        self.stop_ev = threading.Event()
        self.pool = ThreadPoolExecutor(max_workers=8)

    def _load_rules(self, path):
        doc = load_yaml(path)
        parsed = []
        for grp in doc.get("groups", []):
            for rule in grp.get("rules", []):
                aname = rule.get("alert")
                if not aname:
                    continue
                for_s = parse_duration(rule.get("for", "0s"))
                ast = parse_promql(rule["expr"])
                parsed.append({
                    "group": grp.get("name", "default"),
                    "alert": aname,
                    "expr": rule["expr"],
                    "ast": ast,
                    "for_s": for_s,
                    "labels": dict(rule.get("labels") or {}),
                    "annotations": dict(rule.get("annotations") or {}),
                })
        return parsed

    def _read_targets(self):
        try:
            with open(self.file_sd_path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
        except Exception:
            return []
        targets = []
        for entry in data:
            base_labels = dict(entry.get("labels") or {})
            base_labels.setdefault("job", "tsdb")
            for tgt in entry.get("targets") or []:
                lbls = dict(base_labels)
                lbls["instance"] = tgt
                targets.append((tgt, lbls))
        return targets

    def _scrape_one(self, tgt, base_labels):
        url = f"http://{tgt}/metrics"
        try:
            with urllib.request.urlopen(url, timeout=0.8) as resp:
                if resp.status != 200:
                    return (tgt, base_labels, False, [])
                body = resp.read().decode("utf-8", errors="replace")
            samples = parse_prom_text(body, base_labels)
            return (tgt, base_labels, True, samples)
        except Exception:
            return (tgt, base_labels, False, [])

    def tick(self):
        now = time.time()
        targets = self._read_targets()
        results = list(self.pool.map(lambda t: self._scrape_one(t[0], t[1]), targets))

        snapshot = {}
        active_targets = []
        for tgt, base_labels, ok, samples in results:
            up_lbls = frozenset(base_labels.items())
            snapshot[("up", up_lbls)] = 1.0 if ok else 0.0
            active_targets.append({
                "labels": dict(base_labels),
                "scrapeUrl": f"http://{tgt}/metrics",
                "health": "up" if ok else "down",
            })
            if ok:
                for metric, lbls, val in samples:
                    snapshot[(metric, lbls)] = val

        with self.lock:
            cutoff = now - 3600.0
            for key, val in snapshot.items():
                dq = self.history.get(key)
                if dq is None:
                    dq = deque()
                    self.history[key] = dq
                dq.append((now, val))
                while dq and dq[0][0] < cutoff:
                    dq.popleft()

            next_active = {}
            out_alerts = []
            for rule in self.rules:
                aname = rule["alert"]
                try:
                    rk, rv = eval_ast(rule["ast"], now, snapshot, self.history)
                except Exception as exc:
                    print(f"eval_local: rule {aname!r} eval error: {exc}", file=sys.stderr)
                    continue
                if rk != "vector":
                    continue
                for lbls, val in rv:
                    merged_lbls = dict(lbls)
                    merged_lbls["alertname"] = aname
                    for lk, lv in rule["labels"].items():
                        merged_lbls[lk] = lv
                    state_key = (aname, frozenset(merged_lbls.items()))
                    prev = self.active.get(state_key)
                    if prev is None:
                        active_at = now
                    else:
                        active_at = prev["active_at"]
                    state = "firing" if (now - active_at) >= rule["for_s"] else "pending"
                    ann = {k: render_template(v, merged_lbls, val) for k, v in rule["annotations"].items()}
                    rec = {
                        "active_at": active_at,
                        "labels": merged_lbls,
                        "annotations": ann,
                        "state": state,
                        "activeAt": datetime.fromtimestamp(active_at, tz=timezone.utc).isoformat(),
                        "value": str(val),
                    }
                    next_active[state_key] = rec
                    out_alerts.append({
                        "labels": merged_lbls,
                        "annotations": ann,
                        "state": state,
                        "activeAt": rec["activeAt"],
                        "value": rec["value"],
                    })
            self.active = next_active
            self.alerts_snapshot = out_alerts
            self.targets_snapshot = active_targets
            self.ready = True

    def run_loop(self, parent_pid=None, on_stop=None):
        while not self.stop_ev.is_set():
            if parent_pid and os.getppid() != parent_pid:
                self.stop_ev.set()
                if on_stop is not None:
                    on_stop()
                break
            t0 = time.monotonic()
            try:
                self.tick()
            except Exception as exc:
                print(f"eval_local: tick error: {exc}", file=sys.stderr)
            elapsed = time.monotonic() - t0
            wait_s = max(0.05, self.interval_s - elapsed)
            self.stop_ev.wait(wait_s)


class ReusableTCPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def make_handler(evaluator):
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def _send_json(self, code, obj):
            body = json.dumps(obj).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            path = self.path.split("?", 1)[0]
            if path == "/-/ready":
                with evaluator.lock:
                    rdy = evaluator.ready
                if rdy:
                    msg = b"Prometheus Server is Ready.\n"
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(msg)))
                    self.end_headers()
                    self.wfile.write(msg)
                else:
                    msg = b"Service Unavailable\n"
                    self.send_response(503)
                    self.send_header("Content-Length", str(len(msg)))
                    self.end_headers()
                    self.wfile.write(msg)
                return
            if path == "/api/v1/alerts":
                with evaluator.lock:
                    alerts = list(evaluator.alerts_snapshot)
                self._send_json(200, {"status": "success", "data": {"alerts": alerts}})
                return
            if path == "/api/v1/rules":
                with evaluator.lock:
                    alerts = list(evaluator.alerts_snapshot)
                groups = {}
                for r in evaluator.rules:
                    g = groups.setdefault(r["group"], [])
                    ralerts = [a for a in alerts if a["labels"].get("alertname") == r["alert"]]
                    g.append({
                        "name": r["alert"],
                        "query": r["expr"],
                        "type": "alerting",
                        "health": "ok",
                        "alerts": ralerts,
                    })
                self._send_json(200, {
                    "status": "success",
                    "data": {"groups": [{"name": k, "rules": v} for k, v in groups.items()]},
                })
                return
            if path == "/api/v1/targets":
                with evaluator.lock:
                    targets = list(evaluator.targets_snapshot)
                self._send_json(200, {"status": "success", "data": {"activeTargets": targets}})
                return
            self.send_response(404)
            self.end_headers()

    return Handler


def main():
    ap = argparse.ArgumentParser(description="Local Prometheus alert evaluator & rules scaler")
    ap.add_argument("--scale-rules", nargs=3, metavar=("RULES_IN", "SCALE_TXT", "RULES_OUT"),
                    help="Write scaled rules YAML and exit")
    ap.add_argument("--rules", help="Scaled rules YAML path")
    ap.add_argument("--file-sd", help="Prometheus file_sd JSON path")
    ap.add_argument("--port-file", help="Write bound HTTP port to this file")
    ap.add_argument("--interval", type=float, default=1.0, help="Scrape & eval interval in seconds")
    ap.add_argument("--exit-with-parent", type=int, default=0, help="Exit if parent PID changes")
    args = ap.parse_args()

    if args.scale_rules:
        n = scale_rules_file(*args.scale_rules)
        print(f"eval_local: scaled {n} rules -> {args.scale_rules[2]}")
        return 0

    if not args.rules or not args.file_sd:
        ap.error("--rules and --file-sd are required in server mode")

    if args.exit_with_parent and os.getppid() != args.exit_with_parent:
        print(f"eval_local: parent {args.exit_with_parent} already exited", file=sys.stderr)
        return 1

    evaluator = LocalEvaluator(args.rules, args.file_sd, interval_s=args.interval)
    srv = ReusableTCPServer(("127.0.0.1", 0), make_handler(evaluator))
    port = srv.server_address[1]

    def _shutdown_srv():
        threading.Thread(target=srv.shutdown, daemon=True).start()

    def _handle_sigterm(signum, frame):
        evaluator.stop_ev.set()
        _shutdown_srv()

    signal.signal(signal.SIGTERM, _handle_sigterm)

    worker = threading.Thread(
        target=evaluator.run_loop,
        args=(args.exit_with_parent or None, _shutdown_srv),
        daemon=True,
    )
    worker.start()

    # Wait for first scrape/eval tick before writing port-file so caller sees ready evaluator
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        with evaluator.lock:
            if evaluator.ready:
                break
        time.sleep(0.05)

    if args.port_file:
        tmp = f"{args.port_file}.tmp.{os.getpid()}"
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(f"{port} {os.getpid()}\n")
        os.replace(tmp, args.port_file)

    try:
        srv.serve_forever(poll_interval=0.25)
    except KeyboardInterrupt:
        pass
    finally:
        evaluator.stop_ev.set()
        srv.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
