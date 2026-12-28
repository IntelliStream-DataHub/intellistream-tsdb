# SPDX-License-Identifier: Apache-2.0
"""Compares the signatures of a type stub with those of the built module; the tests of both packages use it."""

import ast
import inspect

KIND = inspect.Parameter


def _default(node):
    if node is None:
        return KIND.empty
    try:
        return ast.literal_eval(node)
    except ValueError:
        return ast.unparse(node)


def _stub_params(fn, method):
    a = fn.args
    pos = a.posonlyargs + a.args
    kinds = [KIND.POSITIONAL_ONLY] * len(a.posonlyargs) + [KIND.POSITIONAL_OR_KEYWORD] * len(a.args)
    defaults = [None] * (len(pos) - len(a.defaults)) + a.defaults
    out = [(p.arg, k, _default(d)) for p, k, d in zip(pos, kinds, defaults)]
    if method:
        out = out[1:]  # self or cls
    if a.vararg:
        out.append(("*", KIND.VAR_POSITIONAL, KIND.empty))
    out += [(p.arg, KIND.KEYWORD_ONLY, _default(d)) for p, d in zip(a.kwonlyargs, a.kw_defaults)]
    if a.kwarg:
        out.append(("**", KIND.VAR_KEYWORD, KIND.empty))
    return out


def _runtime_params(obj, bound):
    out = []
    for i, p in enumerate(inspect.signature(obj).parameters.values()):
        if i == 0 and bound:
            continue  # self
        name = {KIND.VAR_POSITIONAL: "*", KIND.VAR_KEYWORD: "**"}.get(p.kind, p.name)
        out.append((name, p.kind, p.default))
    return out


def _same(stub, runtime):
    """PyO3 writes a default that is no literal (a constant, isize::MAX) as `...`: any default of the stub will do."""
    return len(stub) == len(runtime) and all(
        # the text, as False == 0
        s[:2] == r[:2] and (s[2] is not KIND.empty if r[2] is ... else repr(s[2]) == repr(r[2]))
        for s, r in zip(stub, runtime)
    )


def _show(params):
    out = [n + ("" if k != KIND.KEYWORD_ONLY else " (keyword)") + ("" if d is KIND.empty else f" = {d!r}")
           for n, k, d in params]
    return "(" + ", ".join(out) + ")"


def signature_differences(module, stub_text):
    """Every function, method and constructor whose arguments (names, order, kinds, defaults) are not the same in the
    stub as in the module, one line each, and how many were compared."""
    bad, todo = [], []  # (name, the stub's def, the object, its def has self or cls, the object's signature has self)
    for node in ast.parse(stub_text).body:
        if isinstance(node, ast.FunctionDef):
            todo.append((node.name, node, getattr(module, node.name), False, False))
        elif isinstance(node, ast.ClassDef) and hasattr(module, node.name):
            cls = getattr(module, node.name)
            for f in node.body:
                if not isinstance(f, ast.FunctionDef):
                    continue
                deco = {getattr(d, "id", None) for d in f.decorator_list}
                if f.name == "__new__":
                    todo.append((f"{node.name}()", f, cls, True, False))
                elif not f.name.startswith("_") and not deco & {"property", "overload"}:
                    static = "staticmethod" in deco
                    todo.append((f"{node.name}.{f.name}", f, getattr(cls, f.name), not static, not static))
    for name, fn, obj, method, bound in todo:
        stub, runtime = _stub_params(fn, method), _runtime_params(obj, bound)
        if not _same(stub, runtime):
            bad.append(f"{name}: the stub has {_show(stub)}, the module {_show(runtime)}")
    return bad, len(todo)
