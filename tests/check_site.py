#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Checks the GitHub Pages site in site/, so that it cannot rot quietly.

    python3 tests/check_site.py          # check (make test runs this)
    python3 tests/check_site.py --fix    # copy every code block from its source again

What it checks, with the Python standard library only:

- Every HTML page is well formed: every element that is not void is closed, in order, and no id is used twice.
- Every internal link (href, src) points at a file inside site/ that exists, and a #fragment at an id that exists.
- Every code block on the site is a copy of its source: <code data-src="..."> names it, and its text must be
  that source exactly. The sources are the programs and READMEs the test suites run (examples/*.c,
  client/rust/examples/*.rs, the Python and Java README sections their tests execute or compile, the README's
  quick start), so a change there fails this check until the site is updated (--fix does it). A <pre> without
  a data-src is refused: code on the site comes from somewhere a test looks at.
    data-src="PATH"              the whole file
    data-src="PATH#Heading"      a Markdown file: the first fenced block in the code's language (the class
                                 language-X, or data-lang) after the heading that starts with that text;
                                 data-block="N" takes the Nth such block instead
    data-src="PATH#L10-L20"      lines 10 to 20 of the file, with their common indentation removed
    data-src="PATH#@A..B"        from the line that starts with A up to the next line that starts with B (which
                                 survives edits elsewhere in the file, unlike a line range)
- Every number in a benchmark chart's table (<td data-v>) appears in the results file the table names
  (data-source), so a chart cannot show a number the published results do not have.
- The scripts in site/assets have no syntax errors (node --check, when node is installed).
- In a browser, when one is installed: the language tabs work and remember the choice (headless Chromium), the
  multi-version Pages build (tools/build-pages.py) and top-nav version dropdown + archived-version banner work
  (headless Chromium), and real pointer clicks reach the tabs and the sidebar links in Firefox (tests/firefox-clicks.mjs,
  WebDriver BiDi).
- The README's benchmark charts (docs/img/bench-*.svg) are exactly what tools/readme-charts.py draws from
  tools/readme-charts.json, and every number in that file appears in BENCHMARKS.md's summary or memory tables.
"""

import html
import html.parser
import os
import re
import shutil
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SITE = os.path.join(ROOT, "site")
VOID = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "source", "track", "wbr"}
# SVG shapes are written self-closed (<path ... />); the parser reports those through handle_startendtag.

errors = []


def err(path, msg):
    errors.append(f"{os.path.relpath(path, ROOT)}: {msg}")


class Page(html.parser.HTMLParser):
    def __init__(self, path):
        super().__init__(convert_charrefs=True)
        self.path = path
        self.stack = []
        self.ids = set()
        self.links = []
        self.pre_open = None

    def handle_starttag(self, tag, attrs):
        self._attrs(tag, attrs)
        if tag not in VOID:
            self.stack.append((tag, self.getpos()[0]))
        if tag == "pre":
            self.pre_open = self.getpos()[0]
        if tag == "code" and self.pre_open is not None and "data-src" not in dict(attrs):
            err(self.path, f"line {self.getpos()[0]}: a code block without data-src")

    def handle_startendtag(self, tag, attrs):
        self._attrs(tag, attrs)

    def _attrs(self, tag, attrs):
        a = dict(attrs)
        if a.get("id"):
            if a["id"] in self.ids:
                err(self.path, f"line {self.getpos()[0]}: id {a['id']!r} used twice")
            self.ids.add(a["id"])
        for k in ("href", "src"):
            if a.get(k) is not None:
                self.links.append((a[k], self.getpos()[0]))

    def handle_endtag(self, tag):
        if tag in VOID:
            return
        if not self.stack:
            err(self.path, f"line {self.getpos()[0]}: </{tag}> closes nothing")
            return
        top, line = self.stack.pop()
        if top != tag:
            err(self.path, f"line {self.getpos()[0]}: </{tag}> closes <{top}> of line {line}")
            self.stack.append((top, line))
            # pop to the matching tag, if any, so one mistake is reported once
            for i in range(len(self.stack) - 1, -1, -1):
                if self.stack[i][0] == tag:
                    del self.stack[i:]
                    break
        if tag == "pre":
            self.pre_open = None

    def close(self):
        super().close()
        for tag, line in self.stack:
            err(self.path, f"<{tag}> of line {line} is never closed")


def pages():
    for d, _, files in os.walk(SITE):
        for f in sorted(files):
            if f.endswith(".html"):
                yield os.path.join(d, f)


def source_text(spec, lang, block, page):
    path, _, frag = spec.partition("#")
    full = os.path.join(ROOT, path)
    if not os.path.isfile(full):
        err(page, f"data-src {spec!r}: no such file")
        return None
    with open(full, encoding="utf-8") as f:
        text = f.read()
    # the SPDX line is a header of the file, not code to show: line numbers (data-src ...#L10-L20) count without it
    head = text.split("\n", 2)
    for i in range(min(2, len(head) - 1)):
        if "SPDX-License-Identifier:" in head[i]:
            del head[i]
            text = "\n".join(head)
            break
    if not frag:
        return text.rstrip("\n")
    m = re.fullmatch(r"L(\d+)-L(\d+)", frag)
    t = re.fullmatch(r"@(.+?)\.\.(.+)", frag)
    if t:  # from the line that starts with the first text up to the next line that starts with the second
        lines = text.split("\n")
        a = next((i for i, x in enumerate(lines) if x.startswith(t.group(1))), None)
        b = next((i for i, x in enumerate(lines) if a is not None and i > a and x.startswith(t.group(2))), None)
        if a is None or b is None:
            err(page, f"data-src {spec!r}: no lines from {t.group(1)!r} to {t.group(2)!r}")
            return None
        return "\n".join(lines[a:b]).rstrip("\n")
    if m:
        lines = text.split("\n")[int(m.group(1)) - 1 : int(m.group(2))]
        pad = min((len(x) - len(x.lstrip()) for x in lines if x.strip()), default=0)
        return "\n".join(x[pad:] for x in lines).rstrip("\n")
    lines = text.split("\n")
    start, fenced = None, False
    for i, x in enumerate(lines):
        if x.strip().startswith("```"):
            fenced = not fenced  # a "# comment" in a shell block is not a heading
        elif not fenced and re.match(r"#+ ", x) and x.split(" ", 1)[1].startswith(frag):
            start = i
            break
    if start is None:
        err(page, f"data-src {spec!r}: no heading starting with {frag!r}")
        return None
    if not lang:
        err(page, f"data-src {spec!r}: the code needs a language (class language-X or data-lang)")
        return None
    want = "" if lang == "plain" else lang  # data-lang="plain": a fence with no language (program output)
    n = 0
    i = start + 1
    while i < len(lines):
        s = lines[i].strip()
        if s.startswith("```"):
            pad = len(lines[i]) - len(lines[i].lstrip())
            j = i + 1
            while j < len(lines) and lines[j].strip() != "```":
                j += 1
            if s[3:] == want:
                n += 1
                if n == block:
                    return "\n".join(x[pad:] for x in lines[i + 1 : j]).rstrip("\n")
            i = j
        i += 1
    err(page, f"data-src {spec!r}: no block {block} of ```{lang} after that heading")
    return None


CODE = re.compile(r"(<code\b([^>]*)>)(.*?)(</code>)", re.S)


def attr(attrs, name):
    m = re.search(r'\b' + name + r'="([^"]*)"', attrs)
    return html.unescape(m.group(1)) if m else None


def check_code(page, raw, fix):
    changed = False

    def one(m):
        nonlocal changed
        attrs = m.group(2)
        spec = attr(attrs, "data-src")
        if spec is None:
            return m.group(0)
        cls = attr(attrs, "class") or ""
        lm = re.search(r"\blanguage-(\w+)", cls)
        lang = attr(attrs, "data-lang") or (lm.group(1) if lm else None)
        block = int(attr(attrs, "data-block") or 1)
        want = source_text(spec, lang, block, page)
        if want is None:
            return m.group(0)
        have = html.unescape(m.group(3)).rstrip("\n")
        if have == want:
            return m.group(0)
        if fix:
            changed = True
            return m.group(1) + html.escape(want, quote=False) + m.group(4)
        line = raw.count("\n", 0, m.start()) + 1
        err(page, f"line {line}: the code block differs from {spec} (run python3 tests/check_site.py --fix)")
        return m.group(0)

    out = CODE.sub(one, raw)
    if changed:
        with open(page, "w", encoding="utf-8") as f:
            f.write(out)
        print(f"updated {os.path.relpath(page, ROOT)}")
    return out


TABLE = re.compile(r'<table\b[^>]*class="[^"]*\bchart-data\b[^"]*"[^>]*>.*?</table>', re.S)


def check_numbers(page, raw):
    for t in TABLE.finditer(raw):
        line = raw.count("\n", 0, t.start()) + 1
        src = re.search(r'data-source="([^"]*)"', t.group(0)[: t.group(0).index(">")])
        if not src:
            err(page, f"line {line}: a chart table without data-source")
            continue
        full = os.path.join(ROOT, src.group(1))
        if not os.path.isfile(full):
            err(page, f"line {line}: data-source {src.group(1)!r}: no such file")
            continue
        with open(full, encoding="utf-8") as f:
            results = f.read()
        for cell in re.finditer(r"<td\b[^>]*\bdata-v=\"([^\"]*)\"[^>]*>(.*?)</td>", t.group(0), re.S):
            shown = re.sub(r"<[^>]+>", "", cell.group(2))
            num = re.match(r"\s*([\d][\d,.]*)", shown)
            if not num:
                err(page, f"line {line}: chart cell {shown!r} does not start with its number")
                continue
            n = num.group(1).rstrip(".,")
            if float(n.replace(",", "")) != float(cell.group(1)):
                err(page, f"line {line}: chart cell {shown!r} shows another number than data-v={cell.group(1)}")
            if not re.search(r"(?<![\d.,])" + re.escape(n) + r"(?![\d])", results):
                err(page, f"line {line}: chart number {n} is not in {src.group(1)}")


def check_links(page, parser, ids_of):
    for link, line in parser.links:
        if re.match(r"[a-z][a-z0-9+.-]*:", link) or link.startswith("//"):
            continue  # an outside URL (https:, mailto:, data:): not checked here
        target, _, frag = link.partition("#")
        dest = page if not target else os.path.normpath(os.path.join(os.path.dirname(page), target))
        if target.endswith("/") or os.path.isdir(dest):
            dest = os.path.join(dest, "index.html")
        if not dest.startswith(SITE + os.sep):
            err(page, f"line {line}: {link!r} leaves site/ (link to the repository on GitHub instead)")
            continue
        if not os.path.isfile(dest):
            err(page, f"line {line}: {link!r}: no such file")
            continue
        if frag and dest.endswith(".html") and frag not in ids_of(dest):
            err(page, f"line {line}: {link!r}: no id {frag!r} there")


def charts_module():
    import importlib.util

    gen = os.path.join(ROOT, "tools", "readme-charts.py")
    spec = importlib.util.spec_from_file_location("readme_charts", gen)
    mod = importlib.util.module_from_spec(spec)
    sys.dont_write_bytecode = True  # no tools/__pycache__ in the tree
    spec.loader.exec_module(mod)
    return mod


SITE_CHART = re.compile(r"(<!-- readme-chart ([\w-]+) -->)(.*?)(<!-- /readme-chart -->)", re.S)


def check_site_charts(page, raw, fix):
    """The site's benchmark charts are the README's: each <!-- readme-chart NAME --> block holds exactly what
    tools/readme-charts.py's site_html() makes from tools/readme-charts.json."""
    want = charts_module().site_html()
    changed = False

    def one(m):
        nonlocal changed
        if m.group(2) not in want:
            err(page, f"readme-chart {m.group(2)!r}: no such chart in tools/readme-charts.json")
            return m.group(0)
        if m.group(3) == want[m.group(2)]:
            return m.group(0)
        if fix:
            changed = True
            return m.group(1) + want[m.group(2)] + m.group(4)
        err(page, f"readme-chart {m.group(2)}: differs from tools/readme-charts.json (run tests/check_site.py --fix)")
        return m.group(0)

    out = SITE_CHART.sub(one, raw)
    if changed:
        with open(page, "w", encoding="utf-8") as f:
            f.write(out)
        print(f"updated {os.path.relpath(page, ROOT)} (charts)")
    return out


SITE_CAR = re.compile(r"(<!-- site-car -->)(.*?)(<!-- /site-car -->)", re.S)
_car = []


def check_site_car(page, raw, fix):
    """The hero's car is what tools/site-car.js draws (with node; without it this is skipped)."""
    if not SITE_CAR.search(raw):
        return raw
    node = shutil.which("node")
    if not node:
        print("check_site: node not found, the hero's car is not compared with tools/site-car.js")
        return raw
    if not _car:
        r = subprocess.run([node, os.path.join(ROOT, "tools", "site-car.js")], capture_output=True, text=True)
        if r.returncode:
            err(page, f"tools/site-car.js failed: {r.stderr.strip()}")
            return raw
        _car.append("\n" + r.stdout.rstrip("\n") + "\n")
    m = SITE_CAR.search(raw)
    if m.group(2) == _car[0]:
        return raw
    if not fix:
        err(page, "the hero's car differs from tools/site-car.js (run python3 tests/check_site.py --fix)")
        return raw
    out = raw[: m.start(2)] + _car[0] + raw[m.end(2):]
    with open(page, "w", encoding="utf-8") as f:
        f.write(out)
    print(f"updated {os.path.relpath(page, ROOT)} (car)")
    return out


# Text and background pairs of site.css and the contrast each must reach (WCAG 2): 7 for prose, 4.5 for other text,
# 3 for large headings and the borders of controls. A background "a+b" is token a drawn over token b (for the
# translucent ones: the hero's glow, the failure boxes, the borders).
CONTRAST = [
    ("text", "bg", 7), ("text", "surface", 7), ("text", "surface-2", 7),
    ("muted", "bg", 7), ("muted", "surface", 7), ("muted", "surface-2", 7), ("muted", "hero-a+bg", 7),
    ("text", "hero-a+bg", 7), ("code-text", "code-bg", 7), ("text", "bg-prose", 7), ("muted", "bg-prose", 7),
    ("text", "bg-2", 7), ("muted", "bg-2", 7), ("faint", "bg-prose", 4.5), ("link", "bg-prose", 4.5),
    ("faint", "bg", 4.5), ("faint", "surface", 4.5), ("faint", "surface-2", 4.5),
    ("link", "bg", 4.5), ("link", "surface", 4.5), ("cyan", "bg", 4.5), ("cyan", "surface", 4.5),
    ("on-accent", "cyan", 4.5), ("on-accent", "violet", 4.5), ("on-accent", "magenta", 4.5),
    ("fail-text", "fail-bg+surface", 4.5), ("red", "surface", 4.5),
    ("line-2", "bg", 3), ("line-2", "surface", 3),
    ("hl-com", "code-bg", 7), ("hl-kw", "code-bg", 7), ("hl-type", "code-bg", 7), ("hl-fn", "code-bg", 7),
    ("hl-str", "code-bg", 7), ("hl-num", "code-bg", 7), ("hl-meta", "code-bg", 7), ("hl-var", "code-bg", 7),
]


def css_colour(v):
    v = v.strip()
    m = re.fullmatch(r"#([0-9a-fA-F]{6})", v)
    if m:
        return [int(m.group(1)[i:i + 2], 16) / 255 for i in (0, 2, 4)] + [1.0]
    m = re.fullmatch(r"rgba\(\s*(\d+),\s*(\d+),\s*(\d+),\s*([\d.]+)\s*\)", v)
    if m:
        return [int(m.group(k)) / 255 for k in (1, 2, 3)] + [float(m.group(4))]
    return None


def luminance(c):
    c = [x / 12.92 if x <= 0.03928 else ((x + 0.055) / 1.055) ** 2.4 for x in c[:3]]
    return 0.2126 * c[0] + 0.7152 * c[1] + 0.0722 * c[2]


def check_contrast(report=False):
    """Every declared text/background pair of site.css's colour tokens meets its contrast target."""
    path = os.path.join(SITE, "assets", "site.css")
    css = open(path, encoding="utf-8").read()
    root = re.search(r":root\s*\{(.*?)\}", css, re.S)
    tokens = {m.group(1): css_colour(m.group(2)) for m in re.finditer(r"--([\w-]+):\s*([^;]+);", root.group(1))}

    def resolve(name):
        if "+" in name:  # a translucent colour drawn over an opaque one
            top, under = name.split("+", 1)
            t, u = resolve(top), resolve(under)
            return [t[i] * t[3] + u[i] * (1 - t[3]) for i in range(3)] + [1.0]
        if not tokens.get(name):
            raise KeyError(name)
        return tokens[name]

    for fg, bg, want in CONTRAST:
        try:
            f, b = resolve(fg), resolve(bg)
        except KeyError as e:
            errors.append(f"site/assets/site.css: contrast: no colour token --{e.args[0]}")
            continue
        if f[3] < 1:  # a translucent foreground (a border) over its own background
            f = [f[i] * f[3] + b[i] * (1 - f[3]) for i in range(3)] + [1.0]
        hi, lo = sorted([luminance(f), luminance(b)], reverse=True)
        ratio = (hi + 0.05) / (lo + 0.05)
        if report:
            print(f"  {fg:>10} on {bg:<16} {ratio:5.2f} (needs {want})")
        if ratio < want:
            errors.append(f"site/assets/site.css: --{fg} on --{bg}: contrast {ratio:.2f}, needs {want}")


def find_chrome():
    """A headless Chromium: $CHROME, one on the PATH, or Playwright's headless shell; None if there is none."""
    if os.environ.get("CHROME"):
        return os.environ["CHROME"]
    for name in ("chrome-headless-shell", "chromium", "chromium-browser", "google-chrome", "google-chrome-stable"):
        if shutil.which(name):
            return shutil.which(name)
    import glob

    shells = sorted(glob.glob(os.path.expanduser(
        "~/.cache/ms-playwright/chromium_headless_shell-*/chrome-headless-shell-linux64/chrome-headless-shell")))
    return shells[-1] if shells else None


# Run inside a copy of a page: click every language in every tab group and report what is shown.
TAB_PROBE = """<script>
window.addEventListener("load", function () { setTimeout(function () {
    var out = [], groups = document.querySelectorAll(".tabs");
    if (window.TSDB_EXPECT) {
        groups.forEach(function (g, gi) {
            var sel = g.querySelector('[role="tab"][aria-selected="true"]');
            out.push("start:" + gi + ":" + (sel ? sel.getAttribute("data-key") : "none"));
        });
    }
    ["c", "rust", "python", "java"].forEach(function (k) {
        var first = null;
        groups.forEach(function (g) { if (!first) first = g.querySelector('[role="tab"][data-key="' + k + '"]'); });
        if (!first) return;
        first.click();
        groups.forEach(function (g, gi) {
            var b = g.querySelector('[role="tab"][data-key="' + k + '"]');
            if (!b) return;
            var p = document.getElementById(b.getAttribute("aria-controls"));
            var ok = b.getAttribute("aria-selected") === "true" && p && !p.hidden;
            out.push(k + ":" + gi + ":" + (ok ? "ok" : "FAIL"));
        });
    });
    var py = document.querySelector('[role="tab"][data-key="python"]');
    if (py) py.click();
    var stored = null;
    try { stored = localStorage.getItem("tsdb-lang"); } catch (e) {}
    var pre = document.createElement("pre");
    pre.id = "tabprobe";
    pre.textContent = out.join(" ") + " stored:" + stored;
    document.body.appendChild(pre);
}, 50); });
</script>"""


def run_probe(chrome, page, profile, expect=None):
    """The probe's report for a copy of page (beside it, so its relative links work), or None if the browser
    could not run it."""
    raw = open(page, encoding="utf-8").read()
    pre = "<script>window.TSDB_EXPECT = %s;</script>" % ("true" if expect else "false")
    # named per process: make test and make tsan run this check at once in one tree, and a shared name let one
    # run delete the other's probe
    probe = os.path.join(os.path.dirname(page), ".tabprobe-%d-%s" % (os.getpid(), os.path.basename(page)))
    with open(probe, "w", encoding="utf-8") as f:
        f.write(raw.replace("</body>", pre + TAB_PROBE + "</body>"))
    try:
        r = subprocess.run([chrome, "--headless", "--no-sandbox", "--disable-gpu", "--user-data-dir=" + profile,
                            "--virtual-time-budget=3000", "--dump-dom", "file://" + probe],
                           capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired):
        return None
    finally:
        os.unlink(probe)
    m = re.search(r'<pre id="tabprobe">(.*?)</pre>', r.stdout, re.S)
    return m.group(1) if m else None


def check_tabs():
    """A smoke test of the language tabs in a real browser, when one is installed: on the landing page every
    language shows its panel in every tab group, and the choice is remembered on the Clients page."""
    chrome = find_chrome()
    if not chrome:
        print("check_site: no headless Chromium, the language tabs are not tried in a browser")
        return
    import tempfile

    with tempfile.TemporaryDirectory(prefix="tsdb-tabs-") as profile:
        first = run_probe(chrome, os.path.join(SITE, "index.html"), profile)
        if first is None:
            print(f"check_site: {chrome} did not run the tab probe, the language tabs are not tried in a browser")
            return
        if "FAIL" in first or "stored:python" not in first or ":0:ok" not in first:
            errors.append(f"site/index.html: language tabs: {first}")
        second = run_probe(chrome, os.path.join(SITE, "docs", "clients.html"), profile, expect=True)
        if second is None:
            return
        starts = re.findall(r"start:\d+:(\w+)", second)
        if not starts or any(s != "python" for s in starts) or "FAIL" in second:
            errors.append(f"site/docs/clients.html: language tabs (python chosen on the landing page): {second}")


def check_firefox():
    """Real pointer clicks in Firefox (tests/firefox-clicks.mjs, over WebDriver BiDi): every language tab and a
    sidebar link must get the click and change state. Skipped without node or Firefox."""
    node = shutil.which("node")
    if not node or not (os.environ.get("FIREFOX") or shutil.which("firefox")):
        print("check_site: no node or Firefox, the clicks are not tried in Firefox")
        return
    try:
        r = subprocess.run([node, os.path.join(ROOT, "tests", "firefox-clicks.mjs"), SITE], capture_output=True,
                           text=True, timeout=240)
    except subprocess.TimeoutExpired:
        errors.append("tests/firefox-clicks.mjs: no answer in 240 s")
        return
    if r.returncode == 3:
        print("check_site: " + (r.stdout.strip().splitlines() or ["Firefox skipped"])[-1].lower())
        return
    if r.returncode or "RESULT ok" not in r.stdout:
        fails = [line for line in r.stdout.splitlines() if line.startswith("FAIL")] or [r.stderr.strip()[-400:]]
        errors.extend("Firefox: " + line for line in fails)


def check_readme_charts():
    """The README's charts (docs/img/bench-*.svg) are what tools/readme-charts.py draws from its data file, and every
    number of that file is in BENCHMARKS.md's summary tables."""
    mod = charts_module()
    for name, svg in mod.render().items():
        path = os.path.join(ROOT, "docs", "img", name)
        have = open(path, encoding="utf-8").read() if os.path.isfile(path) else None
        if have != svg:
            errors.append(f"docs/img/{name}: {'missing' if have is None else 'differs from its data'} "
                          f"(run python3 tools/readme-charts.py)")
    with open(os.path.join(ROOT, "BENCHMARKS.md"), encoding="utf-8") as f:
        text = f.read()
    summary = ""
    for title in ("The summary", "Memory"):  # the chart's memory panel comes from the memory section's table
        start = text.find(f"\n## {title}\n")
        end = text.find("\n## ", start + 1)
        if start < 0:
            errors.append(f"BENCHMARKS.md: no '## {title}' section")
        summary += text[start:end] if start >= 0 else ""
    for n in mod.numbers():
        if not re.search(r"(?<![\d.,])" + re.escape(n) + r"(?![\d])", summary):
            errors.append(f"tools/readme-charts.json: {n!r} is not in BENCHMARKS.md's summary or memory tables")


def check_versions():
    """Verify tools/build-pages.py generates valid versioned docs and the top-nav version dropdown works."""
    import json
    import tempfile

    builder = os.path.join(ROOT, "tools", "build-pages.py")
    if not os.path.isfile(builder):
        errors.append("tools/build-pages.py: missing")
        return

    with tempfile.TemporaryDirectory(prefix="tsdb-pages-check-") as out_dir:
        r = subprocess.run([sys.executable, builder, "--out", out_dir, "--cache-bust", "testchk"],
                           capture_output=True, text=True, timeout=120)
        if r.returncode != 0:
            errors.append(f"tools/build-pages.py: failed: {r.stderr.strip() or r.stdout.strip()}")
            return

        vj = os.path.join(out_dir, "versions.json")
        if not os.path.isfile(vj):
            errors.append("tools/build-pages.py: versions.json not generated")
            return
        with open(vj, encoding="utf-8") as f:
            manifest = json.load(f)
        versions = manifest.get("versions") or []
        if not versions:
            errors.append("tools/build-pages.py: versions.json has no versions")
            return

        # Verify every archived version directory and every listed doc page exists on disk
        for v in versions:
            vroot = os.path.join(out_dir, v["path"]) if v["path"] else out_dir
            for p in v.get("pages", []):
                fpath = os.path.join(vroot, "docs", p)
                if not os.path.isfile(fpath):
                    errors.append(f"build-pages: missing {v['id']} doc page {p}")
            if v["path"]:
                idx = os.path.join(vroot, "docs", "index.html")
                if os.path.isfile(idx):
                    raw = open(idx, encoding="utf-8").read()
                    if f'data-tsdb-ver="{v["id"]}"' not in raw or 'assets/versions.js?v=testchk-' not in raw:
                        errors.append(f"build-pages: {v['id']}/docs/index.html missing injected version switcher")

        # Test the live dropdown and banner in headless Chromium when available
        chrome = find_chrome()
        if not chrome:
            print("check_site: no headless Chromium, the version dropdown is not tried in a browser")
            return

        probe_js = """<script>
window.addEventListener("load", function () { setTimeout(function () {
    var btn = document.getElementById("verBtn");
    var menu = document.getElementById("verMenu");
    var out = [];
    if (!btn || !menu) { out.push("MISSING"); }
    else {
        out.push("label=" + btn.textContent.trim());
        out.push("closed=" + (menu.hidden && btn.getAttribute("aria-expanded") === "false"));
        btn.click();
        out.push("opened=" + (!menu.hidden && btn.getAttribute("aria-expanded") === "true"));
        var items = menu.querySelectorAll("a.ver-item");
        out.push("count=" + items.length);
        for (var i = 0; i < items.length; i++) {
            out.push("item:" + items[i].querySelector("span").textContent.trim() + "=" + items[i].getAttribute("href"));
        }
        var ban = document.querySelector(".ver-banner");
        out.push("banner=" + (ban ? ban.querySelector("a").getAttribute("href") : "none"));
        document.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true }));
        out.push("esc_closed=" + (menu.hidden && btn.getAttribute("aria-expanded") === "false"));
    }
    var pre = document.createElement("pre");
    pre.id = "verprobe";
    pre.textContent = out.join("\\n");
    document.body.appendChild(pre);
}, 50); });
</script>"""

        def probe_ver(rel_path):
            full = os.path.join(out_dir, rel_path)
            if not os.path.isfile(full):
                errors.append(f"version probe: missing file {rel_path}")
                return None
            raw = open(full, encoding="utf-8").read()
            # Inject in place inside the throwaway temp out_dir so location.pathname keeps the real
            # page filename (needed by detectCurrentDocPage() in site/assets/versions.js).
            with open(full, "w", encoding="utf-8") as f:
                f.write(raw.replace("</body>", probe_js + "</body>"))
            try:
                with tempfile.TemporaryDirectory(prefix="tsdb-ver-prof-") as prof:
                    pr = subprocess.run(
                        [chrome, "--headless", "--no-sandbox", "--disable-gpu",
                         "--user-data-dir=" + prof, "--virtual-time-budget=3000",
                         "--dump-dom", "file://" + full],
                        capture_output=True, text=True, timeout=60,
                    )
            except (OSError, subprocess.TimeoutExpired):
                return None
            finally:
                with open(full, "w", encoding="utf-8") as f:
                    f.write(raw)
            m = re.search(r'<pre id="verprobe">(.*?)</pre>', pr.stdout, re.S)
            return html.unescape(m.group(1)) if m else None

        res_mon = probe_ver("docs/monitoring.html")
        if res_mon is None:
            print(f"check_site: {chrome} did not run the version probe, the version dropdown is not tried in a browser")
            return
        if "MISSING" in res_mon or "closed=true" not in res_mon or "opened=true" not in res_mon or "esc_closed=true" not in res_mon:
            errors.append(f"version dropdown probe failed on docs/monitoring.html: {res_mon}")

        root_entry = next((v for v in versions if (v.get("path") or "") == ""), versions[0])
        latest_entry = next((v for v in versions if v["id"] == manifest.get("latest")), versions[0])
        latest_pages = set(latest_entry.get("pages") or [])

        # Verify positive page preservation on a version that DOES have monitoring.html, and
        # verify the dev banner when root != latest.
        if root_entry["id"] != latest_entry["id"]:
            want_root_banner_page = "monitoring.html" if "monitoring.html" in latest_pages else "index.html"
            want_root_banner = f"banner=../{latest_entry['path']}docs/{want_root_banner_page}"
            if f"label={root_entry['label']}" not in res_mon or want_root_banner not in res_mon:
                errors.append(f"root dev probe failed on docs/monitoring.html (want {want_root_banner}):\n{res_mon}")
        for v in versions:
            if v["path"] and "monitoring.html" in (v.get("pages") or []):
                want_same = f"item:{v['label']}=../{v['path']}docs/monitoring.html"
                if want_same not in res_mon:
                    errors.append(f"version dropdown did not preserve monitoring.html ({want_same!r}) in:\n{res_mon}")
                break

        # Check fallback from a newer page (monitoring.html) to an archived version that lacks it,
        # and verify the archived-version banner on an older non-latest archived version (works both
        # when root is latest AND when root is -dev after bumping VERSION).
        non_latest_archived = [v for v in versions if v["path"] and v["id"] != latest_entry["id"]]
        if non_latest_archived:
            old = non_latest_archived[0]
            old_pages = old.get("pages") or []
            want_fallback = f"item:{old['label']}=../{old['path']}docs/index.html"
            if "monitoring.html" not in old_pages and want_fallback not in res_mon:
                errors.append(f"version dropdown missing fallback {want_fallback!r} in:\n{res_mon}")
            shared_page = next((p for p in old_pages if p in latest_pages), old_pages[0] if old_pages else None)
            if shared_page:
                res_old = probe_ver(f"{old['path']}docs/{shared_page}")
                if res_old is None:
                    print(f"check_site: {chrome} did not run the archived version probe")
                    return
                want_banner_target = shared_page if shared_page in latest_pages else "index.html"
                want_banner = f"banner=../../../{latest_entry['path']}docs/{want_banner_target}"
                if (f"label={old['label']}" not in res_old or "opened=true" not in res_old
                        or want_banner not in res_old):
                    errors.append(f"archived version probe failed on {old['path']}docs/{shared_page} "
                                  f"(want {want_banner}):\n{res_old}")


def main():
    fix = "--fix" in sys.argv[1:]
    if not os.path.isdir(SITE):
        print("check_site: no site/ directory")
        return 1
    parsed = {}

    def parse(path):
        if path not in parsed:
            with open(path, encoding="utf-8") as f:
                raw = f.read()
            p = Page(path)
            p.feed(raw)
            p.close()
            parsed[path] = (p, raw)
        return parsed[path]

    all_pages = list(pages())
    for page in all_pages:
        with open(page, encoding="utf-8") as f:
            raw = f.read()
        raw = check_code(page, raw, fix)
        raw = check_site_charts(page, raw, fix)
        check_site_car(page, raw, fix)
        parsed.pop(page, None)
        p, raw = parse(page)
        check_numbers(page, raw)
        if not re.search(r'<link rel="icon" href="[^"]*assets/favicon\.svg" type="image/svg\+xml">', raw):
            err(page, "no <link rel=\"icon\"> to assets/favicon.svg")
        if not re.search(r'<link rel="stylesheet" href="[^"]*assets/versions\.css">', raw):
            err(page, "no <link rel=\"stylesheet\"> to assets/versions.css")
        if not re.search(r'<script src="[^"]*assets/versions\.js"></script>', raw):
            err(page, "no <script> to assets/versions.js")
    for page in all_pages:
        check_links(page, parse(page)[0], lambda d: parse(d)[0].ids)
    check_readme_charts()
    check_contrast(report="--contrast" in sys.argv[1:])
    check_tabs()
    check_versions()
    check_firefox()
    node = shutil.which("node")
    scripts = sorted(f for f in os.listdir(os.path.join(SITE, "assets")) if f.endswith(".js"))
    if node:
        for f in scripts:
            r = subprocess.run([node, "--check", os.path.join(SITE, "assets", f)], capture_output=True, text=True)
            if r.returncode:
                errors.append(f"site/assets/{f}: {r.stderr.strip()}")
    else:
        print("check_site: node not found, the scripts are not syntax-checked")
    for e in errors:
        print(e)
    print(f"check_site: {len(all_pages)} pages, {'FAILED' if errors else 'ok'}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
