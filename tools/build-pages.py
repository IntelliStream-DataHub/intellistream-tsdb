#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Builds the multi-version GitHub Pages output directory from site/ and git release tags.

Layout produced in --out DIR:
  DIR/                   Current site/ (latest release when VERSION matches newest v* tag,
                         otherwise unreleased dev docs)
  DIR/v/<tag>/           Historical release snapshots extracted via `git archive <tag> site/`
  DIR/assets/versions.js Root version switcher with the generated manifest embedded
  DIR/versions.json      Machine-readable version manifest (id, label, path, badge, pages)
  DIR/.nojekyll          Disable Jekyll processing on GitHub Pages

Every historical HTML page under DIR/v/<tag>/ keeps its original content and assets while
having data-tsdb-ver, data-tsdb-root, and root-relative links to assets/versions.css and
assets/versions.js injected so readers can switch cleanly between any versions.
"""

import argparse
import hashlib
import io
import json
import os
import posixpath
import re
import shutil
import subprocess
import sys
import tarfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SITE = os.path.join(ROOT, "site")
VERSION_FILE = os.path.join(ROOT, "VERSION")

SEMVER_RE = re.compile(r"^v(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?$")
VERSIONS_DATA_RE = re.compile(
    r"/\* TSDB_VERSIONS_DATA_START \*/.*?/\* TSDB_VERSIONS_DATA_END \*/",
    re.S,
)
CACHE_BUST_RE = re.compile(r'(assets/[A-Za-z0-9_.-]+\.(?:css|js))(?:\?v=[A-Za-z0-9_.-]+)?"')


def semver_key(tag):
    m = SEMVER_RE.match(tag)
    if not m:
        return None
    major, minor, patch = int(m.group(1)), int(m.group(2)), int(m.group(3))
    pre = m.group(4)
    # Stable releases sort ahead of pre-releases for the same major.minor.patch
    return (major, minor, patch, 1 if pre is None else 0, pre or "")


def git_out(*args):
    r = subprocess.run(["git", "-C", ROOT, *args], capture_output=True, text=True)
    if r.returncode != 0:
        return None
    return r.stdout


def list_release_tags():
    raw = git_out("tag", "--list", "v*")
    if not raw:
        return []
    parsed = []
    for line in raw.splitlines():
        t = line.strip()
        k = semver_key(t)
        if k is None:
            continue
        # Only include tags that actually shipped site/docs/index.html
        has_docs = git_out("ls-tree", "--name-only", t, "--", "site/docs/index.html")
        if has_docs and has_docs.strip():
            parsed.append((k, t))
    parsed.sort(key=lambda x: x[0], reverse=True)
    return [t for _, t in parsed]


def read_current_version():
    with open(VERSION_FILE, encoding="utf-8") as f:
        return f.read().strip()


def doc_pages_in(base_dir):
    docs_dir = os.path.join(base_dir, "docs")
    if not os.path.isdir(docs_dir):
        return []
    return sorted(f for f in os.listdir(docs_dir) if f.endswith(".html"))


def extract_tag_site(tag, dest_dir):
    r = subprocess.run(
        ["git", "-C", ROOT, "archive", "--format=tar", tag, "site"],
        capture_output=True,
    )
    if r.returncode != 0:
        raise RuntimeError(f"git archive {tag} site failed: {r.stderr.decode('utf-8', 'replace')}")

    os.makedirs(dest_dir, exist_ok=True)
    dest_real = os.path.realpath(dest_dir)
    with tarfile.open(fileobj=io.BytesIO(r.stdout), mode="r:") as tf:
        for member in tf.getmembers():
            name = posixpath.normpath(member.name)
            if name == "site":
                continue
            if not name.startswith("site/"):
                continue
            rel = name[len("site/"):]
            if not rel or rel.startswith("/") or ".." in rel.split("/"):
                raise RuntimeError(f"unsafe path in archive for {tag}: {member.name!r}")
            target = os.path.join(dest_dir, rel)
            target_parent = os.path.realpath(os.path.dirname(target))
            if os.path.commonpath([dest_real, target_parent]) != dest_real:
                raise RuntimeError(f"path escapes destination for {tag}: {member.name!r}")
            if member.isdir():
                os.makedirs(target, exist_ok=True)
            elif member.isfile():
                os.makedirs(os.path.dirname(target), exist_ok=True)
                src = tf.extractfile(member)
                if src is not None:
                    with src, open(target, "wb") as out_f:
                        shutil.copyfileobj(src, out_f)


def patch_historical_html(tag_dir, tag):
    for dirpath, _, filenames in os.walk(tag_dir):
        for fname in sorted(filenames):
            if not fname.endswith(".html"):
                continue
            fpath = os.path.join(dirpath, fname)
            rel_from_tag = os.path.relpath(dirpath, tag_dir)
            depth = 2 if rel_from_tag == "." else 2 + len(rel_from_tag.split(os.sep))
            root_rel = "../" * depth

            with open(fpath, encoding="utf-8") as f:
                html_text = f.read()

            # Remove any pre-existing versions.{css,js} tags so every snapshot points to site root's copy
            html_text = re.sub(
                r'\s*<link\s+rel="stylesheet"\s+href="[^"]*assets/versions\.css(?:\?[^"]*)?"\s*/?>',
                "",
                html_text,
            )
            html_text = re.sub(
                r'\s*<script\s+src="[^"]*assets/versions\.js(?:\?[^"]*)?"\s*></script>',
                "",
                html_text,
            )

            # Attach version & root metadata onto <html>
            html_text = re.sub(
                r"<html\b([^>]*)>",
                lambda m: (
                    "<html"
                    + re.sub(r'\s+data-tsdb-(?:ver|root)="[^"]*"', "", m.group(1))
                    + f' data-tsdb-ver="{tag}" data-tsdb-root="{root_rel}">'
                ),
                html_text,
                count=1,
            )

            inject = (
                f'<link rel="stylesheet" href="{root_rel}assets/versions.css">\n'
                f'<script src="{root_rel}assets/versions.js"></script>\n'
                "</head>"
            )
            if "</head>" not in html_text:
                print(f"build-pages: warning: {tag}:{fpath} missing </head>, skipping injection", file=sys.stderr)
                continue
            html_text = html_text.replace("</head>", inject, 1)

            with open(fpath, "w", encoding="utf-8") as f:
                f.write(html_text)


def head_matches_tag(tag):
    """Return True if HEAD is the exact commit tagged by `tag` or site/docs & site/index.html match `tag`.
    Asset-only tweaks (CSS/JS) do not turn a release build into a dev build."""
    head_sha = (git_out("rev-parse", "HEAD") or "").strip()
    tag_sha = (git_out("rev-parse", f"{tag}^{{commit}}") or "").strip()
    if head_sha and tag_sha and head_sha == tag_sha:
        return True
    r = subprocess.run(["git", "-C", ROOT, "diff", "--quiet", tag, "--", "site/docs", "site/index.html"])
    return r.returncode == 0


def build_pages(out_dir, cache_bust=None):
    out_real = os.path.realpath(out_dir)
    root_real = os.path.realpath(ROOT)
    site_real = os.path.realpath(SITE)
    if (out_real == root_real or out_real == site_real
            or os.path.commonpath([out_real, root_real]) == out_real
            or os.path.commonpath([site_real, out_real]) == site_real):
        raise RuntimeError(f"refusing unsafe --out path: {out_dir!r} (overlaps repository or site/)")
    if os.path.exists(out_dir):
        if os.path.isdir(out_dir):
            entries = os.listdir(out_dir)
            if entries and not os.path.isfile(os.path.join(out_dir, "versions.json")):
                raise RuntimeError(
                    f"refusing to overwrite non-empty --out directory {out_dir!r} without versions.json"
                )
        shutil.rmtree(out_dir)
    shutil.copytree(SITE, out_dir)

    with open(os.path.join(out_dir, ".nojekyll"), "w", encoding="utf-8") as f:
        f.write("")

    cur_ver = read_current_version()
    cur_tag = f"v{cur_ver}"
    tags = list_release_tags()

    root_pages = doc_pages_in(out_dir)
    versions = []

    if tags and tags[0] == cur_tag and head_matches_tag(cur_tag):
        # HEAD matches the newest release tag: root serves that release as latest.
        latest_id = cur_tag
        versions.append({
            "id": cur_tag,
            "label": cur_tag,
            "path": "",
            "badge": "latest",
            "pages": root_pages,
        })
        archive_tags = tags[1:]
    elif tags:
        # Working tree has unreleased changes beyond the newest tag (or VERSION is bumped):
        # root serves main (dev) and the newest release tag is archived under /v/<tag>/ as latest.
        latest_id = tags[0]
        dev_label = f"{cur_tag}-dev" if cur_tag != tags[0] else "main"
        versions.append({
            "id": dev_label,
            "label": dev_label,
            "path": "",
            "badge": "dev",
            "pages": root_pages,
        })
        archive_tags = tags
    else:
        # No git tags available (e.g. shallow clone without tags)
        latest_id = cur_tag
        versions.append({
            "id": cur_tag,
            "label": cur_tag,
            "path": "",
            "badge": "latest",
            "pages": root_pages,
        })
        archive_tags = []

    for tag in archive_tags:
        tdir = os.path.join(out_dir, "v", tag)
        extract_tag_site(tag, tdir)
        patch_historical_html(tdir, tag)
        versions.append({
            "id": tag,
            "label": tag,
            "path": f"v/{tag}/",
            "badge": "latest" if tag == latest_id else "",
            "pages": doc_pages_in(tdir),
        })

    manifest = {
        "latest": latest_id,
        "versions": versions,
    }

    manifest_json = json.dumps(manifest, separators=(",", ":"))
    with open(os.path.join(out_dir, "versions.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)
        f.write("\n")

    # Embed the generated manifest directly into root assets/versions.js so every page
    # (root and /v/<tag>/) renders the switcher with zero extra HTTP fetches and works under file://
    ver_js_path = os.path.join(out_dir, "assets", "versions.js")
    with open(ver_js_path, encoding="utf-8") as f:
        ver_js = f.read()
    replacement = (
        "/* TSDB_VERSIONS_DATA_START */\n"
        f"    var MANIFEST = {manifest_json};\n"
        "    /* TSDB_VERSIONS_DATA_END */"
    )
    new_js, count = VERSIONS_DATA_RE.subn(lambda _: replacement, ver_js, count=1)
    if count != 1:
        raise RuntimeError("site/assets/versions.js: missing TSDB_VERSIONS_DATA_START/END markers")
    with open(ver_js_path, "w", encoding="utf-8") as f:
        f.write(new_js)

    # Apply cache-busting query string (?v=<token>-<manifest_hash>) to all HTML pages in the output tree
    # so a tag push for the same HEAD commit invalidates cached assets/versions.js cleanly.
    if cache_bust:
        mhash = hashlib.sha256(manifest_json.encode("utf-8")).hexdigest()[:6]
        token = f"{cache_bust}-{mhash}"
        for dirpath, _, filenames in os.walk(out_dir):
            for fname in filenames:
                if not fname.endswith(".html"):
                    continue
                fpath = os.path.join(dirpath, fname)
                with open(fpath, encoding="utf-8") as f:
                    text = f.read()
                updated = CACHE_BUST_RE.sub(rf'\1?v={token}"', text)
                if updated != text:
                    with open(fpath, "w", encoding="utf-8") as f:
                        f.write(updated)

    return manifest


def main():
    ap = argparse.ArgumentParser(description="Build versioned GitHub Pages site from site/ and git tags.")
    ap.add_argument("--out", required=True, help="Output directory for the built Pages tree")
    ap.add_argument("--cache-bust", default=None, help="Short SHA/token appended as ?v=<token> to CSS/JS assets")
    args = ap.parse_args()

    cb = args.cache_bust
    if cb is None:
        sha = git_out("rev-parse", "--short=7", "HEAD")
        cb = sha.strip() if sha else ""

    manifest = build_pages(args.out, cache_bust=cb or None)
    labels = ", ".join(
        f"{v['label']}({v['badge']})" if v["badge"] else v["label"]
        for v in manifest["versions"]
    )
    print(f"build-pages: built {args.out} with {len(manifest['versions'])} versions: {labels}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
