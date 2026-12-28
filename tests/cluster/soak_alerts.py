#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""
Live Prometheus / eval_local.py alert watch for tsdb cluster soak (design-cluster-data.md §10.5, E45).

Polls /api/v1/alerts while jepsen_cluster --soak runs, correlates firing alerts against
active fault and scheduled-operation windows in <soak_dir>/events.jsonl, and fails if:
  1. Any alert fires outside every active allowed window, or
  2. Any injected fault finishes without its required alert(s) firing.
"""

import argparse
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
ALERTS_DIR = os.path.join(REPO_ROOT, "tests", "alerts")
sys.path.insert(0, ALERTS_DIR)
import eval_local  # noqa: E402


# Maps each fault or scheduled-operation kind to (allowed_alerts, required_alerts).
# Alerts listed in allowed_alerts may fire during [window.start, window.end + grace_s].
# Every alert listed in required_alerts must be observed firing during that window.
WINDOW_POLICY = {
    # Scheduled operations (planned maintenance: no alert required)
    "prepare": (
        {
            "TsdbServerNotScraped",
            "TsdbMemberDown",
            "TsdbVolumeYoungMarginDegraded",
            "TsdbVolumeYoungMarginZero",
            "TsdbVolumeSettledMarginDegraded",
            "TsdbVolumeSettledMarginZero",
            "TsdbVolumeUnavailable",
        },
        set(),
    ),
    "backup": (set(), set()),
    "restore-compare": (set(), set()),
    "redundancy": (
        {
            "TsdbVolumeYoungMarginDegraded",
            "TsdbVolumeSettledMarginDegraded",
            "TsdbVolumeSettledMarginZero",
            "TsdbVolumeYoungMarginZero",
        },
        set(),
    ),
    # Injected faults
    "nodedown": (
        {
            "TsdbMemberDown",
            "TsdbServerNotScraped",
            "TsdbVolumeYoungMarginDegraded",
            "TsdbVolumeYoungMarginZero",
            "TsdbVolumeSettledMarginDegraded",
            "TsdbVolumeSettledMarginZero",
            "TsdbVolumeUnavailable",
        },
        {"TsdbMemberDown", "TsdbServerNotScraped"},
    ),
    "kill": (
        {
            "TsdbMemberDown",
            "TsdbServerNotScraped",
            "TsdbVolumeYoungMarginDegraded",
            "TsdbVolumeYoungMarginZero",
            "TsdbVolumeSettledMarginDegraded",
            "TsdbVolumeSettledMarginZero",
            "TsdbVolumeUnavailable",
        },
        set(),
    ),
    "power": (
        {
            "TsdbMemberDown",
            "TsdbServerNotScraped",
            "TsdbVolumeYoungMarginDegraded",
            "TsdbVolumeYoungMarginZero",
            "TsdbVolumeSettledMarginDegraded",
            "TsdbVolumeSettledMarginZero",
            "TsdbVolumeUnavailable",
        },
        set(),
    ),
    "kill2": (
        {
            "TsdbMemberDown",
            "TsdbServerNotScraped",
            "TsdbClusterQuorumLost",
            "TsdbVolumeYoungMarginDegraded",
            "TsdbVolumeYoungMarginZero",
            "TsdbVolumeSettledMarginDegraded",
            "TsdbVolumeSettledMarginZero",
            "TsdbVolumeUnavailable",
        },
        set(),
    ),
    "longdown": (
        {
            "TsdbMemberDown",
            "TsdbServerNotScraped",
            "TsdbVolumeYoungMarginDegraded",
            "TsdbVolumeYoungMarginZero",
            "TsdbVolumeSettledMarginDegraded",
            "TsdbVolumeSettledMarginZero",
            "TsdbVolumeUnavailable",
            "TsdbSnapshotStalled",
        },
        set(),
    ),
    "rebuild": (
        {
            "TsdbMemberDown",
            "TsdbServerNotScraped",
            "TsdbVolumeLocalFault",
            "TsdbVolumeYoungMarginDegraded",
            "TsdbVolumeYoungMarginZero",
            "TsdbVolumeSettledMarginDegraded",
            "TsdbVolumeSettledMarginZero",
            "TsdbVolumeUnavailable",
        },
        set(),
    ),
    "pause": (
        {
            "TsdbMemberDown",
            "TsdbServerNotScraped",
            "TsdbVolumeYoungMarginDegraded",
            "TsdbVolumeYoungMarginZero",
            "TsdbVolumeSettledMarginDegraded",
            "TsdbVolumeSettledMarginZero",
            "TsdbVolumeUnavailable",
            "TsdbClockOffset",
        },
        set(),
    ),
    "partition": (
        {
            "TsdbMemberDown",
            "TsdbClusterQuorumLost",
            "TsdbVolumeYoungMarginDegraded",
            "TsdbVolumeYoungMarginZero",
            "TsdbVolumeSettledMarginDegraded",
            "TsdbVolumeSettledMarginZero",
            "TsdbVolumeUnavailable",
        },
        set(),
    ),
    "partial": (
        {
            "TsdbMemberDown",
            "TsdbClusterQuorumLost",
            "TsdbVolumeYoungMarginDegraded",
            "TsdbVolumeYoungMarginZero",
            "TsdbVolumeSettledMarginDegraded",
            "TsdbVolumeSettledMarginZero",
            "TsdbVolumeUnavailable",
        },
        set(),
    ),
    "slow": (
        {
            "TsdbMemberDown",
            "TsdbVolumeYoungMarginDegraded",
            "TsdbVolumeYoungMarginZero",
            "TsdbVolumeSettledMarginDegraded",
            "TsdbVolumeSettledMarginZero",
            "TsdbVolumeUnavailable",
            "TsdbSettleBacklogOverdue",
        },
        set(),
    ),
    "churn": (
        {
            "TsdbVolumeYoungMarginDegraded",
            "TsdbVolumeYoungMarginZero",
        },
        set(),
    ),
    "two": (
        {
            "TsdbMemberDown",
            "TsdbServerNotScraped",
            "TsdbClusterQuorumLost",
            "TsdbOutGuardPassed",
            "TsdbVolumeYoungMarginDegraded",
            "TsdbVolumeYoungMarginZero",
            "TsdbVolumeSettledMarginDegraded",
            "TsdbVolumeSettledMarginZero",
            "TsdbVolumeUnavailable",
        },
        set(),
    ),
    "hold": (
        {
            "TsdbMemberDown",
            "TsdbServerNotScraped",
            "TsdbVolumeYoungMarginDegraded",
            "TsdbVolumeYoungMarginZero",
            "TsdbVolumeSettledMarginDegraded",
            "TsdbVolumeSettledMarginZero",
            "TsdbVolumeUnavailable",
        },
        set(),
    ),
}


def scale_rules_permissive(rules_in, scale_path, rules_out):
    """Scale known rules using scale.txt while preserving any added rules (e.g. mutants)."""
    doc = eval_local.load_yaml(rules_in)
    scale_map = eval_local.load_scale_map(scale_path)
    if not isinstance(doc, dict) or not isinstance(doc.get("groups"), list):
        raise ValueError(f"{rules_in}: invalid rules YAML")
    for grp in doc["groups"]:
        for rule in grp.get("rules", []):
            aname = rule.get("alert")
            if not aname or aname not in scale_map:
                continue
            scaled_for, ranges = scale_map[aname]
            rule["for"] = scaled_for
            expr = rule.get("expr", "")
            for orig_r, new_r in ranges:
                if orig_r in expr:
                    expr = expr.replace(orig_r, new_r)
            rule["expr"] = expr
    eval_local.dump_yaml(doc, rules_out)


def find_native_prometheus():
    cand = os.environ.get("PROMETHEUS_BIN", "").strip()
    if cand:
        if os.sep in cand or (os.altsep and os.altsep in cand):
            if os.path.isfile(cand) and os.access(cand, os.X_OK):
                return cand
            return None
        return shutil.which(cand)
    return shutil.which("prometheus")


def find_podman_image(image_file):
    if not shutil.which("podman"):
        return None
    try:
        r = subprocess.run(["podman", "info"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10)
        if r.returncode != 0:
            return None
    except Exception:
        return None

    cands = []
    if image_file and os.path.isfile(image_file):
        with open(image_file, "r", encoding="utf-8") as fh:
            for ln in fh:
                s = ln.strip()
                if s and not s.startswith("#"):
                    cands.append(s)
                    break
    pinned = cands[0] if cands else ""
    for c in [pinned, "quay.io/prometheus/prometheus:latest", "docker.io/prom/prometheus:latest", "prom/prometheus:latest"]:
        if not c or c in cands[1:]:
            continue
        r = subprocess.run(["podman", "image", "exists", c], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if r.returncode == 0:
            return c
    if pinned and os.environ.get("E2E_NO_PULL", "0") != "1":
        r = subprocess.run(["podman", "pull", pinned], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=120)
        if r.returncode == 0:
            return pinned
    return None


def pick_free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def safe_terminate_pid(pid):
    if pid is None or pid <= 1:
        return
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline:
        try:
            wp, _ = os.waitpid(pid, os.WNOHANG)
            if wp == pid:
                return
        except ChildProcessError:
            return
        time.sleep(0.1)
    try:
        os.kill(pid, signal.SIGKILL)
        os.waitpid(pid, 0)
    except Exception:
        pass


class Window:
    def __init__(self, category, kind, start_ts):
        self.category = category
        self.kind = kind
        self.start_ts = start_ts
        self.end_ts = None
        allowed, required = WINDOW_POLICY.get(kind, (set(), set()))
        self.allowed = set(allowed)
        self.required = set(required)
        self.seen = set()


class EventCursor:
    def __init__(self, path):
        self.path = path
        self.offset = 0
        self.windows = []
        self.open_by_kind = {}
        self.shutdown_ts = None

    def poll(self):
        if not os.path.isfile(self.path):
            return
        with open(self.path, "r", encoding="utf-8") as fh:
            fh.seek(self.offset)
            while True:
                line = fh.readline()
                if not line:
                    break
                if not line.endswith("\n"):
                    break
                self.offset = fh.tell()
                line = line.strip()
                if not line:
                    continue
                try:
                    ev = json.loads(line)
                except json.JSONDecodeError:
                    continue
                kind = ev.get("kind", "")
                phase = ev.get("phase", "")
                cat = ev.get("category", "")
                ts = float(ev.get("ts", time.time()))
                if kind == "soak_shutdown":
                    self.shutdown_ts = ts
                    for w in self.windows:
                        if w.end_ts is None:
                            w.end_ts = ts
                    continue
                if phase == "start":
                    w = Window(cat, kind, ts)
                    self.windows.append(w)
                    self.open_by_kind.setdefault(kind, []).append(w)
                elif phase == "end":
                    lst = self.open_by_kind.get(kind)
                    if lst:
                        w = lst.pop(0)
                        w.end_ts = ts


def http_get_json(url, timeout=2.0):
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def podman_is_running(cname):
    if not cname:
        return False
    try:
        r = subprocess.run(
            ["podman", "inspect", "-f", "{{.State.Running}}", cname],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=5,
        )
        return r.returncode == 0 and r.stdout.strip().lower() == "true"
    except Exception:
        return False


def wait_ready(port, timeout_s=30.0, alive_fn=None, stop_fn=None):
    deadline = time.monotonic() + timeout_s
    url = f"http://127.0.0.1:{port}/-/ready"
    while time.monotonic() < deadline:
        if stop_fn is not None and stop_fn():
            return False
        if alive_fn is not None and not alive_fn():
            return False
        try:
            with urllib.request.urlopen(url, timeout=1.0) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            pass
        time.sleep(0.2)
    return False


def main():
    ap = argparse.ArgumentParser(description="Alert watch for tsdb cluster soak")
    ap.add_argument("--dir", required=True, help="Soak working directory")
    ap.add_argument("--rules", default=os.path.join(REPO_ROOT, "dist", "alerts", "tsdb-cluster.rules.yml"))
    ap.add_argument("--scale-file", default="", help="Optional scale.txt for short-form soak tests")
    ap.add_argument("--eval", dest="eval_mode", default="auto", choices=["auto", "native", "podman", "local"])
    ap.add_argument("--poll-s", type=float, default=60.0)
    ap.add_argument("--scrape-s", type=float, default=1.0)
    ap.add_argument("--grace-s", type=float, default=10.0)
    ap.add_argument("--ready-file", default="")
    ap.add_argument("--parent-pid", type=int, default=0)
    ap.add_argument("--image-file", default=os.path.join(ALERTS_DIR, "image.txt"))
    args = ap.parse_args()

    soak_dir = os.path.abspath(args.dir)
    prom_dir = os.path.join(soak_dir, "prom")
    os.makedirs(prom_dir, exist_ok=True)
    os.makedirs(os.path.join(prom_dir, "data"), exist_ok=True)

    targets_path = os.path.join(soak_dir, "targets.json")
    if not os.path.isfile(targets_path):
        with open(targets_path, "w", encoding="utf-8") as fh:
            json.dump([{"targets": [], "labels": {"job": "tsdb"}}], fh)
            fh.write("\n")

    eval_mode = args.eval_mode
    if os.environ.get("REQUIRE_PODMAN", "0") == "1":
        if eval_mode in ("native", "local"):
            print(f"soak_alerts: FAIL: --eval {eval_mode} conflicts with REQUIRE_PODMAN=1", file=sys.stderr)
            sys.exit(2)
        eval_mode = "podman"
    if os.environ.get("REQUIRE_PROMETHEUS", "0") == "1" and eval_mode == "local":
        print("soak_alerts: FAIL: --eval local conflicts with REQUIRE_PROMETHEUS=1", file=sys.stderr)
        sys.exit(2)

    native_prom = None
    podman_image = None
    active_eval = "local"
    if eval_mode == "native":
        native_prom = find_native_prometheus()
        if not native_prom:
            print("soak_alerts: FAIL: native prometheus binary not found (set PROMETHEUS_BIN or install prometheus on PATH)",
                  file=sys.stderr)
            sys.exit(1)
        active_eval = "native"
    elif eval_mode == "podman":
        podman_image = find_podman_image(args.image_file)
        if not podman_image:
            print("soak_alerts: FAIL: Podman or Prometheus image unavailable (REQUIRE_PODMAN=1 / --eval podman)",
                  file=sys.stderr)
            sys.exit(1)
        active_eval = "podman"
    elif eval_mode == "auto":
        native_prom = find_native_prometheus()
        if native_prom:
            active_eval = "native"
        else:
            podman_image = find_podman_image(args.image_file)
            if podman_image:
                active_eval = "podman"
            elif os.environ.get("REQUIRE_PROMETHEUS", "0") == "1":
                print("soak_alerts: FAIL: neither native prometheus binary nor Podman image available (REQUIRE_PROMETHEUS=1)",
                      file=sys.stderr)
                sys.exit(1)

    active_rules = os.path.join(prom_dir, "rules.yml")
    if args.scale_file and args.scale_file != "none":
        scale_rules_permissive(args.rules, args.scale_file, active_rules)
    else:
        shutil.copyfile(args.rules, active_rules)

    container_name = None
    eval_proc = None
    prom_port = None
    stop_requested = False

    def handle_sig(signum, frame):
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGTERM, handle_sig)
    signal.signal(signal.SIGINT, handle_sig)

    try:
        if active_eval == "native":
            prom_cfg = os.path.join(prom_dir, "prometheus.yml")
            prom_log_path = os.path.join(prom_dir, "prom.log")
            scrape_iv = f"{max(1, int(round(args.scrape_s)))}s"
            with open(prom_cfg, "w", encoding="utf-8") as fh:
                fh.write(
                    f"global:\n"
                    f"  scrape_interval: {scrape_iv}\n"
                    f"  evaluation_interval: {scrape_iv}\n"
                    f"rule_files:\n"
                    f"  - {json.dumps(active_rules)}\n"
                    f"scrape_configs:\n"
                    f"  - job_name: tsdb\n"
                    f"    file_sd_configs:\n"
                    f"      - files:\n"
                    f"          - {json.dumps(targets_path)}\n"
                    f"        refresh_interval: 1s\n"
                )

            def stop_eval_proc():
                nonlocal eval_proc
                if eval_proc is not None and eval_proc.poll() is None:
                    eval_proc.terminate()
                    try:
                        eval_proc.wait(timeout=5)
                    except Exception:
                        eval_proc.kill()
                        eval_proc.wait(timeout=5)
                eval_proc = None

            # First try ephemeral 127.0.0.1:0 and parse the bound port from prom.log (per AGENTS.md Ports).
            with open(prom_log_path, "w", encoding="utf-8") as log_fh:
                eval_proc = subprocess.Popen(
                    [
                        native_prom,
                        f"--config.file={prom_cfg}",
                        f"--storage.tsdb.path={os.path.join(prom_dir, 'data')}",
                        "--web.listen-address=127.0.0.1:0",
                    ],
                    stdout=log_fh,
                    stderr=subprocess.STDOUT,
                )
            for _ in range(100):
                if stop_requested or eval_proc.poll() is not None:
                    break
                try:
                    with open(prom_log_path, "r", encoding="utf-8", errors="replace") as lf:
                        txt = lf.read()
                except OSError:
                    txt = ""
                m = re.search(r'address="?127\.0\.0\.1:([0-9]+)"?', txt)
                if m:
                    cand_p = int(m.group(1))
                    if cand_p > 0:
                        prom_port = cand_p
                    break
                time.sleep(0.2)
            if not prom_port:
                stop_eval_proc()

            if not prom_port and not stop_requested:
                for _ in range(5):
                    if stop_requested:
                        break
                    cand = pick_free_port()
                    with open(prom_log_path, "w", encoding="utf-8") as log_fh:
                        eval_proc = subprocess.Popen(
                            [
                                native_prom,
                                f"--config.file={prom_cfg}",
                                f"--storage.tsdb.path={os.path.join(prom_dir, 'data')}",
                                f"--web.listen-address=127.0.0.1:{cand}",
                            ],
                            stdout=log_fh,
                            stderr=subprocess.STDOUT,
                        )
                    time.sleep(0.4)
                    if eval_proc.poll() is None:
                        prom_port = cand
                        break
                    stop_eval_proc()
            if not prom_port:
                print(f"soak_alerts: FAIL: could not start native Prometheus (see {prom_log_path})", file=sys.stderr)
                sys.exit(1)
        elif active_eval == "podman":
            prom_cfg = os.path.join(prom_dir, "prometheus.yml")
            scrape_iv = f"{max(1, int(round(args.scrape_s)))}s"
            with open(prom_cfg, "w", encoding="utf-8") as fh:
                fh.write(
                    f"global:\n"
                    f"  scrape_interval: {scrape_iv}\n"
                    f"  evaluation_interval: {scrape_iv}\n"
                    f"rule_files:\n"
                    f"  - /soak/prom/rules.yml\n"
                    f"scrape_configs:\n"
                    f"  - job_name: tsdb\n"
                    f"    file_sd_configs:\n"
                    f"      - files:\n"
                    f"          - /soak/targets.json\n"
                    f"        refresh_interval: 1s\n"
                )
            # First try ephemeral port 127.0.0.1:0 and parse the bound port from podman logs (per AGENTS.md Ports).
            cname0 = f"tsdb-soak-prom-{os.getpid()}-{int(time.time())}-auto"
            r0 = subprocess.run(
                [
                    "podman", "run", "-d", "--rm",
                    "--user", "0",
                    "--name", cname0,
                    "--network", "host",
                    "-v", f"{soak_dir}:/soak:rw",
                    podman_image,
                    "--config.file=/soak/prom/prometheus.yml",
                    "--storage.tsdb.path=/soak/prom/data",
                    "--web.listen-address=127.0.0.1:0",
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
            why = r0.stderr.strip()  # podman's own words: a machine that cannot start containers looks like our fault
            if r0.returncode == 0:
                container_name = cname0
                for _ in range(100):
                    if stop_requested or not podman_is_running(cname0):
                        break
                    logs = subprocess.run(
                        ["podman", "logs", cname0],
                        stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT,
                        text=True,
                        timeout=5,
                    )
                    m = re.search(r'address="?127\.0\.0\.1:([0-9]+)"?', logs.stdout or "")
                    if m:
                        cand_p = int(m.group(1))
                        if cand_p > 0:
                            prom_port = cand_p
                        break
                    time.sleep(0.2)
                if not prom_port:
                    subprocess.run(["podman", "rm", "-f", cname0], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                    container_name = None

            if not prom_port and not stop_requested:
                for attempt in range(5):
                    if stop_requested:
                        break
                    cand = pick_free_port()
                    cname = f"tsdb-soak-prom-{os.getpid()}-{int(time.time())}-{attempt}"
                    r = subprocess.run(
                        [
                            "podman", "run", "-d", "--rm",
                            "--user", "0",
                            "--name", cname,
                            "--network", "host",
                            "-v", f"{soak_dir}:/soak:rw",
                            podman_image,
                            "--config.file=/soak/prom/prometheus.yml",
                            "--storage.tsdb.path=/soak/prom/data",
                            f"--web.listen-address=127.0.0.1:{cand}",
                        ],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.PIPE,
                        text=True,
                    )
                    why = r.stderr.strip() or why
                    if r.returncode == 0:
                        time.sleep(0.4)
                        if podman_is_running(cname):
                            container_name = cname
                            prom_port = cand
                            break
                        subprocess.run(["podman", "rm", "-f", cname], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if not prom_port:
                print(f"soak_alerts: FAIL: could not start Prometheus container: {why[-1200:] or 'it started and ended'}",
                      file=sys.stderr)
                sys.exit(1)
        else:
            port_file = os.path.join(prom_dir, "port")
            if os.path.exists(port_file):
                os.remove(port_file)
            eval_log = open(os.path.join(prom_dir, "eval.log"), "w", encoding="utf-8")
            cmd = [
                sys.executable,
                os.path.join(ALERTS_DIR, "eval_local.py"),
                "--rules", active_rules,
                "--file-sd", targets_path,
                "--port-file", port_file,
                "--interval", str(args.scrape_s),
            ]
            if os.getpid() > 1:
                cmd.extend(["--exit-with-parent", str(os.getpid())])
            eval_proc = subprocess.Popen(cmd, stdout=eval_log, stderr=subprocess.STDOUT)
            eval_log.close()

            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                if stop_requested:
                    print("soak_alerts: interrupted during startup", file=sys.stderr)
                    sys.exit(1)
                if eval_proc.poll() is not None:
                    print("soak_alerts: FAIL: eval_local.py exited during startup", file=sys.stderr)
                    sys.exit(1)
                if os.path.isfile(port_file) and os.path.getsize(port_file) > 0:
                    txt = open(port_file, "r", encoding="utf-8").read().strip()
                    if txt:
                        prom_port = int(txt.split()[0])
                        break
                time.sleep(0.1)
            if not prom_port:
                print("soak_alerts: FAIL: timed out waiting for eval_local.py port-file", file=sys.stderr)
                sys.exit(1)

        def evaluator_alive():
            if active_eval == "podman":
                return podman_is_running(container_name)
            return eval_proc is not None and eval_proc.poll() is None

        if not wait_ready(prom_port, 30.0, alive_fn=evaluator_alive, stop_fn=lambda: stop_requested):
            print(f"soak_alerts: FAIL: evaluator /-/ready failed on port {prom_port}", file=sys.stderr)
            sys.exit(1)

        if args.ready_file:
            with open(args.ready_file, "w", encoding="utf-8") as fh:
                fh.write(f"{active_eval} {prom_port}\n")

        print(f"soak_alerts: ready (backend={active_eval}, port={prom_port}, poll={args.poll_s}s, grace={args.grace_s}s)",
              flush=True)

        events_path = os.path.join(soak_dir, "events.jsonl")
        done_path = os.path.join(soak_dir, "soak.done")
        cursor = EventCursor(events_path)

        polls = 0
        consec_poll_errs = 0
        total_poll_errs = 0
        eval_fatal_msg = ""
        saw_targets = False
        saw_up_target = False
        rules_count = 0
        unexpected = []
        alerts_url = f"http://127.0.0.1:{prom_port}/api/v1/alerts"
        targets_url = f"http://127.0.0.1:{prom_port}/api/v1/targets"
        rules_url = f"http://127.0.0.1:{prom_port}/api/v1/rules"
        next_poll = time.monotonic() + min(args.poll_s, 1.0)

        def check_targets_file_nonempty():
            try:
                with open(targets_path, "r", encoding="utf-8") as tfh:
                    tdata = json.load(tfh)
                return any(bool(entry.get("targets")) for entry in tdata)
            except Exception:
                return False

        while not stop_requested:
            if args.parent_pid > 1 and os.getppid() != args.parent_pid:
                break
            if not evaluator_alive():
                eval_fatal_msg = f"evaluator ({active_eval}) died mid-run"
                print(f"soak_alerts: FAIL: {eval_fatal_msg}", file=sys.stderr, flush=True)
                break
            cursor.poll()
            if cursor.shutdown_ts is not None or os.path.isfile(done_path):
                break
            if not saw_targets and check_targets_file_nonempty():
                saw_targets = True
            now_m = time.monotonic()
            if now_m >= next_poll:
                try:
                    data = http_get_json(alerts_url, timeout=2.0)
                    consec_poll_errs = 0
                except Exception as exc:
                    consec_poll_errs += 1
                    total_poll_errs += 1
                    print(f"soak_alerts: warning: /api/v1/alerts poll error ({consec_poll_errs}): {exc}", file=sys.stderr)
                    if not evaluator_alive():
                        eval_fatal_msg = f"evaluator ({active_eval}) died during poll: {exc}"
                        print(f"soak_alerts: FAIL: {eval_fatal_msg}", file=sys.stderr, flush=True)
                        break
                    if consec_poll_errs >= 5:
                        eval_fatal_msg = f"{consec_poll_errs} consecutive /api/v1/alerts poll failures: {exc}"
                        print(f"soak_alerts: FAIL: {eval_fatal_msg}", file=sys.stderr, flush=True)
                        break
                    next_poll = now_m + min(args.poll_s, 1.0)
                    time.sleep(0.2)
                    continue

                t_poll = time.time()
                cursor.poll()
                if not saw_targets and check_targets_file_nonempty():
                    saw_targets = True
                if not saw_up_target:
                    try:
                        tdata = http_get_json(targets_url, timeout=2.0)
                        for at in tdata.get("data", {}).get("activeTargets", []):
                            if at.get("health") == "up":
                                saw_up_target = True
                                break
                    except Exception:
                        pass
                if rules_count == 0:
                    try:
                        rdata = http_get_json(rules_url, timeout=2.0)
                        for grp in rdata.get("data", {}).get("groups", []):
                            rules_count += len(grp.get("rules", []))
                    except Exception:
                        pass

                # Evaluate this pre-shutdown snapshot before honoring soak_shutdown / soak.done.
                t_eval = min(t_poll, cursor.shutdown_ts) if cursor.shutdown_ts is not None else t_poll
                polls += 1
                firing = []
                for al in data.get("data", {}).get("alerts", []):
                    if al.get("state") == "firing":
                        lbls = al.get("labels") or {}
                        firing.append((lbls.get("alertname", "?"), lbls.get("instance", "")))

                for aname, inst in firing:
                    allowed_here = False
                    for w in cursor.windows:
                        if t_eval < w.start_ts - 0.5:
                            continue
                        if w.end_ts is not None and t_eval > w.end_ts + args.grace_s:
                            continue
                        if aname in w.allowed or aname in w.required:
                            w.seen.add(aname)
                        if aname in w.allowed:
                            allowed_here = True
                    if not allowed_here:
                        unexpected.append((t_eval, aname, inst))
                        print(f"soak_alerts: UNEXPECTED alert firing outside allowed window: {aname} (instance={inst})",
                              flush=True)

                if cursor.shutdown_ts is not None or os.path.isfile(done_path):
                    break
                next_poll = time.monotonic() + args.poll_s
            time.sleep(0.2)

        cursor.poll()
        missing = []
        for w in cursor.windows:
            for req in sorted(w.required):
                if req not in w.seen:
                    missing.append((w.kind, req))
                    print(f"soak_alerts: MISSING required alert for fault '{w.kind}': {req}", flush=True)

        details = []
        if eval_fatal_msg:
            details.append(eval_fatal_msg)
        if polls == 0:
            details.append("0 /api/v1/alerts polls completed")
        if not saw_targets:
            details.append("targets.json never populated with scrape targets")
        if not saw_up_target:
            details.append("0 targets ever reported UP in /api/v1/targets")
        if rules_count == 0:
            details.append("0 alert rules loaded in /api/v1/rules")
        if unexpected:
            names = sorted({a for _, a, _ in unexpected})
            details.append(f"unexpected alerts: {', '.join(names)}")
        if missing:
            names = [f"{k}:{a}" for k, a in missing]
            details.append(f"missing required alerts: {', '.join(names)}")
        ok = (len(details) == 0)
        detail_str = "; ".join(details) if details else "all windows matched"

        summary_path = os.path.join(soak_dir, "alerts_summary.txt")
        with open(summary_path, "w", encoding="utf-8") as fh:
            fh.write(f"STATUS: {'PASS' if ok else 'FAIL'}\n")
            fh.write(f"BACKEND: {active_eval}\n")
            fh.write(f"POLLS: {polls}\n")
            fh.write(f"POLL_ERRORS: {total_poll_errs}\n")
            fh.write(f"RULES_LOADED: {rules_count}\n")
            fh.write(f"TARGETS_UP: {1 if saw_up_target else 0}\n")
            fh.write(f"WINDOWS: {len(cursor.windows)}\n")
            fh.write(f"UNEXPECTED_COUNT: {len(unexpected)}\n")
            fh.write(f"MISSING_REQUIRED_COUNT: {len(missing)}\n")
            fh.write(f"DETAIL: {detail_str}\n")

        if ok:
            print(f"soak_alerts: PASS (backend={active_eval}, polls={polls}, windows={len(cursor.windows)})", flush=True)
            sys.exit(0)
        else:
            print(f"soak_alerts: FAIL: {detail_str}", file=sys.stderr, flush=True)
            sys.exit(1)
    finally:
        if container_name:
            subprocess.run(["podman", "rm", "-f", container_name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if eval_proc is not None and eval_proc.poll() is None:
            safe_terminate_pid(eval_proc.pid)
            try:
                eval_proc.wait(timeout=5)
            except Exception:
                pass


if __name__ == "__main__":
    main()
