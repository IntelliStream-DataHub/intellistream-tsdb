#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Validate dist/ systemd units, cluster.properties, chrony drop-in, and tarball packing;
# when Podman and the AlmaLinux 10 image are available, boot systemd inside AlmaLinux 10
# (--systemd=always) and test tsdbd-cluster@n1..n3 lifecycle, kill -9 rejoin, fail-stop
# start-limit burst, clean stop, and a start-limit-less mutant.
#
#   tests/distro/units.sh [path/to/tsdb-VERSION-x86_64-linux.tar.gz]
#   REQUIRE_PODMAN=1   fail instead of skipping when Podman / AlmaLinux 10 init image / tarball is unavailable
#   IMAGE=...          override the AlmaLinux 10 systemd container image (default: docker.io/almalinux/10-init:10)
set -u
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
cd "$root" || exit 2

tmp=$(mktemp -d "${TMPDIR:-/tmp}/tsdb-units-check.XXXXXX") || exit 2
cid=""
cleanup() {
    if [ -n "$cid" ]; then
        podman rm -f "$cid" >/dev/null 2>&1 || true
    fi
    rm -rf "$tmp"
}
trap cleanup EXIT

fail() {
    echo "units.sh: FAIL: $*" >&2
    exit 1
}

skip_or_fail() {
    if [ "${REQUIRE_PODMAN:-0}" = 1 ]; then
        fail "$*"
    fi
    echo "SKIP: $*"
    exit 0
}

# 1. Check expected files and directives exist.
for f in \
    dist/tsdbd.service \
    dist/tsdbd-cluster@.service \
    dist/cluster.properties \
    dist/chrony/tsdb.conf \
    dist/alerts/tsdb.rules.yml \
    dist/README.dist; do
    [ -s "$f" ] || fail "missing or empty $f"
done

grep -q '^ExecStart=/usr/local/bin/tsdbd --config /etc/tsdb/%i\.properties$' dist/tsdbd-cluster@.service \
    || fail "dist/tsdbd-cluster@.service lacks expected ExecStart"
for line in \
    '^Restart=on-failure$' \
    '^RestartSec=5$' \
    '^StartLimitIntervalSec=600$' \
    '^StartLimitBurst=3$' \
    '^KillSignal=SIGTERM$' \
    '^TimeoutStopSec=120$' \
    '^After=network-online\.target time-sync\.target$' \
    '^Wants=network-online\.target$' \
    '^StateDirectory=tsdb/%i$' \
    '^StateDirectoryMode=0750$' \
    '^LimitNOFILE=1048576$' \
    '^LimitMEMLOCK=infinity$' \
    '^NoNewPrivileges=yes$' \
    '^ProtectSystem=strict$' \
    '^ProtectHome=yes$' \
    '^PrivateTmp=yes$' \
    '^DevicePolicy=closed$' \
    '^DeviceAllow=char-infiniband_verbs rw$' \
    '^DeviceAllow=/dev/infiniband/rdma_cm rw$' \
    '^DeviceAllow=block-sd rw$' \
    '^DeviceAllow=block-blkext rw$' \
    '^DeviceAllow=block-device-mapper rw$' \
    '^DeviceAllow=block-virtblk rw$' \
    '^ProtectKernelModules=yes$'; do
    grep -q "$line" dist/tsdbd-cluster@.service \
        || fail "dist/tsdbd-cluster@.service missing directive: $line"
done
grep -q '^# *ReadWritePaths=' dist/tsdbd-cluster@.service \
    || fail "dist/tsdbd-cluster@.service missing commented ReadWritePaths= guidance"

grep -q '^maxslewrate 500$' dist/chrony/tsdb.conf \
    || fail "dist/chrony/tsdb.conf missing 'maxslewrate 500'"

for pat in 'tsdbd-cluster@\.service' 'cluster\.properties' 'chrony/tsdb\.conf' 'alerts/'; do
    grep -q "$pat" tools/mkdist.sh \
        || fail "tools/mkdist.sh does not pack $pat"
done

grep -q 'docs/cluster-operations\.md' dist/README.dist \
    || fail "dist/README.dist does not reference docs/cluster-operations.md"

# 2. Validate unit syntax with systemd-analyze verify when installed.
if command -v systemd-analyze >/dev/null 2>&1; then
    sed 's|ExecStart=/usr/local/bin/tsdbd|ExecStart=/bin/true|' dist/tsdbd.service > "$tmp/tsdbd.service"
    sed 's|ExecStart=/usr/local/bin/tsdbd|ExecStart=/bin/true|' dist/tsdbd-cluster@.service > "$tmp/tsdbd-cluster@.service"
    chmod 644 "$tmp/tsdbd.service" "$tmp/tsdbd-cluster@.service"
    ln -s tsdbd-cluster@.service "$tmp/tsdbd-cluster@n1.service"
    v_out=$(systemd-analyze verify --recursive-errors=no --man=no "$tmp/tsdbd.service" "$tmp/tsdbd-cluster@n1.service" 2>&1)
    v_rc=$?
    if [ $v_rc -ne 0 ]; then
        echo "$v_out" >&2
        fail "systemd-analyze verify failed (exit $v_rc)"
    fi
    echo "ok: systemd-analyze verify passed for dist/tsdbd.service and dist/tsdbd-cluster@.service"
else
    echo "SKIP: systemd-analyze not installed; skipping unit syntax verification"
fi

# 3. Validate every non-comment key in dist/cluster.properties (and dist/tsdbd.properties)
#    against server/tsdbd_keys.h, and ensure removed R13 keys are absent.
python3 - server/tsdbd_keys.h dist/cluster.properties dist/tsdbd.properties <<'PY' || fail "properties key verification failed"
import re
import sys

keys_h = sys.argv[1]
prop_files = sys.argv[2:]

with open(keys_h, "r", encoding="utf-8") as fh:
    src = fh.read()

valid_keys = set(re.findall(r'CK_[SIBNEDZL]\(\s*"([^"]+)"', src))
if not valid_keys:
    raise SystemExit("failed to parse any keys from " + keys_h)

for pf in prop_files:
    seen = {}
    with open(pf, "r", encoding="utf-8") as fh:
        lines = fh.readlines()
    i = 0
    while i < len(lines):
        raw = lines[i].rstrip("\r\n")
        i += 1
        stripped = raw.lstrip()
        if not stripped or stripped[0] in ("#", "!"):
            continue
        while raw.endswith("\\") and i < len(lines):
            raw = raw[:-1] + lines[i].rstrip("\r\n").lstrip()
            i += 1
        m = re.match(r'^([^\s=:]+)\s*(?:[=:]|\s)\s*(.*)$', raw.lstrip())
        if not m:
            raise SystemExit(f"{pf}:{i}: malformed property line: {raw!r}")
        k = m.group(1)
        if k in seen:
            raise SystemExit(f"{pf}:{i}: duplicate key {k!r} (first on line {seen[k]})")
        seen[k] = i
        if k not in valid_keys:
            raise SystemExit(f"{pf}:{i}: key {k!r} not in {keys_h}")
        if k == "cluster.chunk.dir":
            raise SystemExit(f"{pf}:{i}: removed key {k!r} must not be used")
    print(f"ok: verified {len(seen)} key(s) in {pf} against {keys_h}")
PY

# Verify tsdbd --check-config parses dist/cluster.properties and a materialized instance copy if built.
tsdbd_bin=${TSDBD:-build/tsdbd}
if [ -x "$tsdbd_bin" ]; then
    cp dist/cluster.properties "$tmp/cluster.properties"
    chmod 600 "$tmp/cluster.properties"
    "$tsdbd_bin" --config "$tmp/cluster.properties" --check-config >/dev/null \
        || fail "$tsdbd_bin --config dist/cluster.properties --check-config failed"
    sed -e 's|^cluster.state.dir = .*|cluster.state.dir = /var/lib/tsdb/n1|' \
        -e 's|^storage.disks = .*|storage.disks = /srv/tsdb/n1/nvme0:nvme, /srv/tsdb/n1/hdd0:hdd|' \
        -e 's|^cluster.peer.port = .*|cluster.peer.port = 0|' \
        -e 's|^server.port = .*|server.port = 0|' \
        -e 's|^#server.io = epoll|server.io = epoll|' \
        dist/cluster.properties > "$tmp/n1.properties"
    printf 'server.port.file = /var/lib/tsdb/n1/port\ncluster.allow.shared.device = true\n' >> "$tmp/n1.properties"
    chmod 600 "$tmp/n1.properties"
    "$tsdbd_bin" --config "$tmp/n1.properties" --check-config >/dev/null \
        || fail "$tsdbd_bin --config materialized n1.properties --check-config failed"
    echo "ok: $tsdbd_bin --check-config accepted dist/cluster.properties and materialized instance copy"
else
    echo "SKIP: $tsdbd_bin not built; skipping tsdbd --check-config check"
fi

# 4. AlmaLinux 10 Podman --systemd=always integration test.
tarball=""
if [ $# -ge 1 ]; then
    tarball=$1
    [ -f "$tarball" ] || fail "tarball not found: $tarball"
else
    for cand in build-dist/tsdb-*-x86_64-linux.tar.gz; do
        if [ -f "$cand" ]; then
            tarball=$cand
            break
        fi
    done
fi

if [ -z "$tarball" ]; then
    skip_or_fail "no dist tarball found (run make dist or pass TARBALL); skipping Podman systemd test"
fi
tarball=$(cd "$(dirname "$tarball")" && pwd)/$(basename "$tarball")

if ! command -v podman >/dev/null 2>&1; then
    skip_or_fail "podman not installed; skipping Podman systemd test"
fi
if ! podman info >/dev/null 2>&1; then
    skip_or_fail "podman unavailable in this environment; skipping Podman systemd test"
fi

image=${IMAGE:-docker.io/almalinux/10-init:10}
if ! podman image exists "$image"; then
    if ! podman pull -q "$image" >/dev/null 2>&1; then
        skip_or_fail "AlmaLinux 10 init image $image not available; skipping Podman systemd test"
    fi
fi

# Ensure the image has /sbin/init for --systemd=always.
if ! podman run --rm --network none --security-opt label=disable "$image" test -x /sbin/init >/dev/null 2>&1; then
    skip_or_fail "AlmaLinux 10 image $image has no /sbin/init; skipping Podman systemd test"
fi

cid=$(podman run -d --systemd=always --network none --security-opt label=disable \
    -v "$tarball":/dist.tar.gz:ro \
    "$image" /sbin/init 2>"$tmp/podman-run.err") || true
if [ -z "$cid" ]; then
    [ -s "$tmp/podman-run.err" ] && cat "$tmp/podman-run.err" >&2
    skip_or_fail "podman --systemd=always failed to start container; skipping Podman systemd test"
fi

# Wait for systemd inside container to finish booting.
boot_ok=0
for _ in $(seq 1 60); do
    st=$(podman exec "$cid" systemctl is-system-running 2>/dev/null || true)
    if [ "$st" = "running" ] || [ "$st" = "degraded" ]; then
        boot_ok=1
        break
    fi
    sleep 0.5
done
if [ "$boot_ok" -ne 1 ]; then
    skip_or_fail "systemd inside Podman container did not reach running state; skipping Podman systemd test"
fi

podman exec -i "$cid" bash -s <<'INNER' || fail "AlmaLinux 10 Podman systemd unit test failed"
set -eu

safe_kill() {
    local sig=$1 pid=$2
    case $pid in ''|*[!0-9]*) echo "safe_kill: refusing invalid pid '$pid'" >&2; return 1 ;; esac
    [ "$pid" -gt 1 ] || { echo "safe_kill: refusing pid '$pid'" >&2; return 1; }
    kill "-$sig" "$pid"
}

mkdir -p /tmp/dist
tar -C /tmp/dist -xzf /dist.tar.gz
set -- /tmp/dist/tsdb-*-x86_64-linux
pkg=$1
cd "$pkg"

# Verify tarball contents added for P5 and alerts.
for rel in \
    bin/tsdbd \
    bin/tsdb \
    systemd/tsdbd.service \
    systemd/tsdbd.properties \
    systemd/tsdbd-cluster@.service \
    systemd/cluster.properties \
    chrony/tsdb.conf \
    alerts/tsdb.rules.yml; do
    [ -s "$rel" ] || { echo "missing in tarball: $rel" >&2; exit 1; }
done

install -m 755 bin/tsdbd bin/tsdb /usr/local/bin/
install -d /etc/tsdb /etc/chrony.d
install -m 644 chrony/tsdb.conf /etc/chrony.d/tsdb.conf
install -m 644 systemd/tsdbd-cluster@.service /etc/systemd/system/

id tsdb >/dev/null 2>&1 || useradd -r -s /sbin/nologin -d /var/lib/tsdb tsdb
/usr/local/bin/tsdb cluster secret /etc/tsdb/cluster.secret
chown tsdb:tsdb /etc/tsdb/cluster.secret
chmod 600 /etc/tsdb/cluster.secret

printf 'test-admin-pass\n' > /etc/tsdb/admin.pw
chown tsdb:tsdb /etc/tsdb/admin.pw
chmod 600 /etc/tsdb/admin.pw

for i in 1 2 3; do
    inst="n$i"
    mkdir -p "/srv/tsdb/$inst/nvme0" "/srv/tsdb/$inst/hdd0"
    chown -R tsdb:tsdb "/srv/tsdb/$inst"
    runuser -u tsdb -- /usr/local/bin/tsdb disk init "/srv/tsdb/$inst/nvme0:nvme"
    runuser -u tsdb -- /usr/local/bin/tsdb disk init "/srv/tsdb/$inst/hdd0:hdd"

    sed -e "s|^cluster.state.dir = .*|cluster.state.dir = /var/lib/tsdb/$inst|" \
        -e "s|^storage.disks = .*|storage.disks = /srv/tsdb/$inst/nvme0:nvme, /srv/tsdb/$inst/hdd0:hdd|" \
        -e 's|^cluster.peer.port = .*|cluster.peer.port = 0|' \
        -e 's|^server.port = .*|server.port = 0|' \
        -e 's|^#server.io = epoll|server.io = epoll|' \
        -e 's|^metrics.port = .*|metrics.port = auto|' \
        systemd/cluster.properties > "/etc/tsdb/$inst.properties"
    cat >> "/etc/tsdb/$inst.properties" <<EOF
server.port.file = /var/lib/tsdb/$inst/port
cluster.advertise = 127.0.0.1
cluster.allow.shared.device = true
EOF
    chown tsdb:tsdb "/etc/tsdb/$inst.properties"
    chmod 600 "/etc/tsdb/$inst.properties"

    mkdir -p "/etc/systemd/system/tsdbd-cluster@$inst.service.d"
    cat > "/etc/systemd/system/tsdbd-cluster@$inst.service.d/disks.conf" <<EOF
[Service]
ReadWritePaths=/srv/tsdb/$inst/nvme0 /srv/tsdb/$inst/hdd0
EOF
done

systemctl daemon-reload
systemctl start tsdbd-cluster@n1 tsdbd-cluster@n2 tsdbd-cluster@n3

wait_port_file() {
    local pf=$1
    local min_pid=${2:-0}
    local t
    for t in $(seq 1 150); do
        if [ -s "$pf" ]; then
            read -r cp pid mp pp < "$pf" || true
            if [ "${cp:-0}" -gt 0 ] && [ "${pp:-0}" -gt 0 ] && [ "${pid:-0}" -gt 1 ] && [ "$pid" != "$min_pid" ]; then
                return 0
            fi
        fi
        sleep 0.2
    done
    return 1
}

wait_port_file /var/lib/tsdb/n1/port
read -r c1 pid1 m1 p1 < /var/lib/tsdb/n1/port
wait_port_file /var/lib/tsdb/n2/port
read -r c2 pid2 m2 p2 < /var/lib/tsdb/n2/port
wait_port_file /var/lib/tsdb/n3/port
read -r c3 pid3 m3 p3 < /var/lib/tsdb/n3/port

/usr/local/bin/tsdb cluster init "127.0.0.1:$p1" \
    --secret-file /etc/tsdb/cluster.secret \
    --superuser admin --password-file /etc/tsdb/admin.pw
/usr/local/bin/tsdb cluster node add "127.0.0.1:$p1" "127.0.0.1:$p2" --secret-file /etc/tsdb/cluster.secret
/usr/local/bin/tsdb cluster node add "127.0.0.1:$p1" "127.0.0.1:$p3" --secret-file /etc/tsdb/cluster.secret

wait_members_up() {
    local want=$1
    local want_peer=${2:-}
    local t st
    for t in $(seq 1 100); do
        st=$(/usr/local/bin/tsdb cluster status "127.0.0.1:$p1" --secret-file /etc/tsdb/cluster.secret --json 2>/dev/null || true)
        if echo "$st" | grep -q "\"members_total\": $want" && echo "$st" | grep -q "\"members_up\": $want"; then
            if [ -z "$want_peer" ] || echo "$st" | grep -q "\"peer\": \"$want_peer\""; then
                return 0
            fi
        fi
        sleep 0.2
    done
    echo "cluster did not reach $want members up${want_peer:+ (peer $want_peer)}: $st" >&2
    return 1
}

wait_members_up 3
echo "ok: cluster of 3 systemd instances initialized and all 3 up"

# Test kill -9 on n3 -> Restart=on-failure brings it back and it rejoins with its new peer port.
safe_kill KILL "$pid3"
wait_port_file /var/lib/tsdb/n3/port "$pid3" || { echo "n3 did not restart after kill -9" >&2; exit 1; }
read -r c3_new pid3_new m3_new p3_new < /var/lib/tsdb/n3/port
[ "${p3_new:-0}" -gt 0 ] || { echo "n3 restarted without valid peer port" >&2; exit 1; }
wait_members_up 3 "127.0.0.1:$p3_new"
echo "ok: tsdbd-cluster@n3 restarted after kill -9 (pid $pid3_new, peer 127.0.0.1:$p3_new) and rejoined cluster"

# Test clean systemctl stop.
systemctl stop tsdbd-cluster@n1 tsdbd-cluster@n2 tsdbd-cluster@n3
for inst in n1 n2 n3; do
    as=$(systemctl show -p ActiveState --value "tsdbd-cluster@$inst")
    res=$(systemctl show -p Result --value "tsdbd-cluster@$inst")
    mpid=$(systemctl show -p MainPID --value "tsdbd-cluster@$inst")
    [ "$as" = "inactive" ] || { echo "$inst ActiveState=$as after stop" >&2; exit 1; }
    [ "$res" = "success" ] || { echo "$inst Result=$res after stop" >&2; exit 1; }
    [ "$mpid" = "0" ] || { echo "$inst MainPID=$mpid after stop" >&2; exit 1; }
done
for cf in /proc/[0-9]*/comm; do
    [ -r "$cf" ] || continue
    if [ "$(cat "$cf" 2>/dev/null || true)" = "tsdbd" ]; then
        echo "tsdbd still running ($cf) after systemctl stop" >&2
        exit 1
    fi
done
echo "ok: clean systemctl stop verified"

# Test fail-stop burst: uninitialized disk causes persistent exit 1; systemd must stop at failed after 3 restarts.
mkdir -p /srv/tsdb/failstop/uninit
chown -R tsdb:tsdb /srv/tsdb/failstop
sed -e 's|^cluster.state.dir = .*|cluster.state.dir = /var/lib/tsdb/failstop|' \
    -e 's|^storage.disks = .*|storage.disks = /srv/tsdb/failstop/uninit:nvme|' \
    -e 's|^cluster.peer.port = .*|cluster.peer.port = 0|' \
    -e 's|^server.port = .*|server.port = 0|' \
    -e 's|^#server.io = epoll|server.io = epoll|' \
    -e 's|^metrics.port = .*|metrics.port = auto|' \
    systemd/cluster.properties > /etc/tsdb/failstop.properties
printf 'cluster.allow.shared.device = true\n' >> /etc/tsdb/failstop.properties
chown tsdb:tsdb /etc/tsdb/failstop.properties
chmod 600 /etc/tsdb/failstop.properties

mkdir -p /etc/systemd/system/tsdbd-cluster@failstop.service.d
cat > /etc/systemd/system/tsdbd-cluster@failstop.service.d/disks.conf <<'EOF'
[Service]
ReadWritePaths=/srv/tsdb/failstop/uninit
EOF

systemctl daemon-reload
systemctl reset-failed tsdbd-cluster@failstop 2>/dev/null || true
systemctl start tsdbd-cluster@failstop || true

hit_failed=0
for _ in $(seq 1 120); do
    as=$(systemctl show -p ActiveState --value tsdbd-cluster@failstop)
    res=$(systemctl show -p Result --value tsdbd-cluster@failstop)
    if [ "$as" = "failed" ] && [ "$res" = "start-limit-hit" ]; then
        hit_failed=1
        break
    fi
    sleep 0.5
done
[ "$hit_failed" -eq 1 ] || {
    echo "failstop unit did not reach failed/start-limit-hit (ActiveState=$as Result=$res)" >&2
    exit 1
}
nrestarts=$(systemctl show -p NRestarts --value tsdbd-cluster@failstop)
[ "$nrestarts" -ge 1 ] && [ "$nrestarts" -le 3 ] || { echo "failstop unit restarted $nrestarts times (expected 1..3)" >&2; exit 1; }
echo "ok: fail-stop burst stopped at failed (Result=start-limit-hit, NRestarts=$nrestarts)"

# Mutant check: copy of unit without StartLimitBurst/StartLimitIntervalSec must fail the loop check (NRestarts >= 4).
grep -v -E '^StartLimit(Burst|IntervalSec)=' /etc/systemd/system/tsdbd-cluster@.service \
    > /etc/systemd/system/tsdbd-cluster-mutant@.service
mkdir -p /etc/systemd/system/tsdbd-cluster-mutant@failstop.service.d
cp /etc/systemd/system/tsdbd-cluster@failstop.service.d/disks.conf \
    /etc/systemd/system/tsdbd-cluster-mutant@failstop.service.d/disks.conf
systemctl daemon-reload
systemctl start tsdbd-cluster-mutant@failstop || true

mutant_looped=0
for _ in $(seq 1 80); do
    as=$(systemctl show -p ActiveState --value tsdbd-cluster-mutant@failstop)
    nr=$(systemctl show -p NRestarts --value tsdbd-cluster-mutant@failstop)
    if [ "$as" = "failed" ]; then
        break
    fi
    if [ "$nr" -ge 4 ]; then
        mutant_looped=1
        break
    fi
    sleep 0.5
done
systemctl stop tsdbd-cluster-mutant@failstop 2>/dev/null || true
[ "$mutant_looped" -eq 1 ] || {
    echo "mutant unit without StartLimitBurst did not loop past 3 restarts (ActiveState=$as NRestarts=$nr)" >&2
    exit 1
}
echo "ok: mutant without StartLimitBurst looped as expected (NRestarts=$nr)"
INNER

echo "ok: AlmaLinux 10 Podman systemd cluster unit tests passed"
