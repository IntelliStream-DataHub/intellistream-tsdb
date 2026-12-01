# Cluster operations

This guide is for operators who install, size, run, upgrade, back up, and repair a production `tsdb` cluster (v0.11.0). Every procedure that runs commands against a cluster is backed by an executable script in `tests/cluster/runbooks/` (`make runbook-test`), so the commands printed here are tested against `tsdbd` and `tsdb`.

## Contents

- [Install](#install)
- [Sizing](#sizing)
- [Volumes](#volumes)
- [Nodes](#nodes)
- [Dead disk](#dead-disk)
- [Dead node](#dead-node)
- [Two or more down](#two-or-more-down)
- [Rolling upgrades](#rolling-upgrades)
- [Format change](#format-change)
- [Backup and restore](#backup-and-restore)
- [Alerts](#alerts)
- [Salvage](#salvage)

## Install

### What you need

- **Binaries (`make dist`)**: unpack the Linux x86-64 tarball (`bin/tsdbd` and `bin/tsdb`), or build from source with `make`.
- **Service supervision (`dist/tsdbd.service`)**: run `tsdbd` under systemd with `Restart=on-failure` and a start limit. A restart after a storage fail-stop reopens safely from disk, while a broken disk that fails at every start must hit the start limit instead of looping forever.
- **Clock sync (`chrony`)**: keep `chrony` running with slewing only (no backwards steps) and drift bounded well below the cluster lease allowance (`--drift-ppm`, default `500` ppm).
- **Disk layout**:
  - `--state-dir` holds the node's Raft log and identity. Put it on the local OS disk (mirrored boot SSD), never on NFS, and never restore it from a backup.
  - Initialize each data disk once with `tsdb disk init PATH[:nvme|ssd|hdd]` (omit `:CLASS` on bare disks so `tsdb` detects the class and measures `fdatasync` latency). Fast disks (`nvme`, `ssd`) hold the WAL, young parts, and `.ec` indexes; hard drives (`hdd`) hold one chunk store per disk.
- **Cluster secret and ports**: create one shared 32-byte hex secret with `tsdb cluster secret FILE` (mode `0600`) and copy it to every server. Allow TCP access on the client port (default `7070`), the peer port (`--peer-port`), and optionally the Prometheus `--metrics-port`.
- **Default redundancy**: `tsdb cluster init` defaults to `ec=4+2` when 7 or more storage-capable servers are present, or `replicas=3` on smaller clusters. You can also set redundancy per volume with `--redundancy`.

### Start a three-node cluster

On three production servers, each server has its own disks and fixed ports (for example `--port 7070 --peer-port 7071`), and you create a superuser (`tsdb cluster init ... --superuser admin --password-file ...`) instead of passing `--no-auth`.

The runnable block below starts three nodes on one machine so you can verify the full flow end to end:

- `--port 0 --peer-port 0 --port-file ...` lets the kernel pick free ports and writes them to each node's port file.
- `--allow-shared-device` permits multiple nodes on the same filesystem on one test host; omit it on separate servers.
- `--no-auth` skips client logins on loopback; omit it in production.

<!-- runbook install -->
```sh
D=/tmp/tsdb-install
rm -rf "$D" && mkdir -p "$D"
build/tsdb cluster secret "$D/secret"

cport() { cut -d' ' -f1 "$D/n$1/port"; }
pport() { cut -d' ' -f4 "$D/n$1/port"; }
peer()  { echo "127.0.0.1:$(pport "$1")"; }
status() { build/tsdb cluster status "$(peer "$1")" --secret-file "$D/secret"; }

wait_port() {
    pid=$(cat "$D/n$1/pid")
    for _ in $(seq 150); do
        if [ -s "$D/n$1/port" ] && [ -n "$(pport "$1" 2>/dev/null)" ]; then
            return 0
        fi
        kill -0 "$pid" 2>/dev/null || { echo "node $1 exited early" >&2; return 1; }
        sleep 0.1
    done
    echo "timed out waiting for node $1 port file" >&2
    return 1
}

wait_for() {
    for _ in $(seq 150); do
        st=$(status "$1" 2>/dev/null || true)
        printf '%s\n' "$st" | grep -qE "$2" && return 0
        sleep 0.2
    done
    echo "timed out waiting for: $2" >&2
    return 1
}

for n in 1 2 3; do
    mkdir -p "$D/n$n/nvme" "$D/n$n/state"
    build/tsdb disk init "$D/n$n/nvme:nvme"
    build/tsdbd --cluster --no-auth --state-dir "$D/n$n/state" \
        --disk "$D/n$n/nvme:nvme" --allow-shared-device \
        --rack "rack$n" --cluster-secret-file "$D/secret" \
        --port 0 --peer-port 0 --port-file "$D/n$n/port" \
        >>"$D/n$n/log" 2>&1 &
    echo $! > "$D/n$n/pid"
    wait_port "$n"
done

build/tsdb cluster init "$(peer 1)" --secret-file "$D/secret"
build/tsdb cluster node add "$(peer 1)" "$(peer 2)" --secret-file "$D/secret"
build/tsdb cluster node add "$(peer 1)" "$(peer 3)" --secret-file "$D/secret"
wait_for 1 '^group voters 1,2,3 learners -$'

build/tsdb cluster volume add "$(peer 1)" plant --redundancy replicas=3 --secret-file "$D/secret"
for n in 1 2 3; do
    wait_for 1 "^replica volume 1 node $n rid [0-9a-f]+ open_gen 1$"
done
wait_for 1 '^volume 1 name plant .* isr 1,2,3 '

leads=$(status 1 | awk '$1 == "volume" && $4 == "plant" { for (i = 1; i <= NF; i++) if ($i == "leader") { print $(i + 1); exit } }')
TSDB_VOLUME=plant build/client-example 127.0.0.1 "$(cport "$leads")"
status 1
```

When you run this by hand, stop the three servers by their saved PIDs (`kill $(cat "$D"/n[123]/pid)`) and remove `"$D"` when finished.

## Sizing

(to be filled by R11)

## Volumes

(to be filled by P5)

## Nodes

(to be filled by P5)

## Dead disk

(to be filled by P5)

## Dead node

(to be filled by P5)

## Two or more down

(to be filled by P5)

## Rolling upgrades

(to be filled by P1/P2/P5)

## Format change

(to be filled by P1/P2/P5)

## Backup and restore

(to be filled by P3/P5)

## Alerts

(to be filled by P4/P5)

### Alert: Young margin zero

(to be filled by P4/P5)

### Alert: Settled margin zero

(to be filled by P4/P5)

### Alert: Margin below m

(to be filled by P4/P5)

### Alert: Volume unavailable

(to be filled by P4/P5)

### Alert: Volume diverged

(to be filled by P4/P5)

### Alert: Volume lost

(to be filled by P4/P5)

### Alert: Member down

(to be filled by P4/P5)

### Alert: Server not scraped

(to be filled by P4/P5)

### Alert: Volume local fault

(to be filled by P4/P5)

### Alert: Metadata quorum lost

(to be filled by P4/P5)

### Alert: Young tier filling

(to be filled by P4/P5)

### Alert: Snapshot stalled

(to be filled by P4/P5)

### Alert: Rebuild stalled

(to be filled by P4/P5)

### Alert: Settle backlog

(to be filled by P4/P5)

### Alert: Scrub overdue

(to be filled by P4/P5)

### Alert: Disk down

(to be filled by P4/P5)

### Alert: Disk filling

(to be filled by P4/P5)

### Alert: Clock offset

(to be filled by P4/P5)

### Alert: Clock unsynchronized

(to be filled by P4/P5)

### Alert: Versions mixed

(to be filled by P4/P5)

### Alert: Backup overdue

(to be filled by P4/P5)

## Salvage

(to be filled by P5)
