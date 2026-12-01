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

- **Binaries (`make dist`)**: unpack the Linux x86-64 release tarball (`bin/tsdbd` and `bin/tsdb`) into `/usr/local/bin/`, or build from source with `make`. On SELinux hosts, run `restorecon -v /usr/local/bin/tsdbd /usr/local/bin/tsdb`, and create a dedicated unprivileged user (`useradd -r -s /sbin/nologin -d /var/lib/tsdb tsdb`).
- **Service supervision (`dist/tsdbd-cluster@.service`)**: run `tsdbd` under systemd as `tsdbd-cluster@NODE` (`ExecStart=/usr/local/bin/tsdbd --config /etc/tsdb/%i.properties`). The unit sets `Restart=on-failure` with `StartLimitIntervalSec=600` and `StartLimitBurst=3`: a restart after a storage fail-stop reopens safely from disk, while a broken disk that fails at every start stops in `failed` instead of looping forever. Add every path from `storage.disks` to `ReadWritePaths=` via `systemctl edit tsdbd-cluster@NODE` (`ProtectSystem=strict` keeps the rest of the filesystem read-only).
- **Node configuration (`dist/cluster.properties`)**: install a copy at `/etc/tsdb/NODE.properties` (mode `0644`, not group- or world-writable). Set `cluster.enabled = true`, `cluster.secret.file`, `cluster.state.dir`, `cluster.role` (`both`, `compute`, or `storage`), `cluster.advertise`, `cluster.peer.port`, `cluster.rack`, `storage.disks`, `server.listen`, `server.port`, and `metrics.bind` / `metrics.port` (on AlmaLinux 10 or containers where `kernel.io_uring_disabled=2`, also set `server.io = epoll`). Always run `tsdbd --config /etc/tsdb/NODE.properties --check-config` before `systemctl restart tsdbd-cluster@NODE`; `.properties` settings are read at start and do not hot-reload.
- **Clock sync (`dist/chrony/tsdb.conf`)**: install `dist/chrony/tsdb.conf` (`maxslewrate 500`) to `/etc/chrony.d/tsdb.conf` and restart `chronyd`. `tsdbd` leader read leases rely on slewing-only clocks (no backwards steps) with drift bounded well below `--drift-ppm` (default `500` ppm).
- **Disk layout**:
  - `cluster.state.dir` / `--state-dir` (`/var/lib/tsdb/NODE` via `StateDirectory=tsdb/%i`) holds the node's Raft log and identity. Put it on the local OS disk (mirrored boot SSD), **never** on NFS/CIFS (refused at start), and **never restore it from a backup** (a stale Raft log risks split-brain or lost commits).
  - Initialize each data disk once as the `tsdb` user with `tsdb disk init PATH[:nvme|ssd|hdd]` (omit `:CLASS` on bare disks so `tsdb` detects the class and measures `fdatasync` latency). Fast disks (`nvme`, `ssd`) hold the WAL, young parts, and `.ec` indexes; hard drives (`hdd`) hold one chunk store per disk.
- **Cluster secret and ports**: create one shared 32-byte hex secret with `tsdb cluster secret /etc/tsdb/cluster.secret` (mode `0600`, owned by `tsdb:tsdb`) and copy it securely to every server. `tsdbd` has no built-in TLS, so bind and allow TCP only on trusted cluster/management networks for the client port (default `7070`), the peer port (`7071` / `--peer-port`), and the Prometheus `--metrics-port` (`9170`).
- **Authentication (`--superuser`)**: in production, omit `--no-auth` and create the first superuser when initializing the cluster (`tsdb cluster init PEER --secret-file /etc/tsdb/cluster.secret --superuser admin --password-file /etc/tsdb/admin.pw`, mode `0600`); see [cluster-preview.md](cluster-preview.md#logins).
- **Monitoring and alerts (`dist/alerts/tsdb-cluster.rules.yml`)**: scrape every `tsdbd` metrics endpoint (`metrics.bind:metrics.port`) from Prometheus under `job="tsdb"` (see [metrics.md](metrics.md)) and load `dist/alerts/tsdb-cluster.rules.yml` into Prometheus/Alertmanager.
- **Default redundancy**: `tsdb cluster init` sets the cluster's default replication factor (`--replication`, default `3`); `tsdb cluster volume add` creates `replicas=N` unless you pass `--redundancy ec=K+M` (recommended once 7 or more storage-capable servers are present).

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

For full tables, formulas, and hardware worked examples, see [sizing.md](sizing.md) and the measured cluster baselines in [benchmarks-cluster.md](benchmarks-cluster.md). In summary:

- **Settled storage per row**: raw `(timestamp, float32)` sensor data is 12 bytes/row. On the 100-million-row mixed 7-sensor cluster benchmark (one compressed `.part` copy `B = 1.407 bytes/row`), steady-state storage across all nodes combined is **4.22 B/row** for `replicas=3`, **2.14 B/row** for `ec=4+2`, **1.79 B/row** for `ec=8+2`, **2.16 B/row** for `ec=8+4`, and **1.81 B/row** for `ec=16+4`. Chunk stores stop accepting new settles at the cluster fill mark `95% × (1 - largest_domain_share)` (around `81–90%` on equal nodes) so room remains to rebuild one lost server without waiting for replacement hardware.
- **Fast-disk (NVMe) working set**: on mixed NVMe + HDD nodes, fast disks hold `.ec` indexes (`0.75% × (m + 1)` of settled bytes: `22.5 GB` per TB settled for `m = 2`, `37.5 GB` per TB for `m = 4`), young `.part` files (`1.125 days` of ingest), retired `settled_*` verification parts (`1.0 day` by default via `settle_keep_s=86400`, freed early at `90%`), and WAL/replication segments (`30 min` plus `repl_retain_down_gb = 64 GB` per node during outages). Target `< 75%` NVMe fill (`TsdbFastDiskFilling` fires at `75%`, `young_move_pct` triggers at `80%`, and `FULL` backpressure refuses writes at `90%`): budget roughly **8.62 TB** of raw NVMe **cluster-wide** per `1 TB/day` of compressed ingest for `m = 2` (**14.36 TB** cluster-wide for `m = 4`), plus `.ec` index space scaled by the same `75%` target (i.e. `(index_bytes + daily_working_set) / 0.75`).
- **Step up to `m = 4` above 20–30 TB per node**: at default `rebuild_mb_s = 200 MB/s`, rebuilding one lost `20–30 TB` node takes `18.5–33.3 hours` in `4+2` or `8+2` (even with margin-1 `4×` boost to `800 MB/s`, `100 TB/node` takes `23.6–28.3 hours`, or `15–22 hours` on 12 HDDs at full `1.0–1.5 GB/s` array speed). Above **20–30 TB per node**, use `m = 4` (`ec=8+4` on 13+ nodes, or `ec=16+4` on 21+ nodes). `ec=16+4` keeps the same `1.25×` chunk overhead (`1.81 B/row`) while raising simulated mean time to data loss by roughly three orders of magnitude (`~7.10e+05 yr` for `8+2` vs `~9.71e+08 yr` for `16+4` at `100 TB/node`) and letting the cluster survive a second failure while rebuilding.

## Volumes

In a cluster, all client series live inside named **volumes** rather than a server's root directory.

### Choosing redundancy (`replicas=3` vs `ec=K+M`)

- **`replicas=3`**: keeps three full copies of young and settled `.part` files (`min_isr` defaults to `1`). Best for 3–5 node clusters, all-NVMe deployments, and workloads prioritizing minimal write/settle latency.
- **`ec=K+M`** (`K` 1..16, `M` 1..4): keeps `M + 1` log replicas on fast disks (`min_isr` defaults to `M`) and erasure-codes settled partitions across `K + M` chunk stores (`ec=4+2` needs 6+ storage nodes, `ec=8+2` needs 10+, `ec=8+4` needs 12+, `ec=16+4` needs 20+). Add one spare server above `K + M` so the cluster can rebuild automatically when a node fails.

Create a volume from any cluster member (the command forwards to the Raft leader):

```sh
tsdb cluster volume add PEER plant --redundancy replicas=3 --secret-file /etc/tsdb/cluster.secret
tsdb cluster volume add PEER metrics --redundancy ec=4+2 --secret-file /etc/tsdb/cluster.secret
```

### Reading `status`, `status volumes`, and `status volume V`

All four `tsdb cluster status` views accept `--json` for automation (`tsdb cluster help status` lists every JSON key):

- **`tsdb cluster status PEER --secret-file F`**: summary of Raft quorum, cluster settings, each `member` (`up`/`down`/`draining`/`out`/`destroyed`, `incarnation`, `heard`, `volumes_ok`), per-node `disk` and `volume-report` lines, overall `health summary`, transfer/move counters, and active peer links.
- **`tsdb cluster status volumes PEER --secret-file F`**: one-row table per volume showing `red`, `leader`, `epoch`, `isr`, `margins` (`young/settled`), `health`, active `rebuild`, and `settle` backlog.
- **`tsdb cluster status volume V PEER --secret-file F`**: full detail for one volume (`V` by name or numeric ID), including `preferred` leader, `min_isr`, `isr_version`, `set_version`, `margins young Y settled S settled_state ... rack_survivable`, `stripe` positions (for EC), `gc_suspended`, each `replica` line (`rid`, `open_gen`, `role`, `report_health`), active `rebuild`/`fill` progress, and `settle` wait age.
- **`tsdb cluster status disks PEER --secret-file F`**: per-class capacity (`nvme`, `ssd`, `hdd`), tier byte counts, fill marks (`75/80/90%` for fast disks, cluster fill mark for chunk stores), and active disk warnings.

Key volume health fields:

- **Young margin (`young_margin`)**: `len(isr) - 1`. Tells you how many more log-replica losses the young tier can absorb before no in-sync copy remains (`0` means only the leader is in sync; writes stop with `UNAVAILABLE` if `len(isr) < min_isr`).
- **Settled margin (`settled_margin`, EC only)**: `whole_live_stripe_positions - K` (excluding `filling` positions). `0` means losing one more stripe holder makes settled partitions unreadable; `< 0` means settled partitions are `unavailable` or `lost`.
- **Health (`health`)**: `ok` (all replicas and stripe positions healthy at target redundancy), `degraded` (below target ISR or stripe margin, a replica `local-fault`, `gc_suspended 1`, or `mixed_stripe_class`), `damaged` (scrub detected young-part or `.ec` index corruption; automatic healing runs), `unavailable` (no live leader, `isr < min_isr`, or `settled_margin < 0`), or `lost` (more than `M` EC stripe holders declared `destroyed`). (A fast disk hitting `young_high_pct` refuses client writes with `UNAVAILABLE (TSDB_WHY_FULL)` and triggers `tsdb_volume_full == 1`, tracked by `TsdbInsertsRefusedFull` rather than `status volume` `unavailable`.)

## Nodes

### Adding a node

Prepare and initialize the new server's disks with `tsdb disk init`, start `tsdbd --cluster` (with its `--state-dir` empty), and register it through any existing member with `tsdb cluster node add`. The Raft group keeps an odd number of voters up to `--voters` (`5` by default); additional nodes watch and automatically take a voter's place if a voter is lost. When `balance=on` (the default), the automatic balancer gradually spreads replicas and stripe positions onto the new node (`tsdb cluster balance PEER [--apply] --secret-file F` inspects or runs the plan manually).

<!-- runbook add-node -->
```sh
D=/tmp/tsdb-install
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

mkdir -p "$D/n4/nvme" "$D/n4/state"
build/tsdb disk init "$D/n4/nvme:nvme"
build/tsdbd --cluster --no-auth --state-dir "$D/n4/state" \
    --disk "$D/n4/nvme:nvme" --allow-shared-device \
    --rack "rack4" --cluster-secret-file "$D/secret" \
    --port 0 --peer-port 0 --port-file "$D/n4/port" \
    >>"$D/n4/log" 2>&1 &
echo $! > "$D/n4/pid"
wait_port 4

build/tsdb cluster node add "$(peer 1)" "$(peer 4)" --secret-file "$D/secret"
wait_for 1 '^member 4 up .* volumes_ok 1 '
wait_for 4 '^member 4 up .* volumes_ok 1 '
status 1
```

### Moving a log replica

Use `tsdb cluster volume move PEER VOLUME_NUM --log --from A --to B --secret-file F` (where `VOLUME_NUM` is the numeric volume number shown by `status volumes`, such as `1` for `plant`) to relocate one log replica from node `A` to node `B` while the volume stays online. The command returns immediately and runs in four steps: `B` opens a learner copy and catches up from a snapshot and WAL, joins the ISR, takes over leadership first if `A` was the leader, and then `A`'s copy is removed (`B` takes `A`'s slot in `replicas`). Pass `--log --from A --to B --cancel` to abort before `A` is removed. For EC volumes, use `--pos P --to B` to move stripe position `P` onto storage node `B`.

<!-- runbook move-replica -->
```sh
D=/tmp/tsdb-install
pport() { cut -d' ' -f4 "$D/n$1/port"; }
peer()  { echo "127.0.0.1:$(pport "$1")"; }
vol_status() { build/tsdb cluster status volume plant "$(peer "$1")" --secret-file "$D/secret"; }

wait_vol() {
    for _ in $(seq 150); do
        st=$(vol_status "$1" 2>/dev/null || true)
        printf '%s\n' "$st" | grep -qE "$2" && return 0
        sleep 0.2
    done
    echo "timed out waiting for: $2" >&2
    return 1
}

wait_vol_gone() {
    for _ in $(seq 150); do
        st=$(vol_status "$1" 2>/dev/null || true)
        if printf '%s\n' "$st" | grep -q '^volume ' && ! printf '%s\n' "$st" | grep -qE "$2"; then
            return 0
        fi
        sleep 0.2
    done
    echo "timed out waiting for removal of: $2" >&2
    return 1
}

cur_reps=$(vol_status 1 | awk '$1 == "replica" && $2 == "node" { print $3 }' | paste -sd, -)
lead=$(vol_status 1 | awk '$1 == "leader" { print $2; exit }')
from=$(printf '%s\n' "$cur_reps" | tr ',' '\n' | awk -v L="$lead" '$1 != L { print $1; exit }')
to=$(build/tsdb cluster status "$(peer 1)" --secret-file "$D/secret" | \
    awk -v reps="$cur_reps" '$1 == "member" && $3 == "up" && $0 ~ /volumes_ok 1/ {
        if (index("," reps ",", "," $2 ",") == 0) { print $2; exit }
    }')

build/tsdb cluster volume move "$(peer 1)" 1 --log --from "$from" --to "$to" --secret-file "$D/secret"
wait_vol 1 "^replica node $to .* learner 0 .* report_health ok "
wait_vol_gone 1 "^replica node $from "
wait_vol 1 '^margins young 2 '
vol_status 1
```

### Transferring volume leadership

Use `tsdb cluster volume transfer PEER VOLUME_NUM NODE --secret-file F` to hand a volume's leadership to another in-sync `up` replica before maintenance or to balance write load. The current leader briefly pauses writes (clients receive `UNAVAILABLE` and retry), drains pending records to `NODE` (up to `transfer_wait_ms`, default `2000 ms`), and promotes `NODE` under a higher epoch.

<!-- runbook transfer-leader -->
```sh
D=/tmp/tsdb-install
pport() { cut -d' ' -f4 "$D/n$1/port"; }
peer()  { echo "127.0.0.1:$(pport "$1")"; }
vol_status() { build/tsdb cluster status volume plant "$(peer "$1")" --secret-file "$D/secret"; }

to=$(vol_status 1 | awk '
    $1 == "leader" {
        lead = $2;
        for (i = 1; i <= NF; i++) if ($i == "isr") isr = $(i + 1);
        n = split(isr, a, ",");
        for (i = 1; i <= n; i++) if (a[i] != lead) { print a[i]; exit }
    }')

build/tsdb cluster volume transfer "$(peer 1)" 1 "$to" --secret-file "$D/secret"
vol_status 1
```

### Resetting a lost or broken replica

If a replica's `v<N>` directory is missing or damaged on disk, `tsdbd` refuses to recreate an empty directory by itself (because an unmounted disk looks identical) and reports `local-fault` in `status volume V`, logging the exact `tsdb cluster replica reset` command. Once you have confirmed the disk is mounted and healthy, run `tsdb cluster replica reset PEER VOLUME_NUM NODE --secret-file F` (allowed only for a replica that is neither the leader nor in the ISR). `tsdb` assigns a fresh `rid`, sets aside any existing directory as `v<N>.lost-<old_rid>` (or `v<N>.stale-<old_rid>` if the node was down), and rebuilds the replica from a leader snapshot.

<!-- runbook reset-replica -->
```sh
D=/tmp/tsdb-install
pport() { cut -d' ' -f4 "$D/n$1/port"; }
peer()  { echo "127.0.0.1:$(pport "$1")"; }
vol_status() { build/tsdb cluster status volume plant "$(peer "$1")" --secret-file "$D/secret"; }

wait_vol() {
    for _ in $(seq 150); do
        st=$(vol_status "$1" 2>/dev/null || true)
        printf '%s\n' "$st" | grep -qE "$2" && return 0
        sleep 0.2
    done
    echo "timed out waiting for: $2" >&2
    return 1
}

vol_status 1
bad=$(vol_status 1 | awk '$1 == "replica" && $2 == "node" && $0 ~ /report_health local-fault/ { print $3; exit }')
build/tsdb cluster replica reset "$(peer 1)" 1 "$bad" --secret-file "$D/secret"
wait_vol 1 "^replica node $bad .* report_health ok "
wait_vol 1 '^margins young 2 '
vol_status 1
```

## Dead disk

(to be filled by P5)

## Dead node

### What tsdb does automatically

When a server stops responding or crashes:

1. **Mark member `down` and fail over volumes**: after `node_timeout_ms` (`3000 ms` default, with heartbeats every `heartbeat_ms` = `500 ms`), the Raft leader marks the member `down`. Lagging or silent replicas drop out of each volume's ISR after `isr_lag_ms` (`1000 ms` default), and another ISR member takes leadership of any volume the dead server led under a higher `epoch`.
2. **Replace a down Raft voter**: if the dead server was a Raft voter for `voter_replace_s` (`600 s` default), the leader promotes a healthy standby member to preserve voting quorum.
3. **Retain WAL for fast rejoin**: surviving leaders retain up to `repl_retain_down_gb` (`64 GB` per server default) of WAL segments while a member is `down` or held, so a server that returns before `OUT` catches up from WAL instead of pulling full snapshots.
4. **Automatic `OUT` and rebuild**: after `rebuild_after_s` (`1800 s` / 30 min default), the leader marks a `down` node `out` and rebuilds its log replicas and EC stripe positions onto healthy members. A fail-stop last-gasp beat shortens that node-level `down -> out` timer to `failstop_out_s` (`60 s` default); by contrast, a per-volume `LOCAL_FAULT` on an `UP` member replaces only that faulted replica after `failstop_out_s` while leaving the member `up`.
   - **Startup hold (`opening_hold_s`, `3600 s` default)**: extends the `OUT` timer while a restarting server is still opening its volumes.
   - **Mass-OUT guard (`out_guard_pct = 25%`, `out_guard_hold_s = 7200 s`)**: if 25% or more of non-`OUT` members (or an entire multi-server rack) are down at once, automatic `OUT` pauses up to `out_guard_hold_s` so a rack power or network outage does not trigger a cluster-wide rebuild storm.
   - **Margin-based rebuild pacing (`rebuild_mb_s = 200 MB/s`)**: rebuilds run at `rebuild_mb_s` when margin >= 2, `4×` (`800 MB/s`) at margin 1, and full disk/network line rate at margin 0.

### Operator controls

All `node` subcommands can be sent to any cluster member (`PEER`) and follow to the Raft leader:

- **Hold a node during planned maintenance** (prevents automatic `OUT` for up to `1d`):
  ```sh
  tsdb cluster node hold PEER NODE --for 2h --secret-file /etc/tsdb/cluster.secret
  tsdb cluster node hold PEER NODE --release --secret-file /etc/tsdb/cluster.secret
  ```
- **Drain a live node cleanly before decommissioning or rebooting** (evacuates every log replica and EC stripe position, then marks it `out`; `--cancel` returns a live draining node to `up`):
  ```sh
  tsdb cluster node drain PEER NODE --secret-file /etc/tsdb/cluster.secret
  tsdb cluster node drain PEER NODE --cancel --secret-file /etc/tsdb/cluster.secret
  ```
- **Mark a dead node `out` immediately** (do not wait for `rebuild_after_s`):
  ```sh
  tsdb cluster node out PEER NODE --secret-file /etc/tsdb/cluster.secret
  ```
- **Replace one node directly with a new server** (moves all log replicas and stripe positions of `OLD` onto `NEW`, holding `OLD` until empty; start `NEW` with `--adopt OLD` if reusing `OLD`'s physical disks):
  ```sh
  tsdb cluster node replace PEER OLD NEW --secret-file /etc/tsdb/cluster.secret
  tsdb cluster node replace PEER OLD --cancel --secret-file /etc/tsdb/cluster.secret
  ```
- **Declare a permanently dead `out` node `destroyed`** (irreversible; frees its peer address and member identity; refused while still heard):
  ```sh
  tsdb cluster node destroyed PEER NODE --secret-file /etc/tsdb/cluster.secret
  ```

You can inspect or tune live timers (`rebuild_after_s`, `opening_hold_s`, `failstop_out_s`, `out_guard_hold_s`, `rebuild_mb_s`) without restarting using `tsdb cluster settings show` and `tsdb cluster settings set`.

## Two or more down

### Metadata quorum lost

If a majority of Raft metadata voters are down at the same time (for example 2 of 3 voters, or 3 of 5 voters), the surviving members cannot elect a Raft leader (`leader 0`, `quorum no`). No membership changes, volume failovers, or state updates can commit until a majority of voters return; wait for the surviving voters to come back rather than forcing quorum.

### `UNAVAILABLE` vs `LOST` vs `DIVERGED`

- **`UNAVAILABLE`** (temporary, data intact): a volume refuses client reads or writes because safety cannot be guaranteed right now — either no live leader is in the ISR (`isr < min_isr`, `NO_OWNER`), fewer than `K` EC stripe positions are reachable (`settled_margin < 0`), or a fast disk hit `young_high_pct` (`90%` default, refusing writes with `UNAVAILABLE` `TSDB_WHY_FULL`). Restore the unreachable nodes/disks (or free young-tier space) and the volume resumes automatically. Only if every ISR replica is permanently destroyed and you accept losing un-replicated tail writes should you promote a surviving out-of-ISR replica with `tsdb cluster volume force-leader PEER VOLUME_NUM NODE --secret-file F` (followed by `tsdb cluster volume gc resume PEER VOLUME --secret-file F` on EC volumes once checked).
- **`LOST`** (permanent settled data loss): an EC volume has more than `M` stripe holders in a stripe group declared `destroyed`, leaving fewer than `K` positions to reconstruct affected settled `.ec` objects. Young parts and surviving settled objects remain readable. Restore missing objects from backup ([Backup and restore](#backup-and-restore)), or drop the unrecoverable `.ec` objects with `tsdb cluster volume salvage PEER VOLUME --secret-file F` ([Salvage](#salvage)) so writes and healthy reads can resume.
- **`DIVERGED` and `LOCAL_FAULT`** (single-replica integrity fault): `LOCAL_FAULT` means one member's replica failed to open (`corrupt-open` / `refused`) or fail-stopped at runtime (`failstop`). `DIVERGED` is a specific `LOCAL_FAULT` persisted in `v<N>/DIVERGED` when a settled verification digest fails, a cold apply sees a part past the cold point `Z`, or an outage reopen finds previously acknowledged data missing. `tsdbd` stays running to serve other volumes, stops only the diverged volume (deposing leadership if it led), drops it from the ISR, and sets `tsdb_cluster_volume_diverged` to `1`.

Inspect `v<N>/DIVERGED` with `tsdb PATH/v<N> volume diverged` (`--clear` is refused on cluster volumes because clearing a cluster replica is only safe by rebuilding from a healthy in-sync copy). Reset and rebuild the `local-fault` replica with `tsdb cluster replica reset PEER VOLUME_NUM NODE --secret-file F`:

<!-- runbook diverged -->
```sh
D=/tmp/tsdb-install
pport() { cut -d' ' -f4 "$D/n$1/port"; }
peer()  { echo "127.0.0.1:$(pport "$1")"; }
vol_status() { build/tsdb cluster status volume plant "$(peer "$1")" --secret-file "$D/secret"; }

wait_vol() {
    for _ in $(seq 150); do
        st=$(vol_status "$1" 2>/dev/null || true)
        printf '%s\n' "$st" | grep -qE "$2" && return 0
        sleep 0.2
    done
    echo "timed out waiting for: $2" >&2
    return 1
}

vol_status 1
bad=$(vol_status 1 | awk '$1 == "replica" && $2 == "node" && $0 ~ /report_health local-fault/ { print $3; exit }')
build/tsdb "$D/n$bad/nvme/v1" volume diverged
build/tsdb cluster replica reset "$(peer 1)" 1 "$bad" --secret-file "$D/secret"
wait_vol 1 "^replica node $bad .* report_health ok "
wait_vol 1 '^margins young 2 '
vol_status 1
```

## Rolling upgrades

(to be filled by P1/P2/P5)

## Format change

(to be filled by P1/P2/P5)

## Backup and restore

(to be filled by P3/P5)

## Alerts

Prometheus alert rules live in `dist/alerts/tsdb-cluster.rules.yml` (see [metrics.md](metrics.md) for all exported metrics). Every rule's `runbook` annotation links directly to one of the subsections below.

### Alert: Young margin zero

- **Rule**: `TsdbVolumeYoungMarginZero` (`page`) — `tsdb_cluster_volume_young_margin <= 0` for 1 minute.
- **Meaning**: Only the leader (or no replica) remains in the volume's ISR (`isr_size - 1 <= 0`). One additional replica loss will stop writes or lose uncommitted visibility.
- **First command**: `tsdb cluster status volumes PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster status volume V PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Dead node](#dead-node) if a member is `down`/`out`, or [Nodes](#nodes) (`reset-replica`) / [Two or more down](#two-or-more-down) (`diverged`) if an `up` replica shows `local-fault`.

### Alert: Settled margin zero

- **Rule**: `TsdbVolumeSettledMarginZero` (`page`) — `tsdb_cluster_volume_settled_margin <= 0` for 1 minute.
- **Meaning**: An erasure-coded volume has only `K` live whole stripe positions remaining (`present_whole_positions - K <= 0`). One more disk or server loss will make settled partitions unreadable until a position recovers or rebuilds.
- **First command**: `tsdb cluster status volume V PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Dead node](#dead-node) and [Dead disk](#dead-disk) to restore the missing storage server or drive and verify stripe rebuild progress.

### Alert: Margin below m

- **Rules**: `TsdbVolumeYoungMarginDegraded` / `TsdbVolumeSettledMarginDegraded` (`ticket`, pending v0.11.0 geometry gauges).
- **Meaning**: A volume's young or settled fault margin is still above zero, so data stays writable and readable, but below its configured target (`replicas - 1` or `M`). A replica or stripe holder is typically down or rebuilding.
- **First command**: `tsdb cluster status volumes PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster status volume V PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Dead node](#dead-node) or [Dead disk](#dead-disk) to track recovery and ensure rebuilds finish.

### Alert: Volume unavailable

- **Rule**: `TsdbVolumeUnavailable` (`page`) — `tsdb_cluster_volume_unavailable{why!="lost"} == 1` for 1 minute (`why` is `diverged`, `no_owner`, `unreachable`, `stuck`, `recovering`, or `nfs_down`).
- **Meaning**: The volume is rejecting client requests with `UNAVAILABLE` because no healthy owner or enough replicas/positions are available (data is intact, not lost). Note: fast-disk `FULL` backpressure refuses writes with `UNAVAILABLE (TSDB_WHY_FULL)` and fires `TsdbInsertsRefusedFull` (`tsdb_volume_full == 1`) under [Young tier filling](#alert-young-tier-filling) instead.
- **First command**: `tsdb cluster status volume V PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Two or more down](#two-or-more-down).

### Alert: Volume diverged

- **Rule**: `TsdbVolumeDiverged` (`page`) — `tsdb_cluster_volume_diverged == 1`.
- **Meaning**: A replica recorded a `DIVERGED` integrity mismatch (failed settle digest, cold apply past `Z`, or missing acknowledged data on reopen), deposed leadership if it led, and left the ISR.
- **First command**: `tsdb cluster status volume V PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb /path/to/disk/v<N> volume diverged` on the affected node.
- **Follow**: [Two or more down](#two-or-more-down) (`<!-- runbook diverged -->`, using `tsdb cluster replica reset` to rebuild the replica cleanly).

### Alert: Volume lost

- **Rules**: `TsdbVolumeLost` (`page`, settled state `lost` / `why="lost"`) and `TsdbChunkRepairUnrecoverable` (`page`, chunk repair found fewer than `K` valid shards).
- **Meaning**: More than `M` stripe holders of an EC volume are declared `destroyed` (or fewer than `K` valid shards remain for an object), so affected settled partitions cannot be reconstructed from surviving chunks.
- **First command**: `tsdb cluster status volume V PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Two or more down](#two-or-more-down), [Backup and restore](#backup-and-restore) to restore lost objects, or [Salvage](#salvage) (`tsdb cluster volume salvage`) to drop unrecoverable `.ec` objects and resume serving.

### Alert: Member down

- **Rules**: `TsdbMemberDown` (`ticket`, member `DOWN` for 5 minutes) and `TsdbOutGuardPassed` (`page`, mass-OUT guard expired after `out_guard_hold_s` = `7200s`).
- **Meaning**: A cluster member stopped sending heartbeats. After `rebuild_after_s` (`1800s` default, unless held or paused by the mass-OUT guard), the leader marks it `out` and rebuilds its replicas and stripe positions elsewhere.
- **First command**: `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Dead node](#dead-node) (check host health and `systemctl status tsdbd-cluster@NODE`, or run `tsdb cluster node hold` during planned maintenance).

### Alert: Server not scraped

- **Rule**: `TsdbServerNotScraped` (`page`) — `up{job="tsdb"} == 0` for 2 minutes.
- **Meaning**: Prometheus cannot reach `tsdbd`'s `/metrics` endpoint. The `tsdbd` process may have fail-stopped, hit systemd's `StartLimitBurst=3` limit, or lost network reachability.
- **First command**: `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret` from a healthy node, and `systemctl status tsdbd-cluster@NODE` plus `journalctl -u tsdbd-cluster@NODE -n 100` on the target host.
- **Follow**: [Install](#install) (systemd and port checks) and [Dead node](#dead-node).

### Alert: Volume local fault

- **Rules**: `TsdbVolumeLocalFault` (`page`, `tsdb_cluster_volume_health != 0`), `TsdbDamageHealBlocked` (`page`, automatic heal blocked by `no_candidate` or `below_min_isr`), and `TsdbDamagedReplicaMinIsrHeld` (`page`, damaged replica kept in ISR at `min_isr`).
- **Meaning**: A replica reported `local-fault`, `domain-fault`, or `damaged` (scrub detected young-part or `.ec` index corruption), or automatic damage healing cannot safely replace the replica right now.
- **First command**: `tsdb cluster status volume V PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Nodes](#nodes) (`<!-- runbook reset-replica -->`), [Two or more down](#two-or-more-down) (`<!-- runbook diverged -->`), or [Dead disk](#dead-disk); restore healthy capacity if healing is blocked by `no_candidate` or `below_min_isr`.

### Alert: Metadata quorum lost

- **Rule**: `TsdbClusterQuorumLost` (`page`) — `tsdb_cluster_raft_quorum == 0` for 1 minute.
- **Meaning**: The server does not hold metadata Raft quorum (a majority of voters are unreachable or down). Membership updates, failovers, and volume state changes are stalled until quorum returns.
- **First command**: `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret` (check `quorum` and `member` lines).
- **Follow**: [Two or more down](#two-or-more-down).

### Alert: Young tier filling

- **Rules**: `TsdbFastDiskFilling` (`ticket`, fast disk >= `75%` `young_warn_pct` for 15 minutes) and `TsdbInsertsRefusedFull` (`page`, `tsdb_volume_full == 1` at `90%` `young_high_pct`).
- **Meaning**: Fast NVMe/SSD storage is filling up (`80%` `young_move_pct` excludes the disk from new placements; `90%` refuses writes with `UNAVAILABLE` `TSDB_WHY_FULL`). Often caused by stalled EC settles, unverified `settled_*` parts, or undersized NVMe.
- **First command**: `tsdb cluster status disks PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster status volumes PEER --secret-file /etc/tsdb/cluster.secret` (inspect `settle` backlogs).
- **Follow**: [Sizing](#sizing), [Dead disk](#dead-disk), and [Nodes](#nodes) (`move-replica` or `add-node`).

### Alert: Snapshot stalled

- **Rule**: `TsdbSnapshotStalled` (`ticket`) — `increase(tsdb_snapshot_total{event=~"failed|refused_space"}[15m]) >= 2` for 5 minutes.
- **Meaning**: Snapshot transfers to a rebuilding replica are failing or refused due to insufficient disk space on the receiver (the receiver needs the full snapshot size plus 10% plus 1 GiB free while keeping the old directory until swap-in).
- **First command**: `tsdb cluster status disks PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster status volumes PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Dead disk](#dead-disk) and [Nodes](#nodes) (inspect receiver `tsdbd` logs, free disk space, or move replicas to a node with free fast-disk space).

### Alert: Rebuild stalled

- **Rule**: `TsdbRebuildStalled` (`ticket`) — `tsdb_cluster_rebuild_stalled == 1`.
- **Meaning**: An active snapshot transfer, snapshot install, or EC stripe rebuild made no byte progress for 15 minutes.
- **First command**: `tsdb cluster status volumes PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster status volume V PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Dead disk](#dead-disk) and [Dead node](#dead-node) (check source availability, peer links, disk I/O errors, and `tsdbd` logs).

### Alert: Settle backlog

- **Rule**: `TsdbSettleBacklogOverdue` (`ticket`) — `tsdb_settle_backlog_oldest_seconds > 7200` for 5 minutes.
- **Meaning**: Partition keys have waited longer than `settle_wait_max_s` (`7200 s`) to settle from fast disks to EC chunk stores. Young-tier NVMe usage will keep climbing until settles clear.
- **First command**: `tsdb cluster status volumes PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster status disks PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Dead disk](#dead-disk) and [Dead node](#dead-node) (look for `down` or full chunk stores and resolve them).

### Alert: Scrub overdue

- **Rules**: `TsdbScrubOverdue` (`ticket`, `tsdb_young_scrub_age_seconds > 28 * 86400`) and `TsdbChunkScrubOverdue` (`ticket`, `tsdb_chunk_scrub_age_seconds > 28 * 86400`).
- **Meaning**: Background checksum scrubbing of young parts/`.ec` indexes or capacity chunk stores has exceeded twice the default 14-day `scrub_days` cycle.
- **First command**: `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster settings show PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: Check whether ongoing rebuilds paused scrubbing or a store is `down`, and raise `scrub_mb_s` with `tsdb cluster settings set` if I/O headroom allows.

### Alert: Disk down

- **Rules**: `TsdbDiskDown` (`ticket`, `tsdb_disk_state != 0`) and `TsdbChunkStoreDown` (`ticket`, `tsdb_chunk_store_state != 0 and != 5`).
- **Meaning**: A local disk or chunk store is `down`, `out`, `destroyed`, `missing`, `damaged`, `ioerr`, or `stalled`.
- **First command**: `tsdb cluster status disks PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret` (find the 32-hex `store` ID).
- **Follow**: [Dead disk](#dead-disk) (check `dmesg`/SMART errors and use `tsdb cluster disk out` / `tsdb cluster disk replace`).

### Alert: Disk filling

- **Rules**: `TsdbChunkStoresFull7d` (`ticket`, projected >= 90% in 7 days or already >= 90%) and `TsdbNoRoomToRebuild` (`page`, `tsdb_disk_drain_no_space == 1`).
- **Meaning**: Capacity chunk stores are nearly full or running out of headroom, or a local disk drain has no sibling chunk store below its fill mark to receive chunks.
- **First command**: `tsdb cluster status disks PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Sizing](#sizing) and [Dead disk](#dead-disk) (add capacity disks or storage nodes before settles stall and fast disks fill).

### Alert: Clock offset

- **Rule**: `TsdbClockOffset` (`page`/`ticket`, pending v0.11.0 clock metric).
- **Meaning**: Server clock offset exceeded half the lease bound (`drift_ppm` / `lease_ms`). Leader read leases rely on bounded clock slew to prevent stale reads on failover.
- **First command**: `chronyc tracking` on the affected host and `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Install](#install) (verify `/etc/chrony.d/tsdb.conf` has `maxslewrate 500` and NTP sources are reachable).

### Alert: Clock unsynchronized

- **Rule**: `TsdbClockUnsynchronized` (`page`, pending v0.11.0 clock metric).
- **Meaning**: `chrony`/NTP on the host is unsynchronized.
- **First command**: `chronyc tracking` and `systemctl status chronyd` on the host, plus `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Install](#install) (restore `chronyd` synchronization with slewing only; never step clocks backwards while `tsdbd` runs).

### Alert: Versions mixed

- **Rule**: `TsdbVersionsMixed` (`ticket`, `for: 24h`, pending v0.11.0 version metric).
- **Meaning**: Cluster members have been running different `tsdbd` build versions for over 24 hours. Features such as online redundancy conversion remain blocked while versions differ.
- **First command**: `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Rolling upgrades](#rolling-upgrades) to finish upgrading the remaining nodes.

### Alert: Backup overdue

- **Rule**: `TsdbBackupOverdue` (`ticket`, > 26h since last complete backup, pending v0.11.0 backup metric).
- **Meaning**: No complete cluster backup has finished within the expected schedule window.
- **First command**: Check backup job logs and `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Backup and restore](#backup-and-restore).

## Salvage

(to be filled by P5)
