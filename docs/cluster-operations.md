# Cluster operations

This guide is for operators who install, size, run, upgrade, back up, and repair a production `tsdb` cluster (v0.11.0). The procedures in blocks marked as runbooks are backed by an executable script in `tests/cluster/runbooks/` (`make runbook-test`), so the commands printed there are tested against `tsdbd` and `tsdb`. The steps written as plain lists (for example the lost state directory, node replace and force-leader) are not run by a script yet: check them on a test cluster first.

## Contents

- [Install](#install)
- [Production deployment (EC, huge pages, and RDMA)](#production-deployment-ec-huge-pages-and-rdma)
- [Sizing](#sizing)
- [Volumes](#volumes)
- [Nodes](#nodes)
- [Dead disk](#dead-disk)
- [Dead node](#dead-node)
- [Two or more down](#two-or-more-down)
- [Salvage](#salvage)
- [Rolling upgrades](#rolling-upgrades)
- [Format change](#format-change)
- [Backup and restore](#backup-and-restore)
- [Alerts](#alerts)

## Install

### What you need

- **Binaries (`make dist`)**: unpack the Linux x86-64 release tarball (`bin/tsdbd` and `bin/tsdb`) into `/usr/local/bin/`, or build from source with `make`. On SELinux hosts, run `restorecon -v /usr/local/bin/tsdbd /usr/local/bin/tsdb`, and create a dedicated unprivileged user (`useradd -r -s /sbin/nologin -d /var/lib/tsdb tsdb`).
- **Service supervision (`dist/tsdbd-cluster@.service`)**: run `tsdbd` under systemd as `tsdbd-cluster@NODE` (`ExecStart=/usr/local/bin/tsdbd --config /etc/tsdb/%i.properties`). The unit sets `Restart=on-failure` with `StartLimitIntervalSec=600` and `StartLimitBurst=3`: a restart after a storage fail-stop reopens safely from disk, while a broken disk that fails at every start stops in `failed` instead of looping forever. Add every path from `storage.disks` to `ReadWritePaths=` via `systemctl edit tsdbd-cluster@NODE` (`ProtectSystem=strict` keeps the rest of the filesystem read-only). The unit's `DevicePolicy=closed` lets `tsdbd` open raw SATA/SAS (`sd`), NVMe (`blkext`), LVM (`device-mapper`) and virtio (`virtblk`) disks; a raw disk of another kind needs `DeviceAllow=/dev/disk/by-id/... rw` (or `DeviceAllow=block-NAME rw`) in the same drop-in. A refused open is logged as `Operation not permitted` (or `Permission denied` when the file mode refuses it) with the device name.
- **Node configuration (`dist/cluster.properties`)**: install a copy at `/etc/tsdb/NODE.properties` (mode `0644`, not group- or world-writable). Set `cluster.enabled = true`, `cluster.secret.file`, `cluster.state.dir`, `cluster.role` (`both`, `compute`, or `storage`), `cluster.advertise`, `cluster.peer.port`, `cluster.rack`, `storage.disks`, `server.listen`, `server.port`, and `metrics.bind` / `metrics.port` (on AlmaLinux 10 or containers where `kernel.io_uring_disabled=2`, also set `server.io = epoll`). Always run `tsdbd --config /etc/tsdb/NODE.properties --check-config` before `systemctl restart tsdbd-cluster@NODE`; `.properties` settings are read at start and do not hot-reload.
- **Clock sync (`dist/chrony/tsdb.conf`)**: install `dist/chrony/tsdb.conf` (`maxslewrate 500`) to `/etc/chrony.d/tsdb.conf` and restart `chronyd`. `tsdbd` leader read leases rely on slewing-only clocks (no backwards steps) with drift bounded well below `--drift-ppm` (default `500` ppm).
- **Linux huge pages (recommended on large hosts / RDMA)**: `tsdbd` selectively requests 2 MiB huge pages for the latest table (`ltab`), large series dictionary tables (`series_dict` >= 2 MiB), raw-disk buffers >= 2 MiB (`MADV_HUGEPAGE`), and RDMA buffer pools >= 2 MiB (`MAP_HUGETLB | MAP_HUGE_2MB` with automatic `MADV_HUGEPAGE` fallback). Keep kernel THP at `enabled = madvise` and `defrag = defer` (never `always` or `defer+madvise`), reserve optional static 2 MiB pages for RDMA pools alongside `LimitMEMLOCK=infinity`, and prefer the HCA's NUMA node on dual-socket hosts; see [Production deployment (EC, huge pages, and RDMA)](#production-deployment-ec-huge-pages-and-rdma) for full configuration and live verification commands.
- **Disk layout**:
  - `cluster.state.dir` / `--state-dir` (`/var/lib/tsdb/NODE` via `StateDirectory=tsdb/%i`) holds the node's Raft log and identity. Put it on the local OS disk (mirrored boot SSD), **never** on NFS/CIFS (refused at start), and **never restore it from a backup** (a stale Raft log risks split-brain or lost commits).
  - Initialize each data disk once as the `tsdb` user with `tsdb disk init PATH[:nvme|ssd|hdd]` (omit `:CLASS` on bare disks so `tsdb` detects the class and measures `fdatasync` latency). Fast disks (`nvme`, `ssd`) hold the WAL, young parts, and `.ec` indexes; hard drives (`hdd`) hold one chunk store per disk.
- **Cluster secret and ports**: create one shared 32-byte hex secret with `tsdb cluster secret /etc/tsdb/cluster.secret` (mode `0600`, owned by `tsdb:tsdb`) and copy it securely to every server. TLS 1.2/1.3 (with mTLS, SNI, and `SCRAM-SHA-256-PLUS`) can be enabled on the client port (`7070`, `--tls-cert` / `--tls-key`, supported by C/`tsdb` CLI, Rust, Python, and pure-Java `tsdb-client`), the cluster peer port (`7071`, `--peer-tls-cert` / `--peer-tls-key` / `--peer-tls-ca`), and the Prometheus `--metrics-port` (`9170`, `--metrics-tls-cert` / `--metrics-tls-key` / `--metrics-tls-ca`). When TLS is disabled on any port, bind and allow traffic only on trusted cluster/management networks.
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
    io_flag=""
    [ "$n" -ge 3 ] && io_flag="--io epoll"
    build/tsdbd --cluster --role compute,storage,coordinator --no-auth --state-dir "$D/n$n/state" \
        --disk "$D/n$n/nvme:nvme" --allow-shared-device \
        --rack "rack$n" --cluster-secret-file "$D/secret" \
        --port 0 --peer-port 0 --port-file "$D/n$n/port" $io_flag \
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

## Production deployment (EC, huge pages, and RDMA)

This section brings together the recommended storage layout, erasure-coding tuning, systemd limits, Linux huge-page configuration, and dual-socket RDMA NUMA affinity for production fleets.

### Storage and erasure-coding layout

- **Two-tier disk placement (`:nvme` + `:hdd`)**: keep `cluster.state.dir` (`/var/lib/tsdb/NODE`) on a mirrored local OS SSD (never NFS, never restored from backup). Pair one or more fast NVMe disks (`:nvme`) for WAL segments, young `.part` files, and `.ec` metadata/indexes with capacity disks (`:hdd` — mounted XFS/ext4 directories or raw `/dev/disk/by-id/...` block devices) for settled EC chunk stores. Initialize every disk once as the `tsdb` user (never pass `--allow-shared-device` in production):
  ```sh
  runuser -u tsdb -- tsdb disk init /srv/tsdb/nvme0:nvme
  runuser -u tsdb -- tsdb disk init /dev/disk/by-id/ata-HDD-SLOT0:hdd \
      /dev/disk/by-id/ata-HDD-SLOT1:hdd
  tsdb disk list /srv/tsdb/nvme0 /dev/disk/by-id/ata-HDD-SLOT0 /dev/disk/by-id/ata-HDD-SLOT1
  ```
- **Choosing EC geometry**:
  - `ec=4+2`: minimum 6 storage nodes (**7+ recommended** for 1 spare), tolerates 2 simultaneous losses, ~`0.51×` settled footprint vs `replicas=3`.
  - `ec=8+2`: minimum 10 storage nodes (**11+ recommended**), tolerates 2 simultaneous losses, ~`0.42×` settled footprint vs `replicas=3`.
  - `ec=16+4` (or `ec=8+4`): minimum 20 (or 12) storage nodes (**21+ / 13+ recommended**), tolerates 4 simultaneous losses, ~`0.43×` settled footprint (`1.81 B/row`). Step up to `m = 4` above **20–30 TB per node** so the cluster survives a second failure while rebuilding a lost host.
- **Scrub and rebuild bandwidth pacing**: tune live without restarting using `tsdb cluster settings set` (defaults: `scrub_days = 14`, `scrub_mb_s = 50`, `rebuild_mb_s = 200`, which automatically scales `4×` at margin 1 and runs unthrottled at margin 0):
  ```sh
  tsdb cluster settings show 192.0.2.11:7071 --secret-file /etc/tsdb/cluster.secret
  tsdb cluster settings set 192.0.2.11:7071 \
      scrub_mb_s=100 rebuild_mb_s=300 \
      --secret-file /etc/tsdb/cluster.secret
  ```
- **Systemd resource limits (`dist/tsdbd-cluster@.service`)**: keep `LimitNOFILE=1048576` (open `.part` files, chunk stores, peer links, and client connections) and `LimitMEMLOCK=infinity` (required for `io_uring` rings plus RDMA registered buffer pools and QP buffers). List every data-disk path in `ReadWritePaths=` via `systemctl edit tsdbd-cluster@NODE` (and `DeviceAllow=` if using raw block devices outside `sd`/`blkext`/`device-mapper`/`virtblk`).

### Linux huge pages

`tsdbd` requests 2 MiB huge pages selectively — only for large, long-lived working sets (`ltab`, `series_dict` >= 2 MiB, raw-disk buffers >= 2 MiB, and RDMA buffer pools >= 2 MiB).

- **Transparent Huge Pages (`madvise` + `defer`, never `always` or `defer+madvise`)**: set `enabled = madvise` and `defrag = defer`, and persist with `systemd-tmpfiles`.
  - Do **not** use `enabled = always`: promoting small, short-lived allocations bloats RSS via internal fragmentation.
  - Do **not** use `defrag = defer+madvise` or `madvise`: both trigger synchronous direct reclaim and compaction on page faults inside `MADV_HUGEPAGE` regions, which can stall latency-sensitive paths on fragmented hosts. With `defrag = defer`, a fault allocates a free 2 MiB page immediately when available or falls back immediately to 4 KiB pages while `kcompactd`/`khugepaged` promote asynchronously in the background.
  ```sh
  echo madvise | sudo tee /sys/kernel/mm/transparent_hugepage/enabled
  echo defer | sudo tee /sys/kernel/mm/transparent_hugepage/defrag

  sudo tee /etc/tmpfiles.d/tsdb-hugepages.conf <<'EOF'
  w /sys/kernel/mm/transparent_hugepage/enabled - - - - madvise
  w /sys/kernel/mm/transparent_hugepage/defrag  - - - - defer
  EOF
  sudo systemd-tmpfiles --create /etc/tmpfiles.d/tsdb-hugepages.conf
  ```
- **Optional static 2 MiB HugeTLB pages for RDMA**: for server RDMA pools >= 2 MiB (`cluster.peer.rdma.pool_mb`, `client.rdma.pool_mb`), `tsdbd` tries `MAP_HUGETLB | MAP_HUGE_2MB` first (cutting HCA MTT/MR page-table entries by `512×` and speeding pool open/close dramatically) and falls back automatically to 2 MiB-aligned `MADV_HUGEPAGE` THP if no static pages are reserved or if `ibv_reg_mr` rejects HugeTLB (set `TSDB_RDMA_HUGETLB=0` in the service environment to keep `tsdbd` off another application's static huge-page reserve). (`libtsdbclient` uses 2 MiB-aligned `MADV_HUGEPAGE` by default so client connections stay `fork()`-safe and never deplete `tsdbd`'s static reserve; opt into static HugeTLB per client process with `TSDBC_RDMA_HUGETLB=1`.) Size static pages on single-socket hosts per configured RDMA device as `vm.nr_hugepages = devices * (peer_pool_mb + client_pool_mb) / 2 + headroom` (rounding each pool up to a 2 MiB multiple; e.g., 1 HCA with `128 MiB` peer + `256 MiB` client = `192` + `32` headroom = `224`). On dual-socket RDMA hosts, use per-node allocation below instead of global `vm.nr_hugepages`:
  ```sh
  sudo tee /etc/sysctl.d/99-tsdb-hugepages.conf <<'EOF'
  vm.nr_hugepages = 224
  EOF
  sudo sysctl --system
  ```
  Anonymous `MAP_HUGETLB` works for the unprivileged `tsdb` user without `vm.hugetlb_shm_group`, while `ibv_reg_mr` still counts against `RLIMIT_MEMLOCK` (`LimitMEMLOCK=infinity`).

### NUMA affinity on dual-socket RDMA hosts

On dual-socket servers, placing `tsdbd`'s RDMA buffer pools on the remote NUMA node forces every RDMA DMA transfer across the UPI/xGMI inter-socket link, adding latency and consuming interconnect bandwidth.

1. Find the NUMA node attached to the InfiniBand/RoCE HCA (`-1` means the firmware did not report a node; default to `0` there):
   ```sh
   HCA=mlx4_0   # or mlx5_0; check `ibv_devinfo -l`
   HCA_NODE=$(cat "/sys/class/infiniband/$HCA/device/numa_node")
   [ "$HCA_NODE" -lt 0 ] && HCA_NODE=0
   echo "HCA $HCA is on NUMA node $HCA_NODE"
   ```
2. Write `/etc/tmpfiles.d/tsdb-hugepages.conf` with both the THP settings and the per-node 2 MiB HugeTLB reservation on `$HCA_NODE` (replaces global `vm.nr_hugepages` in `/etc/sysctl.d/99-tsdb-hugepages.conf`) and apply it idempotently:
   ```sh
   sudo tee /etc/tmpfiles.d/tsdb-hugepages.conf <<EOF
   w /sys/kernel/mm/transparent_hugepage/enabled - - - - madvise
   w /sys/kernel/mm/transparent_hugepage/defrag  - - - - defer
   w /sys/devices/system/node/node$HCA_NODE/hugepages/hugepages-2048kB/nr_hugepages - - - - 224
   EOF
   sudo systemd-tmpfiles --create /etc/tmpfiles.d/tsdb-hugepages.conf
   ```
3. Prefer `$HCA_NODE` for `tsdbd` in a systemd drop-in (`systemctl edit tsdbd-cluster@NODE`). Use `NUMAPolicy=preferred` (not `bind`) so RDMA pools and hot tables allocate locally on `$HCA_NODE` while allowing spill to the second socket under heavy memory pressure instead of OOM-killing at half the host's RAM (use `NUMAPolicy=bind` only when your full working set fits inside one socket's RAM):
   ```sh
   sudo mkdir -p /etc/systemd/system/tsdbd-cluster@node1.service.d
   sudo tee /etc/systemd/system/tsdbd-cluster@node1.service.d/override.conf <<EOF
   [Service]
   ReadWritePaths=/srv/tsdb/nvme0
   LimitNOFILE=1048576
   LimitMEMLOCK=infinity
   NUMAPolicy=preferred
   NUMAMask=$HCA_NODE
   EOF
   sudo systemctl daemon-reload && sudo systemctl restart tsdbd-cluster@node1
   ```

### Live verification

Confirm THP promotion (`AnonHugePages` > 0 once `ltab`/memtables/THP pools are populated), static HugeTLB consumption (`HugePages_Free` drops by `pool_mb / 2`), and local NUMA placement on a running node:

```sh
PID=$(pgrep -n tsdbd)
grep -E '^(Rss|AnonHugePages):' "/proc/$PID/smaps_rollup"
grep -E '^(HugePages_Total|HugePages_Free|Hugepagesize|AnonHugePages):' /proc/meminfo
cat /sys/devices/system/node/node0/hugepages/hugepages-2048kB/free_hugepages
```

## Sizing

For full tables, formulas, and hardware worked examples, see [sizing.md](sizing.md) and the measured cluster baselines in [benchmarks-cluster.md](benchmarks-cluster.md). All measured throughput and latency numbers below come from the 2026-11-29 one-machine multi-process baselines (`5` to `21` `tsdbd` processes on one host, `100` series × `1,000,000` points = `100M` rows of `12 B/row` raw sensor data) across four x86-64 CPU classes:

- **Zen 4**: AMD Ryzen 9 7950X (16c/32t, 61 GB RAM, NVMe ext4, Ubuntu 26.04.1 LTS / Linux 7.0.0)
- **Raptor Lake**: Intel Core i5-13400 (10c/16t, 31 GB RAM, NVMe ext4, Ubuntu 26.04.1 LTS / Linux 7.0.0)
- **Skylake-SP**: Intel Xeon Gold 6148 (2×20c/80t, 376 GB RAM, non-rotating SSD XFS, AlmaLinux 10.3 / Linux 6.12.0)
- **Broadwell**: Intel Xeon E5-2697 v4 (2×18c/72t, 503 GB RAM, non-rotating SSD XFS, AlmaLinux 10.3 / Linux 6.12.0)

### Capacity and fast-disk budgets

- **Settled storage per row**: raw `(timestamp, float32)` data is `12 B/row`. Across all four CPU classes, one compressed `.part` copy on the `100M`-row dataset is **`134.16–134.47 MiB` = `1.407 B/row`** (`8.53x` compression). Steady-state settled storage across all nodes combined is:
  - `replicas=3`: **4.22 B/row** (`3.00 × B`, `2.84x` vs raw)
  - `ec=4+2`: **2.14 B/row** (`1.50 × B` chunks + `3 × 0.75%` `.ec` index, `5.60x` vs raw)
  - `ec=8+2`: **1.79 B/row** (`1.25 × B` chunks + `3 × 0.75%` `.ec` index, `6.70x` vs raw)
  - `ec=8+4`: **2.16 B/row** (`1.50 × B` chunks + `5 × 0.75%` `.ec` index, `5.55x` vs raw)
  - `ec=16+4`: **1.81 B/row** (`1.25 × B` chunks + `5 × 0.75%` `.ec` index, `6.62x` vs raw)
- **Capacity-disk fill mark**: chunk stores stop taking new settles at `95% × (1 - largest_domain_share)` (without `--rack`: `~81%` on 7 nodes, `~86%` on 11 nodes, `~90%` on 21 nodes), leaving room to rebuild one lost server without waiting for new disks.
- **Fast-disk (NVMe) working set**: on mixed NVMe + HDD nodes, fast disks hold `.ec` indexes (`22.5 GB` cluster-wide per TB settled for `m = 2`, `37.5 GB` for `m = 4`), young `.part` files (`1.125 days` of ingest), retired `settled_*` verification parts (`1.0 day` via `settle_keep_s=86400`, freed early at `90%`), and WAL/replication segments (`30 min` plus `repl_retain_down_gb = 64 GB` per node during outages). To stay under the `75%` warning mark (`TsdbFastDiskFilling`; `young_move_pct = 80%`, `FULL` at `90%`), budget **8.62 TB** of raw NVMe **cluster-wide** per `1 TB/day` of compressed ingest for `m = 2` (**14.36 TB** cluster-wide for `m = 4`), plus `(index_bytes / 0.75)`.

### Measured CPU, settle, and ingest baselines

- **Durable synchronous cluster inserts** (`tsdbc-bench insert`, `1,000 rows/call`, `4 conns`, single-machine):
  - **Zen 4** (NVMe): `1.20–1.31 M rows/s` (`p50 2.69–2.79 ms`); at `10,000 rows/call`: `6.84–7.01 M rows/s` (`m=2`), `6.14–6.34 M rows/s` (`m=4`).
  - **Raptor Lake** (NVMe): `1.25–1.36 M rows/s` (`p50 2.62–2.68 ms`); at `10,000 rows/call`: `6.88–6.95 M rows/s` (`m=2`), `6.05–6.10 M rows/s` (`m=4`).
  - **Skylake-SP** (XFS SSD): `360–488 K rows/s` (`p50 6.72–10.37 ms`); at `10,000 rows/call`: `2.46–2.86 M rows/s` (`m=2`), `1.81–1.95 M rows/s` (`m=4`).
  - **Broadwell** (XFS SSD): `922 K–1.29 M rows/s` (`p50 2.47–3.62 ms`); at `10,000 rows/call`: `2.24–2.31 M rows/s` (`m=2`), `1.54 M rows/s` (`m=4`).
  - `m = 4` (`5` log replicas) writes ~`5/3` as much cluster-wide WAL and NVMe bandwidth as `m = 2` (`3` log replicas) and adds `0.1–0.4 ms` `p50` latency at `1 row/call` on Raptor Lake, Skylake-SP, and Broadwell.
- **Settle and digest throughput** (`134.2 MiB` across `26.4` partitions, single-machine):
  - **Zen 4** (NVMe): cluster settle `79.3–106.4 MiB/s` (fence `p99 24.3–40.3 ms`); logical digest `198–203 MiB/s`.
  - **Raptor Lake** (NVMe): cluster settle `93.4–151.0 MiB/s` (fence `p99 23.3–30.6 ms`); logical digest `156–158 MiB/s`.
  - **Skylake-SP** (XFS SSD): cluster settle `14.6–38.1 MiB/s` (fence `p99 64.4–119.3 ms`); logical digest `107–119 MiB/s`.
  - **Broadwell** (XFS SSD): cluster settle `7.75–12.5 MiB/s` (fence `p99 54.7–379.1 ms`); logical digest `86–97 MiB/s`.
- **Single-core Reed-Solomon codec** (`ec-bench`, `4 MiB` memory-bound `16+4`): `18.6 GB/s` on **Zen 4** (`v4 gfni512`), `28.4 GB/s` on **Raptor Lake** (`v3 gfni256`), `9.46 GB/s` on **Skylake-SP** (`v4 avx512`), and `7.11 GB/s` on **Broadwell** (`v3 avx2`). Settle speed is gated by sync latency and chunk I/O, not EC math.
- **1-node rebuild during foreground queries** (`134.2 MiB` settled data, single-machine): EC rebuild took `1.54–2.16 s` (**Zen 4**), `1.94–2.24 s` (**Raptor Lake**), `1.68–2.01 s` (**Skylake-SP**), and `2.00–2.71 s` (**Broadwell**), with `0` errors and flat foreground `p99` (`57–63 us` Zen 4, `93–95 us` Raptor Lake, `220–244 us` Skylake-SP, `302–321 us` Broadwell).

### Rebuild time and when to step up to `m = 4`

- At default `rebuild_mb_s = 200 MB/s`, rebuilding `D` TB from one lost node takes `T_transfer(D) = k × D / ((N - 1) × r)` plus `0.5 h` (`rebuild_after_s = 1800 s`). At `20–30 TB` per node, base-rate rebuilds take `18.5–27.8 h` in `ec=4+2` (`N=7`) and `22.2–33.3 h` in `ec=8+2` (`N=11`).
- Margin-1 `4×` boosting (`800 MB/s`) cuts `100 TB/node` in `8+2` to `28.3 h` (or `15–22 h` on 12 HDDs capped at `1.0–1.5 GB/s`), and `sim_place.c` Monte Carlo MTTDL for `8+2` drops to `7.10e+05 yr` at `100 TB/node`.
- **Rule of thumb**: step up to **`m = 4`** (`ec=8+4` on `13+` nodes, or `ec=16+4` on `21+` nodes) above **20–30 TB per node**. `ec=16+4` keeps the same `1.25×` chunk overhead (`1.81 B/row` vs `1.79 B/row` for `8+2`), raises simulated MTTDL at `100 TB/node` to `9.71e+08 yr`, and lets the cluster survive a second failure while rebuilding.

## Volumes

In a cluster, all client series live inside named **volumes** rather than a server's root directory.

### Choosing redundancy (`replicas=3` vs `ec=K+M`)

- **`replicas=3`**: keeps three full copies of young and settled `.part` files (`min_isr` defaults to `1`). Best for 3–5 node clusters, all-NVMe deployments, and workloads prioritizing minimal write/settle latency.
- **`ec=K+M`** (`K` 1..16, `M` 1..4): keeps `M + 1` log replicas on fast disks (`min_isr` defaults to `M`) and erasure-codes settled partitions across `K + M` chunk stores (`ec=4+2` needs 6+ storage nodes, `ec=8+2` needs 10+, `ec=8+4` needs 12+, `ec=16+4` needs 20+). Add at least one spare server above `K + M` so the cluster can rebuild automatically when a node fails.

Create a volume from any cluster member (the command forwards to the Raft leader):

```sh
tsdb cluster volume add PEER plant --redundancy replicas=3 --secret-file /etc/tsdb/cluster.secret
tsdb cluster volume add PEER metrics --redundancy ec=4+2 --secret-file /etc/tsdb/cluster.secret
```

### Reading `status`, `status volumes`, and `status volume V`

All four `tsdb cluster status` views accept `--json` for automation (`tsdb cluster help status` lists every JSON key):

- **`tsdb cluster status PEER --secret-file F`**: summary of Raft quorum, cluster settings, each `member` (`up`/`down`/`draining`/`out`/`destroyed`, `incarnation`, `heard`, `volumes_ok`), per-node `disk` and `volume-report` lines, overall `health summary`, transfer/move counters, and active peer links.
- **`tsdb cluster status volumes PEER --secret-file F`**: one-row table per volume showing `red`, `leader`, `epoch`, `isr`, `margins` (`young/settled`), `health`, active `rebuild`, and `settle` backlog.
- **`tsdb cluster status volume V PEER --secret-file F`**: full detail for one volume (`V` by name or numeric ID), including `preferred` leader, `min_isr`, `isr_version`, `set_version`, `margins young Y settled S settled_state ... rack_survivable`, `stripe` positions (for EC), `gc_suspended`, active `conversion` phase, each `replica` line (`rid`, `open_gen`, `role`, `report_health`), active `rebuild`/`fill` progress, and `settle` wait age.
- **`tsdb cluster status disks PEER --secret-file F`**: per-class capacity (`nvme`, `ssd`, `hdd`), tier byte counts, fill marks (`75/80/90%` for fast disks, cluster fill mark for chunk stores), and active disk warnings.

Key volume health fields:

- **Young margin (`young_margin`)**: `len(isr) - 1`. Tells you how many more log-replica losses the young tier can absorb before no in-sync copy remains (`0` means only the leader is in sync; writes stop with `UNAVAILABLE` if `len(isr) < min_isr`).
- **Settled margin (`settled_margin`, EC only)**: `whole_live_stripe_positions - K` (excluding `filling` positions). `0` means losing one more stripe holder makes settled partitions unreadable; `< 0` means settled partitions are `unavailable` or `lost`.
- **Health (`health`)**: `ok` (all replicas and stripe positions healthy at target redundancy), `degraded` (below target ISR or stripe margin, a replica `local-fault`, `gc_suspended 1`, or `mixed_stripe_class`), `damaged` (scrub detected young-part or `.ec` index corruption; automatic healing runs), `unavailable` (no live leader, `isr < min_isr`, or `settled_margin < 0`), or `lost` (more than `M` EC stripe holders declared `destroyed`). (A fast disk hitting `young_high_pct` refuses client writes with `UNAVAILABLE (TSDB_WHY_FULL)` and triggers `tsdb_volume_full == 1`, tracked by `TsdbInsertsRefusedFull` rather than `status volume` `unavailable`.)

### Moving a log replica or stripe position

Use `tsdb cluster volume move PEER VOLUME --log --from A --to B --secret-file F` (where `VOLUME` is the volume name or numeric ID, such as `1` for `plant`) to relocate one log replica from node `A` to node `B` while the volume stays online. The command returns immediately and runs in four steps: `B` opens a learner copy and catches up from a snapshot and WAL, joins the ISR, takes over leadership first if `A` was the leader, and then `A`'s copy is removed (`B` takes `A`'s slot in `replicas`). Pass `--log --from A --to B --cancel` to abort before `A` is removed (add `--force` if a third copy was lost for good meanwhile and `status` says that the cancel waits for it). For EC volumes, use `--pos P --to B` to move stripe position `P` onto storage node `B` while keeping the previous holder until the new position is `WHOLE`.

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

Use `tsdb cluster volume transfer PEER VOLUME NODE --secret-file F` to hand a volume's leadership to another in-sync `up` replica before maintenance or to balance write load. The current leader briefly pauses writes (clients receive `UNAVAILABLE` and retry), drains pending records to `NODE` (up to `transfer_wait_ms`, default `2000 ms`), and promotes `NODE` under a higher epoch.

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

### Changing volume redundancy

Use `tsdb cluster volume redundancy PEER VOLUME (ec=K+M | replicas=N) --secret-file F` to convert a live volume between replicated (`replicas=N`) and erasure-coded (`ec=K+M`) geometries without downtime:

- **What tsdb does**: the Raft leader commits the conversion plan and walks the volume through five phases (`grow` -> `record` -> `reencode` or `unsettle` -> `drop` -> `shrink`), keeping reads and writes online throughout. While members are running mixed build versions during a rolling upgrade, `volume redundancy` is refused.
- **Cancelling**: pass `--cancel` before the `drop` phase begins to revert cleanly back to the original geometry (`--cancel` is refused once old positions start dropping).

<!-- runbook redundancy-change -->
```sh
D=/tmp/tsdb-install
pport() { cut -d' ' -f4 "$D/n$1/port"; }
peer()  { echo "127.0.0.1:$(pport "$1")"; }
vol_status() { build/tsdb cluster status volume plant "$(peer "$1")" --secret-file "$D/secret"; }

wait_vol() {
    for _ in $(seq 200); do
        st=$(vol_status "$1" 2>/dev/null || true)
        if printf '%s\n' "$st" | grep -qE "$2" && ! printf '%s\n' "$st" | grep -q '^conversion '; then
            return 0
        fi
        sleep 0.2
    done
    echo "timed out waiting for: $2" >&2
    return 1
}

build/tsdb cluster volume redundancy "$(peer 1)" plant ec=2+1 --secret-file "$D/secret"
wait_vol 1 '^volume 1 name plant .* health ok redundancy ec=2\+1$'
vol_status 1
```

### Resetting a lost or broken replica

If a replica's `v<N>` directory is missing or damaged on disk, `tsdbd` refuses to recreate an empty directory by itself (because an unmounted disk looks identical) and reports `local-fault` in `status volume V`, logging the exact `tsdb cluster replica reset` command. Once you have confirmed the disk is mounted and healthy, run `tsdb cluster replica reset PEER VOLUME NODE --secret-file F` (allowed only for a replica that is neither the leader nor in the ISR). `tsdb` assigns a fresh `rid`, sets aside any existing directory as `v<N>.lost-<old_rid>` (or `v<N>.stale-<old_rid>` if the node was down), and rebuilds the replica from a leader snapshot.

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

## Nodes

### Adding a node

Prepare and initialize the new server's disks with `tsdb disk init`, start `tsdbd --cluster --role ...` (with its `--state-dir` empty), and register it through any existing member with `tsdb cluster node add`. The Raft group keeps an odd number of voters up to `--voters` (`5` by default); additional coordinator-eligible nodes watch and automatically take a voter's place if a voter is lost. When `balance=on` (the default), the automatic balancer gradually spreads replicas and stripe positions onto the new node at `balance_mb_s` (`tsdb cluster balance PEER [--apply] --secret-file F` inspects or runs the plan manually).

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
build/tsdbd --cluster --role compute,storage,coordinator --no-auth --state-dir "$D/n4/state" \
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

### Draining and retiring a node

To decommission a healthy server permanently:

1. **Drain all data off the node**: run `tsdb cluster node drain PEER NODE --secret-file F`. `tsdbd` transfers any leaderships held by `NODE`, moves every log replica and EC stripe position onto healthy members, and marks `NODE` `out` automatically once empty (`--cancel` returns a still-draining live node to `up`).
2. **Stop the server**: stop `tsdbd-cluster@NODE` on the drained host (`systemctl stop tsdbd-cluster@NODE`).
3. **Retire the member identity**: run `tsdb cluster node destroyed PEER NODE --secret-file F` from a surviving member to permanently remove `NODE` and free its peer address and member slot.

## Dead disk

Every `--disk` is its own fault domain. A failed data disk stops only what lives on that disk — the `tsdbd` process keeps serving its other disks and volumes. Only a failure of `--state-dir` (or process-wide files) exits `tsdbd`.

- **Capacity disk (`hdd`)**: an I/O error, `ENOSPC`, or an `O_DIRECT` probe stalled past `disk_stall_s` (`10 s` default) marks only that store `down`. Puts go to the server's other healthy HDDs, reads decode missing shards from surviving stripe positions, and the server continues leading volumes. After `failstop_out_s` (`60 s`) or `tsdb cluster disk out`, its chunks rebuild locally onto sibling HDDs below their fill mark (never onto NVMe), or its stripe positions move elsewhere if sibling HDDs are full.
  - When a store is still readable (for example, preemptive replacement on SMART errors), `tsdb cluster disk out PEER NODE STORE --secret-file F` drains its chunks locally onto sibling HDDs (`0` peer decode bytes). **Wait until the drain has finished** before you replace the disk. It copies the whole disk at the paced `balance_mb_s` rate, so a big disk takes hours or a day. The server tells you when it is done: the log line `local drain of OUT store ... complete; store retired` on that node (`journalctl -u tsdbd-cluster@NODE`), after which no `*.chunk` file is left in the disk's `chunks/` directory. A chunk that is not copied yet exists nowhere else on that server: replacing early drops one margin of every object on the disk, and where that margin is gone, the object becomes unreadable.
  - Run `tsdb cluster disk replace PEER NODE STORE --secret-file F` to mark the old `out`/`down` store `destroyed`, swap in the replacement drive, format and run `tsdb disk init PATH:hdd` as the `tsdb` user, and restart `tsdbd` (or let `tsdbd` adopt the new disk automatically if already running at the same path). The command refuses a readable `out` store that is still draining and says so; `--force` destroys it anyway, for when the drain cannot finish (no room on the sibling disks) or the drive is dying faster than it drains. A store that is `down` (unreadable), or whose drive fails while it drains, has nothing left to drain and is replaced at once.
- **Fast disk (`nvme`, `ssd`)**: an error fail-stops only the log replicas on that disk (or resigns after `disk_stall_s` on a hang). Leaders fail over immediately, followers leave their ISRs, and **the server's HDD chunk stores keep serving** reads, puts, scrubs, and rebuild sources. After `rebuild_after_s` (or `tsdb cluster disk out`), the lost log replicas rebuild as learners onto another fast disk of the same server (if room below `young_move_pct` = `80%`) or another compute-capable server. If it was the server's last fast disk, the server becomes storage-only until you run `disk replace` and initialize a new fast disk.
- **Adding hard drives to all-flash servers**: initialize the new drives with `tsdb disk init /hddN/tsdb:hdd`, add them to `storage.disks` (and `ReadWritePaths=`), and restart `tsdbd` one server at a time. Existing chunks on NVMe drain locally onto the new hard drives (paced by `balance_mb_s`). Volumes show `mixed_stripe_class` until all servers in the stripe finish draining.
- **Changing a disk's recorded class**: use `tsdb cluster disk class PEER NODE STORE (nvme|ssd|hdd) --secret-file F` to update a store's class in metadata and drain/move any data that no longer belongs on that class.
- **Lost state directory (`--state-dir` adoption)**: if the OS disk holding `--state-dir` fails while the data disks survive:
  1. Hold the old member immediately so it does not go `out`: `tsdb cluster node hold PEER OLD --for 1d --secret-file F`.
  2. Prepare a fresh `--state-dir` on the replacement OS disk and start `tsdbd` with `OLD`'s data disks and `--adopt OLD` (`cluster.adopt = OLD`). `NEW` must use a **peer address that differs from `OLD`'s** (another `cluster.peer.port`, or `--peer-advertise`): `OLD` keeps its address as long as it is held and not destroyed, and a second member with the same address is refused with `already exists`. `tsdbd` accepts `OLD`'s disks as pending adoption (serving nothing yet) but does not join by itself.
  3. Register it: `tsdb cluster node add PEER NEWPEER --secret-file F` (`NEWPEER` is `NEW`'s peer address), then read `NEW`'s id from `tsdb cluster status PEER --secret-file F` (the `--tree` view lists the members). It is not always the next number: a refused `node add` also uses up an id.
  4. Run `tsdb cluster node replace PEER OLD NEW --secret-file F`. `NEW` rewrites each adopted disk's `DISK` metadata to its own identity, reconciles chunk stores via two-way `CHUNK_LIST` without copying intact chunks, and rebuilds log replicas (`v<N>.stale-<rid>` is set aside). Do **not** run `node out` or `node destroyed` on `OLD` to free its address: a destroyed `OLD` can no longer be adopted, and every chunk on its disks has to be rebuilt from the other servers.
  5. Once `NEW` is healthy and `OLD` is `out`, declare `OLD` `destroyed` (`tsdb cluster node destroyed PEER OLD --secret-file F`) and remove `--adopt` (`cluster.adopt`) from `NEW`'s configuration before the next restart.

The runnable block below marks a healthy chunk-holding HDD `out` (draining its chunks locally to a sibling HDD), waits until the drain has finished, retires it with `disk replace`, wipes and re-initializes the disk with `tsdb disk init`, and restarts `tsdbd` to adopt the replacement drive:

<!-- runbook dead-disk -->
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

build/tsdb cluster status disks "$(peer 1)" --secret-file "$D/secret"
disk_dir=""
store=""
for cand in "$D/n1/hdd0" "$D/n1/hdd1"; do
    if find "$cand/chunks" -type f 2>/dev/null | grep -q .; then
        disk_dir="$cand"
        store=$(build/tsdb disk show "$cand" | awk '$1 == "store_id:" { print $2 }')
        break
    fi
done

build/tsdb cluster disk out "$(peer 1)" 1 "$store" --secret-file "$D/secret"

# Wait for the drain to finish: no .chunk file is left and the server says the store is retired.
# (On a real disk this takes as long as copying it: hours for a big one. Never replace before it is done.)
drained=0
for _ in $(seq 300); do
    if [ "$(find "$disk_dir/chunks" -name '*.chunk' -type f 2>/dev/null | wc -l)" -eq 0 ] && \
       grep -q 'complete; store retired' "$D/n1/log"; then
        drained=1
        break
    fi
    sleep 0.2
done
[ "$drained" = 1 ] || { echo "the drain of $disk_dir did not finish" >&2; false; }

# The cluster leader hears of the finished drain with the node's next heartbeat: until then it still refuses.
for _ in $(seq 50); do
    build/tsdb cluster disk replace "$(peer 2)" 1 "$store" --secret-file "$D/secret" && break
    sleep 0.2
done
wait_for 2 "disk node 1 store $store .* state destroyed"

pid1=$(cat "$D/n1/pid")
kill "$pid1"
wait "$pid1" 2>/dev/null || true

rm -rf "$disk_dir" && mkdir -p "$disk_dir"
build/tsdb disk init "$disk_dir:hdd"
rm -f "$D/n1/port"
build/tsdbd --cluster --role compute,storage,coordinator --no-auth --state-dir "$D/n1/state" \
    --disk "$D/n1/nvme0:nvme" --disk "$D/n1/hdd0:hdd" --disk "$D/n1/hdd1:hdd" \
    --allow-shared-device --rack "rack1" --cluster-secret-file "$D/secret" \
    --port 0 --peer-port 0 --port-file "$D/n1/port" \
    --ec-settle-grace-s 0 --ec-settle-force-s 1 --merge-idle-s 1 --flush-interval-ms 200 \
    >>"$D/n1/log" 2>&1 &
echo $! > "$D/n1/pid"
wait_port 1

new_store=$(build/tsdb disk show "$disk_dir" | awk '$1 == "store_id:" { print $2 }')
wait_for 2 "disk node 1 store $new_store .* state up"
wait_for 2 "^replica volume 1 node 1 .* open_gen 2$"
for _ in $(seq 150); do
    vst=$(build/tsdb cluster status volume plant "$(peer 2)" --secret-file "$D/secret" 2>/dev/null || true)
    if printf '%s\n' "$vst" | grep -q '^volume 1 name plant .* health ok ' && \
       printf '%s\n' "$vst" | grep -q '^replica node 1 .* open_gen 2 .* role owner '; then
        break
    fi
    sleep 0.2
done
build/tsdb cluster status disks "$(peer 2)" --secret-file "$D/secret"
```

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

<!-- runbook dead-node -->
```sh
D=/tmp/tsdb-install
pport() { cut -d' ' -f4 "$D/n$1/port"; }
peer()  { echo "127.0.0.1:$(pport "$1")"; }
status() { build/tsdb cluster status "$(peer "$1")" --secret-file "$D/secret"; }

wait_for() {
    for _ in $(seq 150); do
        st=$(status "$1" 2>/dev/null || true)
        printf '%s\n' "$st" | grep -qE "$2" && return 0
        sleep 0.2
    done
    echo "timed out waiting for: $2" >&2
    return 1
}

surv=$(for n in 1 2 3 4; do [ -s "$D/n$n/port" ] && status "$n" >/dev/null 2>&1 && { echo "$n"; break; }; done)
status "$surv"
dead=$(status "$surv" | awk '$1 == "member" && $3 == "down" { print $2; exit }')

build/tsdb cluster node hold "$(peer "$surv")" "$dead" --for 2h --secret-file "$D/secret"
wait_for "$surv" "^member $dead down .* hold_left "
build/tsdb cluster node hold "$(peer "$surv")" "$dead" --release --secret-file "$D/secret"

build/tsdb cluster node out "$(peer "$surv")" "$dead" --secret-file "$D/secret"
wait_for "$surv" "^member $dead out "
wait_for "$surv" '^volume 1 name plant .* replicas [0-9]+,[0-9]+,[0-9]+ isr [0-9]+,[0-9]+,[0-9]+ '

build/tsdb cluster node destroyed "$(peer "$surv")" "$dead" --secret-file "$D/secret"
wait_for "$surv" "^member $dead destroyed "
wait_for "$surv" '^health summary .* volumes_ok 1/1 degraded 0 '
status "$surv"
```

## Two or more down

### Metadata quorum lost

If a majority of Raft metadata voters are down at the same time (for example 2 of 3 voters, or 3 of 5 voters), the surviving members cannot elect a Raft leader (`leader 0`, `quorum no`). No membership changes, volume failovers, or state updates can commit until a majority of voters return; wait for the surviving voters to come back rather than forcing quorum.

### `UNAVAILABLE` vs `LOST` vs `DIVERGED`

- **`UNAVAILABLE`** (temporary, data intact): a volume refuses client reads or writes because safety cannot be guaranteed right now — either no live leader is in the ISR (`isr < min_isr`, `NO_OWNER`), fewer than `K` EC stripe positions are reachable (`settled_margin < 0`), or a fast disk hit `young_high_pct` (`90%` default, refusing writes with `UNAVAILABLE` `TSDB_WHY_FULL`). Restore the unreachable nodes/disks (or free young-tier space) and the volume resumes automatically. Only if every ISR replica is permanently destroyed and you accept losing un-replicated tail writes should you promote a surviving out-of-ISR replica with `tsdb cluster volume force-leader PEER VOLUME NODE --secret-file F` (followed by `tsdb cluster volume gc resume PEER VOLUME --secret-file F` on EC volumes once checked).

<!-- runbook two-or-more-down -->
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

surv=$(for n in 1 2 3 4 5; do [ -s "$D/n$n/port" ] && status "$n" >/dev/null 2>&1 && { echo "$n"; break; }; done)
build/tsdb cluster status volumes "$(peer "$surv")" --secret-file "$D/secret"
build/tsdb cluster status volume plant "$(peer "$surv")" --secret-file "$D/secret"

down_nodes=$(status "$surv" | awk '$1 == "member" && $3 == "down" { print $2 }')
for n in $down_nodes; do
    io_flag=""
    [ "$n" -ge 3 ] && io_flag="--io epoll"
    rm -f "$D/n$n/port"
    build/tsdbd --cluster --role compute,storage,coordinator --no-auth --state-dir "$D/n$n/state" \
        --disk "$D/n$n/nvme0:nvme" --disk "$D/n$n/hdd0:hdd" \
        --allow-shared-device --rack "rack$n" --cluster-secret-file "$D/secret" \
        --port 0 --peer-port 0 --port-file "$D/n$n/port" $io_flag \
        --ec-settle-grace-s 0 --ec-settle-force-s 1 --merge-idle-s 1 --flush-interval-ms 200 \
        >>"$D/n$n/log" 2>&1 &
    echo $! > "$D/n$n/pid"
    wait_port "$n"
done

for n in $down_nodes; do
    wait_for "$surv" "^member $n up "
done

for _ in $(seq 150); do
    vst=$(build/tsdb cluster status volume plant "$(peer "$surv")" --secret-file "$D/secret" 2>/dev/null || true)
    if printf '%s\n' "$vst" | grep -q '^volume 1 name plant .* health ok ' && \
       printf '%s\n' "$vst" | grep -q '^margins young 1 settled 1 settled_state ok '; then
        break
    fi
    sleep 0.2
done
build/tsdb cluster status volume plant "$(peer "$surv")" --secret-file "$D/secret"
```

- **`LOST`** (permanent settled data loss): an EC volume has more than `M` stripe holders in a stripe group declared `destroyed`, leaving fewer than `K` positions to reconstruct affected settled `.ec` objects. Young parts and surviving settled objects remain readable; writes refuse with `UNAVAILABLE (TSDB_WHY_LOST)`. See [Salvage](#salvage) and [Backup and restore](#backup-and-restore).
- **`DIVERGED` and `LOCAL_FAULT`** (single-replica integrity fault): `LOCAL_FAULT` means one member's replica failed to open (`corrupt-open` / `refused`) or fail-stopped at runtime (`failstop`). `DIVERGED` is a specific `LOCAL_FAULT` persisted in `v<N>/DIVERGED` when a settled verification digest fails, a cold apply sees a part past the cold point `Z`, or an outage reopen finds previously acknowledged data missing. `tsdbd` stays running to serve other volumes, stops only the diverged volume (deposing leadership if it led), drops it from the ISR, and sets `tsdb_cluster_volume_diverged` to `1`.

Inspect `v<N>/DIVERGED` with `tsdb PATH/v<N> volume diverged` (`--clear` is refused on cluster volumes because clearing a cluster replica is only safe by rebuilding from a healthy in-sync copy). Reset and rebuild the `local-fault` replica with `tsdb cluster replica reset PEER VOLUME NODE --secret-file F`:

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

## Salvage

When an erasure-coded volume loses more than `M` stripe holders permanently (`tsdb cluster node destroyed`), `status volume V` reports `health lost` and `settled_state lost`. Reads of affected settled partitions return `TSDB_ERR_IO` (while stats-only queries and young parts still answer), and new writes fail with `UNAVAILABLE (TSDB_WHY_LOST)` so an operator checks whether a backup exists before retiring the lost settled objects.

- **If you have a physical cluster backup, put the lost objects back in place first**: run `tsdb cluster volume salvage PEER VOLUME --from-backup DIR [--cluster-uuid UUID] [--force] --secret-file F`. For every lost settled object it looks for the newest complete, verified backup in `DIR` that holds it, writes it back across the stripe group, and drops only the lost objects that no backup holds. Healthy objects are never touched. It prints how many objects it restored, dropped and left alone, and for each restored partition the backup position `P`: rows written to that partition after `P` are not in the backup and are gone. The volume serves again once it has finished. This needs no second cluster.
- **Or restore everything into a new cluster**: `tsdb cluster restore-data` ([Backup and restore](#backup-and-restore)), or export the affected series from the backup (`tsdb cluster backup export DIR --volumes V -o FILE`) and import them into a healthy volume with `tsdb import --server`. Slower, but it leaves the damaged cluster untouched.
- **If no backup covers the lost settled objects**: run `tsdb cluster volume salvage PEER VOLUME [--force] --secret-file F` (without `--from-backup`) to drop only the unrecoverable settled `.ec` objects (fewer than `K` non-`destroyed` positions). **Those objects, and the rows in them, are gone for good**, so look for a backup first. `volume salvage` refuses while an `out` stripe holder could still return unless you pass `--force`. Young parts, surviving settled objects, and healthy writes resume once `MK_DROP_OBJ` commits.

<!-- runbook salvage -->
```sh
D=/tmp/tsdb-install
pport() { cut -d' ' -f4 "$D/n$1/port"; }
peer()  { echo "127.0.0.1:$(pport "$1")"; }

build/tsdb cluster status volume plant "$(peer 1)" --secret-file "$D/secret"
build/tsdb cluster volume salvage "$(peer 1)" plant --secret-file "$D/secret"
build/tsdb cluster status volume plant "$(peer 1)" --secret-file "$D/secret"
```

## Rolling upgrades

Every `tsdbd` and `tsdb` binary prints a compatibility triple `(disk, meta, peer)` and a behaviour level (`tsdbd --compat`). Two releases with the **same compat triple** (every patch release, and minor releases that do not change on-disk formats, metadata snapshots, or peer wire protocol) can run together in one cluster and upgrade one server at a time.

1. **Check compatibility**: run `tsdb cluster upgrade check PEER --to NEW_TSDBD --secret-file F`. Exit `0` means a rolling upgrade is safe; exit `3` means the compat triple changed and you must use a [Format change](#format-change) maintenance window instead.
2. **Inspect cluster state**: run `tsdb cluster upgrade status PEER --secret-file F`. Confirm every member is `up`, no volume is below full margin, and no backup is running.
3. **Upgrade one server at a time** (non-voters first, then voters, with the Raft leader **last**):
   - Prepare the target node: `tsdb cluster node prepare PEER NODE --to NEW_TSDBD --for 30m --secret-file F`. `node prepare` checks `NEW_TSDBD --compat` before holding anything, refuses when stopping `NODE` would leave a volume at margin 0 or, for a metadata voter, the other voters short of a majority (a voter that is down already: the whole cluster would stop until it returns; a voter counts as down once the Raft leader has not heard it for `node_timeout`, and a group with one voter cannot prepare it at all: stopping it stops the group), prevents automatic `OUT`, and drains volume and Raft leadership off `NODE`.
   - Wait for `tsdb cluster upgrade status` to show `READY` for `NODE`. The check is made again while you wait: a replica or voter that dies after the prepare was accepted takes `READY` back (`not safe`; run `node prepare` again for the reason). Stop `NODE` only while it says `READY`; it is shown as draining, not `READY`, while `NODE` is not heard or is back and still catching up.
   - Stop `tsdbd` on `NODE`, install the new binaries, and start `tsdbd` again.
   - Wait until `NODE` is `up`, back in every ISR and stripe group, and `upgrade status` clears `prepared` (`-`).
   - While builds remain mixed, `volume redundancy` conversions are refused; `TsdbVersionsMixed` fires after 24 hours. Before `upgrade finish`, rolling back is repeating step 3 with the previous build.
4. **Commit the new behaviour level**: once all servers run the new build, run `tsdb cluster upgrade finish PEER [--without NODE]... --secret-file F` so cluster-wide features gated on the new level take effect.

<!-- runbook rolling-upgrade -->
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

build/tsdb cluster upgrade check "$(peer 1)" --to build/tsdbd --secret-file "$D/secret"
build/tsdb cluster upgrade status "$(peer 1)" --secret-file "$D/secret"

raft_lead=$(status 1 | awk '$1 == "quorum" { for (i = 1; i <= NF; i++) if ($i == "leader") { print $(i + 1); exit } }')
order=""
for n in 1 2 3; do
    [ "$n" = "$raft_lead" ] || order="$order $n"
done
order="$order $raft_lead"

for n in $order; do
    ctl=$(for k in 1 2 3; do [ "$k" != "$n" ] && { echo "$k"; break; }; done)
    build/tsdb cluster node prepare "$(peer "$ctl")" "$n" --to build/tsdbd --for 30m --secret-file "$D/secret"
    ready=0
    for _ in $(seq 150); do
        if build/tsdb cluster upgrade status "$(peer "$ctl")" --secret-file "$D/secret" | grep -q 'READY'; then
            ready=1
            break
        fi
        sleep 0.2
    done
    [ "$ready" = 1 ] || { echo "node $n did not become READY for the upgrade" >&2; false; }
    build/tsdb cluster upgrade status "$(peer "$ctl")" --secret-file "$D/secret"

    pid=$(cat "$D/n$n/pid")
    kill "$pid"
    wait "$pid" 2>/dev/null || true

    rm -f "$D/n$n/port"
    io_flag=""
    [ "$n" -ge 3 ] && io_flag="--io epoll"
    build/tsdbd --cluster --role compute,storage,coordinator --no-auth --state-dir "$D/n$n/state" \
        --disk "$D/n$n/nvme:nvme" --allow-shared-device \
        --rack "rack$n" --cluster-secret-file "$D/secret" \
        --port 0 --peer-port 0 --port-file "$D/n$n/port" $io_flag \
        >>"$D/n$n/log" 2>&1 &
    echo $! > "$D/n$n/pid"
    wait_port "$n"

    rejoined=0
    for _ in $(seq 150); do
        st=$(status "$ctl" 2>/dev/null || true)
        ust=$(build/tsdb cluster upgrade status "$(peer "$ctl")" --secret-file "$D/secret" 2>/dev/null || true)
        if printf '%s\n' "$st" | grep -qE "^member $n up " && \
           printf '%s\n' "$st" | grep -q '^volume 1 name plant .* isr 1,2,3 ' && \
           printf '%s\n' "$ust" | grep -q '^prepared:        -$'; then
            rejoined=1
            break
        fi
        sleep 0.2
    done
    [ "$rejoined" = 1 ] || { echo "node $n did not rejoin every volume after the upgrade" >&2; false; }
done

build/tsdb cluster upgrade finish "$(peer 1)" --secret-file "$D/secret"
build/tsdb cluster upgrade status "$(peer 1)" --secret-file "$D/secret"
```

## Format change

When `tsdb cluster upgrade check` (or `node prepare`) exits `3`, the new release changes the disk format, metadata snapshot version, or peer protocol version, so nodes running the old and new builds cannot mix. Use a maintenance window:

The window has one rule that is easy to get wrong: **only rows that are in the backup you carry over arrive in the new cluster.** A backup is a copy at one moment (each volume's cut `P`). Anything a client wrote and the cluster acknowledged after that moment lives only in the old cluster's directories. A first backup takes hours on a big cluster, so taking it, stopping the servers and carrying that backup over would silently drop everything written in between, and clients would never know (they got "ok", so they do not retry and a connector such as Pulsar does not send the rows again). So the last backup must be taken **after** the writers have stopped:

1. **Take a full backup while the cluster still serves**: `tsdb cluster backup PEER --to DIR --secret-file F`, then `tsdb cluster backup verify DIR`. It is the long one; the next one only copies what changed, so it is short.
2. **Stop every writer.** Every member accepts writes for every volume (it forwards them), so stop the producers or close the client port on every server. Check that nothing is writing any more. Clients that only read may stay.
3. **Take a final backup and verify it**: run `tsdb cluster backup PEER --to DIR --secret-file F` again (it is incremental, so it is quick) and note its ID from the line `backup ID complete`; then `tsdb cluster backup verify DIR ID`. Rows acknowledged after this backup's `P` are **not** carried over, which is why nothing may write between this step and step 4.
4. **Stop every `tsdbd`**: clients receive `UNAVAILABLE` and retry (or connectors such as Pulsar buffer) during the window.
5. **Upgrade the binaries and carry the data forward**:
   - If the release ships an in-place converter (`tsdb DIR upgrade` or metadata converter, or when only the peer protocol changed), install the new binaries, run the documented converter, start every `tsdbd`, and run `tsdb cluster upgrade finish`. Until `finish` has run, the cluster still records the old triple while every member runs the new one: `upgrade check` and `node prepare` say that the window is not finished (exit 1) and refuse to compare against the record; `finish` waits for every member (except `--without` `DOWN` nodes) to report the same new triple, records it, and from then on `upgrade check`, `node prepare` and the next rolling upgrade work against it.
   - Otherwise, export exactly the final backup into a portable `TSDBDUMP` stream (`tsdb cluster backup export DIR --id ID -o cluster.tsdbdump`) with the **old** release's `tsdb`, initialize a fresh cluster with the **new** release (`tsdb cluster init`, `node add`, `volume add`), and import the stream straight into it (`tsdb import --server HOST:PORT,... cluster.tsdbdump --volume NAME=NAME` for every cluster volume: the first name is the volume the rows came from, the second the volume they go to).
6. **Keep the old disks and the backup untouched until the new cluster has been checked** (read some series from every volume and compare them with what you expect). Nothing else holds the rows of a failed carry-over.

A 0.10.x cluster has no `tsdb cluster backup` (it arrives in 0.11.0), so steps 1 to 3 do not exist for it: treat those as development clusters you initialise again, or copy the series out through a client.

<!-- runbook format-change -->
```sh
D=/tmp/tsdb-install
pport() { cut -d' ' -f4 "$D/n$1/port"; }
peer()  { echo "127.0.0.1:$(pport "$1")"; }
new_cport() { cut -d' ' -f1 "$D/new/n$1/port"; }
new_pport() { cut -d' ' -f4 "$D/new/n$1/port"; }
new_peer()  { echo "127.0.0.1:$(new_pport "$1")"; }

wait_new_port() {
    pid=$(cat "$D/new/n$1/pid")
    for _ in $(seq 150); do
        if [ -s "$D/new/n$1/port" ] && [ -n "$(new_pport "$1" 2>/dev/null)" ]; then
            return 0
        fi
        kill -0 "$pid" 2>/dev/null || { echo "new node $1 exited early" >&2; return 1; }
        sleep 0.1
    done
    echo "timed out waiting for new node $1 port file" >&2
    return 1
}

wait_new_for() {
    for _ in $(seq 150); do
        st=$(build/tsdb cluster status "$(new_peer "$1")" --secret-file "$D/new/secret" 2>/dev/null || true)
        printf '%s\n' "$st" | grep -qE "$2" && return 0
        sleep 0.2
    done
    echo "timed out waiting for: $2" >&2
    return 1
}

build/tsdb cluster upgrade check "$(peer 1)" --to build/tsdbd --secret-file "$D/secret"

# 1. A full backup while the cluster serves.
build/tsdb cluster backup "$(peer 1)" --to "$D/backup" --secret-file "$D/secret"
build/tsdb cluster backup verify "$D/backup"

# 2. Stop every writer. Here, the stand-in for "stop your producers" is a file the test's writer watches;
#    wait until it says that it has stopped and that everything it sent was acknowledged.
touch "$D/writers-stop"
for _ in $(seq 300); do
    [ -e "$D/writers-done" ] && break
    sleep 0.1
done
[ -e "$D/writers-done" ] || { echo "the writers did not stop" >&2; false; }

# 3. The final backup, after the last write. Its ID is on the line "backup ID complete".
final=$(build/tsdb cluster backup "$(peer 1)" --to "$D/backup" --secret-file "$D/secret" \
        | sed -n 's/^backup \([0-9][0-9]*\) complete.*/\1/p')
[ -n "$final" ] || { echo "no backup ID in the output of cluster backup" >&2; false; }
build/tsdb cluster backup verify "$D/backup" "$final"

# 4. Stop every tsdbd.
for n in 1 2 3; do
    pid=$(cat "$D/n$n/pid")
    kill "$pid"
    wait "$pid" 2>/dev/null || true
done

# 5. Export exactly that backup, with the old release's tsdb.
build/tsdb cluster backup export "$D/backup" --id "$final" -o "$D/cluster.tsdbdump"

mkdir -p "$D/new"
build/tsdb cluster secret "$D/new/secret"
for n in 1 2 3; do
    mkdir -p "$D/new/n$n/nvme" "$D/new/n$n/state"
    build/tsdb disk init "$D/new/n$n/nvme:nvme"
    io_flag=""
    [ "$n" -ge 3 ] && io_flag="--io epoll"
    build/tsdbd --cluster --role compute,storage,coordinator --no-auth --state-dir "$D/new/n$n/state" \
        --disk "$D/new/n$n/nvme:nvme" --allow-shared-device \
        --rack "rack$n" --cluster-secret-file "$D/new/secret" \
        --port 0 --peer-port 0 --port-file "$D/new/n$n/port" $io_flag \
        >>"$D/new/n$n/log" 2>&1 &
    echo $! > "$D/new/n$n/pid"
    wait_new_port "$n"
done

build/tsdb cluster init "$(new_peer 1)" --secret-file "$D/new/secret"
build/tsdb cluster node add "$(new_peer 1)" "$(new_peer 2)" --secret-file "$D/new/secret"
build/tsdb cluster node add "$(new_peer 1)" "$(new_peer 3)" --secret-file "$D/new/secret"
wait_new_for 1 '^group voters 1,2,3 learners -$'

build/tsdb cluster volume add "$(new_peer 1)" plant --redundancy replicas=3 --secret-file "$D/new/secret"
for _ in $(seq 150); do
    vst=$(build/tsdb cluster status volume plant "$(new_peer 1)" --secret-file "$D/new/secret" 2>/dev/null || true)
    if printf '%s\n' "$vst" | grep -q '^volume 1 name plant .* isr 1,2,3 ' && \
       printf '%s\n' "$vst" | grep -qE '^replica node 1 .* open_gen [1-9][0-9]* .* role owner '; then
        break
    fi
    sleep 0.2
done

servers="127.0.0.1:$(new_cport 1),127.0.0.1:$(new_cport 2),127.0.0.1:$(new_cport 3)"
build/tsdb import --server "$servers" "$D/cluster.tsdbdump" --volume plant=plant
build/tsdb cluster upgrade finish "$(new_peer 1)" --secret-file "$D/new/secret"
```

## Backup and restore

Physical cluster backups copy each volume at an exact commit position `P` onto a shared target directory (such as a mounted NFS or ZFS export accessible to all cluster servers). Settled objects are stored decoded and named by object ID, making incremental backups a set difference and making backups independent of the target cluster's redundancy geometry.

- **Take a backup**: `tsdb cluster backup PEER --to DIR [--volumes L] [--wait S] --secret-file F` (incremental against prior complete backups in `DIR`; paced under the rebuild token bucket). The command waits as long as the Raft leader keeps answering, so a first backup of many TB may run for hours; `--wait` is only the server's bound for a volume with no leader. It gives up after 300 s without an answer from the Raft leader (exit 1), and the backup may still be running then.
- **Follow or stop a backup**: `tsdb cluster backup status PEER --secret-file F` shows the running backup (each volume's state, node, attempts, and the bytes its copy has moved so far, which the worker reports about every 2 s) or the last complete or aborted one; `tsdb cluster backup abort PEER --secret-file F` aborts the running backup and releases its pins (needed when every worker hangs on the target). A worker whose volume another server leads now (a failover, a planned transfer) goes on copying from its own cut; it is replaced, and its volume copied again by the new leader, only when its copy has made no step (bytes or files) for 10 s or it answers no longer. `backup abort` is refused ("being finished") from the moment the Raft leader starts to finish the backup, which is when every volume is copied: it checks that all files are on the target, then writes the `MANIFEST`. The backup completes then. An abort taken before that leaves no `MANIFEST`, so a backup that `backup list` shows as complete is not one the operator was told is aborted. The one exception: when the Raft leader fails while it finishes a backup, an abort given to the next leader can succeed although the `MANIFEST` was written already. `backup list` then shows that backup as complete, and it is: it can be verified, restored or deleted like any other.
- **List, verify, export, and prune offline**:
  - `tsdb cluster backup list DIR [--cluster-uuid UUID]`
  - `tsdb cluster backup verify DIR [ID] [--cluster-uuid UUID]` (verifies manifests, the metadata snapshot, and every referenced file and decoded `.part` checksum)
  - `tsdb cluster backup delete DIR ID [--cluster-uuid UUID]` (removes backup `ID` and mark-and-sweeps unreferenced objects)
  - `tsdb cluster backup export DIR [--cluster-uuid UUID] [--id ID] [--volumes L] -o FILE`
- **Disaster-recovery restore into a new cluster**:
  1. Ensure the old cluster is completely stopped and **never** runs again alongside the restored cluster.
  2. Initialize a fresh cluster (`tsdb cluster init`, `node add` — do **not** create volumes first, and do **not** copy old `--state-dir` directories).
  3. Run `tsdb cluster restore-data PEER --from DIR [--cluster-uuid UUID] [--id ID] [--redundancy R] --secret-file F`. A volume that its server cannot install at the moment (a member of its stripe group is away, say) is tried five times in all; then the restore stops with an error. Give the same command again once the server is well: it goes on with the active restore.
  4. Restored EC volumes start with orphan collection paused (`gc_suspended 1`). Once you confirm all volumes are healthy (`status volumes`), re-enable orphan collection per EC volume with `tsdb cluster volume gc resume PEER VOLUME --secret-file F`.
  5. Writes committed after each volume's backup cut `P` are not in the backup and must be replayed from upstream sources (such as Pulsar).
  6. A backup holds the volumes listed when it started. One taken with `--volumes L`, or during which a volume was added, holds fewer volumes than the metadata snapshot names: `backup list` marks it `partial`, and `backup verify` prints the volumes it does not hold (they are information, not damage). `restore-data` without `--id` refuses the newest complete backup when it is partial, naming the missing volumes and the id to pass; with `--id` it restores the volumes the backup holds and names the others as left out (a long list ends with "and N more"). The restored cluster never gives the number of a left-out volume to a new volume (its next volume number starts where the source's was), so a series id a client still holds names no other series. Take a backup of all volumes (no `--volumes`) when it must be restorable whole.
  7. A backup taken while `volume redundancy V replicas=N` converted an erasure-coded volume restores V as a replicas volume (its settled objects come back as plain parts); `--redundancy` applies as for any volume.

<!-- runbook backup-restore -->
```sh
D=/tmp/tsdb-install
pport() { cut -d' ' -f4 "$D/n$1/port"; }
peer()  { echo "127.0.0.1:$(pport "$1")"; }
new_pport() { cut -d' ' -f4 "$D/new/n$1/port"; }
new_peer()  { echo "127.0.0.1:$(new_pport "$1")"; }

wait_new_port() {
    pid=$(cat "$D/new/n$1/pid")
    for _ in $(seq 150); do
        if [ -s "$D/new/n$1/port" ] && [ -n "$(new_pport "$1" 2>/dev/null)" ]; then
            return 0
        fi
        kill -0 "$pid" 2>/dev/null || { echo "new node $1 exited early" >&2; return 1; }
        sleep 0.1
    done
    echo "timed out waiting for new node $1 port file" >&2
    return 1
}

wait_new_for() {
    for _ in $(seq 150); do
        st=$(build/tsdb cluster status "$(new_peer "$1")" --secret-file "$D/new/secret" 2>/dev/null || true)
        printf '%s\n' "$st" | grep -qE "$2" && return 0
        sleep 0.2
    done
    echo "timed out waiting for: $2" >&2
    return 1
}

build/tsdb cluster backup "$(peer 1)" --to "$D/backup" --secret-file "$D/secret"
build/tsdb cluster backup list "$D/backup"
build/tsdb cluster backup verify "$D/backup"

for n in 1 2 3; do
    pid=$(cat "$D/n$n/pid")
    kill "$pid"
    wait "$pid" 2>/dev/null || true
done

mkdir -p "$D/new"
build/tsdb cluster secret "$D/new/secret"
for n in 1 2 3; do
    mkdir -p "$D/new/n$n/nvme0" "$D/new/n$n/hdd0" "$D/new/n$n/state"
    build/tsdb disk init "$D/new/n$n/nvme0:nvme"
    build/tsdb disk init "$D/new/n$n/hdd0:hdd"
    io_flag=""
    [ "$n" -ge 3 ] && io_flag="--io epoll"
    build/tsdbd --cluster --role compute,storage,coordinator --no-auth --state-dir "$D/new/n$n/state" \
        --disk "$D/new/n$n/nvme0:nvme" --disk "$D/new/n$n/hdd0:hdd" \
        --allow-shared-device --rack "rack$n" --cluster-secret-file "$D/new/secret" \
        --port 0 --peer-port 0 --port-file "$D/new/n$n/port" $io_flag \
        --ec-settle-grace-s 0 --ec-settle-force-s 1 --merge-idle-s 1 --flush-interval-ms 200 \
        >>"$D/new/n$n/log" 2>&1 &
    echo $! > "$D/new/n$n/pid"
    wait_new_port "$n"
done

build/tsdb cluster init "$(new_peer 1)" --secret-file "$D/new/secret"
build/tsdb cluster node add "$(new_peer 1)" "$(new_peer 2)" --secret-file "$D/new/secret"
build/tsdb cluster node add "$(new_peer 1)" "$(new_peer 3)" --secret-file "$D/new/secret"
wait_new_for 1 '^group voters 1,2,3 learners -$'

build/tsdb cluster restore-data "$(new_peer 1)" --from "$D/backup" --secret-file "$D/new/secret"
build/tsdb cluster status volume plant "$(new_peer 1)" --secret-file "$D/new/secret"
build/tsdb cluster volume gc resume "$(new_peer 1)" plant --secret-file "$D/new/secret"
for _ in $(seq 150); do
    vst=$(build/tsdb cluster status volume plant "$(new_peer 1)" --secret-file "$D/new/secret" 2>/dev/null || true)
    if printf '%s\n' "$vst" | grep -q '^volume 1 name plant .* health ok ' && \
       printf '%s\n' "$vst" | grep -q 'gc_suspended 0'; then
        break
    fi
    sleep 0.2
done
build/tsdb cluster status volume plant "$(new_peer 1)" --secret-file "$D/new/secret"
```

## Alerts

Prometheus alert rules ship in `dist/alerts/tsdb-cluster.rules.yml` (see [metrics.md](metrics.md) for every exported metric). Every active rule in `dist/alerts/tsdb-cluster.rules.yml` maps directly to a subsection below:

| Alert | Severity | Condition | Runbook |
|---|---|---|---|
| `TsdbClusterQuorumLost` | `page` | `tsdb_cluster_raft_quorum == 0` (`1m`) | [Metadata quorum lost](#alert-metadata-quorum-lost) |
| `TsdbServerNotScraped` | `page` | `up{job="tsdb"} == 0` (`2m`) | [Server not scraped](#alert-server-not-scraped) |
| `TsdbVolumeYoungMarginZero` | `page` | `tsdb_cluster_volume_young_margin <= 0` (`1m`) | [Young margin zero](#alert-young-margin-zero) |
| `TsdbVolumeSettledMarginZero` | `page` | `tsdb_cluster_volume_settled_margin <= 0` (`1m`) | [Settled margin zero](#alert-settled-margin-zero) |
| `TsdbVolumeUnavailable` | `page` | `tsdb_cluster_volume_unavailable{why!="lost"} == 1` (`1m`) | [Volume unavailable](#alert-volume-unavailable) |
| `TsdbVolumeLost` | `page` | `why="lost"` or `tsdb_volume_settled_state{state="lost"} == 1` | [Volume lost](#alert-volume-lost) |
| `TsdbVolumeDiverged` | `page` | `tsdb_cluster_volume_diverged == 1` | [Volume diverged](#alert-volume-diverged) |
| `TsdbVolumeLocalFault` | `page` | `tsdb_cluster_volume_health >= 1 and <= 3` (`1m`; excludes `0` ok and `4` recovering) | [Volume local fault](#alert-volume-local-fault) |
| `TsdbInsertsRefusedFull` | `page` | `tsdb_volume_full == 1` | [Young tier filling](#alert-young-tier-filling) |
| `TsdbNoRoomToRebuild` | `page` | `tsdb_disk_drain_no_space == 1` (`1m`) | [Disk filling](#alert-disk-filling) |
| `TsdbOutGuardPassed` | `page` | `increase(tsdb_cluster_out_guard_passed_total[1h]) > 0` | [Member down](#alert-member-down) |
| `TsdbDamageHealBlocked` | `page` | `tsdb_cluster_heal_blocked == 1` (`1m`) | [Volume local fault](#alert-volume-local-fault) |
| `TsdbDamagedReplicaMinIsrHeld` | `page` | `tsdb_young_scrub_min_isr_held == 1` (`1m`) | [Volume local fault](#alert-volume-local-fault) |
| `TsdbChunkRepairUnrecoverable` | `page` | `increase(tsdb_chunk_repairs_total{result="unrecoverable"}[24h]) > 0` | [Volume lost](#alert-volume-lost) |
| `TsdbMemberDown` | `ticket` | `tsdb_cluster_member_state` is `1` (DOWN) or `3` (OUT) on Raft leader (`5m`) | [Member down](#alert-member-down) |
| `TsdbDiskDown` | `ticket` | `tsdb_disk_state != 0` (`1m`) | [Disk down](#alert-disk-down) |
| `TsdbChunkStoreDown` | `ticket` | `tsdb_chunk_store_state != 0 and != 5` (`1m`) | [Disk down](#alert-disk-down) |
| `TsdbFastDiskFilling` | `ticket` | Fast-disk young-tier share `>= 75%` (`15m`) | [Young tier filling](#alert-young-tier-filling) |
| `TsdbChunkStoresFull7d` | `ticket` | Chunk stores at their fill mark (`tsdb_chunk_fill_mark_bytes`, 81% on 7 equal servers), one store full (`tsdb_chunk_store_full`), or projected to reach the mark in 7d (`15m`) | [Disk filling](#alert-disk-filling) |
| `TsdbRebuildStalled` | `ticket` | `tsdb_cluster_rebuild_stalled == 1` | [Rebuild stalled](#alert-rebuild-stalled) |
| `TsdbSnapshotStalled` | `ticket` | `increase(tsdb_snapshot_total{event=~"failed\|refused_space"}[15m]) >= 2` (`5m`) | [Snapshot stalled](#alert-snapshot-stalled) |
| `TsdbSettleBacklogOverdue` | `ticket` | `tsdb_settle_backlog_oldest_seconds > 7200` (`5m`) | [Settle backlog](#alert-settle-backlog) |
| `TsdbScrubOverdue` | `ticket` | `tsdb_young_scrub_age_seconds > 28 * 86400` (`1h`) | [Scrub overdue](#alert-scrub-overdue) |
| `TsdbChunkScrubOverdue` | `ticket` | `tsdb_chunk_scrub_age_seconds > 28 * 86400` (`1h`) | [Scrub overdue](#alert-scrub-overdue) |
| `TsdbVolumeYoungMarginDegraded` | `ticket` | `0 < young_margin < replicas - 1` (`5m`) | [Margin below m](#alert-margin-below-m) |
| `TsdbVolumeSettledMarginDegraded` | `ticket` | `0 < settled_margin < ec_m` (`5m`) | [Margin below m](#alert-margin-below-m) |
| `TsdbClockOffset` | `ticket` | `abs(tsdb_cluster_peer_clock_offset_seconds) > 1` (`5m`) | [Clock offset](#alert-clock-offset) |
| `TsdbClockUnsynchronized` | `ticket` | `tsdb_clock_unsynchronized == 1` (`10m`) | [Clock unsynchronized](#alert-clock-unsynchronized) |
| `TsdbVersionsMixed` | `ticket` | `tsdb_cluster_builds_mixed_seconds > 86400` (`5m`) | [Versions mixed](#alert-versions-mixed) |
| `TsdbBackupOverdue` | `ticket` | Last complete backup (or uptime) `> 26h` on Raft leader (`5m`) | [Backup overdue](#alert-backup-overdue) |

### Alert: Young margin zero

- **Rule**: `TsdbVolumeYoungMarginZero` (`page`) — `tsdb_cluster_volume_young_margin <= 0` for 1 minute.
- **Meaning**: Only the leader (or no replica) remains in the volume's ISR (`isr_size - 1 <= 0`). One additional replica loss will stop writes or lose uncommitted visibility.
- **First command**: `tsdb cluster status volumes PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster status volume V PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Dead node](#dead-node) if a member is `down`/`out`, or [Volumes](#volumes) (`reset-replica`) / [Two or more down](#two-or-more-down) (`diverged`) if an `up` replica shows `local-fault`.

### Alert: Settled margin zero

- **Rule**: `TsdbVolumeSettledMarginZero` (`page`) — `tsdb_cluster_volume_settled_margin <= 0` for 1 minute.
- **Meaning**: An erasure-coded volume has only `K` live whole stripe positions remaining (`present_whole_positions - K <= 0`). One more disk or server loss will make settled partitions unreadable until a position recovers or rebuilds.
- **First command**: `tsdb cluster status volume V PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Dead node](#dead-node) and [Dead disk](#dead-disk) to restore the missing storage server or drive and verify stripe rebuild progress.

### Alert: Margin below m

- **Rules**: `TsdbVolumeYoungMarginDegraded` / `TsdbVolumeSettledMarginDegraded` (`ticket`) — `0 < margin < target` for 5 minutes.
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
- **Follow**: [Salvage](#salvage): with a backup, `tsdb cluster volume salvage PEER VOLUME --from-backup DIR` puts the lost objects back in place; a full restore into a new cluster is in [Backup and restore](#backup-and-restore). Plain `volume salvage` without a backup drops the unrecoverable `.ec` objects for good and resumes serving.

### Alert: Member down

- **Rules**: `TsdbMemberDown` (`ticket`, member `DOWN` or `OUT` for 5 minutes; it stays open while a member is `OUT`, also one you took out on purpose, until it is replaced or `node destroyed`) and `TsdbOutGuardPassed` (`page`, mass-OUT guard expired after `out_guard_hold_s` = `7200s`).
- **Meaning**: A cluster member stopped sending heartbeats. After `rebuild_after_s` (`1800s` default, unless held or paused by the mass-OUT guard; a server that fail-stopped on a disk error goes after `failstop_out_s`, `60s`), the leader marks it `out` and rebuilds its replicas and stripe positions elsewhere.
- **First command**: `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Dead node](#dead-node) (check host health and `systemctl status tsdbd-cluster@NODE`, or run `tsdb cluster node hold` during planned maintenance).

### Alert: Server not scraped

- **Rule**: `TsdbServerNotScraped` (`page`) — `up{job="tsdb"} == 0` for 2 minutes.
- **Meaning**: Prometheus cannot reach `tsdbd`'s `/metrics` endpoint. The `tsdbd` process may have fail-stopped, hit systemd's `StartLimitBurst=3` limit, or lost network reachability.
- **First command**: `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret` from a healthy node, and `systemctl status tsdbd-cluster@NODE` plus `journalctl -u tsdbd-cluster@NODE -n 100` on the target host.
- **Follow**: [Install](#install) (systemd and port checks) and [Dead node](#dead-node).

### Alert: Volume local fault

- **Rules**: `TsdbVolumeLocalFault` (`page`, `tsdb_cluster_volume_health >= 1 and <= 3`; `4` recovering does not page), `TsdbDamageHealBlocked` (`page`, automatic heal blocked by `no_candidate` or `below_min_isr`), and `TsdbDamagedReplicaMinIsrHeld` (`page`, damaged replica kept in ISR at `min_isr`).
- **Meaning**: A replica reported `local-fault`, `domain-fault`, or `damaged` (scrub detected young-part or `.ec` index corruption), or automatic damage healing cannot safely replace the replica right now.
- **First command**: `tsdb cluster status volume V PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Volumes](#volumes) (`<!-- runbook reset-replica -->`), [Two or more down](#two-or-more-down) (`<!-- runbook diverged -->`), or [Dead disk](#dead-disk); restore healthy capacity if healing is blocked by `no_candidate` or `below_min_isr`.

### Alert: Metadata quorum lost

- **Rule**: `TsdbClusterQuorumLost` (`page`) — `tsdb_cluster_raft_quorum == 0` for 1 minute.
- **Meaning**: The server does not hold metadata Raft quorum (a majority of voters are unreachable or down). Membership updates, failovers, and volume state changes are stalled until quorum returns.
- **First command**: `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret` (check `quorum` and `member` lines).
- **Follow**: [Two or more down](#two-or-more-down).

### Alert: Young tier filling

- **Rules**: `TsdbFastDiskFilling` (`ticket`, fast disk >= `75%` `young_warn_pct` for 15 minutes) and `TsdbInsertsRefusedFull` (`page`, `tsdb_volume_full == 1` at `90%` `young_high_pct`).
- **Meaning**: Fast NVMe/SSD storage is filling up (`80%` `young_move_pct` excludes the disk from new placements; `90%` refuses writes with `UNAVAILABLE` `TSDB_WHY_FULL`). Often caused by stalled EC settles, unverified `settled_*` parts, or undersized NVMe.
- **First command**: `tsdb cluster status disks PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster status volumes PEER --secret-file /etc/tsdb/cluster.secret` (inspect `settle` backlogs).
- **Follow**: [Sizing](#sizing), [Dead disk](#dead-disk), [Volumes](#volumes) (`move-replica`), and [Nodes](#nodes) (`add-node`).

### Alert: Snapshot stalled

- **Rule**: `TsdbSnapshotStalled` (`ticket`) — `increase(tsdb_snapshot_total{event=~"failed|refused_space"}[15m]) >= 2` for 5 minutes.
- **Meaning**: Snapshot transfers to a rebuilding replica are failing or refused due to insufficient disk space on the receiver (the receiver needs the full snapshot size plus 10% plus 1 GiB free while keeping the old directory until swap-in).
- **First command**: `tsdb cluster status disks PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster status volumes PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Dead disk](#dead-disk) and [Volumes](#volumes) (inspect receiver `tsdbd` logs, free disk space, or move replicas to a node with free fast-disk space).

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

- **Rules**: `TsdbScrubOverdue` (`ticket`, `tsdb_young_scrub_age_seconds > 28 * 86400` for 1 hour) and `TsdbChunkScrubOverdue` (`ticket`, `tsdb_chunk_scrub_age_seconds > 28 * 86400` for 1 hour).
- **Meaning**: Background checksum scrubbing of young parts/`.ec` indexes or capacity chunk stores has exceeded twice the default 14-day `scrub_days` cycle.
- **First command**: `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster settings show PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: Check whether ongoing rebuilds paused scrubbing or a store is `down`, and raise `scrub_mb_s` with `tsdb cluster settings set` if I/O headroom allows.

### Alert: Disk down

- **Rules**: `TsdbDiskDown` (`ticket`, `tsdb_disk_state != 0` for 1 minute) and `TsdbChunkStoreDown` (`ticket`, `tsdb_chunk_store_state != 0 and != 5` for 1 minute).
- **Meaning**: A local disk or chunk store is `down`, `out`, `destroyed`, `missing`, `damaged`, `ioerr`, or `stalled`.
- **First command**: `tsdb cluster status disks PEER --secret-file /etc/tsdb/cluster.secret` and `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret` (find the 32-hex `store` ID).
- **Follow**: [Dead disk](#dead-disk) (check `dmesg`/SMART errors and use `tsdb cluster disk out` / `tsdb cluster disk replace`).

### Alert: Disk filling

- **Rules**: `TsdbChunkStoresFull7d` (`ticket`, chunk stores projected to reach their fill mark in 7 days, already at it, or one store full: the mark is the one in [Sizing](#sizing), 81% on seven equal servers and lower with racks, not 90%) and `TsdbNoRoomToRebuild` (`page`, `tsdb_disk_drain_no_space == 1`).
- **Meaning**: Capacity chunk stores are nearly full or running out of headroom, or a local disk drain has no sibling chunk store below its fill mark to receive chunks.
- **First command**: `tsdb cluster status disks PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Sizing](#sizing) and [Dead disk](#dead-disk) (add capacity disks or storage nodes before settles stall and fast disks fill).

### Alert: Clock offset

- **Rule**: `TsdbClockOffset` (`ticket`) — `abs(tsdb_cluster_peer_clock_offset_seconds) > 1` for 5 minutes.
- **Meaning**: Server clock offset exceeded half the lease bound (`1 s`, half of default `2000 ms` `lease_ms`). Leader read leases rely on bounded clock slew to prevent stale reads on failover.
- **First command**: `chronyc tracking` on the affected host and `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Install](#install) (verify `/etc/chrony.d/tsdb.conf` has `maxslewrate 500` and NTP sources are reachable).

### Alert: Clock unsynchronized

- **Rule**: `TsdbClockUnsynchronized` (`ticket`) — `tsdb_clock_unsynchronized == 1` for 10 minutes.
- **Meaning**: `chrony`/NTP on the host reports `STA_UNSYNC` or `TIME_ERROR`.
- **First command**: `chronyc tracking` and `systemctl status chronyd` on the host, plus `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Install](#install) (restore `chronyd` synchronization with slewing only; never step clocks backwards while `tsdbd` runs).

### Alert: Versions mixed

- **Rule**: `TsdbVersionsMixed` (`ticket`) — `tsdb_cluster_builds_mixed_seconds > 86400` for 5 minutes.
- **Meaning**: Cluster members have been running different `tsdbd` build versions for over 24 hours. Online `volume redundancy` conversions and `upgrade finish` remain blocked while builds differ.
- **First command**: `tsdb cluster upgrade status PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Rolling upgrades](#rolling-upgrades) to finish upgrading the remaining nodes and run `tsdb cluster upgrade finish`.

### Alert: Backup overdue

- **Rule**: `TsdbBackupOverdue` (`ticket`) — `(time() - tsdb_cluster_backup_last_complete_seconds) > 26 * 3600` (or `> 26h` since start with no backup yet) on the Raft leader for 5 minutes.
- **Meaning**: No complete cluster backup has finished within the expected 26-hour schedule window.
- **First command**: Check backup job logs, `tsdb cluster backup list DIR`, and `tsdb cluster status PEER --secret-file /etc/tsdb/cluster.secret`.
- **Follow**: [Backup and restore](#backup-and-restore).
