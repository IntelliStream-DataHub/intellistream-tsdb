# Cluster Quick-Start

Get a multi-host `tsdb` cluster running in a few minutes — either a **3-node replicated** cluster (`replicas=3`) or a **7-node erasure-coded** cluster (`ec=4+2`), with optional **InfiniBand/RoCE RDMA** for peer replication and client ingest, plus online storage scaling.

- Want a hands-on **erasure-coded (`ec=4+2`) tutorial** you can run on one laptop (including surviving 2 simultaneous node crashes)? See [cluster-ec-tutorial.md](cluster-ec-tutorial.md).
- Want a simpler **3-node replicated tutorial** on one laptop? See [cluster-preview.md](cluster-preview.md).
- Need full production systemd units, failure runbooks, rolling upgrades, backups, and alerts? See [cluster-operations.md](cluster-operations.md) and [sizing.md](sizing.md).

---

## 1. Prerequisites

On every server (Linux x86-64):

1. **Install binaries**: unpack a `make dist` release tarball (or build with `make`) so `tsdbd` and `tsdb` are on `PATH` (e.g. `/usr/local/bin/`).
2. **Clock sync**: run `chronyd` with `maxslewrate 500` (`dist/chrony/tsdb.conf` -> `/etc/chrony.d/tsdb.conf`) so clocks never step backward and stay inside the default `500 ppm` lease bound.
3. **Ports** (bind peer and metrics ports to a trusted cluster network; enable `--tls-cert`/`--tls-key` for client-port TLS 1.2/1.3 + mTLS + SNI in Rust/Python/Java clients, as peer, metrics, and the C client remain plaintext):
   - `7070/tcp`: client API (`--port`)
   - `7071/tcp`: cluster peer/Raft traffic (`--peer-port`)
   - `9170/tcp`: Prometheus `/metrics` (`--metrics-port`, optional)
4. **Disks**:
   - `--state-dir` (e.g. `/var/lib/tsdb/state`): local POSIX filesystem on a boot SSD/NVMe — **never** NFS, never shared with data disks.
   - `--disk PATH[:nvme|ssd|hdd]`: one or more dedicated data disks. Fast disks (`nvme`/`ssd`, mounted POSIX filesystem) hold WAL + young parts; EC chunk stores (`hdd`, `ssd`, or `nvme`) can use either a mounted filesystem directory or a **raw block device** (`/dev/sdX`, `/dev/nvmeXn1`, including **HM-SMR / ZNS zoned drives**) with no filesystem overhead.
5. **RDMA (optional)**: install `libibverbs` (`rdma-core`) and set `LimitMEMLOCK=infinity` (in systemd or `/etc/security/limits.conf`). IPoIB is **not** required.

---

## 2. Create and Distribute the Cluster Secret

Run once on node 1, then copy `/etc/tsdb/cluster.secret` (mode `0600`) securely to every other node:

```sh
sudo mkdir -p /etc/tsdb
sudo tsdb cluster secret /etc/tsdb/cluster.secret
# Copy /etc/tsdb/cluster.secret (mode 0600) to all other cluster nodes.
```

Also create an initial superuser password file on node 1 (mode `0600`):

```sh
umask 077
printf 'choose-a-strong-password\n' > /etc/tsdb/admin.pw
```

---

## 3. Initialize Data Disks on Every Node

Initialize one or more data disks in a single command before first start (omit `:CLASS` on block devices or bare block-backed mounts to auto-detect `nvme`/`ssd`/`hdd`):

```sh
# Option A: mounted filesystems (WAL/young NVMe + filesystem HDDs)
tsdb disk init /srv/tsdb/nvme0:nvme /srv/tsdb/hdd0:hdd /srv/tsdb/hdd1:hdd

# Option B: mounted NVMe (WAL/young) + raw block devices for EC chunk stores
# (supports CMR HDDs, raw NVMe chunk disks, and HM-SMR / ZNS zoned drives directly)
tsdb disk init /srv/tsdb/nvme0:nvme \
  /dev/disk/by-id/ata-ST20000NM007D-...:hdd \
  /dev/disk/by-id/ata-WDC-WSH722020ALE6L4-...:hdd

# Inspect initialized disks (compact zpool-style table, or detailed `tsdb disk show`):
tsdb disk list /srv/tsdb/nvme0 /srv/tsdb/hdd0 /srv/tsdb/hdd1
```

- **Raw block devices (including HM-SMR / ZNS):** `tsdb disk init` automatically formats block devices as raw append-only EC chunk stores (direct I/O, BLAKE3 integrity, zone-aware sequential writes and `BLKRESETZONE` GC on host-managed SMR/ZNS drives). It refuses to overwrite a device with an existing filesystem or chunkstore signature unless `--force` is passed. Inspect any disk with `tsdb disk show PATH` (shows `mode: raw`, capacity, block size, and `zoned: host-managed|host-aware|none`). A raw disk that comes back blank or with both superblock copies damaged is reported DOWN for that one store (the server still starts and serves, and the disk is rebuilt or replaced with `tsdb cluster disk replace`); `tsdb disk init --force` never formats a raw image that a process has open. A raw disk whose log is full refuses new chunks (a FULL answer) and stays UP: it still takes fences and deletes, so deleting data frees space, but no repair of a damaged chunk until there is room; it is not failed or rebuilt.
- **Permissions:** grant the `tsdbd` service user read/write access to each raw `/dev/...` device (e.g. via a udev rule setting group `tsdb` and mode `0660`). Always reference raw drives by persistent `/dev/disk/by-id/...` paths so kernel device letters cannot shift across reboots. Under systemd, the shipped `dist/tsdbd-cluster@.service` already lets `tsdbd` open SATA/SAS (`sd`), NVMe (`blkext`), LVM (`device-mapper`) and virtio disks; for another kind of device add `DeviceAllow=/dev/disk/by-id/... rw` (or `DeviceAllow=block-NAME rw`) in a drop-in next to `ReadWritePaths=`. Without it `tsdbd` stops at start with `Operation not permitted` (or `Permission denied` when the file mode refuses it) naming the device.
- **WAL / young tier:** `--dir` (NVMe/SSD WAL and young `.part` files) and `--state-dir` (Raft log) always use a mounted POSIX filesystem.
- On a single-disk test server where multiple paths share one filesystem, pass `--allow-shared-device` to `tsdbd` (omit in production).

---

## 4. Start `tsdbd` on Each Node

Using RFC 5737 example addresses `192.0.2.11`..`192.0.2.13` (replace with your servers' cluster IPs, racks, and disk paths):

```sh
# Run on each node (adjust NODE_IP, RACK, and --disk entries per host):
tsdbd \
  --cluster \
  --role compute,storage,coordinator \
  --cluster-secret-file /etc/tsdb/cluster.secret \
  --state-dir /var/lib/tsdb/state \
  --disk /srv/tsdb/nvme0:nvme \
  --disk /srv/tsdb/hdd0:hdd \
  --disk /srv/tsdb/hdd1:hdd \
  --listen 192.0.2.11 --port 7070 \
  --peer-listen 192.0.2.11 --peer-port 7071 \
  --metrics-bind 192.0.2.11 --metrics-port 9170 \
  --rack rack1
```

### Optional: Enable InfiniBand / RoCE RDMA

Add these flags to `tsdbd` to accelerate peer replication (`--peer-rdma`) and/or client ingest (`--client-rdma`) without IPoIB:

```sh
  --peer-rdma auto --peer-rdma-pool-mb 1024 --peer-rdma-poll-us 25 \
  --client-rdma auto --client-rdma-pool-mb 1024
```

- Use `--peer-rdma-device DEV[:PORT]` / `--client-rdma-device DEV[:PORT]` to pin a specific HCA (required for RoCE/iWARP; InfiniBand ports are auto-detected).
- A client with `TSDBC_RDMA_AUTO` whose RDMA connection does not come up (the port is up but on another fabric) connects over TCP instead, and leaves RDMA alone for 5 minutes (for every node it connects to: the pause is one timer of the process, not one per node); `TSDBC_RDMA_ON` fails.
- On hosts where `io_uring` is disabled by policy, add `--io epoll`.
- For production deployments, manage `tsdbd` via `dist/cluster.properties` and `dist/tsdbd-cluster@.service` ([cluster-operations.md](cluster-operations.md#install)).

---

## 5. Build the Cluster (`zpool`-Style One-Shot or Step-by-Step)

Once `tsdbd` is running on each node, you can build the cluster and create initial volumes in a single `zpool`-style command from node 1 (`192.0.2.11:7071`):

```sh
# Preview the plan without making changes (-n / --dry-run):
tsdb cluster create -n \
  --secret-file /etc/tsdb/cluster.secret \
  --superuser admin --password-file /etc/tsdb/admin.pw \
  -o rebuild_mb_s=300 \
  --volume sensors \
  replicas3 192.0.2.11:7071 192.0.2.12:7071 192.0.2.13:7071

# Execute (initializes node 1, joins all peers, waits for quorum, creates volume, prints tree):
tsdb cluster create \
  --secret-file /etc/tsdb/cluster.secret \
  --superuser admin --password-file /etc/tsdb/admin.pw \
  -o rebuild_mb_s=300 \
  --volume sensors \
  replicas3 192.0.2.11:7071 192.0.2.12:7071 192.0.2.13:7071

# Or a 6/7-node erasure-coded cluster (aliases: mirror, replicas3, raidz2/ec4+2, ec8+2, ec8+4, ec16+4):
tsdb cluster create \
  --secret-file /etc/tsdb/cluster.secret \
  --superuser admin --password-file /etc/tsdb/admin.pw \
  --volume archive \
  raidz2 192.0.2.11:7071 192.0.2.12:7071 192.0.2.13:7071 \
         192.0.2.14:7071 192.0.2.15:7071 192.0.2.16:7071 192.0.2.17:7071
```

Inspect and operate the cluster with `zpool`-style verbs:

```sh
tsdb cluster list   192.0.2.11:7071 --secret-file /etc/tsdb/cluster.secret          # one-line summary (-H, --json)
tsdb cluster status 192.0.2.11:7071 --tree --secret-file /etc/tsdb/cluster.secret   # zpool status tree (-t)
tsdb cluster add    192.0.2.11:7071 192.0.2.14:7071 192.0.2.15:7071 --secret-file /etc/tsdb/cluster.secret
tsdb cluster get    192.0.2.11:7071 rebuild_mb_s,balance --secret-file /etc/tsdb/cluster.secret
tsdb cluster set    192.0.2.11:7071 rebuild_mb_s=400 --secret-file /etc/tsdb/cluster.secret
tsdb cluster offline 192.0.2.11:7071 2 --for 30m --secret-file /etc/tsdb/cluster.secret
tsdb cluster online  192.0.2.11:7071 2 --secret-file /etc/tsdb/cluster.secret
tsdb cluster replace 192.0.2.11:7071 2 4 --secret-file /etc/tsdb/cluster.secret     # node ID or 32-hex disk STORE
```

### Step-by-Step Alternative (`init` / `node add`)

All lower-level step-by-step commands remain available:

```sh
# 1. Initialize node 1 as the first Raft voter and create the initial superuser:
tsdb cluster init 192.0.2.11:7071 \
  --secret-file /etc/tsdb/cluster.secret \
  --superuser admin --password-file /etc/tsdb/admin.pw

# 2. Add the remaining nodes (repeat for every node):
tsdb cluster node add 192.0.2.11:7071 192.0.2.12:7071 --secret-file /etc/tsdb/cluster.secret
tsdb cluster node add 192.0.2.11:7071 192.0.2.13:7071 --secret-file /etc/tsdb/cluster.secret

# 3. Verify all members are up and voting:
tsdb cluster status 192.0.2.11:7071 --secret-file /etc/tsdb/cluster.secret
```

The Raft group automatically grows to an odd number of voters (up to `--voters`, default `5`); additional nodes join as non-voting watchers and automatically replace a lost voter.

---

## 6. Create Volumes

All data in a cluster lives in named volumes.

### 3-Node Replicated Volume (`replicas=3`)

```sh
tsdb cluster volume add 192.0.2.11:7071 sensors \
  --redundancy replicas=3 \
  --secret-file /etc/tsdb/cluster.secret
```

### Erasure-Coded Volume (`ec=4+2`, `ec=8+2`, `ec=8+4`, `ec=16+4`)

Once you have enough storage-capable nodes, create erasure-coded volumes to cut settled storage footprint by 2–2.4x:

| Redundancy | Min nodes | Recommended nodes | Tolerated losses | Settled footprint vs `replicas=3` |
|---|---|---|---|---|
| `replicas=3` | 3 | 4 | 2 | 1.00x |
| `ec=4+2` | 6 | 7 | 2 | ~0.51x |
| `ec=8+2` | 10 | 11 | 2 | ~0.42x |
| `ec=8+4` | 12 | 13–14 | 4 | ~0.51x |
| `ec=16+4` | 20 | 21–22 | 4 | ~0.43x |

```sh
tsdb cluster volume add 192.0.2.11:7071 archive \
  --redundancy ec=4+2 \
  --secret-file /etc/tsdb/cluster.secret
```

Check volumes and disks:

```sh
tsdb cluster status volumes 192.0.2.11:7071 --secret-file /etc/tsdb/cluster.secret
tsdb cluster status disks   192.0.2.11:7071 --secret-file /etc/tsdb/cluster.secret
```

---

## 7. Connect, Ingest, and Query

Clients connect to **any** cluster node on port `7070` (requests for volumes led elsewhere are forwarded automatically by default) and create series inside a volume (`tsdbc_series_at` in C, or `--volume` in `tsdbc-bench`):

```sh
# Quick smoke benchmark (use --rdma auto or --rdma on if --client-rdma is enabled on tsdbd):
tsdbc-bench insert \
  --host 192.0.2.11 --port 7070 \
  --user admin --password-file /etc/tsdb/admin.pw \
  --volume sensors --series 200 --batch 10000 --conns 8 --seconds 5 \
  --rdma auto
```

Create least-privilege application users cluster-wide:

```sh
tsdb cluster user add 192.0.2.11:7071 ingestor --password-file /etc/tsdb/ingestor.pw \
  --secret-file /etc/tsdb/cluster.secret
tsdb cluster user grant 192.0.2.11:7071 ingestor insert all \
  --secret-file /etc/tsdb/cluster.secret
```

---

## 8. Scaling Storage Online (Adding EC Nodes)

You can expand storage capacity online at any time without downtime.

### Adding Full or Storage-Only EC Nodes

For pure cold/EC capacity expansion, you can add dedicated **storage-only** nodes (`--role storage`, which hold EC chunk stores and serve internal cluster traffic only — no client port, no write leaders, no WAL replicas, no Raft voting), dedicated **coordinator** nodes (`--role coordinator`, Raft voters with no data disks or client port), or converged `--role compute,storage,coordinator` (alias `--role both`) nodes:

```sh
# 1. On the new node (e.g. 192.0.2.18), copy /etc/tsdb/cluster.secret (0600) and initialize its disks
#    (filesystem directories OR raw block devices / HM-SMR drives via /dev/disk/by-id/...):
tsdb disk init /dev/disk/by-id/ata-...-disk0:hdd
tsdb disk init /dev/disk/by-id/ata-...-disk1:hdd

# 2. Start tsdbd with an empty --state-dir (--role storage for non-voting EC-only capacity,
#    --role storage,coordinator if it should also vote in Raft, or --role compute,storage,coordinator).
#    Note: --role storage serves internal peer traffic only (no client gateway; --port is ignored):
tsdbd \
  --cluster \
  --role storage \
  --cluster-secret-file /etc/tsdb/cluster.secret \
  --state-dir /var/lib/tsdb/state \
  --disk /dev/disk/by-id/ata-...-disk0:hdd \
  --disk /dev/disk/by-id/ata-...-disk1:hdd \
  --advertise 192.0.2.18 \
  --peer-listen 192.0.2.18 --peer-port 7071 \
  --rack rack4

# 3. Register the new node from any existing member:
tsdb cluster node add 192.0.2.11:7071 192.0.2.18:7071 --secret-file /etc/tsdb/cluster.secret
```

### How Existing EC Volumes Use the New Nodes

- **Automatic rebalancing (`balance=on`, default)**: once the new node is `up` and healthy, the cluster balancer detects chunk-byte utilization imbalance (`>= 5%`) and capacity-weighted stripe-position imbalance across storage-capable nodes of the same disk class, then migrates EC stripe positions onto the new node using copy-before-drop (`FILLING` -> `WHOLE` -> release old copy), preserving fault margins and rack survivability at all times.
- **Large expansions (`--apply`)**: automatic balancing caps each plan at 25% of cluster positions (with at most 5% in flight concurrently, paced at `balance_mb_s`). After adding several nodes at once, inspect and trigger a full rebalance manually:

```sh
# Dry-run: print planned replica and EC stripe moves
tsdb cluster balance 192.0.2.11:7071 --secret-file /etc/tsdb/cluster.secret

# Apply the full plan (still respects the 5% concurrency bound and balance_mb_s pacing)
tsdb cluster balance 192.0.2.11:7071 --apply --secret-file /etc/tsdb/cluster.secret
```

- **Targeted stripe move**: move a specific EC stripe position `P` of volume `V` to node `N`:

```sh
tsdb cluster volume move 192.0.2.11:7071 archive --pos 2 --to 8 --secret-file /etc/tsdb/cluster.secret
```

- **Widening EC geometry live**: once you have added enough storage nodes (e.g. growing from 7 nodes to 11+ or 13+ nodes), you can convert existing volumes online to wider EC geometries (or from `replicas=3` to `ec=4+2`) with zero downtime:

```sh
tsdb cluster volume redundancy 192.0.2.11:7071 archive ec=8+2 --secret-file /etc/tsdb/cluster.secret
```

- **Adding disks to an existing node**: initialize the new disk with `tsdb disk init`, add its `--disk` entry (or `storage.disks` in the node's `.properties` file), and restart `tsdbd` on that node.

---

## Next Steps

- **Hands-on EC (`ec=4+2`) cluster tutorial**: [cluster-ec-tutorial.md](cluster-ec-tutorial.md)
- **Single-machine replicated tutorial**: [cluster-preview.md](cluster-preview.md)
- **Production operations, failover, backups & upgrades**: [cluster-operations.md](cluster-operations.md)
- **Capacity planning & hardware sizing**: [sizing.md](sizing.md)
- **Configuration reference**: [config.md](config.md)
- **RDMA architecture & tuning**: [design-rdma.md](design-rdma.md)
