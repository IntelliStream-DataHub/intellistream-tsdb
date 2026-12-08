# Erasure-Coded Cluster Tutorial (`ec=4+2` and Beyond)

This tutorial walks through building, operating, breaking, and scaling an **erasure-coded (EC)** `tsdb` cluster using the `zpool`-style CLI (`tsdb disk init|list` and `tsdb cluster create|add|list|status --tree|offline|online|replace|get|set`).

- **Part 1** runs a complete **6-to-7-node `ec=4+2` (`raidz2`) cluster on one Linux machine** in about two minutes: multi-disk initialization, one-shot cluster creation, settling time series into Reed-Solomon stripes, **killing two stripe nodes at once** and reading 100% of the data back from parity, bringing them back, and expanding to a 7th spare node. Our test suite executes this block word for word ([tests/test_ec_tutorial.sh](../tests/test_ec_tutorial.sh)).
- **Part 2** covers **multi-host production EC deployments** (`ec=4+2`, `ec=8+2`, `ec=8+4`, `ec=16+4`), raw block devices / HM-SMR zoned HDDs, storage-only expansion nodes, online redundancy conversion, and day-2 disk/node replacement.

> **Prerequisite:** Erasure coding is compiled on Linux x86-64 by default (unless built with `NO_EC=1`). For a simpler 3-node replicated tutorial without EC, see [cluster-preview.md](cluster-preview.md).

---

## How Erasure Coding Works in `tsdb`

Every EC volume (`ec=K+M`) splits its lifecycle into two tiers:

1. **Young tier (fast NVMe/SSD, replicated):** Active writes go to a small replicated log group of `M + 1` members (for `ec=4+2`, 3 log replicas with `min_isr = 2`). Writes stay fast and durable on NVMe/SSD with sub-millisecond commits.
2. **Settled tier (capacity HDD/SSD/raw drives, erasure-coded):** Once a partition settles, the volume leader Reed-Solomon encodes each settled object into `K` data chunks + `M` parity chunks and distributes them across a stripe group of `K + M` distinct nodes. Any **`M` simultaneous node or disk failures** are tolerated without data loss — reads decode missing chunks on the fly from parity.

| Geometry | `create` alias | Min nodes | Recommended nodes | Tolerated losses (`M`) | Settled size vs `replicas=3` |
|---|---|---|---|---|---|
| `ec=4+2` | `raidz2` / `ec4+2` | 6 | 7 | 2 | ~0.51x |
| `ec=8+2` | `ec8+2` | 10 | 11 | 2 | ~0.42x |
| `ec=8+4` | `ec8+4` | 12 | 13–14 | 4 | ~0.51x |
| `ec=16+4` | `ec16+4` | 20 | 21–22 | 4 | ~0.43x |

---

## Part 1: Hands-On `ec=4+2` Tutorial on One Machine

### What You Need

- A checkout of `tsdb` on Linux x86-64 (built with `make` in step 1). No root required.
- Seven free client ports (`17181`..`17187`) and seven free peer ports (`17191`..`17197`) on `127.0.0.1` (only written in the two `# ports` helper lines in step 3).
- Everything writes only under `/tmp/tsdb-ec-tutorial`.

### Run the Tutorial

Paste the whole block into a terminal at the top of the checkout. Every command is checked by `tests/test_ec_tutorial.sh`.

<!-- ec-tutorial: tests/test_ec_tutorial.sh runs this block word for word -->
```sh
# 1. Build tsdbd, tsdb, and tsdbc-bench into build/.
make

# 2. Create a scratch directory and a shared cluster secret (mode 0600).
D=/tmp/tsdb-ec-tutorial
rm -rf $D && mkdir -p $D
build/tsdb cluster secret $D/secret

# 3. Helpers for starting nodes on 127.0.0.1.
#    Each node gets one fast disk (nvme: WAL + young parts) and two capacity disks (hdd: EC chunks).
#    When running 6-7 servers on one laptop, nodes 3+ use --io epoll so io_uring rings stay under
#    Linux's default 8 MB RLIMIT_MEMLOCK. Short settle timings (--ec-settle-grace-s 0 --ec-settle-force-s 1)
#    let you watch parts settle into .ec stripes in seconds instead of waiting for a full day boundary.
port() { echo 1718$1; }                    # ports: client port of node N
pport() { echo 1719$1; }                   # ports: peer port of node N
peer() { echo 127.0.0.1:$(pport $1); }     # peer address of node N
start_node() {
    mkdir -p $D/n$1/state
    if [ ! -f $D/n$1/nvme/DISK ]; then
        build/tsdb disk init $D/n$1/nvme:nvme $D/n$1/hdd0:hdd $D/n$1/hdd1:hdd
    fi
    io=""; [ "$1" -gt 2 ] && io="--io epoll"
    build/tsdbd --cluster --role compute,storage,coordinator --no-auth --allow-shared-device $io \
        --state-dir $D/n$1/state \
        --disk $D/n$1/nvme:nvme \
        --disk $D/n$1/hdd0:hdd \
        --disk $D/n$1/hdd1:hdd \
        --port $(port $1) --peer-port $(pport $1) \
        --cluster-secret-file $D/secret --rack rack$1 \
        --ec-settle-grace-s 0 --ec-settle-force-s 1 \
        --merge-idle-s 1 --flush-interval-ms 200 >> $D/n$1/log 2>&1 &
    echo $! > $D/n$1/pid
}
status() { build/tsdb cluster status $(peer $1) --secret-file $D/secret; }
wait_for() {
    for _ in $(seq 150); do status $1 2>/dev/null | grep -q "$2" && return 0; sleep 0.2; done
    echo "gave up waiting for: $2"; return 1
}

# 4. Initialize disks and start 6 nodes, then inspect node 1's disks with `tsdb disk list`.
for n in 1 2 3 4 5 6; do start_node $n; done
for n in 1 2 3 4 5 6; do wait_for $n '^node'; done
build/tsdb disk list $D/n1/nvme $D/n1/hdd0 $D/n1/hdd1

# 5. Preview the cluster creation plan (-n / --dry-run), then build the 6-node ec=4+2 (raidz2)
#    cluster and its `archive` volume in one command.
build/tsdb cluster create -n -o rebuild_mb_s=300 --volume archive \
    raidz2 $(peer 1) $(peer 2) $(peer 3) $(peer 4) $(peer 5) $(peer 6)

build/tsdb cluster create --secret-file $D/secret -o rebuild_mb_s=300 --volume archive \
    raidz2 $(peer 1) $(peer 2) $(peer 3) $(peer 4) $(peer 5) $(peer 6)

# 6. Inspect the new cluster with zpool-style views.
build/tsdb cluster list $(peer 1) --secret-file $D/secret
build/tsdb cluster status --tree $(peer 1) --secret-file $D/secret
build/tsdb cluster status volumes $(peer 1) --secret-file $D/secret
build/tsdb cluster status disks $(peer 1) --secret-file $D/secret

# 7. Write 4 series x 1,440 points (2024-06-01, one day of readings) into `archive` and wait for
#    the volume leader to settle them into erasure-coded .ec parts across all 6 nodes.
python3 -c '
import math, struct, sys
t0 = 1717200000000
with open(sys.argv[1], "wb") as f:
    for s in range(4):
        for i in range(1440):
            f.write(struct.pack("<Iqf", s, t0 + i * 60000, 50.0 + 10.0 * math.sin(i / 229.0 + s)))
' $D/sample.rowbinary

leads=$(status 1 | awk '$1 == "volume" && $4 == "archive" { print $8 }')
echo "node $leads leads volume archive"
build/tsdbc-bench load $D/sample.rowbinary --host 127.0.0.1 --port $(port $leads) --volume archive --conns 2

# Wait until settled .ec parts appear on the leader and chunk files land on the HDD stores
# (p*.ec: a settle first writes a temporary file, tmp_*.ec, and renames it once the part is committed).
for _ in $(seq 150); do
    [ -n "$(find $D/n$leads/nvme/v1 -name 'p*.ec' 2>/dev/null)" ] && break
    sleep 0.2
done
echo "settled .ec parts on leader (node $leads):"
find $D/n$leads/nvme/v1 -name 'p*.ec' | sort
echo "erasure-coded chunk files across the 6 nodes:"
find $D/n[1-6]/hdd*/chunks -name '*.chunk' | wc -l

# 8. Kill TWO stripe-only nodes at once (ec=4+2 tolerates M=2 simultaneous failures!).
#    Pick two nodes from the 6-node stripe that are not in the 3-node log replica set.
kill_nodes=$(build/tsdb cluster status volume archive --json $(peer 1) --secret-file $D/secret | python3 -c '
import json, sys
v = json.load(sys.stdin)["volume"]
reps = {r["node"] for r in v["replicas"]}
victims = [s["node"] for s in v["stripe"] if s["node"] not in reps][:2]
print(" ".join(str(n) for n in victims))
')
echo "killing two EC stripe nodes: $kill_nodes"
for v in $kill_nodes; do kill -9 $(cat $D/n$v/pid); done
for v in $kill_nodes; do wait_for $leads "^member $v down"; done

#    Check status --tree: cluster is DEGRADED, settled_margin drops to 0 (4 of 6 shards up),
#    yet EVERY single row reads back bit-for-bit exact via live Reed-Solomon parity decoding!
build/tsdb cluster status --tree $(peer $leads) --secret-file $D/secret
build/tsdbc-bench verify $D/sample.rowbinary --host 127.0.0.1 --port $(port $leads)

# 9. Restart the two failed nodes and watch the cluster return to ONLINE (margin 2/2).
for v in $kill_nodes; do start_node $v; done
for v in $kill_nodes; do wait_for $leads "^member $v up"; done
build/tsdb cluster status --tree $(peer $leads) --secret-file $D/secret

# 10. Expand to a 7th spare node online (`tsdb cluster add`), tune a live property (`get`/`set`),
#     and practice maintenance `offline` / `online`.
start_node 7
wait_for 7 '^node'
build/tsdb cluster add $(peer $leads) $(peer 7) --secret-file $D/secret
wait_for $leads '^member 7 up.*disks 3'

build/tsdb cluster list $(peer $leads) --secret-file $D/secret
build/tsdb cluster get $(peer $leads) rebuild_mb_s,balance --secret-file $D/secret
build/tsdb cluster set $(peer $leads) rebuild_mb_s=400 --secret-file $D/secret
build/tsdb cluster offline $(peer $leads) 7 --for 10m --secret-file $D/secret
build/tsdb cluster online $(peer $leads) 7 --secret-file $D/secret

# 11. Clean shutdown.
for n in 1 2 3 4 5 6 7; do [ -s $D/n$n/pid ] && kill $(cat $D/n$n/pid) 2>/dev/null || true; done
wait 2>/dev/null || true
```

### What You Should See

- **Step 4 (`tsdb disk list`):** Lists each initialized disk's path, mode (`dir`), class (`nvme`/`hdd`), bound status, and 32-hex `store_id`.
- **Step 5 (`tsdb cluster create`):** Initializes node 1, joins nodes 2–6, grows the Raft voting group to 5 voters + 1 watcher, creates volume `archive` with `ec=4+2` (3 log replicas + 6 stripe positions), and prints the full `status --tree` view (`state: ONLINE`).
- **Step 7 (settling):** Within a few seconds, `.ec` settled metadata parts appear under `n<leader>/nvme/v1/` and 6 chunk files (4 data + 2 parity per settled object) land across `n1..n6/hdd*/chunks/`.
- **Step 8 (2-node crash):** `tsdb cluster status --tree` reports `state: DEGRADED`, `2 node(s) down`, and `archive` margins `2/0` (`young_margin = 2`, `settled_margin = 0`). `tsdbc-bench verify` still verifies every single row of all 4 series by decoding the 2 missing shards on the fly from parity.
- **Step 9–10 (recovery & scaling):** Restarting the 2 nodes restores `state: ONLINE` (`margins 2/2`). Adding node 7 gives the cluster a warm spare (`7/7` nodes, `21/21` disks) that can immediately take over if any node goes OUT permanently.

---

## Part 2: Production Multi-Host EC Cluster Guide

This section shows how to deploy an EC cluster across real servers (using RFC 5737 example addresses `192.0.2.11`..`192.0.2.17`).

### 1. Prepare Disks (Filesystem or Raw Block Devices / HM-SMR / ZNS)

On **every server**, keep `--state-dir` on a local boot SSD/NVMe (never NFS) and initialize your data disks in one command:

```sh
# Option A: mounted NVMe (WAL + young parts) + mounted HDDs (EC chunk stores)
tsdb disk init /srv/tsdb/nvme0:nvme /srv/tsdb/hdd0:hdd /srv/tsdb/hdd1:hdd

# Option B: mounted NVMe (WAL + young parts) + raw block devices for EC chunk stores
# (supports CMR HDDs, raw NVMe, and HM-SMR / ZNS host-managed zoned drives directly with zero FS overhead)
tsdb disk init /srv/tsdb/nvme0:nvme \
  /dev/disk/by-id/ata-ST20000NM007D-001:hdd \
  /dev/disk/by-id/ata-ST20000NM007D-002:hdd

# Verify disk classes, modes (dir vs raw), block sizes, and zoned status:
tsdb disk list /srv/tsdb/nvme0 \
  /dev/disk/by-id/ata-ST20000NM007D-001 \
  /dev/disk/by-id/ata-ST20000NM007D-002
```

- Raw block devices are auto-detected (no `--raw` flag needed for `/dev/...` block devices) and refuse to overwrite an existing filesystem or chunkstore signature unless `--force` is passed.
- Always reference raw drives via persistent `/dev/disk/by-id/...` paths and grant the `tsdb` service user read/write permission (mode `0660` via udev). The shipped systemd unit lets `tsdbd` open SATA/SAS, NVMe, LVM and virtio disks (`DeviceAllow=block-sd`, `block-blkext`, `block-device-mapper`, `block-virtblk`); for another kind of device add `DeviceAllow=/dev/disk/by-id/... rw` in a drop-in. A refused open shows up as `Operation not permitted` (or `Permission denied` when the file mode refuses it) in the `tsdbd` log.

### 2. Distribute the Cluster Secret & Start `tsdbd`

Generate the shared cluster secret once on node 1 and copy `/etc/tsdb/cluster.secret` (mode `0600`) to all nodes:

```sh
sudo mkdir -p /etc/tsdb
sudo tsdb cluster secret /etc/tsdb/cluster.secret
umask 077 && printf 'choose-a-strong-password\n' > /etc/tsdb/admin.pw
```

Start `tsdbd` on each node (adjust `--listen`, `--peer-listen`, `--metrics-bind`, `--rack`, and `--disk` per host; omit `--allow-shared-device` in production):

```sh
tsdbd \
  --cluster \
  --role compute,storage,coordinator \
  --cluster-secret-file /etc/tsdb/cluster.secret \
  --state-dir /var/lib/tsdb/state \
  --disk /srv/tsdb/nvme0:nvme \
  --disk /dev/disk/by-id/ata-ST20000NM007D-001:hdd \
  --disk /dev/disk/by-id/ata-ST20000NM007D-002:hdd \
  --listen 192.0.2.11 --port 7070 \
  --peer-listen 192.0.2.11 --peer-port 7071 \
  --metrics-bind 192.0.2.11 --metrics-port 9170 \
  --rack rack1
```

- **Optional RDMA (InfiniBand / RoCE):** append `--peer-rdma auto --peer-rdma-pool-mb 1024 --peer-rdma-poll-us 25 --client-rdma auto --client-rdma-pool-mb 1024` (with `LimitMEMLOCK=infinity` in systemd).
- **Storage-only and coordinator nodes:** for cheap cold EC capacity expansion without client traffic, WAL replicas, write leaders, or Raft voting, start extra HDD-heavy servers with `--role storage` and only HDD `--disk` entries; for dedicated metadata Raft voters (and optional `--metrics-ui`), start lightweight hosts with `--role coordinator` and no data disks (only nodes with `compute` in `--role` open a client gateway port).

### 3. Build the EC Cluster in One Command

Preview the topology first with `-n`, then create the 7-node `ec=4+2` cluster:

```sh
# Dry run: validates node count (>= K+M), properties, and superuser password file
tsdb cluster create -n \
  --secret-file /etc/tsdb/cluster.secret \
  --superuser admin --password-file /etc/tsdb/admin.pw \
  -o rebuild_mb_s=300 -o scrub_days=14 \
  --volume sensors --volume archive \
  ec4+2 \
  192.0.2.11:7071 192.0.2.12:7071 192.0.2.13:7071 192.0.2.14:7071 \
  192.0.2.15:7071 192.0.2.16:7071 192.0.2.17:7071

# Execute (creates cluster, joins all 7 nodes, waits for quorum + chunk stores UP, creates volumes)
tsdb cluster create \
  --secret-file /etc/tsdb/cluster.secret \
  --superuser admin --password-file /etc/tsdb/admin.pw \
  -o rebuild_mb_s=300 -o scrub_days=14 \
  --volume sensors --volume archive \
  ec4+2 \
  192.0.2.11:7071 192.0.2.12:7071 192.0.2.13:7071 192.0.2.14:7071 \
  192.0.2.15:7071 192.0.2.16:7071 192.0.2.17:7071
```

For larger clusters, swap `ec4+2` for `ec8+2` (11+ nodes), `ec8+4` (13+ nodes), or `ec16+4` (21+ nodes).

### 4. Common Day-2 EC Operations

```sh
# One-line capacity & health summary (use -H for scripts, --json for automation):
tsdb cluster list 192.0.2.11:7071 --secret-file /etc/tsdb/cluster.secret

# zpool-style tree of nodes, disks, volumes, margins, and errors:
tsdb cluster status --tree 192.0.2.11:7071 --secret-file /etc/tsdb/cluster.secret

# Add new storage nodes online (batch join) and rebalance stripe positions:
tsdb cluster add 192.0.2.11:7071 192.0.2.18:7071 192.0.2.19:7071 --secret-file /etc/tsdb/cluster.secret
tsdb cluster balance 192.0.2.11:7071 --secret-file /etc/tsdb/cluster.secret          # dry-run plan
tsdb cluster balance 192.0.2.11:7071 --apply --secret-file /etc/tsdb/cluster.secret  # execute

# Online redundancy conversion (e.g. replicated -> ec=4+2, or widen ec=4+2 -> ec=8+2 once you have 10+ nodes):
tsdb cluster volume redundancy 192.0.2.11:7071 sensors ec=8+2 --secret-file /etc/tsdb/cluster.secret
tsdb cluster status volume sensors 192.0.2.11:7071 --secret-file /etc/tsdb/cluster.secret

# Maintenance window on a node (hold prevents automatic OUT while you reboot/patch):
tsdb cluster offline 192.0.2.11:7071 4 --for 1h --secret-file /etc/tsdb/cluster.secret
# ... perform maintenance on node 4 ...
tsdb cluster online  192.0.2.11:7071 4 --secret-file /etc/tsdb/cluster.secret

# Replace a dead HDD on node 4 (find its 32-hex STORE id from `status disks --json` or `disk show`):
tsdb cluster disk out 192.0.2.11:7071 4 <32-hex-STORE> --secret-file /etc/tsdb/cluster.secret
# If the old drive still reads, it is now being copied to the node's other disks. Wait for the node's log line
# "local drain of OUT store ... complete; store retired" before the next steps ("replace" refuses until then).
# Swap the physical drive, initialize it on node 4:
#   tsdb disk init /dev/disk/by-id/ata-NEW-DRIVE:hdd
tsdb cluster replace 192.0.2.11:7071 4 <32-hex-STORE> --secret-file /etc/tsdb/cluster.secret
# The new drive has a new /dev/disk/by-id name (it holds the serial number). On node 4, replace the old entry in
# --disk / storage.disks with /dev/disk/by-id/ata-NEW-DRIVE:hdd and restart tsdbd. tsdbd picks up a new disk
# without a restart only when it appears at the path that is already configured (for example a mount point such
# as /srv/tsdb/hdd0). Check that the new store is up:
tsdb cluster status disks 192.0.2.11:7071 --secret-file /etc/tsdb/cluster.secret

# Replace an entire node (direct replica + stripe handoff from OLD node 4 to NEW node 8):
tsdb cluster replace 192.0.2.11:7071 4 8 --secret-file /etc/tsdb/cluster.secret

# Inspect and update live operational properties (rebuild speed, scrub cadence, balancer):
tsdb cluster get 192.0.2.11:7071 rebuild_mb_s,balance_mb_s,scrub_days --secret-file /etc/tsdb/cluster.secret
tsdb cluster set 192.0.2.11:7071 rebuild_mb_s=400 scrub_mb_s=80 --secret-file /etc/tsdb/cluster.secret
```

---

## Next Steps

- [Cluster Quick-Start](cluster-quickstart.md) — condensed cheat-sheet for both replicated and EC clusters.
- [Cluster Operations](cluster-operations.md) — systemd deployment, failure runbooks, rolling upgrades, backups, and Prometheus alerts.
- [Cluster Sizing](sizing.md) — node/disk sizing, memory budgets, and network bandwidth math for `ec=4+2` through `ec=16+4`.
- [Erasure Coding & Cluster Data Design](design-cluster-data.md) — full storage, settling, repair, scrub, and GC specification.
