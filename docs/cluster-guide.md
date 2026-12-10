# Cluster Step-by-Step Guide

Simple, one-step-at-a-time commands mirrored into `site/docs/cluster.html` by `python3 tests/check_site.py`.

## Step 1: Create the shared secret and admin password

```sh
# Run once (in a scratch dir on one laptop, or in /etc/tsdb on node 1)
mkdir -p /tmp/tsdb-cluster
tsdb cluster secret /tmp/tsdb-cluster/secret

# Create an initial superuser password file (mode 0600)
umask 077
printf 'choose-a-strong-password\n' > /tmp/tsdb-cluster/admin.pw
```

## Step 2: Initialize data disks

```sh
# One-laptop try-out: three local directories (one per node)
tsdb disk init /tmp/tsdb-cluster/n1/data:nvme
tsdb disk init /tmp/tsdb-cluster/n2/data:nvme
tsdb disk init /tmp/tsdb-cluster/n3/data:nvme

# Check the initialized disk metadata
tsdb disk list /tmp/tsdb-cluster/n1/data
```

```sh
# Production multi-disk host: NVMe for WAL/young parts + raw or mounted HDDs for EC chunks
tsdb disk init /srv/tsdb/nvme0:nvme \
  /dev/disk/by-id/ata-HDD-SLOT0:hdd \
  /dev/disk/by-id/ata-HDD-SLOT1:hdd
tsdb disk list /srv/tsdb/nvme0 /dev/disk/by-id/ata-HDD-SLOT0 /dev/disk/by-id/ata-HDD-SLOT1
```

## Step 3: Start three nodes

```sh
# Start node 1 (add --metrics-port 9090 --metrics-ui to enable the web dashboard on http://127.0.0.1:9090)
mkdir -p /tmp/tsdb-cluster/n1/state
tsdbd --cluster --role compute,storage,coordinator \
  --cluster-secret-file /tmp/tsdb-cluster/secret \
  --state-dir /tmp/tsdb-cluster/n1/state \
  --disk /tmp/tsdb-cluster/n1/data:nvme --allow-shared-device \
  --port 17081 --peer-port 17091 --rack rack1 \
  --metrics-port 9090 --metrics-ui \
  > /tmp/tsdb-cluster/n1/log 2>&1 &
echo $! > /tmp/tsdb-cluster/n1/pid
```

```sh
# Start node 2 and node 3 (on separate hosts, replace 127.0.0.1 with each server's IP and omit --allow-shared-device)
mkdir -p /tmp/tsdb-cluster/n2/state /tmp/tsdb-cluster/n3/state

tsdbd --cluster --role compute,storage,coordinator \
  --cluster-secret-file /tmp/tsdb-cluster/secret \
  --state-dir /tmp/tsdb-cluster/n2/state \
  --disk /tmp/tsdb-cluster/n2/data:nvme --allow-shared-device \
  --port 17082 --peer-port 17092 --rack rack2 \
  > /tmp/tsdb-cluster/n2/log 2>&1 &
echo $! > /tmp/tsdb-cluster/n2/pid

tsdbd --cluster --role compute,storage,coordinator \
  --cluster-secret-file /tmp/tsdb-cluster/secret \
  --state-dir /tmp/tsdb-cluster/n3/state \
  --disk /tmp/tsdb-cluster/n3/data:nvme --allow-shared-device \
  --port 17083 --peer-port 17093 --rack rack3 --io epoll \
  > /tmp/tsdb-cluster/n3/log 2>&1 &
echo $! > /tmp/tsdb-cluster/n3/pid
```

## Step 4: Form the cluster and create a volume

```sh
# Preview the plan without making changes (-n / --dry-run)
tsdb cluster create -n \
  --secret-file /tmp/tsdb-cluster/secret \
  --superuser admin --password-file /tmp/tsdb-cluster/admin.pw \
  --volume sensors \
  replicas3 127.0.0.1:17091 127.0.0.1:17092 127.0.0.1:17093

# Run it for real: initializes the Raft group, adds all 3 nodes, and creates volume "sensors"
tsdb cluster create \
  --secret-file /tmp/tsdb-cluster/secret \
  --superuser admin --password-file /tmp/tsdb-cluster/admin.pw \
  --volume sensors \
  replicas3 127.0.0.1:17091 127.0.0.1:17092 127.0.0.1:17093
```

## Step 5: Inspect health and disk I/O

```sh
# Compact cluster overview and zpool-style topology tree
tsdb cluster list 127.0.0.1:17091 --secret-file /tmp/tsdb-cluster/secret
tsdb cluster status --tree 127.0.0.1:17091 --secret-file /tmp/tsdb-cluster/secret

# Live per-disk throughput, IOPS, and wait latency (like zpool iostat)
tsdb cluster iostat 127.0.0.1:17091 -v -l --secret-file /tmp/tsdb-cluster/secret 2 3
```

## Step 6: Add users and write data from a client

```sh
# Add a collector user across the whole cluster (replicated by Raft to every node)
tsdb cluster user add 127.0.0.1:17091 acme/ingest --password-file /tmp/tsdb-cluster/admin.pw \
  --secret-file /tmp/tsdb-cluster/secret
tsdb cluster user grant 127.0.0.1:17091 acme/ingest prefix:acme/ insert,create \
  --secret-file /tmp/tsdb-cluster/secret
```

```c
/* C (libtsdbclient): connect to any gateway node; tsdbc_series_at names the cluster volume */
tsdbc_options opts = {.user = "admin", .password_file = "/tmp/tsdb-cluster/admin.pw"};
tsdbc *c = NULL;
tsdbc_connect_opts("127.0.0.1", 17081, &opts, &c);

tsdb_sid flow;
tsdbc_series_at(c, "acme/pump1.flow", "sensors", &flow);
int64_t ts[2] = {1700000000000LL, 1700000060000LL};
float vals[2] = {42.5f, 43.1f};
tsdbc_insert_series(c, flow, ts, vals, 2);
tsdbc_close(c);
```

```rust
// Rust (ClusterClient): routes directly to each volume's leader and follows failovers automatically
let conn = ConnectOptions::new()
    .user("admin")
    .password_file("/tmp/tsdb-cluster/admin.pw");
let cluster = ClusterClient::connect(
    "127.0.0.1:17081,127.0.0.1:17082,127.0.0.1:17083",
    ClusterOptions::new().connect(conn),
)?;

let flow = cluster.series_at("acme/pump1.flow", "sensors")?;
cluster.insert_series(flow, &[1_700_000_000_000, 1_700_000_060_000], &[42.5_f32, 43.1])?;
```

```python
# Python (ClusterClient): routes directly to each volume's leader and follows failovers automatically
from tsdb_client import ClusterClient

with ClusterClient(
    "127.0.0.1:17081,127.0.0.1:17082,127.0.0.1:17083",
    user="admin",
    password_file="/tmp/tsdb-cluster/admin.pw",
) as cluster:
    flow = cluster.series_at("acme/pump1.flow", "sensors")
    cluster.insert_series(flow, [1_700_000_000_000, 1_700_000_060_000], [42.5, 43.1])
```

```java
// Java (TsdbClusterClient): routes directly to each volume's leader and follows failovers automatically
ConnectOptions login = ConnectOptions.defaults()
        .user("admin")
        .passwordFile(Path.of("/tmp/tsdb-cluster/admin.pw"));
try (TsdbClusterClient cluster = TsdbClusterClient.connect(
        "127.0.0.1:17081,127.0.0.1:17082,127.0.0.1:17083",
        ClusterOptions.defaults().connectOptions(login))) {
    long flow = cluster.seriesAt("acme/pump1.flow", "sensors");
    cluster.insert(flow, new long[] {1_700_000_000_000L, 1_700_000_060_000L}, new float[] {42.5f, 43.1f});
}
```

## Step 7: Test failover and day-2 recovery

```sh
# Simulate a node crash: stop node 1 and watch another node take leadership automatically
kill -9 $(cat /tmp/tsdb-cluster/n1/pid)
sleep 5
tsdb cluster status --tree 127.0.0.1:17092 --secret-file /tmp/tsdb-cluster/secret

# Bring node 1 back: it rejoins automatically and catches up from the current leader
# (or if a disk or host is permanently lost, replace it in one command):
tsdb cluster replace 127.0.0.1:17092 node1 192.0.2.14:7071 --secret-file /tmp/tsdb-cluster/secret
```

```sh
# Clean up the local scratch cluster when finished
for n in 1 2 3; do kill $(cat /tmp/tsdb-cluster/n$n/pid) 2>/dev/null || true; done
rm -rf /tmp/tsdb-cluster
```

## Step 8: Erasure coding, backups, and rolling upgrades

```sh
# Erasure-coded cluster (ec=4+2 / raidz2: tolerates 2 simultaneous node or disk losses, ~0.51x settled size)
tsdb cluster create --secret-file /etc/tsdb/cluster.secret \
  --superuser admin --password-file /etc/tsdb/admin.pw \
  --volume archive raidz2 \
  192.0.2.11:7071 192.0.2.12:7071 192.0.2.13:7071 \
  192.0.2.14:7071 192.0.2.15:7071 192.0.2.16:7071

# Online physical incremental backup (deduplicated) and verification
tsdb cluster backup 192.0.2.11:7071 /mnt/backup/tsdb --secret-file /etc/tsdb/cluster.secret
tsdb cluster backup verify /mnt/backup/tsdb --secret-file /etc/tsdb/cluster.secret

# Rolling upgrade within 0.11.x (same compat triple 10 14 12), one node at a time
tsdb cluster upgrade check 192.0.2.11:7071 --to /usr/local/bin/tsdbd --secret-file /etc/tsdb/cluster.secret
tsdb cluster node prepare 192.0.2.11:7071 1 --to /usr/local/bin/tsdbd --secret-file /etc/tsdb/cluster.secret
# ... restart node 1 with the new binary, repeat for each node, then finish:
tsdb cluster upgrade finish 192.0.2.11:7071 --secret-file /etc/tsdb/cluster.secret
```
