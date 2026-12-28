# Users, roles and access control

`tsdbd` authenticates every client with SCRAM-SHA-256 (or SCRAM-SHA-256-PLUS over TLS) and authorizes every operation
against per-user grants. On a standalone server, users live in `<dir>/USERS` (mode `0600`); in a cluster, users live
in the Raft metadata group so every node enforces the same rights consistently.

## Bootstrapping users

`tsdbd` refuses to start with authentication enabled until at least one superuser exists. Create the first superuser
before starting the server (or in a cluster, via `tsdb cluster user add` with the cluster secret):

```sh
# Standalone: create a superuser in <dir>/USERS
tsdb /data/sensors user add admin --superuser --password-file /etc/tsdb/admin.pw

# Cluster: create a superuser in Raft metadata (replicated to every node)
tsdb cluster user add 192.0.2.10:7071 admin --superuser \
    --password-file /etc/tsdb/admin.pw \
    --secret-file /etc/tsdb/cluster.secret
```

## Rights and roles

Every non-superuser holds zero or more `(selector, rights)` grants. Rights are strictly separated so a credential
only receives the exact operations it needs:

| Right | Wire bit | What it allows |
| --- | --- | --- |
| `read` | `1` | Queries (`raw`, `values`, `buckets`, `bounds`, `lttb`, `twa`, `resample`, `multi`, `latest`), following the [change feed](feed.md), series stats, and looking up existing series |
| `insert` | `2` | Inserting rows into **existing** series and creating state dictionary codes (cannot create new timeseries, delete rows, or change retention) |
| `delete` | `4` | Deleting ranges (`DELETE_RANGE`); replacing a range (`REPLACE_RANGE`) requires both `insert` and `delete` (cannot change retention or create series) |
| `admin` | `8` | Implies `read`, `insert`, `delete`, `retention`, and `create` on its selector, plus managing users and grants inside its scope |
| `retention` | `16` | Dedicated role for setting retention limits (`SET_RETENTION`, `SET_RETENTION_MULTI`, and with selector `all`, `SET_RETENTION_ALL`) |
| `create` | `32` | Dedicated role for creating new timeseries (`SERIES` with `create=1`, `SERIES_CREATE`) |
| `write` | `6` | Convenience alias for `insert,delete` (does **not** include `retention` or `create`) |

## Dedicated create and retention roles

Because `create` and `retention` are independent rights, an ingestion worker granted `insert` (or `write`) cannot
accidentally create unbounded cardinality by registering new timeseries and cannot shorten retention to wipe data.
An administrator explicitly grants each role only to the accounts that need it:

```sh
# 1. Ingestion collector: can append points to existing acme/* series only
tsdb /data/sensors user add acme/collector --password-file /etc/tsdb/collector.pw
tsdb /data/sensors user grant acme/collector insert prefix:acme/

# 2. Schema provisioner: can create new timeseries under acme/* (cannot insert or change retention)
tsdb /data/sensors user add acme/provisioner --password-file /etc/tsdb/provisioner.pw
tsdb /data/sensors user grant acme/provisioner create prefix:acme/

# 3. Retention manager: can set retention on specific acme/* series, or on all series
tsdb /data/sensors user add acme/retmgr --password-file /etc/tsdb/retmgr.pw
tsdb /data/sensors user grant acme/retmgr retention prefix:acme/

# Global retention operator (superuser grants `retention` on `all` to permit set_retention_all)
tsdb /data/sensors user add ops/retention --password-file /etc/tsdb/ops-ret.pw
tsdb /data/sensors user grant ops/retention retention all
```

## Retention scopes: all vs specified timeseries

Retention can be configured for one series, for a specified list of series (validated first, applied in order; not atomic
on mid-way failure, idempotent to retry), or as a persistent default covering **all existing and future timeseries in
existing volumes** (in standalone mode, newly added volumes inherit the default; in a cluster, re-run `--all` after
adding a new volume):

```sh
# Single series
tsdb /data/sensors retention acme/pump1.flow 30d

# Specified list of series (validates all series and rights before applying)
tsdb /data/sensors retention --list 90d acme/pump1.flow acme/pump2.flow

# Persistent default for all existing AND newly created series (clears prior per-series overrides)
tsdb /data/sensors retention --all 365d

# Override one series back to unlimited after setting --all
tsdb /data/sensors retention acme/audit.events off
```

## Managing users over the network and in clusters

Tenant admins (users with `admin` on `prefix:<tenant>/`) manage users under their own prefix over the regular client
port without shell access to the server directory:

```sh
# Create a tenant admin for acme/
tsdb /data/sensors user add acme/admin --password-file /etc/tsdb/acme-admin.pw
tsdb /data/sensors user grant acme/admin admin prefix:acme/

# As acme/admin over the network: create a user and grant read + retention inside acme/
tsdb user add acme/ops --server db1:7070 --login acme/admin
tsdb user grant acme/ops read,retention prefix:acme/ --server db1:7070 --login acme/admin
tsdb user list --server db1:7070 --login acme/admin

# Cluster CLI: grant retention and create across the cluster metadata group
tsdb cluster user grant 192.0.2.10:7071 acme/ops prefix:acme/ read,retention --secret-file /etc/tsdb/cluster.secret
tsdb cluster user grant 192.0.2.10:7071 acme/provisioner prefix:acme/ create --secret-file /etc/tsdb/cluster.secret
```

## Client API examples

Every client library exposes the six rights (`READ`, `INSERT`, `DELETE`, `ADMIN`, `RETENTION`, `CREATE`) plus batch
and all-series retention methods:

```java
// Java (tsdb-client): grant dedicated roles and set retention for a list or all series
admin.grant("acme/provisioner", Selector.prefix("acme/"), Rights.CREATE);
admin.grant("acme/retmgr", Selector.all(), Rights.RETENTION);

retMgr.setRetentionMulti(new long[]{s1, s2}, 90L * 86_400_000L);
retMgr.setRetentionAll(365L * 86_400_000L); // persistent default for existing + future series
```

```rust
// Rust (intellistream-tsdb-client)
admin.grant("acme/provisioner", &Selector::Prefix("acme/".into()), Rights::CREATE)?;
admin.grant("acme/retmgr", &Selector::All, Rights::RETENTION)?;

ret_mgr.set_retention_multi(&[s1, s2], 90 * 86_400_000)?;
ret_mgr.set_retention_all(365 * 86_400_000)?;
```

```python
# Python (intellistream-tsdb-client)
admin.grant("acme/provisioner", "prefix:acme/", tsdb_client.RIGHT_CREATE)
admin.grant("acme/retmgr", "all", tsdb_client.RIGHT_RETENTION)

ret_mgr.set_retention_multi([s1, s2], 90 * 86_400_000)
ret_mgr.set_retention_all(365 * 86_400_000)
```

```c
/* C (libtsdbclient) */
tsdbc_grant(admin, "acme/provisioner", TSDB_SEL_PREFIX, "acme/", TSDB_RIGHT_CREATE);
tsdbc_grant(admin, "acme/retmgr", TSDB_SEL_ALL, "", TSDB_RIGHT_RETENTION);

tsdb_sid list[2] = {s1, s2};
tsdbc_set_retention_multi(ret_mgr, list, 2, 90LL * 86400000);
tsdbc_set_retention_all(ret_mgr, 365LL * 86400000);
```
