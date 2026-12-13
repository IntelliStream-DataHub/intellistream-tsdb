# tsdb-sql

PostgreSQL-compatible SQL server for [tsdb](../README.md), powered by Apache DataFusion and `pgwire`. Connect with `psql`, `tokio-postgres`, `psycopg`, `pgx`, JDBC, or any PostgreSQL client driver.

## Quick start

```sh
# Against a local tsdbd (single node or comma-separated cluster seed list)
cargo run --manifest-path sql/Cargo.toml -- \
    --tsdb 127.0.0.1:7070 \
    --listen 127.0.0.1:5432

# Query with psql
psql -h 127.0.0.1 -p 5432 -U alice -d tsdb
```

### CLI flags & environment variables

| Flag | Env var | Default | Description |
|---|---|---|---|
| `--tsdb` | `TSDB_ADDR` | `127.0.0.1:7070` | `tsdbd` address or comma-separated cluster seed list |
| `--listen` | `TSDB_SQL_LISTEN` | `127.0.0.1:5432` | PostgreSQL wire-protocol listen address |
| `--user` | `TSDB_USER` | *(none)* | Static `tsdbd` username (omit for PG startup passthrough or `--no-auth`) |
| `--password` | `TSDB_PASSWORD` | *(none)* | Static `tsdbd` password (prefer `TSDB_PASSWORD` or `--password-file` over argv) |
| `--password-file` | `TSDB_PASSWORD_FILE` | *(none)* | Read static `tsdbd` password from first line of file (requires `--user`) |
| `--trust-local` | — | `false` | Allow unauthenticated PG clients on loopback when `--user` is set (refused on non-loopback) |
| `--connect-timeout-s` | — | `10` | Backend connection timeout (seconds) |
| `--cache-ttl-s` | — | `5` | Series metadata cache TTL (seconds) |

### Authentication modes

1. **Passthrough (recommended default)**: omit `--user` / `--password`. When `tsdbd` requires login, `tsdb-sql` requests a password in the PostgreSQL startup handshake and authenticates to `tsdbd` via SCRAM-SHA-256 using the client's `(user, password)`. When `tsdbd` runs with `--no-auth`, connections proceed without a password prompt.
2. **Static credentials**: pass `--user` together with `TSDB_PASSWORD` or `--password-file`. By default, `tsdb-sql` still requires connecting PostgreSQL clients to present matching credentials. Pass `--trust-local` (accepted **only** on loopback `--listen` addresses) to allow trusted local clients without re-entering the password.
3. **Transport security**: `tsdb-sql` does not currently terminate TLS on the PostgreSQL listener; bind to loopback (`127.0.0.1`) or place a TLS terminator/tunnel in front of it when exposing over a network.

## SQL Data Model

All tables live in the `tsdb` catalog and default `tsdb` schema:

- **`tsdb.series`**: `(name TEXT, type TEXT, volume INT, retention_ms BIGINT)` — catalog of visible series.
- **`tsdb.points`**: `(series TEXT, ts TIMESTAMP, value DOUBLE, int_value BIGINT, bool_value BOOLEAN, state_value TEXT)` — unified table across all series. `value` holds numeric/counter/bool readings widened to `DOUBLE` for seamless `AVG`/`SUM`/`MIN`/`MAX`.
- **Dynamic per-series tables**: every series is exposed directly by name as `(ts TIMESTAMP, value <typed>)`, e.g.:

```sql
SELECT time_bucket('5 minutes', ts) AS bucket, AVG(value), COUNT(*)
FROM "cpu.host1"
WHERE ts >= '2026-01-01T00:00:00Z' AND ts < '2026-01-02T00:00:00Z'
GROUP BY 1
ORDER BY 1;
```

### Predicate Pushdown

Filters on `series` (`=`, `IN (...)`, `OR`) and `ts` (`>=`, `>`, `<=`, `<`, `=`, `BETWEEN`) are pushed directly into `tsdb` range queries so queries scan only the requested series and time window. Lossy casts on `ts` (such as `ts::date = DATE '...'`) are evaluated by DataFusion rather than pushed down as point bounds.

### Inserts & Transactions

```sql
INSERT INTO points (series, ts, value)
VALUES ('cpu.host1', '2026-01-01 00:00:00', 42.5);

INSERT INTO "cpu.host1" (ts, value)
VALUES ('2026-01-01 00:01:00', 43.0);
```

- `tsdb` writes are immediately durable per series: `INSERT INTO points` spanning multiple series inserts one series at a time and is not atomic across series.
- `BEGIN` / `COMMIT` are accepted for driver compatibility; `ROLLBACK` after any `INSERT` in the transaction returns SQLSTATE `0A000` because `tsdb` writes cannot be rolled back.
- Non-integer or non-finite floats are rejected when inserting into `int64` / `counter` series.

### Restricted-user series enumeration note

Until `tsdb-client` v0.12.0 (`TSDB_OP_SERIES_LIST`, protocol 16) is wired in, enumerating all series over the wire probes per-volume IDs (`SERIES_NAME`). Under restricted credentials without `read` on `all`, missing and denied IDs both return `DENIED`, so an unfiltered `SELECT ... FROM points` (no `series = ...` / `series IN (...)`) fails explicitly with SQLSTATE `42501` rather than returning silently incomplete results. Queries targeting explicit series (`WHERE series = '...'` or `FROM "series.name"`) work directly for restricted users.

## License

`tsdb-sql` is licensed under **AGPL-3.0-only** (see [LICENSING.md](../LICENSING.md)).
