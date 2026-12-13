# tsdb-mcp

Model Context Protocol (MCP) server for [`tsdb`](../README.md), exposing time series discovery,
range queries, bucketed rollups (including time-weighted averages), latest-value lookups,
persistent counters, and cluster/volume observability to AI assistants (Claude Desktop, Cursor,
Antigravity, etc.).

## Features

- **Standard MCP JSON-RPC 2.0 over stdio** (newline-delimited JSON and `Content-Length` framing)
- **Optional lightweight HTTP/SSE transport** (`--http 127.0.0.1:8080`, supporting Streamable HTTP
  `POST /mcp`, legacy SSE `GET /sse` + `POST /message`, and `GET /health`), with Origin/Host
  validation, `Content-Type: application/json` enforcement, no wildcard CORS, connection cap, and
  128-bit random SSE session IDs
- **Safe read-only by default**: mutating tools are hidden and rejected unless `--allow-write`
  (or `TSDB_MCP_ALLOW_WRITE=1`) is explicitly passed
- **Single-node or cluster seed list**: `--addr host1:7070,host2:7070,host3:7070` with automatic
  reconnect and `MOVED` following
- **Flexible timestamps & durations**: ISO-8601 / RFC 3339 (`2026-01-15T12:00:00Z`, offsets like
  `+02:00`), relative (`now`, `-1h`, `now-15m`, `-7d`), or integer epoch milliseconds

## Building

```sh
cd mcp
cargo build --release
```

The binary is placed at `mcp/target/release/tsdb-mcp`.

## Configuration

| CLI flag | Environment variable | Default | Description |
|---|---|---|---|
| `--addr <ADDR>` | `TSDB_ADDR` | `127.0.0.1:7070` | `tsdbd` address or comma-separated cluster seed list |
| `--user <USER>` | `TSDB_USER` | *(none)* | Username for SCRAM-SHA-256 authentication |
| `--password-file <PATH>` | `TSDB_PASSWORD_FILE` / `TSDB_PASSWORD` | *(none)* | Password file path or env var (passwords are never accepted on argv) |
| `--read-only` | — | `true` | Force read-only mode (disables mutating tools) |
| `--allow-write` | `TSDB_MCP_ALLOW_WRITE` | `false` | Enable mutating tools (`create_series`, `insert_points`, `increment_counter`, `set_retention`) |
| `--http <HOST:PORT>` | — | *(stdio)* | Serve MCP over HTTP/SSE instead of stdio |
| `--timeout-ms <MS>` | `TSDB_TIMEOUT_MS` | `30000` | Per-request timeout in milliseconds |

## Client Setup Examples

### Claude Desktop / Cursor / Antigravity (`mcpServers`)

Read-only (recommended default):

```json
{
  "mcpServers": {
    "tsdb": {
      "command": "/path/to/tsdb-mcp",
      "args": ["--addr", "127.0.0.1:7070"],
      "env": {
        "TSDB_USER": "reader",
        "TSDB_PASSWORD": "your-password"
      }
    }
  }
}
```

With writes enabled:

```json
{
  "mcpServers": {
    "tsdb-rw": {
      "command": "/path/to/tsdb-mcp",
      "args": ["--addr", "node1:7070,node2:7070,node3:7070", "--allow-write"],
      "env": {
        "TSDB_USER": "writer",
        "TSDB_PASSWORD": "your-password"
      }
    }
  }
}
```

## Tools

### Read-only tools (always available)

1. **`list_series`** — List series filtered by `prefix`, glob `pattern` (`*`, `?`), and `limit`.
2. **`series_info`** — Inspect series type, volume, `unique_ts` flag, retention, and storage statistics.
3. **`query_range`** — Query raw timestamped points over `[start, end)` with `order` (`asc`/`desc`) and `limit`.
4. **`query_aggregate`** — Compute bucketed rollups (`all`, `avg`, `min`, `max`, `sum`, `count`, or `twa`) using fixed `interval` or calendar periods (`calendar_unit`, `calendar_count`, `timezone`).
5. **`query_latest`** — Fetch latest value for a single series name or a batch of series names.
6. **`server_info`** — Connection overview, protocol version, database stats, cluster topology, and server status.
7. **`volume_stats`** — Volume roles, health, nodes, and per-volume/tenant storage metrics.

### Mutating tools (require `--allow-write`)

8. **`create_series`** — Create a series (`float32`, `float64`, `int64`, `bool`, `state`, `counter`) with optional `unique_ts` boolean (default `false` in v0.12.0: duplicate same-ms timestamps preserved).
9. **`insert_points`** — Batch insert `{ts, value}` points into a series.
10. **`increment_counter`** — Fast persistent counter increment(s) (`delta` / `increments` batch) with same-ms delta coalescing.
11. **`set_retention`** — Set or disable (`"off"` / `0`) per-series retention duration.

## Resources

- `tsdb://series` — JSON catalog of available series
- `tsdb://server/info` — Server info, stats, and topology
- `tsdb://volumes` — Volume roles, health, and tenant storage metrics
- `tsdb://series/{name}` — Detailed metadata and stats for `{name}`
- `tsdb://series/{name}/latest` — Latest value for `{name}`

## Testing

```sh
cd mcp
cargo test
```

To also run the live `tsdbd` stdio integration test, build `tsdbd` from the repository root first:

```sh
make build/tsdbd
cd mcp && cargo test
```

## License

`tsdb-mcp` is licensed under **AGPL-3.0-only** (see [`../LICENSING.md`](../LICENSING.md)).
