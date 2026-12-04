# Sizing a tsdb cluster

This guide explains how much fast disk (NVMe), capacity disk (hard drives or flash), CPU, and network bandwidth a tsdb cluster needs, how long a rebuild takes, and when to step up from `m = 2` to `m = 4` parity shards. Every measured baseline cites the exact 2026-11-29 benchmark run in [benchmarks-cluster.md](benchmarks-cluster.md); single-machine multi-process cluster runs are explicitly noted as **one machine**.

---

## 1. Picking a redundancy mode

Each mode trades cluster width and disk overhead against how many failed servers or disks a volume survives while the log group (`ISR`) is full:

| Mode | Minimum storage servers | Recommended servers (room to rebuild) | Log replicas (`m+1`) | Write quorum (`min_isr`) | Voters | Survives (ISR full) |
|---|---:|---:|---:|---:|---:|---|
| `replicas=3` | 3 | 4 | 3 | 1 | 3–5 | 2 losses |
| `ec=4+2` | 6 | 7 | 3 | 2 | 5 | 2 losses |
| `ec=8+2` | 10 | 11 | 3 | 2 | 5 | 2 losses |
| `ec=8+4` | 12 | 13–14 | 5 | 4 | 9 | 4 losses |
| `ec=16+4` | 20 | 21–22 | 5 | 4 | 9 | 4 losses |

- **`tsdb cluster init`** sets only the default replication (`replicas=3`). It never picks erasure coding by itself: ask for it per volume with `tsdb cluster volume add PEER NAME --redundancy ec=K+M` (`ec=4+2` is recommended from 7 storage-capable servers), or convert a volume later with `tsdb cluster volume redundancy`.
- **When to use `m = 4` (`8+4` or `16+4`):** choose `m = 4` once chunk storage exceeds **20–30 TB per node** (Section 6 below), or whenever you want writes and reads to keep running through two simultaneous server losses without losing availability.
- **What `min_isr = m` means for writes:** `replicas=3` keeps writing down to 1 replica (`min_isr = 1`). An EC volume defaults to `min_isr = m` (`2` for `m=2`, `4` for `m=4`), so writes pause if more than one log replica lags out of the ISR.

---

## 2. Storage bytes per row

Raw `(timestamp, float32)` sensor data is **12 bytes/row** (`8` bytes for the millisecond timestamp, `4` bytes for the float32 value).

On the 100-million-row mixed 7-sensor cluster benchmark (`100` series × `1,000,000` points, format 9 UTC hour-cut granules, measured across all four CPUs in [benchmarks-cluster.md](benchmarks-cluster.md)):
- A single copy of settled `.part` data takes **`134.17–134.47 MiB` = `1.407 bytes/row`** (`8.53x` compression against 12 bytes raw).
- *(Reference baselines: [design-cluster-data.md](design-cluster-data.md) §4 uses `1.2 B/row` = `10x` compression on pre-jitter/pre-format-9 data; [BENCHMARKS.md](../BENCHMARKS.md) measures a median of `0.80 B/row` = `15.1x` over 31 datasets. Plug your own compressed `B` bytes/row into the formulas below.)*

### Settled steady-state disk per row (all nodes combined)

In steady state, young parts have settled to EC chunks (`(k + m) / k × B`) and only the `.ec` index (`~0.75% × B` per log replica) remains on the `m + 1` fast disks:

| Mode | Formula (`B` = 1-copy compressed bytes/row) | Measured `B = 1.407` | Multiple of `replicas=3` | Compression vs 12 B raw | Where it lives |
|---|---|---:|---:|---:|---|
| `replicas=3` | `3.00 × B` | **4.22 B/row** | `1.00x` | `2.84x` | Fast/volume disks (3 copies) |
| `ec=4+2` | `1.50 × B` chunks + `3 × 0.0075 × B` index | **2.14 B/row** | `0.51x` | `5.60x` | Capacity (chunks) + NVMe (index) |
| `ec=8+2` | `1.25 × B` chunks + `3 × 0.0075 × B` index | **1.79 B/row** | `0.42x` | `6.70x` | Capacity (chunks) + NVMe (index) |
| `ec=8+4` | `1.50 × B` chunks + `5 × 0.0075 × B` index | **2.16 B/row** | `0.51x` | `5.55x` | Capacity (chunks) + NVMe (index) |
| `ec=16+4` | `1.25 × B` chunks + `5 × 0.0075 × B` index | **1.81 B/row** | `0.43x` | `6.62x` | Capacity (chunks) + NVMe (index) |

*Note on the post-load cluster snapshot in [benchmarks-cluster.md](benchmarks-cluster.md):* `bench-cluster.sh` measures disk immediately after settling (`1 s` later, inside the 30-minute `repl_retain_s` window), while `keep_*` staged replication files (`~2.0 B/row` per log replica) are still retained. That immediate snapshot measured `10.31–10.33 B/row` (`replicas=3`), `8.08–8.25 B/row` (`4+2`, `0.78–0.80x`), `7.70–7.89 B/row` (`8+2`, `0.75–0.76x`), `12.08–12.36 B/row` (`8+4`, `1.17–1.20x`), and `11.73–11.99 B/row` (`16+4`, `1.14–1.16x`). Those `keep_*` files drop automatically once `repl_retain_s` (`1800 s`) elapses.

### Capacity-disk headroom rule

A chunk store stops taking new settles at its **fill mark** `95% × (1 - largest_domain_share)` (with `full = 95%`, or `950,000 ppm`; rebuilds may use the headroom up to `95%`). On equal-capacity nodes with no `--rack` placement domain configured, that leaves `~81%` (`0.95 × 6/7 = 81.4%`) for `7` nodes, `~86%` (`0.95 × 10/11 = 86.4%`) for `11` nodes, and `~90%` (`0.95 × 20/21 = 90.5%`) for `21` nodes, so the cluster holds room to rebuild one lost server without waiting for replacement hardware. When `--rack` is configured, `largest_domain_share` is the largest rack's share of total chunk capacity. Size raw capacity disks for settled chunks divided by that fill mark (`~1.11x–1.23x` of raw chunk bytes without racks).

---

## 3. Fast-disk (NVMe) footprint

In a mixed NVMe + HDD node (`--disk /nvme:nvme --disk /hdd0:hdd ...`), every log replica keeps four things on NVMe while settled chunks live on HDD:

1. **`.ec` indexes (permanent, scales with total settled data):**
   `0.75%` of settled part bytes per log replica, so `0.0075 × (m + 1)` across the cluster:
   - `m = 2` (`4+2`, `8+2`, 3 log replicas): **`22.5 GB` cluster-wide per 1 TB** of settled logical data (`3.2 GB/node` on 7 nodes, `2.0 GB/node` on 11 nodes).
   - `m = 4` (`8+4`, `16+4`, 5 log replicas): **`37.5 GB` cluster-wide per 1 TB** of settled logical data (`2.9 GB/node` on 13 nodes, `1.8 GB/node` on 21 nodes).
2. **Young `.part` files (scales with daily ingest):**
   Partitions stay on NVMe for 1 day plus `settle_grace_s` (`3600 s` = 1 h) plus up to `settle_wait_max_s` (`7200 s` = 2 h) if a stripe member is down — **`1.125 days × daily_part_bytes × (m + 1)`** (more if you configure coarse multi-day partition classes).
   - Per **1 TB/day** of settled compressed ingest (`B`): `3.38 TB` cluster-wide (`m = 2`) or `5.63 TB` cluster-wide (`m = 4`).
3. **Retired kept parts (`settled_*`, scales with daily ingest):**
   After settling, source parts stay on NVMe for `settle_keep_s` (default **`86400 s` = 1 day**) so followers can run their verification digest (`MK_DIGEST`, a logical checksum of every settled partition) without decoding remote chunks: **`1.0 day × daily_part_bytes × (m + 1)`** (`3.00 TB` cluster-wide for `m = 2`, `5.00 TB` for `m = 4`, per 1 TB/day of ingest). Once a fast disk reaches `90%`, `settled_*` parts whose verification digest matched are freed immediately.
4. **WAL + retained replication segments (scales with ingest & `rebuild_after_s`):**
   Active un-flushed WAL segments plus `repl_retain_s` (`1800 s` = 30 min) of retained replication segments: `daily_part_bytes × (1800 / 86400) × (W / B) × (m + 1)`. Using the measured replication stream `W ≈ 2.0 B/row` and `B = 1.407 B/row` (`W / B ≈ 1.42`), this adds `~0.09 TB` (`m = 2`) or `~0.15 TB` (`m = 4`) per 1 TB/day, plus up to `repl_retain_down_gb` (`64 GB` default per server) when a peer is DOWN or held.

### Fast-disk summary per TB of settled data and per TB/day of ingest

| Component on NVMe (cluster-wide) | `m = 2` (`4+2`, `8+2`) | `m = 4` (`8+4`, `16+4`) | Notes |
|---|---:|---:|---|
| `.ec` index per **1 TB settled** data | **22.5 GB** | **37.5 GB** | Permanent; `~2–3 GB/node` per TB |
| Young parts (`1.125 d`) per **1 TB/day** ingest | **3.38 TB** | **5.63 TB** | `settle_grace_s=3600`, `settle_wait_max_s=7200` |
| Retired `settled_*` (`1.0 d`) per **1 TB/day** ingest | **3.00 TB** | **5.00 TB** | `settle_keep_s=86400`; freed early at 90% if verified |
| WAL + retained segments (`30 m`) per **1 TB/day** ingest | **~0.09 TB** | **~0.15 TB** | Plus `repl_retain_down_gb` (`64 GB`/node) during outages |
| **Daily working set subtotal per 1 TB/day** | **6.46 TB** | **10.77 TB** | Before headroom |
| **Recommended raw NVMe per 1 TB/day** (at `75%` alert target) | **8.62 TB** | **14.36 TB** | Alerts fire at `75%`, move at `80%`, refuse `FULL` at `90%` |

Divide the cluster-wide NVMe total by the number of compute-capable servers (`N` when `both` roles run on every node, or `m + 2` separated compute nodes).

**Worked example — 100 TB settled chunks per node (`8+2`, 11 mixed nodes = 1,100 TB chunks = 880 TB logical settled data):**
- Permanent `.ec` index on NVMe: `880 × 22.5 GB = 19.8 TB` cluster-wide = **`1.8 TB` per node**.
- At a steady **1 M rows/s** ingest (`1.407 B/row` = `1.41 MB/s` = `122 GB/day` logical part ingest, or `1.04 TB/day` raw):
  - Daily NVMe working set: `0.122 × 6.46 TB = 0.79 TB` cluster-wide (`~71 GB` per node).
  - Total NVMe needed at `75%` target: `(19.8 + 0.79) / 0.75 = 27.5 TB` cluster-wide = **`~2.5 TB` NVMe per node** (e.g., two `1.92 TB` or `3.84 TB` NVMs per node).
- At the **100-billion-row benchmark ingest rate** (`114 M rows/s` × `1.2 B/row` = `11.8 TB/day` logical part ingest, [design-cluster-data.md](design-cluster-data.md) §4):
  - Daily NVMe working set: `11.8 × 6.46 TB = 76.3 TB` cluster-wide (`~6.9 TB` per node), requiring **two `7.68 TB` NVMe drives (`15.4 TB`) per node** to keep `(1.8 + 6.9) / 15.36 ≈ 57%` with headroom below `75%`.

**All-NVMe shared nodes:** If chunks and young data share NVMe drives, the young reserve holds twice the 7-day peak of the young tier (and at least `10%` of the disk), and chunks fill up to the remaining space below the cluster fill mark.

---

## 4. Network bytes per row, settle throughput, and compute sizing

### Network bytes per row (measured across all 4 CPUs, one machine)

| Link | `replicas=3` | `ec=4+2` | `ec=8+2` | `ec=8+4` | `ec=16+4` |
|---|---:|---:|---:|---:|---:|
| Client -> leader (`tsdbc-bench`, zstd)* | `5.03–5.07` | `5.03–5.07` | `5.03–5.07` | `5.03–5.11` | `5.03–5.07` |
| Leader -> `m` log followers (`repl`) | `3.87–4.08` | `3.94–4.04` | `3.92–4.02` | `7.90–8.09` | `7.90–8.09` |
| Leader -> stripe nodes (`chunk`, during settle) | `0` | `2.80–2.85` | `2.79–2.89` | `3.18–3.29` | `3.00–3.08` |
| **Total peer-link traffic (`repl + chunk`)** | **`3.87–4.08`** | **`6.76–6.90`** | **`6.72–6.91`** | **`11.08–11.38`** | **`10.89–11.13`** |

*\*Broadwell `cluster2-ec84` rep 1 had one batch retry (`5.275`), giving a 5-rep mean of `5.110 B/row`; all other runs across all four CPUs were `5.032` (Zen 4 / Raptor Lake) or `5.069 B/row` (Skylake-SP / Broadwell).*

*(Asymptotic steady-state chunk traffic on large partitions is `1.407 × (k + m - 1)/k` when the leader holds a stripe position; the mixed `100M`-row dataset has `26.4` partitions averaging `5.08 MiB`, so small-partition cell padding raises measured `chunk` traffic to `2.8–3.3 B/row`.)*

### Settle throughput, digest cost, and durable ingest (measured, one machine)

- **Cluster settle throughput** (`134.2 MiB` across `26.4` partitions, `cluster2-ec*`):
  - **Zen 4** (NVMe): `79.3–106.4 MiB/s` (fence `p50` `13.6–15.4 ms`, `p99` `24.3–40.3 ms`).
  - **Raptor Lake** (NVMe): `93.4–151.0 MiB/s` (fence `p50` `13.4–16.5 ms`, `p99` `23.3–30.6 ms`).
  - **Skylake-SP** (XFS SSD): `14.6–38.1 MiB/s` (fence `p50` `47.3–69.3 ms`, `p99` `64.4–119.3 ms`).
  - **Broadwell** (XFS SSD): `7.75–12.5 MiB/s` (fence `p50` `11.2–18.2 ms`, `p99` `54.7–379.1 ms`).
- **Single-server local tier settle** (`4+2`, `132.98 MiB`, `tier-bench`): `357.8 MiB/s` (`0.746 CPU s/GiB`) on Zen 4, `377.7 MiB/s` (`0.705 CPU s/GiB`) on Raptor Lake, `169.1 MiB/s` (`1.229 CPU s/GiB`) on Skylake-SP, `45.23 MiB/s` (`2.004 CPU s/GiB`) on Broadwell.
- **Logical digest cost** (run once per log replica after settle): `5.04–5.17 s/GiB` (`198–203 MiB/s`) on Zen 4, `6.48–6.57 s/GiB` (`156–158 MiB/s`) on Raptor Lake, `8.60–9.62 s/GiB` (`107–119 MiB/s`) on Skylake-SP, `10.51–11.88 s/GiB` (`86–97 MiB/s`) on Broadwell.
- **Durable synchronous cluster inserts** (`tsdbc-bench insert`, 1 machine):
  - At `1 row/call, 1 conn`, `m = 4` (`5` syncs) adds `0.1–0.4 ms` `p50` latency over `m = 2` (`3` syncs) on Raptor Lake (`0.748 -> 1.08–1.14 ms`), Skylake-SP (`3.91–3.95 -> 4.06–4.26 ms`), and Broadwell (`1.04–1.06 -> 1.17–1.22 ms`).
  - At `1,000 rows/call, 4 conns`: `1.20–1.31 M rows/s` on Zen 4, `1.25–1.36 M rows/s` on Raptor Lake, `360–488 K rows/s` on Skylake-SP, `922 K–1.29 M rows/s` on Broadwell.
  - At `10,000 rows/call, 4 conns`: `6.84–7.01 M rows/s` (`m=2`) and `6.14–6.34 M rows/s` (`m=4`) on Zen 4; `6.88–6.95 M rows/s` (`m=2`) and `6.05–6.10 M rows/s` (`m=4`) on Raptor Lake. Because every log replica parses and flushes WAL batches independently, `m = 4` (`5` replicas) uses ~`5/3` as much cluster-wide compute and NVMe write bandwidth as `m = 2` (`3` replicas).
- **Codec CPU check (`ec-bench`, 1 core):** Even at `16+4` (`4 MiB` memory-bound shards), one core encodes at `18.6 GB/s` (Zen 4 `gfni512`), `28.4 GB/s` (Raptor Lake `gfni256`), `9.46 GB/s` (Skylake-SP `avx512`), or `7.11 GB/s` (Broadwell `avx2`) — well above NVMe or 25 GbE network speeds. Settle throughput is gated by sync latency and chunk-put I/O, not GF(2^8) math.

---

## 5. Rebuild time per TB

When a storage server goes `OUT` (after `rebuild_after_s = 1800 s` = `0.5 h` by default), rebuilding `D` bytes of lost chunks onto the remaining `N - 1` servers reads `k` shards for every rebuilt shard (`k = 1` for `replicas=3`). Every surviving server both sends and receives, so at per-server pace `r` MB/s (using decimal `1 TB = 10^6 MB`):

```
T_transfer(D) = k × D / ((N - 1) × r)
T_total(D)    = rebuild_after_s (0.5 h) + T_transfer(D)
```

Under **margin-based rebuild pacing** ([design-cluster-data.md](design-cluster-data.md) §5.3 E13, which speeds up rebuilds as remaining redundancy shrinks):
- Margin `>= 2` (e.g., 1 node lost in `m = 4`) runs at `rebuild_mb_s` (**200 MB/s** per server by default).
- Margin `1` (1 node lost in `m = 2` or 3 lost in `m = 4`) gets **`4 × rebuild_mb_s` = 800 MB/s** per server (capped at NIC/disk line rate).
- Margin `0` runs at full disk/network line rate (exempt from foreground p99 halving).

### Transfer time per 1 TB of lost node data (add `0.5 h` `rebuild_after_s` once per outage)

| Mode (recommended `N`) | `k` | `200 MB/s` (base `rebuild_mb_s`) | `800 MB/s` (E13 margin-1 `4×`) | `1,250 MB/s` (~10 GbE / 12-HDD cap) | `2,500 MB/s` (25 GbE line rate) |
|---|---:|---:|---:|---:|---:|
| `replicas=3` (`N=4`) | 1 | `27.8 min` (`0.46 h`) | `6.9 min` (`0.12 h`) | `4.4 min` (`0.07 h`) | `2.2 min` (`0.04 h`) |
| `ec=4+2` (`N=7`) | 4 | `55.6 min` (`0.93 h`) | `13.9 min` (`0.23 h`) | `8.9 min` (`0.15 h`) | `4.4 min` (`0.07 h`) |
| `ec=8+2` (`N=11`) | 8 | `66.7 min` (`1.11 h`) | `16.7 min` (`0.28 h`) | `10.7 min` (`0.18 h`) | `5.3 min` (`0.09 h`) |
| `ec=8+4` (`N=13`) | 8 | `55.6 min` (`0.93 h`) | `13.9 min` (`0.23 h`) | `8.9 min` (`0.15 h`) | `4.4 min` (`0.07 h`) |
| `ec=16+4` (`N=21`) | 16 | `66.7 min` (`1.11 h`) | `16.7 min` (`0.28 h`) | `10.7 min` (`0.18 h`) | `5.3 min` (`0.09 h`) |

On HDD servers, `12` hard drives reading `1 MiB` ranges top out around `1.0–1.5 GB/s` per server regardless of whether the network is 25 GbE (`2,500 MB/s`). For `100 TB` per node in `8+2`, each surviving node reads `80 TB`, taking `~15–22 hours` on HDDs even without foreground query load.

In the **one-machine** cluster benchmark (`bench-cluster.sh`, 100M rows = `134.2 MiB` settled data), rebuilding 1 lost EC stripe node onto the spare took **`1.54–2.71 s`** (`4.81–6.09 s` for a full `replicas=3` log replica) with **0 errors** and flat foreground query `p99` (`57–63 us` on Zen 4, `93–95 us` on Raptor Lake, `220–244 us` on Skylake-SP, `302–321 us` on Broadwell).

---

## 6. Closed-form Markov loss model and why `m = 4` above 20–30 TB/node

To check the `m = 4` threshold in [design-cluster-data.md](design-cluster-data.md) §5.3 transparently, we evaluate a closed-form continuous-time birth-death Markov chain against the Monte Carlo placement simulator in [tests/sim_place.c](../tests/sim_place.c) (`make place-soak` / `tests/sim_place.sh mttdl`).

### Transparent assumptions

- **Failure rates:** independent server failure rate `AFR_s = 1%/yr` (`λ_s = -ln(1 - 0.01) / (365.25 d/yr)`) and disk failure rate `AFR_d = 2%/yr` (`λ_d = -ln(1 - 0.02) / (365.25 d/yr)`), with **`D_node = 12` chunk disks per server**. Combined node component hazard `λ_node = λ_s + 12 · λ_d` (`~0.252/yr`).
- **Cluster layout:** `N` recommended servers (`4, 7, 11, 13, 21`), `V = min(42, 2N)` replicated volumes of `1 GB` settled objects (`objs_per_vol = N · TB_node · 1000 / (V · (1 + m/k))`).
- **Exposure and repair rates:** every failure waits `rebuild_after_s = 1800 s` (`0.5 h`) before rebuild begins; server failure rebuilds `D = TB_node` TB (`10^6 · TB_node` MB), single disk failure rebuilds `D / 12` TB. Base `rebuild_mb_s = 200 MB/s`, margin-1 boost `800 MB/s`, margin-0 line rate `2,500 MB/s`. Let `p_srv = λ_s / λ_node` and `p_dsk = 12 · λ_d / λ_node` be the probabilities that a component failure is a whole server vs a single disk.
- **Closed-form birth-death recurrence:** from state `0` (healthy) to `m + 1` concurrent node component failures, with arrival rate `λ_j = (N - j) · λ_node` and weighted repair rate `μ_j = 1 / (p_srv · T_srv(m - j) + p_dsk · T_dsk(m - j))`:
  ```
  d_0 = 1 / λ_0
  d_i = (1 + μ_i · d_{i-1}) / λ_i     (i = 1 .. m)
  MTTDL_nodes = sum_{i=0}^{m} d_i
  ```
  Conditioned on `m + 1` failed nodes hitting at least one shared object in at least one of the `V` stripe groups (`p_hit_pos = (λ_s + λ_d) / λ_node`, `p_vol = 1 - (1 - p_hit_pos^(m+1))^objs_per_vol`, `p_cluster_loss = 1 - (1 - p_vol)^(V · C(k+m, m+1) / C(N, m+1))`), **`MTTDL_cluster = MTTDL_nodes / p_cluster_loss`**.

### Rebuild window and MTTDL across `10–100 TB` per node

| Mode (`N`) | `TB/node` | Base `200 MB/s` transfer | E13 `1-node` total (`+0.5 h` wait) | Closed-form Markov MTTDL | `sim_place.c` Monte Carlo MTTDL | 10-yr cluster loss prob (`10 / Markov`) |
|---|---:|---:|---:|---:|---:|---:|
| `replicas=3` (`4`) | `10` | `4.6 h` | `1.7 h` | `5.74e+08 yr` | `1.29e+09 yr` | `1.74e-08` |
| `ec=4+2` (`7`) | `10` | `9.3 h` | `2.8 h` | `4.97e+07 yr` | `9.94e+07 yr` | `2.01e-07` |
| `ec=8+2` (`11`) | `10` | `11.1 h` | `3.3 h` | `9.55e+06 yr` | `1.87e+07 yr` | `1.05e-06` |
| `ec=8+4` (`13`) | `10` | `9.3 h` | `9.8 h` | `4.30e+13 yr` | `1.44e+14 yr` | `2.33e-13` |
| `ec=16+4` (`21`) | `10` | `11.1 h` | `11.6 h` | `1.45e+12 yr` | `4.70e+12 yr` | `6.88e-12` |
| `replicas=3` (`4`) | `20` | `9.3 h` | `2.8 h` | `4.35e+08 yr` | — | `2.30e-08` |
| `ec=4+2` (`7`) | `20` | `18.5 h` | `5.1 h` | `3.18e+07 yr` | — | `3.14e-07` |
| `ec=8+2` (`11`) | `20` | `22.2 h` | `6.1 h` | `5.80e+06 yr` | — | `1.72e-06` |
| `ec=8+4` (`13`) | `20` | `18.5 h` | `19.0 h` | `7.61e+12 yr` | — | `1.31e-12` |
| `ec=16+4` (`21`) | `20` | `22.2 h` | `22.7 h` | `2.85e+11 yr` | — | `3.51e-11` |
| `replicas=3` (`4`) | `30` | `13.9 h` | `4.0 h` | `3.43e+08 yr` | — | `2.92e-08` |
| `ec=4+2` (`7`) | `30` | `27.8 h` | `7.4 h` | `2.23e+07 yr` | — | `4.49e-07` |
| `ec=8+2` (`11`) | `30` | `33.3 h` | `8.8 h` | `3.93e+06 yr` | — | `2.55e-06` |
| `ec=8+4` (`13`) | `30` | `27.8 h` | `28.3 h` | `2.54e+12 yr` | — | `3.93e-12` |
| `ec=16+4` (`21`) | `30` | `33.3 h` | `33.8 h` | `9.53e+10 yr` | — | `1.05e-10` |
| `ec=8+2` (`11`) | `50` | `55.6 h` | `14.4 h` | `2.16e+06 yr` | — | `4.63e-06` |
| `ec=16+4` (`21`) | `50` | `55.6 h` | `56.1 h` | `2.07e+10 yr` | — | `4.84e-10` |
| `replicas=3` (`4`) | `100` | `46.3 h` | `12.1 h` | `1.12e+08 yr` | `9.85e+07 yr` | `8.95e-08` |
| `ec=4+2` (`7`) | `100` | `92.6 h` | `23.6 h` | `5.01e+06 yr` | `4.21e+06 yr` | `2.00e-06` |
| `ec=8+2` (`11`) | `100` | `111.1 h` | `28.3 h` | `8.06e+05 yr` | `7.10e+05 yr` | `1.24e-05` |
| `ec=8+4` (`13`) | `100` | `92.6 h` | `93.1 h` | `6.13e+10 yr` | `2.42e+10 yr` | `1.63e-10` |
| `ec=16+4` (`21`) | `100` | `111.1 h` | `111.6 h` | `2.08e+09 yr` | `9.71e+08 yr` | `4.81e-09` |

*(The closed-form Markov chain agrees with `tests/sim_place.c`'s Monte Carlo numbers within `0.30×–0.51×` at `10 TB` and `1.13×–2.53×` at `100 TB` across nine orders of magnitude; the difference comes from deterministic `1800 s` timers vs exponential state holding times and mixing `T_srv` with `T_dsk` before raising to power `m`.)*

### Verdict: the `20–30 TB` per-node rule holds

1. **Rebuild exposure crosses a day at 20–30 TB/node:** at the default `rebuild_mb_s = 200 MB/s`, a full-node rebuild reaches `18.5–27.8 h` (`4+2`) and `22.2–33.3 h` (`8+2`) at `20–30 TB/node`. Even with E13's `4×` boost (`800 MB/s`), `8+2` runs `6.1–8.8 h` at `20–30 TB/node` and `28.3 h` at `100 TB/node` (or `15–22 h` on 12 HDDs even at full array bandwidth).
2. **`8+2` MTTDL drops below `10^6` years at large node capacities:** under independent failures, `8+2` drops from `1.87e+07 yr` (`10 TB`) to `3.93e+06 yr` (`30 TB`) and `7.10e+05 yr` (`100 TB` in `sim_place.c`, `~1.2e-5` 10-year loss risk per cluster) — and drops faster if foreground p99 throttling halves rebuild speed or if drives from one batch fail together.
3. **`16+4` gives the same `1.25x` disk overhead with ~1,400× higher MTTDL:** moving from `8+2` (`11` nodes) to `16+4` (`21` nodes) keeps settled chunk storage at **`1.79 -> 1.81 B/row`** (`1.25x` chunks), raises `100 TB/node` MTTDL to `9.71e+08 yr` (`sim_place.c`), and leaves the cluster able to lose two nodes and still keep rebuilding without entering margin 0. When a cluster has `13–20` nodes (too small for `16+4`), **`8+4`** (`1.50x` chunks, `2.42e+10 yr` at `100 TB/node`) provides `m = 4` protection.
