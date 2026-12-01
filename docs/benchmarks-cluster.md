# tsdb cluster and tier benchmarks (v0.11.0)

This page records the v0.11.0 erasure-coding codec, cluster-mode, and single-server local-tier measurements collected on 2026-11-29 across four x86-64 CPU microarchitectures. See [BENCHMARKS.md](../BENCHMARKS.md) for single-server comparisons against other databases and [sizing.md](sizing.md) for how to apply these numbers to hardware sizing.

> **Important scope note:** Every cluster run below starts all `N` `tsdbd` processes on **one machine** (`5` processes for `replicas=3`, `7` for `4+2`, `11` for `8+2`, `13` for `8+4`, `21` for `16+4`; `io_uring` on nodes `0..1` and `epoll` on nodes `>= 2`). On one machine, these numbers compare the modes against each other on the same host, memory bus, and storage; they are not multi-host network or multi-disk hardware ceilings.
>
> **Statistics lookups are left out:** As in [BENCHMARKS.md](../BENCHMARKS.md), queries whose buckets cover whole 8,192-row granules (`agg`, whole range in one bucket) answer from stored granule summaries in microseconds and are excluded from the query tables below. Every reported query reads or decodes stored samples.

## Machines and test builds

All benchmarks were built with `-O3 -march=native -DTSDB_EC` (no sanitizer or debug overhead) with the CPU governor set to `performance` on quiet machines (`< 1%` CPU busy before runs). `tsdbd` version `0.11.0`.

| Label | CPU model | Topology | SIMD / ISA flags | Memory | OS / Kernel | Scratch storage |
|---|---|---|---|---|---|---|
| **Zen 4** | AMD Ryzen 9 7950X | 1 socket × 16 cores × 2 threads (32 logical CPUs) | `ssse3`, `avx2`, `bmi2`, `avx512f/dq/bw/vl`, `avx512_vbmi2`, `gfni` (`avx512` agg) | 61 GB | Ubuntu 26.04.1 LTS / Linux 7.0.0 | NVMe SSD (LUKS + ext4, 250 GB free) |
| **Raptor Lake** | Intel Core i5-13400 | 1 socket × 10 cores (6P+4E) / 16 logical CPUs | `ssse3`, `avx2`, `bmi2`, `avx_vnni`, `gfni` (`avx2` agg) | 31 GB | Ubuntu 26.04.1 LTS / Linux 7.0.0 | NVMe SSD (LUKS + ext4, 1.5 TB free) |
| **Skylake-SP** | Intel Xeon Gold 6148 | 2 sockets × 20 cores × 2 threads (80 logical CPUs) | `ssse3`, `avx2`, `bmi2`, `avx512f/dq/bw/vl` (`avx2` agg) | 376 GB | AlmaLinux 10.3 / Linux 6.12.0 | Non-rotating SSD (XFS, 194 GB free) |
| **Broadwell** | Intel Xeon E5-2697 v4 | 2 sockets × 18 cores × 2 threads (72 logical CPUs) | `ssse3`, `avx2`, `bmi2` (`avx2` agg) | 503 GB | AlmaLinux 10.3 / Linux 6.12.0 | Non-rotating SSD (XFS, 33 GB free) |

---

## Run provenance and anomalies

The 2026-11-29 collection ran across two commits as bugs surfaced during measurement:

1. **Cluster runs (`cluster-*` at `5a1c83af` vs `cluster2-*` at `c1f262e6`):**
   - `cluster-replicas3` and the first `cluster-ec*` pass (`4+2`, `8+2`, `8+4`, `16+4`) ran at `5a1c83af`. In that pass, degraded EC reads (`1-down` and `m-down` at 1 connection) dropped to `2.7–9.0 q/s` across all four machines because `chunksrv_call_kind` gave every down stripe member a fresh 200 ms reconnect grace on every object open.
   - Commit `c1f262e6` (*Stop degraded EC reads paying a reconnect grace per object open*) fixed that timer, and `cluster2-ec*` re-ran all four EC modes (`4+2`, `8+2`, `8+4`, `16+4`) on all four machines. `cluster-replicas3` was not affected and serves as the `replicas=3` baseline.
2. **Incomplete repetitions on Broadwell (`n = 4` instead of `5`):**
   - On Broadwell (`33 GB` free on scratch), repetition 1 of 5 timed out in `wait_ec_settled` (`backlog=1`) in four runs: `cluster-ec42` (`ec=33 stats=33 backlog=1`), `cluster-ec82` (`ec=27 stats=31 backlog=1`), `cluster-ec84` (`ec=27 stats=31 backlog=1`), and `cluster2-ec42` (`ec=30 stats=30 backlog=1`). Those four runs report `n = 5` for `cluster-load` and `n = 4` for post-settle metrics (`rc = 1`). All other Broadwell runs (`cluster-replicas3`, `cluster-ec164`, `cluster2-ec82`, `cluster2-ec84`, `cluster2-ec164`) completed all 5 repetitions cleanly (`rc = 0`).
3. **Single-server `tier-bench` orphan-sweep race (`5a1c83af`, fixed in `748154de`):**
   - All four machines ran `tier-bench` at commit `5a1c83af`. At `5a1c83af`, `ecgc_open_sweep` shared directory file offsets across concurrent `fdopendir(dup(dirfd))` scans, causing the 100,000-object orphan sweep check to miss entries and exit 1 before the `digest` and `cold` sections ran.
   - **Zen 4:** `tier-1..4` exited 1 at the 100k sweep (`swept=99854/100000` in `tier-1`), while `tier-5` passed (`rc=0`). Thus `settle`, `reencode`, and `10k sweep` have `n = 5`, while `100k sweep`, `digest`, and `cold` have `n = 1`.
   - **Skylake-SP:** All five `5a1c83af` runs (`tier-*.5a1c.out`) exited 1 at the 100k sweep (`swept=98170/100000` in `tier-1.5a1c`), so Skylake-SP has `n = 5` for `settle`, `reencode`, and `10k sweep`, and no `100k sweep`, `digest`, or `cold` data. A re-run window at `748154de` (`W4.log`) started without completing before the bundle was collected.
   - **Raptor Lake and Broadwell:** All 5 `5a1c83af` `tier-1..5` runs passed (`n = 5` for all sections).

---

## 1. Erasure codec throughput (`ec-bench`)

Single-core Reed-Solomon (`GF(2^8)`) throughput measured by `build/ec-bench --rounds 7 --ms 300` in **MB/s of the stripe's data (`k × shard`)**. `build/test_rs` passed on all four machines (`12` configs / `318,000` patterns on Zen 4, `6` / `159,000` on Raptor Lake, `9` / `238,500` on Skylake-SP, `5` / `132,500` on Broadwell).

Each kernel computes up to four parity shards in registers per pass over `8 KiB` column tiles (`src/ec`). At `1 MiB` shards, `4+2` and `8+2` mostly fit CPU caches; at `4 MiB` shards (`12` to `20` shards = `48` to `80 MiB`), every stripe streams from main memory.

### 1 MiB per shard (encode / decode / rebuild-plan, MB/s, 1 core)

| Geometry | CPU | `base ssse3` | `v3 avx2` | `v3 gfni256` | `v4 avx512` | `v4 gfni256` | `v4 gfni512` |
|---|---|---:|---:|---:|---:|---:|---:|
| **4+2** | Zen 4 | 20,493 / 20,422 / 20,515 | 37,586 / 37,300 / 37,539 | 67,334 / 67,857 / 68,242 | 52,809 / 54,199 / 54,294 | 66,803 / 67,935 / 68,412 | **80,253 / 86,571 / 86,795** |
| | Raptor Lake | 15,954 / 15,880 / 15,891 | 27,634 / 27,520 / 27,647 | **42,582 / 42,565 / 42,644** | — | — | — |
| | Skylake-SP | 8,552 / 8,537 / 8,576 | 13,486 / 13,315 / 13,396 | — | **16,512 / 17,401 / 17,459** | — | — |
| | Broadwell | 7,837 / 7,825 / 7,860 | **12,339 / 12,359 / 12,412** | — | — | — | — |
| **8+2** | Zen 4 | 20,771 / 21,386 / 21,094 | 37,798 / 37,969 / 37,865 | 78,144 / 78,224 / 78,751 | 53,615 / 54,174 / 54,277 | 77,892 / 77,955 / 78,367 | **105,596 / 104,347 / 105,257** |
| | Raptor Lake | 16,707 / 16,864 / 16,892 | 26,334 / 26,909 / 26,878 | **51,019 / 51,697 / 51,657** | — | — | — |
| | Skylake-SP | 7,446 / 7,259 / 7,283 | 14,214 / 13,989 / 14,049 | — | **17,604 / 18,569 / 18,604** | — | — |
| | Broadwell | 7,467 / 7,466 / 7,482 | **15,291 / 15,293 / 15,348** | — | — | — | — |
| **8+4** | Zen 4 | 12,154 / 12,323 / 12,353 | 20,463 / 20,414 / 20,385 | 41,253 / 42,289 / 42,353 | 27,582 / 27,518 / 27,614 | 41,228 / 42,457 / 42,549 | **57,423 / 60,733 / 60,922** |
| | Raptor Lake | 9,695 / 9,721 / 9,722 | 16,021 / 16,179 / 16,232 | **33,192 / 33,038 / 33,015** | — | — | — |
| | Skylake-SP | 4,552 / 4,700 / 4,707 | 7,849 / 7,296 / 7,340 | — | **13,370 / 12,962 / 13,127** | — | — |
| | Broadwell | 4,458 / 4,553 / 4,597 | **8,138 / 8,125 / 8,142** | — | — | — | — |
| **16+4** | Zen 4 | 12,640 / 12,652 / 12,708 | 20,453 / 20,426 / 20,490 | 43,005 / 42,806 / 43,055 | 27,599 / 27,574 / 27,706 | 42,655 / 42,363 / 42,651 | **55,914 / 56,364 / 57,011** |
| | Raptor Lake | 9,668 / 9,687 / 9,700 | 16,177 / 16,239 / 16,281 | **34,346 / 32,849 / 32,383** | — | — | — |
| | Skylake-SP | 5,231 / 5,206 / 5,215 | 8,171 / 7,671 / 7,869 | — | **14,728 / 14,338 / 14,386** | — | — |
| | Broadwell | 4,506 / 4,502 / 4,510 | **8,368 / 8,413 / 8,341** | — | — | — | — |

### 4 MiB per shard (encode / decode / rebuild-plan, MB/s, 1 core, memory-bound)

| Geometry | CPU | `base ssse3` | `v3 avx2` | `v3 gfni256` | `v4 avx512` | `v4 gfni256` | `v4 gfni512` |
|---|---|---:|---:|---:|---:|---:|---:|
| **8+4** | Zen 4 | 8,359 / 8,487 / 8,532 | 19,247 / 18,723 / 18,831 | 28,548 / 29,760 / 29,942 | 23,931 / 23,330 / 23,331 | 28,896 / 29,960 / 29,890 | **31,564 / 33,327 / 33,671** |
| | Raptor Lake | 8,803 / 8,895 / 8,926 | 14,465 / 15,935 / 15,966 | **24,499 / 25,070 / 25,088** | — | — | — |
| | Skylake-SP | 4,910 / 4,930 / 4,937 | 8,951 / 8,937 / 9,017 | — | **10,272 / 10,263 / 10,389** | — | — |
| | Broadwell | 3,804 / 3,796 / 3,802 | **7,311 / 7,540 / 7,798** | — | — | — | — |
| **16+4** | Zen 4 | 10,315 / 10,414 / 10,487 | 14,214 / 14,509 / 14,517 | 17,882 / 18,637 / 18,617 | 17,191 / 16,030 / 15,977 | 17,873 / 18,600 / 18,632 | **18,636 / 18,790 / 18,825** |
| | Raptor Lake | 9,697 / 9,709 / 9,720 | 16,241 / 16,321 / 16,329 | **28,435 / 27,639 / 27,654** | — | — | — |
| | Skylake-SP | 5,175 / 5,329 / 5,359 | 8,742 / 9,042 / 9,081 | — | **9,459 / 9,630 / 9,656** | — | — |
| | Broadwell | 4,305 / 4,307 / 4,302 | **7,114 / 7,290 / 7,287** | — | — | — | — |

Notes on `ec-bench`:
- `scalar` reference speeds (`base`): `2,578` (`4+2`) / `1,282 MB/s` (`8+4`) on Zen 4; `1,831` / `887 MB/s` on Raptor Lake; `959` / `466 MB/s` on Skylake-SP; `909` / `446 MB/s` on Broadwell.
- Every CPU clears the 8 GB/s per-core target (`EU1`, [design-cluster-data.md](design-cluster-data.md)) at `1 MiB` shards (`55.9 GB/s` on Zen 4 `gfni512`, `34.3 GB/s` on Raptor Lake `gfni256`, `14.7 GB/s` on Skylake-SP `avx512`, `8.37 GB/s` on Broadwell `avx2`), and reaches `7.1–28.4 GB/s` at `4 MiB` memory-bound `16+4`.
- On Zen 4, `v4 gfni512` is now the fastest kernel at every geometry (unlike the pre-tile numbers in [ec-bench.md](tasks/ec-bench.md)), matching `iso_gf256_mul_add`'s dispatch order (`gfni512 -> avx512 -> gfni256 -> avx2 -> ssse3`).

---

## 2. Cluster mode comparison (`replicas=3`, `4+2`, `8+2`, `8+4`, `16+4`)

Workload: `100` series × `1,000,000` points (`100,000,000` rows, `tsdb-bench` mixed 7-sensor dataset, float32 value + int64 timestamp = `12` raw bytes/row), loaded over 4 TCP connections (`1M` rows/batch) on **one machine** (`5` to `21` `tsdbd` processes, 2 chunk stores per node on EC modes, `--ec-settle-grace-s 1 --ec-settle-keep-s 5`, `dropcache` verified at `0.00%` resident across all cold runs).

`replicas=3` comes from `cluster-replicas3`; EC modes come from `cluster2-ec*` (commit `c1f262e6`). All means are over `n = 5` runs except Broadwell `ec=4+2` (`n = 5` load, `n = 4` post-settle).

### 2.1 Storage, network, settle, and digest (Zen 4 and Raptor Lake)

| Metric | CPU | `replicas=3` | `ec=4+2` | `ec=8+2` | `ec=8+4` | `ec=16+4` |
|---|---|---:|---:|---:|---:|---:|
| **Settled part (1 copy, `settle` size)** | all | — | `134.17–134.29 MiB` (`1.407–1.408 B/row`) | `134.17–134.24 MiB` (`1.407–1.408 B/row`) | `134.16–134.47 MiB` | `134.19–134.26 MiB` |
| **Steady-state settled disk** (derived from `1.407 B/row` + `0.75%` index) | all | `4.22 B/row` (`1.00x`, `2.84x` vs raw) | `2.14 B/row` (`0.51x`, `5.60x` vs raw) | `1.79 B/row` (`0.42x`, `6.70x` vs raw) | `2.16 B/row` (`0.51x`, `5.55x` vs raw) | `1.81 B/row` (`0.43x`, `6.62x` vs raw) |
| **Post-load disk (all nodes, incl. `keep_*`)** | Zen 4 | `10.334 B/row` (`1.00x`, `1.16x` raw) | `8.114 B/row` (`0.79x`, `1.48x` raw) | `7.752 B/row` (`0.75x`, `1.55x` raw) | `12.111 B/row` (`1.17x`, `0.99x` raw) | `11.734 B/row` (`1.14x`, `1.02x` raw) |
| | Raptor Lake | `10.324 B/row` (`1.00x`, `1.16x` raw) | `8.079 B/row` (`0.78x`, `1.49x` raw) | `7.695 B/row` (`0.75x`, `1.56x` raw) | `12.081 B/row` (`1.17x`, `0.99x` raw) | `11.752 B/row` (`1.14x`, `1.02x` raw) |
| **Peer network total** (`repl` + `chunk`, B/row) | Zen 4 | `4.078` (`4.078` + `0`) | `6.768` (`3.967` + `2.801`) | `6.773` (`3.959` + `2.814`) | `11.114` (`7.922` + `3.191`) | `10.894` (`7.897` + `2.997`) |
| | Raptor Lake | `3.921` (`3.921` + `0`) | `6.757` (`3.944` + `2.813`) | `6.716` (`3.923` + `2.792`) | `11.079` (`7.904` + `3.176`) | `10.918` (`7.911` + `3.007`) |
| **Cluster load (4 conns, M rows/s)** | Zen 4 | `23.78` | `20.76` | `23.52` | `16.59` | `22.71` |
| | Raptor Lake | `22.17` | `22.65` | `22.88` | `20.37` | `20.83` |
| **Settle throughput (MiB/s)** | Zen 4 | — | `104.1` | `106.4` | `79.3` | `96.2` |
| | Raptor Lake | — | `106.7` | `151.0` | `93.4` | `96.2` |
| **Settle fence p50 / p99 / max (ms)** | Zen 4 | — | `13.6 / 33.4 / 35.6` | `13.6 / 24.3 / 28.0` | `14.8 / 40.3 / 88.5` | `15.4 / 27.1 / 29.8` |
| | Raptor Lake | — | `14.2 / 23.9 / 26.1` | `13.4 / 23.3 / 27.4` | `16.5 / 30.6 / 39.7` | `16.3 / 30.1 / 35.4` |
| **Logical digest cost (s/GiB / MiB/s)** | Zen 4 | — | `5.035 / 203.4` | `5.059 / 202.4` | `5.163 / 198.4` | `5.165 / 198.3` |
| | Raptor Lake | — | `6.574 / 155.8` | `6.475 / 158.2` | `6.559 / 156.1` | `6.550 / 156.4` |

### 2.2 Storage, network, settle, and digest (Skylake-SP and Broadwell)

| Metric | CPU | `replicas=3` | `ec=4+2` | `ec=8+2` | `ec=8+4` | `ec=16+4` |
|---|---|---:|---:|---:|---:|---:|
| **Post-load disk (all nodes, incl. `keep_*`)** | Skylake-SP | `10.313 B/row` (`1.00x`, `1.16x` raw) | `8.138 B/row` (`0.79x`, `1.47x` raw) | `7.847 B/row` (`0.76x`, `1.53x` raw) | `12.293 B/row` (`1.19x`, `0.98x` raw) | `11.986 B/row` (`1.16x`, `1.00x` raw) |
| | Broadwell | `10.323 B/row` (`1.00x`, `1.16x` raw) | `8.249 B/row` (`0.80x`, `1.45x` raw) | `7.891 B/row` (`0.76x`, `1.52x` raw) | `12.359 B/row` (`1.20x`, `0.97x` raw) | `11.956 B/row` (`1.16x`, `1.00x` raw) |
| **Peer network total** (`repl` + `chunk`, B/row) | Skylake-SP | `3.872` (`3.872` + `0`) | `6.796` (`3.983` + `2.813`) | `6.835` (`4.019` + `2.815`) | `11.254` (`8.060` + `3.194`) | `11.126` (`8.085` + `3.041`) |
| | Broadwell | `3.916` (`3.916` + `0`) | `6.895` (`4.044` + `2.851`) | `6.914` (`4.022` + `2.893`) | `11.381` (`8.092` + `3.289`) | `11.126` (`8.051` + `3.075`) |
| **Cluster load (4 conns, M rows/s)** | Skylake-SP | `9.88` | `9.46` | `9.28` | `6.88` | `6.68` |
| | Broadwell | `6.26` | `6.13` | `6.12` | `3.52` | `3.71` |
| **Settle throughput (MiB/s)** | Skylake-SP | — | `38.1` | `28.9` | `17.4` | `14.6` |
| | Broadwell | — | `12.5` | `12.5` | `7.75` | `8.30` |
| **Settle fence p50 / p99 / max (ms)** | Skylake-SP | — | `47.7 / 66.1 / 82.9` | `47.3 / 64.4 / 75.8` | `63.8 / 109.1 / 126.9` | `69.3 / 119.3 / 139.5` |
| | Broadwell | — | `11.5 / 54.7 / 115.0` | `11.2 / 379.1 / 705.7` | `18.2 / 112.8 / 733.6` | `15.9 / 104.8 / 244.1` |
| **Logical digest cost (s/GiB / MiB/s)** | Skylake-SP | — | `8.601 / 119.2` | `8.747 / 117.1` | `9.073 / 112.9` | `9.615 / 106.5` |
| | Broadwell | — | `10.509 / 97.5` | `10.855 / 94.4` | `11.198 / 91.5` | `11.883 / 86.2` |

Why post-load disk bytes in `bench-cluster.sh` are higher than steady-state settled disk bytes: `measure_disk_bytes` runs 1 second after settle finishes (inside the 30-minute `repl_retain_s` window), so it counts `keep_*` staged replication files (`~2.0 B/row` per log replica, i.e., `~6.0 B/row` for `m=2` and `~10.0 B/row` for `m=4`) alongside the settled chunks (`2.11 B/row` for `4+2`/`8+4`, `1.76 B/row` for `8+2`/`16+4`) and `.ec` indexes. Client-to-leader wire payload (`tsdbc-bench load` zstd batches) was `5.032 B/row` on Zen 4 / Raptor Lake (`2.38x` vs 12 B raw, `3.18x` vs 16 B RowBinary) and `5.069 B/row` on Skylake-SP / Broadwell (except Broadwell `cluster2-ec84`, where rep 1 had a batch retry at `5.275` for a 5-rep mean of `5.110 B/row`).

### 2.3 Query throughput and p50 latency (warm, cold, 1-down, m-down)

Each cell shows **queries/s / p50 latency (`us`)** over 3-second windows (one machine; statistics lookups excluded). Note on suite order: within each phase (`warm`, `cold`, `down1`, `downm`), `raw 3600` runs first, then `agg 300`, `agg 3600`, and `twa 3600`, so later queries in `cold` benefit from granules already warmed in `eccache` by earlier queries in that phase.

#### Zen 4 (Ryzen 9 7950X, 1 machine)

| Phase | Query | Conns | `replicas=3` | `ec=4+2` | `ec=8+2` | `ec=8+4` | `ec=16+4` |
|---|---|---:|---:|---:|---:|---:|---:|
| **warm** | `raw 3600` | 1 | `25,994 / 36` | `17,890 / 39` | `16,454 / 40` | `14,290 / 44` | `9,099 / 53` |
| | `raw 3600` | 32 | `226,265 / 135` | `222,224 / 137` | `228,915 / 134` | `225,919 / 136` | `228,535 / 134` |
| | `agg 300` (1d / 5m) | 1 | `13,831 / 71` | `13,320 / 73` | `13,260 / 73` | `12,993 / 73` | `12,502 / 74` |
| | `agg 300` (1d / 5m) | 32 | `90,657 / 332` | `86,608 / 346` | `86,838 / 345` | `86,406 / 346` | `85,470 / 350` |
| | `agg 3600` (7d / 1h) | 1 | `13,510 / 86` | `12,010 / 92` | `12,465 / 91` | `10,837 / 96` | `11,880 / 94` |
| | `agg 3600` (7d / 1h) | 32 | `67,143 / 412` | `61,903 / 444` | `62,388 / 444` | `59,021 / 473` | `60,567 / 461` |
| | `twa 3600` (7d / 1h) | 1 | `5,887 / 137` | `5,430 / 146` | `5,614 / 146` | `4,600 / 224` | `5,279 / 174` |
| | `twa 3600` (7d / 1h) | 32 | `11,784 / 2,245` | `11,512 / 2,332` | `11,577 / 2,320` | `11,226 / 2,379` | `11,380 / 2,400` |
| **cold** | `raw 3600` | 1 | `23,076 / 39` | `8,827 / 44` | `7,167 / 55` | `6,906 / 54` | `4,530 / 115` |
| | `raw 3600` | 32 | `197,709 / 153` | `219,936 / 138` | `230,182 / 133` | `229,248 / 134` | `217,363 / 142` |
| | `agg 300` (1d / 5m) | 1 | `10,809 / 82` | `12,771 / 75` | `12,228 / 78` | `12,687 / 72` | `11,989 / 73` |
| | `agg 3600` (7d / 1h) | 1 | `4,732 / 182` | `12,205 / 91` | `12,538 / 91` | `10,819 / 96` | `11,854 / 94` |
| | `twa 3600` (7d / 1h) | 1 | `1,278 / 394` | `5,512 / 144` | `5,630 / 146` | `4,600 / 225` | `5,232 / 175` |
| **1-down** | `raw 3600` | 1 | `23,834 / 39` | `7,324 / 66` | `2,756 / 208` | `2,643 / 223` | `2,125 / 297` |
| | `raw 3600` | 32 | `208,737 / 146` | `227,507 / 135` | `231,873 / 132` | `225,850 / 136` | `215,814 / 142` |
| | `agg 300` (1d / 5m) | 1 | `10,964 / 82` | `12,614 / 75` | `10,120 / 77` | `9,758 / 77` | `8,892 / 75` |
| | `agg 3600` (7d / 1h) | 1 | `4,725 / 182` | `12,367 / 91` | `12,436 / 92` | `10,816 / 96` | `11,813 / 94` |
| | `twa 3600` (7d / 1h) | 1 | `1,272 / 395` | `5,547 / 143` | `5,636 / 146` | `4,612 / 225` | `5,230 / 175` |
| **m-down** | `raw 3600` | 1 | `24,425 / 38` | `3,617 / 179` | `2,081 / 233` | `1,606 / 289` | `1,001 / 354` |
| | `raw 3600` | 32 | `207,733 / 146` | `229,907 / 133` | `230,090 / 134` | `224,361 / 136` | `222,693 / 137` |
| | `agg 300` (1d / 5m) | 1 | `11,156 / 80` | `10,929 / 77` | `8,211 / 81` | `6,397 / 83` | `2,911 / 91` |
| | `agg 3600` (7d / 1h) | 1 | `4,713 / 182` | `12,271 / 91` | `12,341 / 92` | `10,617 / 96` | `11,215 / 95` |
| | `twa 3600` (7d / 1h) | 1 | `1,273 / 395` | `5,509 / 144` | `5,607 / 146` | `4,569 / 227` | `5,222 / 176` |

#### Raptor Lake, Skylake-SP, and Broadwell (`raw 3600` and `agg 300` summary, 1 machine)

| CPU | Phase | Query (conns) | `replicas=3` | `ec=4+2` | `ec=8+2` | `ec=8+4` | `ec=16+4` |
|---|---|---|---:|---:|---:|---:|---:|
| **Raptor Lake** | warm | `raw 3600` (1 / 32) | `28,510` / `230,887` | `20,876` / `228,466` | `19,941` / `228,210` | `16,731` / `227,839` | `9,982` / `225,841` |
| | cold | `raw 3600` (1 / 32) | `22,843` / `192,801` | `11,441` / `229,174` | `10,120` / `228,549` | `8,591` / `226,902` | `5,628` / `225,515` |
| | 1-down | `raw 3600` (1 / 32) | `23,104` / `188,310` | `11,434` / `228,964` | `3,426` / `226,955` | `3,290` / `227,056` | `2,579` / `223,614` |
| | m-down | `raw 3600` (1 / 32) | `23,344` / `189,289` | `4,451` / `228,333` | `2,465` / `226,984` | `1,882` / `225,944` | `1,181` / `222,577` |
| | warm | `agg 300` (1 / 32) | `13,059` / `48,449` | `12,673` / `46,697` | `12,558` / `46,260` | `12,369` / `46,139` | `11,730` / `45,430` |
| **Skylake-SP** | warm | `raw 3600` (1 / 32) | `6,657` / `151,140` | `2,530` / `156,229` | `1,941` / `155,854` | `2,096` / `155,041` | `2,728` / `155,000` |
| | cold | `raw 3600` (1 / 32) | `5,749` / `167,394` | `1,586` / `155,596` | `1,319` / `156,010` | `1,397` / `155,392` | `1,793` / `152,285` |
| | 1-down | `raw 3600` (1 / 32) | `5,193` / `165,949` | `1,627` / `156,314` | `864` / `155,477` | `924` / `156,211` | `1,087` / `157,829` |
| | m-down | `raw 3600` (1 / 32) | `4,542` / `166,142` | `1,363` / `158,209` | `704` / `154,899` | `681` / `154,467` | `482` / `140,840` |
| | warm | `agg 300` (1 / 32) | `5,534` / `40,268` | `4,330` / `39,981` | `3,568` / `39,767` | `3,376` / `40,000` | `3,608` / `39,630` |
| **Broadwell** | warm | `raw 3600` (1 / 32) | `7,589` / `192,363` | `2,007` / `192,852` | `1,673` / `195,065` | `1,696` / `192,560` | `1,783` / `193,361` |
| | cold | `raw 3600` (1 / 32) | `6,094` / `180,266` | `634` / `193,692` | `586` / `194,489` | `595` / `194,867` | `607` / `191,045` |
| | 1-down | `raw 3600` (1 / 32) | `4,735` / `183,618` | `619` / `195,300` | `346` / `192,663` | `347` / `191,105` | `368` / `177,463` |
| | m-down | `raw 3600` (1 / 32) | `4,549` / `184,410` | `428` / `191,371` | `258` / `186,617` | `215` / `178,001` | `159` / `144,949` |
| | warm | `agg 300` (1 / 32) | `5,385` / `45,759` | `3,040` / `45,941` | `2,410` / `44,701` | `2,659` / `44,663` | `2,486` / `45,929` |

#### Degraded EC read fix (`cluster-*` at `5a1c83af` vs `cluster2-*` at `c1f262e6`, `raw 3600` 1 conn, q/s)

| CPU | `4+2` 1-down | `4+2` m-down | `8+2` 1-down | `8+2` m-down | `8+4` 1-down | `8+4` m-down | `16+4` 1-down | `16+4` m-down |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Zen 4** (`5a1c83af -> c1f262e6`) | `8.97 -> 7,324` | `4.24 -> 3,617` | `6.31 -> 2,756` | `4.60 -> 2,081` | `6.25 -> 2,643` | `3.59 -> 1,606` | `8.01 -> 2,125` | `4.05 -> 1,001` |
| **Broadwell** (`5a1c83af -> c1f262e6`) | `7.84 -> 619` | `3.26 -> 428` | `6.36 -> 346` | `3.54 -> 258` | `5.90 -> 347` | `2.69 -> 215` | `6.59 -> 368` | `2.87 -> 159` |

### 2.4 1-node rebuild vs foreground queries and durable cluster inserts

`rebuild` stops one node and marks it `OUT` (`1-node` stripe position rebuild onto spare for EC; full log replica snapshot for `replicas=3`) while 4 connections issue continuous raw queries (`0` errors in all runs). `durable insert` runs synchronous WAL-synced inserts across 200 series (`2` s per batch:conns pair).

| Metric | CPU | `replicas=3` | `ec=4+2` | `ec=8+2` | `ec=8+4` | `ec=16+4` |
|---|---|---:|---:|---:|---:|---:|
| **1-node rebuild time (s)** | Zen 4 | `4.808` | `1.994` | `1.962` | `2.155` | `1.543` |
| | Raptor Lake | `5.016` | `1.964` | `1.937` | `2.167` | `2.241` |
| | Skylake-SP | `4.994` | `2.014` | `1.679` | `1.985` | `1.988` |
| | Broadwell | `6.088` | `2.708` | `2.105` | `1.997` | `2.300` |
| **Foreground p99 (before / during / after, us)** | Zen 4 | `80.0 / 81.4 / 76.6` | `62.8 / 57.0 / 58.4` | `61.8 / 57.6 / 56.6` | `63.6 / 61.2 / 58.4` | `65.6 / 63.2 / 67.2` |
| | Raptor Lake | `151.0 / 154.8 / 150.6` | `91.2 / 94.2 / 91.6` | `91.4 / 94.6 / 92.0` | `91.2 / 93.4 / 92.0` | `91.6 / 94.8 / 93.0` |
| | Skylake-SP | `311.0 / 306.2 / 307.8` | `244.8 / 244.4 / 251.2` | `239.8 / 238.8 / 241.4` | `241.2 / 233.4 / 238.4` | `231.4 / 220.0 / 226.2` |
| | Broadwell | `375.0 / 374.4 / 370.8` | `315.8 / 320.2 / 318.8` | `314.4 / 317.2 / 316.0` | `314.4 / 321.0 / 320.2` | `308.8 / 301.8 / 311.8` |
| **Insert 1 row/call, 1 conn (rows/s / p50 ms)** | Zen 4 | `992 / 0.919` | `1,009 / 0.914` | `1,179 / 0.796` | `1,123 / 0.817` | `1,092 / 0.808` |
| | Raptor Lake | `1,240 / 0.748` | `1,178 / 0.748` | `1,156 / 0.749` | `881 / 1.081` | `900 / 1.140` |
| | Skylake-SP | `252 / 3.937` | `251 / 3.949` | `253 / 3.910` | `227 / 4.260` | `239 / 4.059` |
| | Broadwell | `940 / 1.050` | `921 / 1.062` | `943 / 1.043` | `790 / 1.224` | `815 / 1.174` |
| **Insert 1 row/call, 16 conns (rows/s)** | Zen 4 | `5,903` | `5,913` | `5,915` | `5,464` | `5,484` |
| | Raptor Lake | `6,041` | `6,019` | `5,824` | `5,775` | `5,992` |
| | Skylake-SP | `2,514` | `2,426` | `2,497` | `1,712` | `1,799` |
| | Broadwell | `9,030` | `9,225` | `9,172` | `6,628` | `6,673` |
| **Insert 100 rows/call, 4 conns (rows/s)** | Zen 4 | `83,519` | `124,947` | `136,281` | `131,913` | `130,537` |
| | Raptor Lake | `69,831` | `134,107` | `133,433` | `132,512` | `136,415` |
| | Skylake-SP | `55,807` | `54,173` | `56,092` | `38,347` | `41,309` |
| | Broadwell | `23,481` | `188,595` | `191,552` | `134,240` | `132,439` |
| **Insert 1,000 rows/call, 4 conns (rows/s / p50 ms)** | Zen 4 | `1.201 M / 2.688` | `1.312 M / 2.693` | `1.296 M / 2.702` | `1.227 M / 2.757` | `1.203 M / 2.787` |
| | Raptor Lake | `1.339 M / 2.640` | `1.356 M / 2.617` | `1.295 M / 2.635` | `1.253 M / 2.679` | `1.288 M / 2.668` |
| | Skylake-SP | `360 K / 7.720` | `478 K / 6.887` | `488 K / 6.721` | `369 K / 10.371` | `379 K / 10.176` |
| | Broadwell | `1.294 M / 2.468` | `1.200 M / 2.609` | `1.195 M / 2.622` | `922 K / 3.616` | `924 K / 3.586` |
| **Insert 10,000 rows/call, 4 conns (rows/s)** | Zen 4 | `7.009 M` | `6.839 M` | `6.836 M` | `6.340 M` | `6.140 M` |
| | Raptor Lake | `6.914 M` | `6.878 M` | `6.947 M` | `6.047 M` | `6.096 M` |
| | Skylake-SP | `2.856 M` | `2.643 M` | `2.462 M` | `1.810 M` | `1.949 M` |
| | Broadwell | `2.314 M` | `2.261 M` | `2.242 M` | `1.538 M` | `1.539 M` |

---

## 3. Single-server local tier benchmarks (`tier-bench`)

`build/tier-bench` measures settle, re-encode, orphan sweep, digest, and cold-decode behavior ([tools/tier-bench.c](../tools/tier-bench.c), [tier.md](tier.md)) over 5 repetitions at commit `5a1c83af` across all four machines (`tier-1..5.out`).

> **Shim caveat:** Without `--hdd PATH`, `tier-bench` runs cold decode queries over `outagefs` (`slow=4 ms`, `rate=150 MB/s`) and labels every row **shim, not hardware**. The `cold` numbers below measure read counts (`reads` / `misses`) and prefetch reduction (`pf_used`), not real HDD latency.

| Section | Metric | Zen 4 | Raptor Lake | Skylake-SP | Broadwell |
|---|---|---:|---:|---:|---:|
| **Settle** (`132.98 MiB` input, warm cache) | `1+1` (`MiB/s` / `CPU s/GiB`) | `448.3 / 0.789` | `461.1 / 0.774` | `255.2 / 1.130` | `36.85 / 2.069` |
| | `2+1` (`MiB/s` / `CPU s/GiB`) | `469.5 / 0.689` | `490.2 / 0.676` | `246.1 / 1.037` | `45.08 / 1.751` |
| | `4+2` (`MiB/s` / `CPU s/GiB`) | `357.8 / 0.746` | `377.7 / 0.705` | `169.1 / 1.229` | `45.23 / 2.004` |
| | `1+0` (`MiB/s` / `CPU s/GiB`) | `733.8 / 0.478` | `754.2 / 0.473` | `404.1 / 0.712` | `74.07 / 1.213` |
| **Settle peak memory** | `4+2` (`RSS` / `anon MiB`) | `141.7 / 3.35` | `141.7 / 3.34` | `141.4 / 3.28` | `141.5 / 3.36` |
| **Re-encode** (`4+2`, 4 objs -> 1, `80.64 MiB`) | `MiB/s` / `CPU s/GiB` | `40.98 / 20.06` | `36.45 / 26.02` | `26.81 / 36.27` | `14.28 / 42.48` |
| | `RSS` / `anon MiB` | `176.4 / 164.9` | `177.2 / 164.9` | `178.1 / 164.8` | `178.4 / 164.8` |
| **Orphan sweep** | `10,000` objs (`ms` / `objs/s`) | `46.17 / 216,600` | `29.21 / 342,400` | `44.72 / 223,600` | `47.59 / 210,300` |
| | `100,000` objs (`ms` / `objs/s`) | `581.1 / 172,100` *(n=1)* | `269.3 / 371,300` | *(failed `5a1c83af`)* | `441.5 / 226,700` |
| **Digest** (`132.9 MiB` read) | unlimited (`MiB/s` / `CPU s/GiB`) | `1,262 / 0.292` *(n=1)* | `1,250 / 0.333` | — | `207.4 / 0.944` |
| | `64 MiB/s` cap (`MiB/s` / `CPU s/GiB`) | `64.01 / 0.550` *(n=1)* | `63.96 / 0.530` | — | `63.40 / 1.342` |
| **Cold decode** (`4+2`, 116d hourly, **shim**) | `1` series, prefetch off (`ms` / `reads`) | `9,761 / 464` *(n=1)* | `9,646 / 464` | — | `10,101 / 464` |
| | `1` series, prefetch on (`ms` / `reads` / `pf`) | `8,778 / 232 / 232` *(n=1)* | `8,679 / 232 / 232` | — | `9,109 / 232 / 232` |
| | `100` series, prefetch off (`ms` / `reads`) | `125,319 / 46,400` *(n=1)* | `126,679 / 46,400` | — | `127,091 / 46,400` |
| | `100` series, prefetch on (`ms` / `reads` / `pf`) | `112,734 / 23,200 / 23,200` *(n=1)* | `114,027 / 23,200 / 23,200` | — | `114,014 / 23,200 / 23,200` |

Notes on `tier-bench`:
- Sequential granule prefetch (`prefetch on`) cuts cold store `reads` and `misses` in half (`464 -> 232` for 1 series, `46,400 -> 23,200` for 100 series) and reduces `outagefs` shim wall time by `~10%`.
- Settling `132.98 MiB` keeps anonymous memory to `2.1–4.1 MiB` (file-backed `mmap` accounts for the `~142 MiB` peak RSS).
- Broadwell's scratch volume (`XFS` on non-rotating storage with `33 GB` free) has much slower `fsync` / writeback throughput for small chunk files (`37–74 MiB/s` tier settle vs `358–754 MiB/s` on Zen 4 / Raptor Lake NVMe; `207 MiB/s` unlimited digest vs `1,250–1,262 MiB/s`).
