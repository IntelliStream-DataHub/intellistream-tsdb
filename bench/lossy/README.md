# Lossy compression measurements (Track L0)

Track L0 of `docs/design-lossy.md` (§5.9, §9, §14 O1–O4): read-only experiments with **no engine changes**,
measuring today's lossless baseline side by side with error-bounded quantization (absolute steps and mantissa
truncation), store-on-change, deadband, swinging door, dividing-step probe behavior, summary granule entry size,
columnar WAL size, whole-database storage, and cluster peer replication traffic.

## Tools

- `tools/quant_ref.h`: reference scalar quantizer (`qr_quant_f32` / `qr_quant_f64`) mirroring `src/codec.c` and
  `src/codec_typed.c` scale tables, rebuild rules, `|k|` limits, round-to-nearest under `fp_nearest()`, `+0.0` zero
  normalization, NaN/Inf preservation, plus exact-bound verification, block inspection, and store-on-change /
  deadband / swinging-door filters.
- `build/codec-bench --quantize STEP | --mantissa M [--merge] [--file F]`: float32 codec comparison on quantized
  streams, reporting bits/value, dominant codec, decimal exceptions, and largest observed error.
- `build/type-bench --quantize STEP | --mantissa M [--merge] [--file F float32|float64]`: float32/float64 AUTO
  codec comparison with exception counts and error bounds.
- `build/tsdb-bench --lossy | --quantize STEP | --mantissa M`: whole-database benchmark (and `--export`) with
  per-kind sensible steps or a uniform quantization spec.
- `tools/bench-cluster.sh --lossy`: runs the cluster benchmark on quantized exported rows to measure peer
  replication bytes/row and cluster disk bytes/row.
- `build/lossy-bench`: runs `--self-test`, `--datasets`, `--hydraulic DIR`, `--dividing-probe`,
  `--summary-entries`, and `--wal`.
- `bench/lossy/run.sh`: orchestrates the entire L0 suite.

## How to reproduce

```sh
# Optional: download and convert the UCI hydraulic rig dataset (see bench/hydraulic/README.md)
bench/hydraulic/get.sh /var/tmp/hydraulic
python3 -I bench/hydraulic/convert.py /var/tmp/hydraulic /var/tmp/hydraulic/series

# Run the full L0 comparison suite (5 seeds/repetitions)
bench/lossy/run.sh --hydraulic /var/tmp/hydraulic/series --reps 5
```

## Results (2026-12-18, commit `a93464f6`, `CODEC_MERGE`)

All 186 quantizer specs (73 float32, 113 float64) passed `--self-test`: 0 bound violations, 0 idempotence
violations, 0 `-0.0` violations, 0 NaN/Inf mutations, 0 decimal scale exceptions (including zero-crossing blocks),
exact monotonicity, rounding-mode invariance across all 4 IEEE-754 modes, and verified deadband / swinging-door
reconstruction bounds.

### 1. Synthetic sensors (`tools/datasets.h`, N = 524,288, mean of 5 seeds)

#### Float32 — absolute steps (value bits/value)

| dataset | lossless | step=1 | step=1e-1 | step=1e-2 | step=1e-3 | step=1e-4 | sensible step (val b/v, codec, scale_exc) |
|---|---:|---:|---:|---:|---:|---:|---|
| hdd_temp | 0.88 | 0.26 | 0.88 | 0.88 | 0.88 | 0.88 | `2^-1`: **0.41** (dict, exc=0, max_err=0.2) |
| cpu_temp | 3.05 | 0.91 | 3.05 | 3.05 | 3.05 | 3.05 | `1`: **0.91** (dec-bp, exc=0, max_err=0.5) |
| tank_bar | 1.81 | 0.03 | 0.08 | 0.31 | 1.81 | 1.81 | `0.01`: **0.31** (dec-bp, exc=0, max_err=0.005) |
| tank_psi | 17.50 | 0.11 | 0.37 | 2.21 | 5.72 | 9.60 | `0.01`: **2.21** (dec-bp, exc=0, max_err=0.005) |
| vibration | 14.03 | 0.54 | 3.99 | 7.05 | 11.02 | 14.16 | `2^-9`: **10.02** (dec-bp, exc=0, max_err=0.0009766) |
| flow_rate | 10.76 | 3.41 | 6.57 | 10.76 | 10.76 | 10.76 | `0.1`: **6.57** (dec-bp, exc=0, max_err=0.05) |
| flow_total | 1.76 | 0.28 | 0.41 | 1.17 | 1.76 | 1.76 | `0.01`: **1.17** (dec-bp, exc=0, max_err=0.005859) |
| random | 27.30 | 9.02 | 12.02 | 16.02 | 19.02 | 22.02 | `0.1`: **12.02** (dec-bp, exc=0, max_err=0.05) |

#### Float64 — absolute steps (value bits/value)

| dataset | lossless | step=1 | step=1e-1 | step=1e-2 | step=1e-3 | step=1e-4 | sensible step (val b/v, codec, scale_exc) |
|---|---:|---:|---:|---:|---:|---:|---|
| hdd_temp | 0.88 | 0.27 | 0.88 | 0.88 | 0.88 | 0.88 | `2^-1`: **0.39** (f64-dec, exc=0, max_err=0.2) |
| cpu_temp | 3.05 | 0.91 | 3.05 | 3.05 | 3.05 | 3.05 | `1`: **0.91** (f64-dec, exc=0, max_err=0.5) |
| tank_bar | 1.61 | 0.03 | 0.08 | 0.31 | 1.61 | 1.61 | `0.01`: **0.31** (f64-dec, exc=0, max_err=0.005) |
| tank_psi | 46.50 | 0.11 | 0.37 | 1.97 | 5.20 | 9.29 | `0.01`: **1.97** (f64-dec, exc=0, max_err=0.005) |
| vibration | 14.03 | 0.54 | 3.76 | 7.05 | 11.02 | 14.06 | `2^-9`: **10.02** (f64-dec, exc=0, max_err=0.0009766) |
| flow_rate | 10.75 | 3.37 | 6.44 | 10.75 | 10.75 | 10.75 | `0.1`: **6.44** (f64-dec, exc=0, max_err=0.05) |
| flow_total | 1.46 | 0.25 | 0.35 | 0.77 | 1.46 | 1.46 | `0.01`: **0.77** (f64-dec, exc=0, max_err=0.005) |
| random | 56.30 | 8.09 | 11.09 | 15.09 | 18.09 | 21.09 | `0.1`: **11.09** (f64-dec, exc=0, max_err=0.05) |

#### Mantissa truncation (`m = 8..20`, value bits/value)

| dataset | type | lossless | m=8 | m=10 | m=12 | m=14 | m=16 | m=18 | m=20 | codec @m=12 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| hdd_temp | f32 / f64 | 0.88 / 0.88 | 0.91 / 0.84 | 1.01 / 1.02 | 0.99 / 1.02 | 0.99 / 1.03 | 0.99 / 1.02 | 1.10 / 1.13 | 2.22 / 2.22 | dict |
| cpu_temp | f32 / f64 | 3.05 / 3.05 | 4.07 / 3.87 | 3.20 / 3.22 | 3.21 / 3.23 | 4.90 / 4.91 | 5.03 / 5.04 | 4.78 / 5.07 | 3.24 / 3.24 | dict |
| tank_bar | f32 / f64 | 1.81 / 1.61 | 1.73 / 1.69 | 2.05 / 2.10 | 2.13 / 2.27 | 2.67 / 2.81 | 3.07 / 3.07 | 3.19 / 3.16 | 2.75 / 2.79 | dict |
| tank_psi | f32 / f64 | 17.50 / 46.50 | 2.39 / 2.23 | 5.07 / 4.47 | 7.54 / 6.92 | 9.53 / 9.41 | 11.96 / 11.90 | 14.18 / 14.11 | 16.17 / 16.14 | dec-bp / f64-dec |
| vibration | f32 / f64 | 14.03 / 14.03 | 13.43 / 13.40 | 14.02 / 14.02 | 14.02 / 14.02 | 14.02 / 14.02 | 14.02 / 14.02 | 14.02 / 14.02 | 14.02 / 14.02 | dec-bp / f64-dec |
| flow_rate | f32 / f64 | 10.76 / 10.75 | 4.34 / 4.19 | 6.77 / 6.13 | 8.97 / 8.86 | 10.93 / 10.81 | 12.89 / 12.76 | 12.18 / 14.60 | 12.73 / 12.90 | dec-bp / f64-dec |
| flow_total | f32 / f64 | 1.76 / 1.46 | 0.07 / 0.07 | 0.13 / 0.13 | 0.18 / 0.16 | 0.29 / 0.25 | 0.46 / 0.30 | 0.70 / 0.37 | 1.28 / 0.55 | dec-bp / f64-dec |
| random | f32 / f64 | 27.30 / 56.30 | 13.69 / 13.69 | 17.08 / 17.08 | 18.92 / 18.92 | 20.09 / 20.09 | 22.31 / 22.31 | 26.22 / 26.19 | 27.28 / 27.29 | bytesplit / f32-wide |

#### Side-by-side total bits/original-row (`ts + val`, float32) at sensible bound `e = step/2`

| dataset | clock | step (e) | lossless tot (ts+val) | quantize tot (ts+val) | store-on-change (kept%, tot) | deadband e (kept%, tot) | swingdoor e (kept%, tot) |
|---|---|---|---:|---:|---:|---:|---:|
| hdd_temp | regular | 2^-1 (±0.25) | 0.90 (0.03+0.88) | **0.44** (0.49x) | 12.2%, 1.19 (1.32x) | 2.4%, 0.38 (0.42x) | 0.8%, 0.19 (0.21x) |
| cpu_temp | jitter | 1 (±0.5) | 9.14 (6.09+3.05) | **7.00** (0.77x) | 73.4%, 9.60 (1.05x) | 5.8%, 1.37 (0.15x) | 4.6%, 1.14 (0.13x) |
| tank_bar | jitter | 0.01 (±0.005) | 8.90 (7.09+1.81) | **7.40** (0.83x) | 43.5%, 6.85 (0.77x) | 1.1%, 0.23 (0.03x) | 0.0%, 0.01 (0.00x) |
| tank_psi | jitter | 0.01 (±0.005) | 24.58 (7.09+17.50) | **9.30** (0.38x) | 100.0%, 24.93 (1.01x) | 54.6%, 17.03 (0.69x) | 52.7%, 16.61 (0.68x) |
| vibration | regular | 2^-9 (±0.00098) | 14.05 (0.03+14.03) | **10.05** (0.72x) | 100.0%, 14.06 (1.00x) | 99.7%, 14.10 (1.00x) | 99.5%, 14.26 (1.01x) |
| flow_rate | jitter | 0.1 (±0.05) | 14.85 (4.09+10.76) | **10.66** (0.72x) | 97.3%, 16.40 (1.10x) | 95.8%, 16.38 (1.10x) | 95.4%, 16.38 (1.10x) |
| flow_total | jitter | 0.01 (±0.005) | 5.85 (4.09+1.76) | **5.26** (0.90x) | 100.0%, 5.85 (1.00x) | 100.0%, 5.85 (1.00x) | 1.2%, 0.41 (0.07x) |
| random | jitter | 0.1 (±0.05) | 31.38 (4.09+27.30) | **16.11** (0.51x) | 100.0%, 31.38 (1.00x) | 100.0%, 32.94 (1.05x) | 99.9%, 32.92 (1.05x) |

### 2. Real UCI hydraulic rig sensors (17 sensors + 6 psi variants, `CODEC_MERGE`)

Data credit: N. Helwig, E. Pignanelli, A. Schütze, ZeMA gGmbH (CC BY 4.0, IEEE I2MTC 2015).

| series | type | values | lossless val (tot) | -1 dec val (tot, codec) | -2 dec val | m=12 val | SOC (kept%, tot) | deadband -1d (kept%, tot) | swingdoor -1d (kept%, tot) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| PS1 | f32 / f64 | 13,230,000 | 6.68 / 6.34 | `0.1`: **2.68 / 2.43** (2.71 / 2.45) | `1`: **0.56 / 0.55** | 4.64 / 4.03 | 93.3%, 7.23 / 6.86 | 57.5%, 5.66 / 5.27 | 46.3%, 4.94 / 4.80 |
| PS1 psi | f32 / f64 | 13,230,000 | 7.00 / 7.18 | `0.1`: **6.97 / 6.86** (7.00 / 6.89) | `1`: **3.33 / 2.91** | 4.78 / 4.11 | 93.3%, 7.54 / 7.70 | 93.3%, 7.54 / 7.70 | 96.5%, 7.35 / 7.52 |
| PS2 | f32 / f64 | 13,230,000 | 7.39 / 7.33 | `0.01`: **6.54 / 6.24** (6.57 / 6.26) | `0.1`: **3.06 / 2.90** | 5.98 / 5.99 | 82.6%, 7.89 / 7.73 | 82.6%, 7.89 / 7.73 | 82.3%, 7.77 / 7.65 |
| PS2 psi | f32 / f64 | 13,230,000 | 7.03 / 7.40 | `0.01`: **9.92 / 9.67** (9.94 / 9.70) | `0.1`: **7.02 / 6.81** | 6.30 / 6.15 | 82.6%, 7.51 / 7.82 | 82.6%, 7.51 / 7.82 | 84.6%, 7.29 / 7.61 |
| PS3 | f32 / f64 | 13,230,000 | 5.41 / 5.74 | `0.01`: **4.96 / 4.42** (4.99 / 4.45) | `0.1`: **1.81 / 1.70** | 5.83 / 5.81 | 77.7%, 6.10 / 7.03 | 77.7%, 6.10 / 7.03 | 73.8%, 6.09 / 6.29 |
| PS3 psi | f32 / f64 | 13,230,000 | 5.44 / 5.59 | `0.01`: **5.45 / 5.48** (dict) | `0.1`: **5.35 / 5.03** | 5.91 / 5.89 | 77.7%, 6.14 / 6.23 | 77.7%, 6.14 / 6.23 | 83.5%, 5.74 / 5.85 |
| PS4 | f32 / f64 | 13,230,000 | 2.49 / 2.35 | `0.01`: **1.13 / 1.11** (dict) | `0.1`: **0.28 / 0.28** | 2.38 / 2.33 | 32.3%, 2.53 / 2.37 | 26.4%, 2.41 / 2.25 | 26.7%, 2.42 / 2.29 |
| PS4 psi | f32 / f64 | 13,230,000 | 2.70 / 2.85 | `0.01`: **2.51 / 2.50** (dict) | `0.1`: **1.33 / 1.31** | 2.34 / 2.31 | 32.3%, 2.79 / 2.96 | 32.3%, 2.79 / 2.96 | 33.0%, 2.71 / 2.89 |
| PS5 | f32 / f64 | 13,230,000 | 6.12 / 5.71 | `0.01`: **2.55 / 2.05** (2.58 / 2.07) | `0.1`: **0.48 / 0.47** | 5.16 / 4.71 | 98.0%, 6.36 / 5.93 | 85.2%, 6.28 / 5.61 | 54.7%, 4.94 / 4.61 |
| PS5 psi | f32 / f64 | 13,230,000 | 6.16 / 6.18 | `0.01`: **6.26 / 6.16** (dict) | `0.1`: **2.64 / 2.64** | 5.38 / 4.84 | 98.0%, 6.40 / 6.42 | 98.0%, 6.40 / 6.42 | 97.1%, 7.07 / 7.12 |
| PS6 | f32 / f64 | 13,230,000 | 6.14 / 5.77 | `0.01`: **2.59 / 2.10** (2.62 / 2.13) | `0.1`: **0.51 / 0.49** | 5.22 / 4.78 | 97.9%, 6.39 / 5.99 | 84.7%, 6.28 / 5.63 | 54.3%, 4.89 / 4.60 |
| PS6 psi | f32 / f64 | 13,230,000 | 6.18 / 6.19 | `0.01`: **6.28 / 6.18** (dict) | `0.1`: **2.70 / 2.70** | 5.40 / 4.92 | 97.9%, 6.44 / 6.45 | 97.9%, 6.44 / 6.45 | 97.1%, 7.08 / 7.13 |
| EPS1 | f32 / f64 | 13,230,000 | 2.49 / 2.44 | `1`: **1.47 / 1.35** (1.49 / 1.38) | `10`: **0.44 / 0.43** | 1.99 / 1.67 | 32.3%, 2.48 / 2.42 | 18.0%, 1.92 / 1.92 | 16.6%, 1.81 / 1.81 |
| FS1 | f32 / f64 | 1,323,000 | 10.88 / 10.91 | `0.01`: **6.99 / 6.96** (7.01 / 6.98) | `0.1`: **2.69 / 2.79** | 10.77 / 10.77 | 94.3%, 11.13 / 11.13 | 80.7%, 10.24 / 10.18 | 79.2%, 10.13 / 10.11 |
| FS2 | f32 / f64 | 1,323,000 | 6.83 / 6.33 | `0.01`: **3.20 / 3.03** (3.23 / 3.06) | `0.1`: **0.64 / 0.56** | 6.06 / 5.36 | 97.2%, 7.16 / 6.64 | 79.8%, 7.26 / 6.68 | 74.1%, 7.09 / 6.61 |
| TS1 | f32 / f64 | 132,300 | 5.91 / 6.59 | `0.01`: **4.49 / 4.07** (4.52 / 4.10) | `0.1`: **1.54 / 1.53** | 4.83 / 4.43 | 87.5%, 6.88 / 7.45 | 74.9%, 6.71 / 7.26 | 80.7%, 7.02 / 7.66 |
| TS2 | f32 / f64 | 132,300 | 5.66 / 5.99 | `0.01`: **4.05 / 3.79** (4.08 / 3.82) | `0.1`: **1.14 / 1.14** | 4.52 / 4.08 | 88.4%, 6.57 / 7.00 | 75.7%, 6.45 / 6.75 | 75.2%, 6.50 / 7.09 |
| TS3 | f32 / f64 | 132,300 | 5.01 / 5.05 | `0.01`: **3.73 / 3.56** (3.75 / 3.59) | `0.1`: **1.02 / 1.01** | 4.03 / 3.83 | 83.6%, 6.05 / 6.09 | 66.7%, 5.62 / 5.63 | 72.8%, 5.99 / 6.07 |
| TS4 | f32 / f64 | 132,300 | 5.03 / 5.29 | `0.01`: **3.59 / 3.39** (3.62 / 3.42) | `0.1`: **0.92 / 0.93** | 4.30 / 3.92 | 82.1%, 6.07 / 6.34 | 64.3%, 5.61 / 5.82 | 69.7%, 5.86 / 6.15 |
| VS1 | f32 / f64 | 132,300 | 6.77 / 6.21 | `0.01`: **2.79 / 2.73** (2.82 / 2.76) | `0.1`: **0.67 / 0.66** | 6.88 / 7.70 | 95.6%, 7.32 / 6.71 | 59.6%, 6.23 / 6.08 | 47.9%, 5.31 / 5.25 |
| CE | f32 / f64 | 132,300 | 10.28 / 10.29 | `0.01`: **6.32 / 5.88** (6.35 / 5.91) | `0.1`: **2.79 / 2.81** | 7.59 / 7.45 | 97.2%, 10.68 / 10.67 | 94.2%, 10.77 / 10.74 | 95.3%, 10.70 / 10.69 |
| CP | f32 / f64 | 132,300 | 6.28 / 5.48 | `0.01`: **2.34 / 2.33** (2.37 / 2.35) | `0.1`: **0.64 / 0.60** | 6.58 / 6.81 | 93.7%, 6.96 / 6.10 | 49.1%, 5.22 / 4.68 | 52.3%, 5.47 / 5.17 |
| SE | f32 / f64 | 132,300 | 8.74 / 8.74 | `0.01`: **6.58 / 6.58** (6.61 / 6.61) | `0.1`: **4.21 / 4.26** | 6.47 / 6.70 | 44.9%, 7.14 / 7.14 | 44.2%, 7.30 / 7.29 | 85.3%, 9.36 / 9.34 |

### 3. Dividing-step probe gate (Open question O2)

Tested all 16 dividing steps (`10^1..10^6`, `2^1..2^10`) in both float32 and float64 across 6 dynamics (8 granules = 65,536 values per case) by calling `decimal_bp_encode` / `f64_decimal_encode` directly (isolating the scale picker from `auto_pick`), separating three outcomes:
- **HIT / HIT-OTHER**: picker selected the dividing scale on all 8/8 granules (`HIT-OTHER` when `AUTO` chose a smaller non-decimal transform such as `alp_rd`).
- **GATE_MISS**: deltas fit in 32-bit zigzag at the dividing scale (`|Δk| < 2^31`), yet the picker missed because unscaled deltas at `e = 0` crossed `2^31` (`best >= 4.5` in `src/codec.c:505` or `best >= 48` in `src/codec_typed.c:1139`).
- **WIDE_DK**: even at the dividing scale `|Δk| >= 2^31`, so `f64_sample_cost` returns 64 and rejects the dividing scale regardless of the gate.

Results:
- **Float32**: **88 / 96 HIT (or HIT-OTHER)**, **8 / 96 GATE_MISS**, **0 / 96 WIDE_DK**. All 8 `GATE_MISS` cases are on `2^8..2^10` (the only float32 dividing steps whose `max_k × step` allows `|Δk| × step >= 2^31`): `walk(>2^31 u1)` misses on `2^9..2^10` (falling back to `bit-delta` at 11.5–12.5b vs 7.2b), and `wide-50%maxk` / `uniform-full` miss on `2^8..2^10`. All decimal steps `10^1..10^6` and `2^1..2^7` have **0 gate misses** (`wide-50%maxk` on `10^1, 10^2, 2^1..2^7` is `HIT-OTHER`: the picker hits 8/8, and `AUTO` picks smaller `alp_rd` at 5.9–6.0b).
- **Float64**: **49 / 96 HIT**, **15 / 96 GATE_MISS**, **32 / 96 WIDE_DK**. All 48 `smooth`, `medium`, and `large (±2000k)` cases hit 8/8. All 32 `wide-50%maxk` and `uniform-full` cases are `WIDE_DK` (relaxing the gate cannot help them). On `walk(>2^31 u1)` (multi-valued walk with occasional jumps crossing `2^31` in units of 1 while `|Δk| < 2^31`), **15 / 16 cases are `GATE_MISS`** (`10^1..10^6`, `2^2..2^10`), falling back to `bsplit64`/`gorilla64` at **12.4–27.3 bits/val** (vs 10.6b on `2^1` which hit).
- **Conclusion for O2 / L1**: On normal float32 and float64 walks (`|Δk| × step < 2^31`), the picker hits 100% of granules. Real gate misses occur when a float64 series (or float32 `2^8..2^10`) has occasional jumps crossing `2^31` in units of 1 while `|Δk| < 2^31`, costing ~5–17 bits/val; relaxing the `e = 0` width gate for dividing-scale probing in L1 (encoder-only, no format bump) would recover those 15 float64 and 8 float32 cases.

### 4. Summary granule entry size via `gix_encode` (Open question O3)

Note: each interval's row count is capped at 3,600 rows (so a 1-hour entry on 1 kHz `vibration` summarizes 3.6 s of data, while 1 Hz–0.017 Hz series summarize the full hour).

| scenario | type | series | entries | interval | rows/entry | stride B | total B/entry | break-even @9.3 b/r | break-even @4.5 b/r |
|---|---|---:|---:|---|---:|---:|---:|---:|---:|
| single `hdd_temp` (regular) | f32 | 1 | 2000 | 1h | 60 | 22 | **22.1** | 19 rows | 39 rows |
| single `cpu_temp` (jitter) | f32 | 1 | 2000 | 1h | 3600 | 38 | **38.1** | 33 rows | 68 rows |
| single `flow_rate` (jitter) | f32 | 1 | 2000 | 1h | 3600 | 39 | **39.1** | 34 rows | 69 rows |
| single `flow_rate` | f64 | 1 | 2000 | 1h | 3600 | 59 | **59.1** | 51 rows | 105 rows |
| single `tank_psi` | f64 | 1 | 2000 | 1h | 360 | 58 | **58.1** | 50 rows | 103 rows |
| 100 mixed series, 1h | f32 | 100 | 4800 | 1h | 2162 | 52 | **52.2** | 45 rows | 93 rows |
| 100 mixed series, 1h | f64 | 100 | 4800 | 1h | 2162 | 72 | **72.2** | 62 rows | 128 rows |
| 100 mixed series, 1m | f32 | 100 | 4800 | 1m | 532 | 49 | **49.2** | 42 rows | 87 rows |

### 5. Whole database, columnar WAL, and cluster peer replication (Open question O4)

Measured on AMD Ryzen 9 7950X (16 cores / 32 threads, AVX-512), tmpfs scratch (`--no-fsync` for `tsdb-bench`).

#### Whole database (`tsdb-bench --series 100 --points 1000000`, 100 M mixed rows, `n = 1`)

| type | mode | optimized B/row | storage MiB | ratio vs lossless | insert+gen M/s (`n = 1`) |
|---|---|---:|---:|---:|---:|
| float32 | lossless | **1.407** | 134.13 | 1.00x | 83.89 |
| float32 | lossy (per-kind) | **0.922** | 87.95 | **0.66x (-34.4%)** | 80.88 |
| float64 (widened) | lossless | **1.395** | 133.01 | 1.00x | 75.25 |
| float64 (widened) | lossy (per-kind) | **0.908** | 86.58 | **0.65x (-34.9%)** | 76.87 |

#### Columnar WAL (`src/memtable.c`, zstd level -1, 500k rows across 100 mixed series, `n = 1`)

| type | batch | lossless WAL B/row | quantized WAL B/row | ratio | saved |
|---|---:|---:|---:|---:|---:|
| float32 | 100 (row-oriented `WAL_KIND_ROWS`) | 20.320 | 20.320 | 1.00x | 0.0% |
| float32 | 1000 (columnar `WAL_KIND_COL` + zstd) | 5.764 | **4.724** | **0.82x** | **18.0%** |
| float64 | 100 (row-oriented `WAL_KIND_ROWS`) | 20.320 | 20.320 | 1.00x | 0.0% |
| float64 | 1000 (columnar `WAL_KIND_COL` + zstd) | 6.880 | **5.205** | **0.76x** | **24.3%** |

#### Cluster replication (`tools/bench-cluster.sh --mode replicas=3 --quick`, 5 nodes, `n = 1`)

| mode | peer total B/row | cluster disk B/row (3 replicas) | ratio vs lossless (peer / disk) |
|---|---:|---:|---:|
| lossless | **5.140** | 6.935 | 1.00x / 1.00x |
| lossy (per-kind) | **4.168** | 5.124 | **0.81x (-18.9%) / 0.74x (-26.1%)** |

## Key takeaways for Phase Q / E / D

1. **Absolute-step quantization** cuts value bits by **1.09x–2.68x** in float32 (up to 2.68x on `CP`, 2.40x on `PS5`; up to **2.79x** in float64 on `PS5`) at 1 decimal fewer and **2.1x–13x** at 2 decimals fewer across the 17 native hydraulic sensors, and crushes unrounded unit-converted float64 streams (`tank_psi` float64: **46.50 → 1.97 bits/val**, 23.6x).
2. **Quantization beats store-on-change, deadband, and swinging door on every native regular-clock hydraulic sensor** at the same error bound `e` (dropping rows breaks regular timestamp compression while leaving high-entropy values unrounded). On the synthetic set, deadband and swinging door win on very slow series (`hdd_temp` even on a regular clock, plus jittered `cpu_temp` and `tank_bar` where timestamps dominate), and swinging door alone wins on linearly ramping `flow_total` (0.41 vs 5.26 b/r; deadband keeps 100% and loses at 5.85).
3. **`--dry-run` is essential**: rounding finer than a unit-converted sensor's physical grid (`PS2 psi` at `0.01 psi` vs `0.0145 psi` native step) can *increase* size (`7.03 → 9.92` bits/val), and mantissa truncation hurts already-decimal series by breaking decimal encoding.
4. **Dividing-step probe gate (O2)**: direct picker testing shows **0 gate misses** on smooth/medium/large walks and all float32 decimal steps (`10^1..10^6`); real gate misses occur only when `|Δk| × step >= 2^31` while `|Δk| < 2^31` (15/16 float64 `walk(>2^31 u1)` cases costing ~5–17 bits/val, and 8 float32 `2^8..2^10` cases). Worth relaxing in L1 (encoder-only, no format bump) if wide-swinging dividing-step float64 series are needed.
5. **Summary granules** cost **49–52 B/entry** (f32) and **72 B/entry** (f64) in multi-series parts (break-even ~42–62 rows lossless, ~87–128 rows after quantization), confirming downsampling only pays at multi-minute/hourly intervals.
