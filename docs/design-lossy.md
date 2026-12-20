# Lossy compression in tsdb: a plan

Status: **In progress (L0 measured & committed in `282c68a4`; Option B approved — implementing L1+).** Written 2026-12-16 against main `e9ba6e7b` (VERSION 0.12.1, `FORMAT_VERSION` 11,
protocol 16), reviewed in 30 rounds and **condensed after round 22 to the level a design is judged at** (appendix A).
Every claim about existing code cites `file:line` at main `2255a4d3`, and is kept only where it drives a decision;
every number comes from a measured table in the repository (cited) or is marked **estimate, to be measured**. Safety
rules are **invariants** (what must hold, why, and the test or planted bug that proves it); how to build each one is
left to its track. Traps the reviews found are rules in section 13.

**Owner update (2026-12-18, post-L0):** All recommended defaults D1–D19 accepted, with **Option B** selected for D2:
in addition to power-of-10/2 and mantissa modes, add **`TSDB_LOSSY_BOUND`** (an arbitrary error bound `±e > 0`)
backed by leader-side adaptive `arb-q` / integer-slope PLA smoothing before the WAL and a **100% lossless**
on-disk block codec **`BLK_QUANT_STEP`** (block kind 21, bumping `FORMAT_VERSION` from 11 to 12). Every newly
created series remains **lossless by default** (`TSDB_LOSSY_NONE`); lossy compression is strictly opt-in.

Sibling plan: `design-site-replication.md` (same directory). Section 12 is the interface to its section 11, its
section 5.16 and its decision D11.

## 1. The short version

- tsdb is lossless today: every value written comes back bit for bit. This plan adds **opt-in** ways to store less,
  set per series or by a rule for many series; never on by default, never changing stored rows behind the user's back.
- Three ideas were evaluated:
  1. **Quantization** (round every value to a fixed step, such as 0.01, or keep a number of significant bits). Every
     row and timestamp is kept. The decimal codecs already store exact decimals as small integers
     (`src/codec_typed.c:13-19`, `src/codec.c:384-401`), so **no part or WAL byte changes**, only a per-series setting.
     It changes the cluster peer protocol (new ops, a new marker), so a cluster upgrades in a maintenance window (5.10).
  2. **Deadband / swinging door** (drop rows within an error band, as process historians do). Counts, sums and plain
     means change meaning. Store on change, the exact-equality form, was decided and measured (`docs/roadmap.md:142`)
     but **is not built**. Plan: build it in the clients and the connector with an optional deadband, and record on
     the server that a series is filtered.
  3. **Downsampling by age** (after N days keep count/sum/min/max/... per interval). Big savings at intervals of an
     hour or more, but it needs a new granule kind (a `FORMAT_VERSION` bump), new query rules and a late-write rule.
- **Recommended order: quantization first**, deadband in the clients next, downsampling last and only if L0's numbers
  and the owner say so. Building waits for the owner's decisions (section 11; the roadmap rows, D1).
- **The saving depends on the data.** Rule of thumb (**estimate, to be measured**): each 10x coarser step drops about
  log2(10) = 3.3 bits per value, until the step exceeds the change between neighbouring samples; then values repeat
  and cost well under 2 bits.
  - **Real data.** The hydraulic rig data already takes 2.5-11 bits per value (`bench/hydraulic/README.md:101-148`);
    even pressures converted to psi and not rounded take 2.85-7.40 bits (float64), about half a bit above the bar
    originals (`:65`, `:103-126`). Gain: about 3.3 bits per decimal digit dropped below the instrument's accuracy,
    perhaps 1.5-3x on the value bits, not 10x (**estimate**).
  - **Worst case, synthetic.** Unit-converted floats at full precision gain most; real data so far is not like that.
    The psi series (17.49 / 48.87 bits, section 4) at 0.01 psi should land near the bar's 2.01 / 1.82 (**estimate**).

## 2. Words used in this plan

| word | meaning here |
|---|---|
| step, error bound `e` | quantization rounds a value to the nearest multiple of the step; the error of one value is then at most `e = step / 2` |
| quantize, `q(v)` | the rounding function. `q(v)` is the stored value for an input `v`; `k` is the whole number of steps, `q(v) = k x step` |
| idempotent | doing it twice changes nothing: `q(q(v)) == q(v)`. Needed so that a value already rounded stays the same bits |
| monotone | if `a <= b` then `q(a) <= q(b)`. Then the min and max of the rounded values equal the rounding of the min and max |
| mantissa bits | a float is sign x mantissa x 2^exponent; the mantissa holds the significant digits: 23 stored bits plus an implicit 1 in float32, 52 + 1 in float64. Relative mode's `m` counts the **stored** bits kept |
| ulp | "unit in the last place": the gap between a float and the next larger one. Half an ulp is the most a correct rounding to a float can be off |
| subnormal | a float so close to zero (below about 1e-38 in float32, 1e-308 in float64) that it has fewer significant bits than usual |
| round to nearest, ties to even | the CPU's default rounding: to the nearest value, and on an exact half to the even one (2.5 -> 2, 3.5 -> 4). Other modes can be set per thread |
| FMA | "fused multiply-add": `a*b+c` with one rounding instead of two; allowed silently it gives other bits, so tsdb forbids it in these paths |
| m2 | the sum of squared differences from the mean, the statistic behind variance and standard deviation |
| deadband / swinging door | deadband: skip a reading within `e` of the last stored one. Swinging door: skip readings that a straight line between kept readings passes within `e` of |
| downsampling, rollup, summary | replace the raw rows of an interval (say one hour) by statistics of them (count, sum, min, max, ...) |
| granule, granule statistics | rows are stored in blocks of up to 8192 rows per series ("granules"); an index keeps count/sum/min/max/spread/time-weighted areas per granule (`src/internal.h:796-798`), so many queries answer without decoding rows (`src/query.c:2069-2082`) |
| LWW | last write wins: for `TSDB_SERIES_UNIQUE_TS` series a later write to the same timestamp replaces the earlier one |
| WAL, memtable, flush | write-ahead log: rows are logged (and in a cluster, replicated) before they are acknowledged; they wait in memory (the memtable) until a flush writes them into a part |
| leader / replica | in a replicated cluster volume, the leader admits writes and ships its WAL; replicas apply it (`src/replica.c:2087`) |
| marker | a WAL record that is not rows but an event (a retention change, a class switch); it orders the event against writes on every member (`src/marker.h:37-56`) |
| follower, read-only open | another process (often on another host, over NFS) that reads a database a writer owns, without its locks |
| snapshot, backup cut, barrier | a snapshot is a leader's copy of a volume for a new replica; a backup cut is the copy a backup takes; the barrier is the step that copies the dictionary files to lengths read under their locks |
| fail-stop | a failed write or sync that an acknowledgement may rely on stops the engine: nothing more is acknowledged (AGENTS.md "Fail-stop") |
| compat triple | three version numbers every tsdbd build carries (disk format, metadata snapshot, peer protocol); members whose triples differ refuse each other (`src/compat_triple.h:3-9`) |
| TWA, LTTB | time-weighted average (step or linear), `src/twa.c`; Largest-Triangle-Three-Buckets, which picks a few real rows that keep a chart's shape |
| setting, history, `from_ts` | a series' setting is a mode and a step (or width); its history is the list of settings over time, each in force for rows with `ts >= from_ts` |
| finer / coarser change | finer: makes the bound smaller for some series, sets it to NONE, or moves it between modes; coarser: the new bound covers the old one |
| rule, `first_id` | a setting for many series picked by name (all, prefix, name, glob); `first_id` is the first local series id created after the rule |
| sequence count (`lossy_gen`) | a counter that is odd while a finer change is in flight and even otherwise, so a writer can tell whether a change ran, or was running, while it rounded |
| `wtail` | per series, the newest timestamp of rows in WAL segments that may still be replayed after a crash (AGENTS.md "Partition classes") |
| RSTATE, `kept`, `done`, commit floor | a replicated volume's record of what it has carried out: `done` the newest COMMIT marker applied, `kept` the newest flushed WAL segment wholly in parts; the commit floor is the newest log position its saved REPL file says was committed. A reopen applies again only the markers of segments above `kept` or the floor (`src/replica.c:471-486`); a leader's **pin** holds `kept` below a marker's segment, and that segment on disk, until the marker's effects are synced (C1) |
| replay floor | on a leader, the oldest log position any member may still replay; below `wtail_from` it has rows no `wtail` entry covers |
| remnant | the records a create wrote into `LOSSY` before a crash cut it short, with no SERIES record after them |
| view, hold | a view: the rows one reader shows at one moment (a query's snapshot, a follower, a copy). A follower's view is held when it keeps showing what it showed before, because what it just read does not make sense yet (NFS can show appends out of order) |
| fold | how statistics of several pieces of one call are combined: counters added, error fields by maximum and OR |
| probe | a request a call makes only to learn a timestamp or a type, whose values are not part of the answer |
| SIGBUS guard | `src/busguard.h`: reads of a mapped file that turn a fault (file cut short, disk error) into an error instead of killing the process |
| invariant, mutant | invariant: a rule that must always hold. Mutant: a bug planted on purpose by a test hook; the named test must fail with it |
| crashfs | the test shim that simulates a power loss at every step of a sequence of file operations (`tests/jepsen/crashfs.c`) |
| site, central copy, shipper, live and bulk lane, floor | words of the site plan (section 12, defined in its word list): a shipper in a remote site's tsdbd sends its rows over a thin link to a central copy; the live lane sends newest values, the bulk lane every row; a floor (RS-7's after a site restore) is a time below which the central copy keeps a series' rows whatever the site sends |

## 3. What exists today that this builds on

- **Decimal codecs.** float32 `BLK_DECIMAL`, `BLK_DECIMAL_BP` (`src/internal.h:277`, `:284`) keep a value as an integer
  `k` only when `dec_value(k, e) = (float)((double)k * dec_inv[e])` gives it back bit for bit (`src/codec.c:384`,
  `:389-401`). Scales (`src/codec.c:368-380`): x 10^0..10^10 or 2^1..2^24 (steps 1 down to 10^-10 and 2^-1 down to
  2^-24), and the dividing scales 10^-1..10^-6 and 2^-1..2^-10 (steps 10..10^6 and 2..2^10). float64
  `BLK_F64_DECIMAL` (`src/internal.h:285`): 10^0..10^15, 2^1..2^30 and the same dividing ones
  (`src/codec_typed.c:779-811`); a decimal scale is rebuilt as `k / 10^e` or `k * 10^-e`, whichever the encoder found
  cheaper, division winning a tie (`src/codec_typed.c:815-818`, `:1072-1082`); dividing scales are always rebuilt by
  multiplication (`:1135-1137`). The check is bitwise (`:821-831`). "Decimal wins outright when it needs at most 16
  bits a value" (`:25-26`). A float64 series whose values are all float32 values is stored as `BLK_F32_WIDE`
  (`src/internal.h:291`, `src/codec_typed.c:2312`).
- **Exceptions.** A value the decimal path cannot rebuild (-0.0 and NaN always, `src/codec.c:401`,
  `src/codec_typed.c:831`) is stored as an exception; the float32 encoder gives up the decimal path at n/16 of them
  (`src/codec.c:780-785`) and the scale picker rejects a scale above 25% on its sample (`src/codec.c:430-438`).
- **Dividing scales are found only from the integer at scale 1**, and only when scale 1's cost is under a gate (4.5
  bytes a delta in float32, 48 bits in float64: `src/codec.c:503-525`, `:505`; `src/codec_typed.c:1139-1160`).
- **Rounding mode.** The codecs run with round to nearest and restore the caller's mode (`src/fpmode.h:3-25`).
- **Writes** enter through `eng_insert`, `eng_insert_series` (`src/db.c:1866-1890`) and `eng_replace_range`
  (`src/delete.c:205`), after `vals_import`, which passes the caller's buffer through without a copy
  (`src/volumes.c:3161-3163`): rounding needs a copy, and it must stay bounded. Small batches go to the WAL, large ones
  to parts, sorted in chunks of `SORT_CHUNK_ROWS` to bound sort memory to about 256 MiB (`src/insert.c:21`). A replica
  applies the leader's WAL records and COMMIT files and never sees the client's input (`src/replica.c:2087`, `:2512`).
- **Class placement** holds `cls_rw` for reading from its first class lookup until its parts are listed; a switch takes
  it for writing (`src/classes.c:31-40`, `:1238-1250`). Two gaps matter: with partition classes off `cls_freeze` does
  nothing (`src/classes.c:1224-1234`), and the leader's parallel insert lets go of `cls_rw` between its two phases and
  checks only `cls_gen` in phase 2 (`src/insert.c:929-938`, `:783-790`, `:1017-1018`). Quantization reuses this
  pattern and closes both gaps (5.6).
- **Per-series settings with a history by timestamp**: `CLASSES` (checksummed append-only records, synced before use,
  fail-stop, torn tail cut; `src/classes.c:44-49`) and `RETENTION` (`src/retention.c:5`). Both are markers
  (`MK_RETENTION`, `MK_CLASS`, `src/marker.h:40-44`), copied by the snapshot barrier (`src/snapshot.c:35-45`) and the
  backup cut (`src/bkcut.c:584`).
- **Bulk settings.** Retention has an all-series form and a list form (`SET_RETENTION_ALL` 51, `SET_RETENTION_MULTI` 52,
  up to 65,536 ids; `include/tsdb_protocol.h:283-286`, `:347-348`). Grants select series by `all`, prefix, name or glob
  (`:367`). `SET_RETENTION_ALL` takes volume 0 as "all" (`server/tsdbd.c:3223`, `:4908`).
- **Rights.** `TSDB_RIGHT_RETENTION` (16) is separate from `TSDB_RIGHT_ADMIN` (8) (`include/tsdb_protocol.h:368-375`);
  bit 64 is free. Rights are checked before any admission gate ("rights before admission", `server/tsdbd.c:4207-4208`),
  but `check_pre` answers "allowed" for a user whose rights on `all` cover the op's need before any series is looked at
  (`server/auth.c:1367-1370`).
- **Series flags** are immutable, in byte 7 of each `SERIES` record (`src/series.c:6`); only `TSDB_SERIES_UNIQUE_TS`.
  A series is created under the SERIES dictionary's `append_lock` alone, its create marker logged before its record
  (`src/series.c:532-664`, hook at `:565`, published at `:631`).
- **Features an old binary must refuse** go into META's `requires=` line; the open refuses an unknown word
  (`src/db.c:620-633`). META has several writers on an open engine that do not exclude each other (the feed's
  `src/feed.c:165`, `:196`; `v8_parts_account`, `src/db.c:664-715`) and `meta_require` takes no lock
  (`src/feedfile.c:499-510`).
- **Compatibility.** A change to `TSDB_PROTOCOL_VERSION` bumps `PL_CL_VERSION` (`tests/data/compat.txt:49-52`); builds
  whose triples differ refuse each other at HELLO (`src/compat_triple.h:7-8`), no mixed-triple cluster before 1.0
  (`docs/compatibility.md:54-59`); `tsdb cluster upgrade finish` records the new triple (`META_OP_COMPAT`,
  `server/meta.h:695`). Today `MK_TYPE_LAST = MK_SESSION` (16) (`src/marker.h:54-55`).
- **Granule statistics** "must match the rows exactly" (`src/gindex.c:24-27`); float sums "may differ in the last bits
  with the order in which rows were combined" (`include/tsdb.h:672-675`). **Query statistics** (`tsdb_query_stats`,
  `include/tsdb.h:918-930`) are answered over the wire by `LAST_STATS`, a fixed 88-byte reply
  (`include/tsdb_protocol.h:415`) whose length the clients check (`client/tsdb_client.c:2767`).

## 4. Where the bytes go today (why quantization is the main lever)

These are **older measurements, used only for proportions** (they predate the timestamp jitter change of 2026-10-29;
AGENTS.md "Benchmarks"). Phase L0 measures today's baseline next to every lossy run.

The 100-billion-row run stored 1.161 bytes per row: **2.00 bits of timestamps, 7.22 bits of values, 0.07 bits of
index** (`AGENTS.md:2266-2267`). Quantization only shrinks the 7.22. Deadband shrinks both (fewer rows), but regular
timestamps are nearly free already. Downsampling replaces both by one index entry per interval.

| sensor (value bits per value, `AGENTS.md:2433-2460`) | today f32 | today f64 | quantization (**estimates, to be measured**) |
|---|---:|---:|---|
| disk temperature, 0.1 degC, 60 s | 1.35 | 0.88 | almost nothing: already a decimal with long runs |
| CPU temperature, 1 s | 3.60 | 3.10 | little |
| tank pressure, 0.001 bar | 2.01 | 1.82 | to 0.01 bar: about 1 bit less |
| tank pressure in psi, unrounded (synthetic worst case) | 17.49 | 48.87 | to 0.01 psi: near the bar series, about 2-3 bits |
| vibration, 16-bit ADC, 1 kHz | 14.70 | 14.03 | dropping 4 low ADC bits: about 10-11 bits |
| pipeline flow rate, 0.01 m3/h | 11.41 | 10.80 | to 0.1: about 8; to 1: about 5 |
| uniform random | 28.95 | 59.24 | to 1/1000 of the range: about 10 (no structure to exploit) |

Real data (`bench/hydraulic/README.md:101-148`) is already written as decimals. Quantizing PS1 (2 decimals) to 1
decimal should save about 3.3 bits of 6.7 (**estimate**). The honest case for lossy storage is **rounding away digits
below the instrument's noise or accuracy**, which are not information; the dry run of 5.4 lets an operator see this on
their own data first.

Downsampling pays only when an interval holds many rows. The index costs 0.07 bits per row, about **72 bytes per
8192-row granule** (`AGENTS.md:2267`), more than the "about 32 bytes" the format notes give (`AGENTS.md:2007`). A
summary entry has no block offsets but keeps up to eight full-precision floats: **50-90 bytes is the working estimate,
to be measured** (L0 encodes entries with `gix_encode`). At 9.29 bits per row the break-even is **about 45-80 rows per
interval** (**estimate**): one-minute summaries of a 1 Hz series save about nothing; one-hour summaries save about
45-80x on the aged data. After quantization rows are cheaper and the break-even rises.

## 5. Option 1: error-bounded quantization (recommended first)

### 5.1 Modes

A series has one setting at a time, and a history of settings over time (5.6).

1. **Absolute step**: a power of ten or of two, exactly the scales the codec of the series' type knows:

   | type | allowed steps | how `q` rebuilds the value (the codec's own rule) |
   |---|---|---|
   | float32 | 10^-10 .. 1, 10 .. 10^6; 2^-24 .. 2^-1, 2 .. 2^10 (`src/codec.c:368-380`) | `(float)((double)k * dec_inv[e])`, the codec's `dec_value` |
   | float64 | 10^-15 .. 1, 10 .. 10^6; 2^-30 .. 2^-1, 2 .. 2^10 (`src/codec_typed.c:797-811`) | steps 10^-e: `(double)k / 10^e` (the encoder's first choice, which matches values parsed from decimal text); dividing steps: `(double)k * f64_inv[e]` (`:815-818`, `:1135-1137`); binary steps: division or multiplication, the same bits (one correctly rounded operation on the same exact quotient) |

   `k = llrint(v * scale)` (`llrint`: C's rounding to a whole number in the current mode) with the codec's own scale
   table, then the rebuild above: `q` uses the codec's tables and rebuild functions, never constants of its own.
   `v x scale` is range-tested before `llrint`, as `dec_int` / `f64_int` do (`src/codec.c:394`,
   `src/codec_typed.c:824`).
   **Bound: `|q(v) - v| <= step/2 + 2 ulp(v) + ulp(q(v))`** (ulps of the series' type). The ulp terms come from the
   product and the rebuild being rounded; they matter only near the `|k|` limits. In float64 they reach past half an
   ulp (checked exactly: step 10^3, `v = 4503599627369499.5` becomes `4503599627370000`, 500.5 away; step 0.1,
   `v = 112589990684262.34375` lands 0.8 ulp past). In float32 a random search near half steps found none past half an
   ulp; the exhaustive test of section 10 reports the largest term per scale.
   **Limits.** A value is stored as written when `|k| >= 2^23` (float32) or `|k| >= 2^51` (float64): its own precision
   is then near the step, rounding saves nothing, and idempotence holds only below these limits. **Dividing steps have
   tighter limits**, because the pickers find those scales only from an exact integer at scale 1
   (`src/codec_typed.c:821-825` refuses `|v| >= 2^52`): a value is rounded to a dividing step only when the result is an
   exact multiple in the series' type: float64 `|k x step| < 2^52` (step 10^6: `|k| < 4.5 x 10^9`); float32 decimal
   steps `|k| x 5^p < 2^24` for step 10^p (step 10: `|k| <= 3,355,443`; step 10^6: `|k| <= 1,073`), float32 binary
   steps `|k| < 2^23`. Example the limit prevents: float32, step 10^6, `k = 100,000` gives `99,999,997,952`, not a
   multiple of 10. Even within the limits, a series whose rounded values jump by many steps can miss its dividing scale
   because of the probe gate (section 3); L0 measures how often, and if it matters L1 changes the probe (an
   encoder-only change: no format bump, every CPU level byte-identical).
   Steps like 0.25 degC work (`2^-2`); 0.05 is not one scale: values `k x 0.05` at scale 10^2 are integers `5k`, whose
   deltas cost about log2(5) = 2.3 extra bits unless the integer codec divides by the common factor (format bump, 5.11,
   decision D2).
2. **Relative (keep m mantissa bits)**: float32 m = 1-22, float64 m = 1-51. Round the bit pattern to nearest, ties to
   even, at bit `23-m` or `52-m`. Bound: `|q(v) - v| <= 2^-(m+1) |v|` for normal numbers; a subnormal gets an absolute
   bound of half its last kept bit. **Carry rule**: rounding up may carry into the exponent (the value becomes the next
   power of two, within the bound), but a carry that would reach infinity **rounds down** instead, so a finite value
   stays finite. The CLI takes a percentage (`--relative 0.01%`) and picks the smallest m that meets it. A float64
   series with `m <= 23` whose values are zeros or have normal float32 exponents becomes all-float32 values
   (`f64_narrow` takes only values that widen back to the same bits, `src/codec_typed.c:2366-2373`); merges then store
   `BLK_F32_WIDE`, inserts only when it is compact fixed point (`:2323-2326`, `:2403-2408`). Which other codecs gain
   from zero low bits is **to be measured**: byte split + zstd and Gorilla/XOR should, `BLK_DELTA_BP` will not without
   a trailing-zero flag (5.11). Expected to save far less than an absolute step of the same visual accuracy (psi with
   12 kept bits: **estimate 12-16 bits** against 2-3 for a 0.01-psi step).
3. **Arbitrary error bound `±e` (`TSDB_LOSSY_BOUND`, Option B — `FORMAT_VERSION` 12)**: any finite positive error bound
   `e > 0` (`tsdb_lossy.band`). Measured after L0 (`bench/lossy/README.md` and `AUTO-LOSSY` prototype): power-of-10
   steps waste up to 5× (2.3 bits/val) when the target error is not a power of 10, and 1st-order delta quantization
   leaves 2×–10× on the table on smooth curves and ramps.
   - **Pre-WAL leader approximation (Q1 unchanged)**: for each series' contiguous values in a write batch, the leader
     runs an adaptive smoother once before the WAL:
     - **Integer-slope PLA (`int-PLA`)** on fine sub-grid `qgrid = e / sub` (`sub` in `{64, 16, 4}`, power of 2 chosen
       so every value stays well inside float32/float64 integer exactness limits): partitions the chunk into maximal
       segments `v̂[a + j] = (k0 + j * m) * qgrid` with exact integer slope `m` and strict `|v̂[i] - v[i]| <= e` on
       every row. Used when batch length >= 8 and average segment length >= 3 (smooth curves/ramps: 0.04–1.0 bits/val).
     - **Pointwise arbitrary-step quantization (`arb-q`)** on `step = 2 * e`: `k = llrint(v / step)`,
       `v̂ = k * step` (float32: `(float)((double)k * step)`), strict `|v̂ - v| <= e` (values outside `|k|` limits or
       violating `e` stored as written; NaN/Inf untouched; zero -> `+0.0`). Used for small batches (< 8 rows per
       series) and noisy/oscillating chunks (1.5–5.6 bits/val).
   - **Lossless on-disk codec `BLK_QUANT_STEP` (block kind 21, `FORMAT_VERSION` 12)**: stores `f64 step`, `u8 submode`,
     exception list, and ZSTD-wrapped integer stream, **checking bitwise equality** `(double)k * step == v` (float64)
     or `(float)((double)k * step) == v` (float32) on every value (non-matching values stored as raw exceptions).
     Submodes: `0` (delta-1 for `arb-q`) and `1` (constant-slope RLE `(len, dk0, m)` for `int-PLA`); unknown submodes
     (including a future `SZ3-int` submode `2`, which would bump `FORMAT_VERSION`) are rejected with `TSDB_ERR_CORRUPT`.
     Because `BLK_QUANT_STEP` is **100% lossless on its input**
     and integer-slope runs `k[a + j] = k0 + j * m` survive arbitrary granule-boundary shifts bit-for-bit, **flushes
     and merges never double-round**, every replica stays **bit-identical** (`replicas_equal`, `MK_DIGEST`), granule
     statistics match decoded rows exactly, and `AUTO` only selects `BLK_QUANT_STEP` when it beats every existing
     lossless codec (using an optional `codec_ctx.lossy_hint_e` hint: 0.0 on lossless series, zero cost on lossless).

Not offered: "significant decimal digits" (the scale would change with the value's size inside one block, which the
codecs cannot use); integer types in v1 (`BLK_INT_FOR` has no common-factor division, so rounding an int64 to a
multiple of 10 saves almost nothing, and `TSDB_COUNTER` sums must stay exact); `bool` and `state` (nothing to round).

### 5.2 Determinism rules (identical bits everywhere)

- **Q1. Round once, at the leader, before the WAL**, in every write path (5.6). The WAL records, large-insert parts and
  COMMIT files a replica receives already hold `q(v)`; **replicas, WAL replay, merges, the settle tier and snapshots
  never round again**; an import writes a lossy series' rows as exported (5.7). This alone makes every replica
  identical, whatever its CPU. Mutants `quantafterwal` (the WAL holds raw values: a kill -9 replay brings them back),
  `replicaquant` (a replica rounds again with another setting).
- **Q2. Round to nearest, no FMA, no libm**: run between `fp_nearest()` and `fp_restore()` in a noinline body
  (`src/fpmode.h:13-25`); one multiply, one `llrint`, one divide or multiply, `-ffp-contract=off`. Mutants `qnonearest`
  (the caller's rounding mode leaks in), `qtrunc` (truncation instead of rounding), `qfma` (contracted multiply-add).
- **Q3. Same bits at every CPU level**: the scalar code is the reference; vector versions in a per-level file
  (`src/quant.c` in `LV_SRC`, `Makefile:177`, and `src/levels.h`) use the same operations (AVX2: the codec's
  1.5 x 2^52 trick, `src/codec_typed.c:874-899`, valid for `|k| < 2^51`). `tests/test_levels.c` compares all levels.
- **Q4. Idempotent and monotone** within the `k` limits of 5.1 (beyond them the value is stored as written, trivially
  both). Checked exhaustively for float32 (section 10). Mutants `qbigk` (no `|k|` limit), `qcarryinf` (the carry
  reaches infinity).
- **Q5. Zero is +0.0** in both modes whenever the result is zero (`k` = 0, or relative mode rounding a `-0.0` or a
  negative subnormal to zero): the sign of a zero is below the bound, and the decimal codecs store `-0.0` only as an
  exception (`src/codec.c:401`), so a signal crossing zero would cost exceptions and could leave the decimal path. A
  lossless series keeps `-0.0`. Mutant `qnegzero` (the codec-match test fails on a zero-crossing signal).
- **Q6. Untouched values**: every NaN (the null patterns `TSDB_NULL_F32_BITS` / `TSDB_NULL_F64_BITS` included,
  `include/tsdb.h:238-239`), +/-infinity and bitmap nulls (the null pattern after `vals_import`). Mutant `qnull`.
- **Q7. Codec match**: for every allowed absolute step, within the limits, every `q(v)` is exact at the setting's scale,
  so a block of them has **zero exceptions** there. Which scale the picker then chooses is a cost question; the test
  reports it, and L0 measures the dividing-step misses. Mutant `qmulmode` (float64 decimal steps rebuilt by
  multiplication: exceptions).

### 5.3 What each query returns (error bounds)

`e` is the bound per value (`step/2`, or `2^-(m+1)|v|` in relative mode). A step's value may also be off by the ulps
of 5.1, which matter only near the `|k|` limits; the table and the reported numbers (5.8) leave them out and the user
docs say so. Timestamps, row counts and null counts are **exact**: no row is added or removed.

| query kind | bound against the unrounded data |
|---|---|
| raw rows | each value within `e`; timestamps and order exact |
| count, nulls | exact |
| sum over n rows | within `n x e`. **This bound can be reached**: a steady signal rounds the same way every time (a value sitting at 0.004 with step 0.01 is stored as 0 at every row, so a month's total is off by 0.004 x n). No smaller figure is promised |
| mean | within `e` (also for steady signals) |
| min, max | within `e`; since `q` is monotone, `min(q(v)) = q(min(v))` exactly |
| range (max - min) | within `2e` |
| population variance / stddev | stddev within `e`; variance within `2 sigma e + e^2` (sigma: the true stddev) |
| sample variance / stddev | stddev within `e x sqrt(n/(n-1))`; variance within `(2 sigma e + e^2) x n/(n-1)` |
| TWA (step and linear) | within `e` of every reading used, the one carried in from before `start` and a linear TWA's closing one after `end` included |
| first / last of a bucket | within `e` |
| LTTB | real stored rows, values within `e`; *which* rows it picks may differ, so no bound on the selection |
| latest | value within `e`, timestamp exact |
| buckets answered from granule statistics | identical to decoding the same stored rows (statistics are of `q(v)`) |
| value filter (planned, `docs/roadmap.md:145`) | a row within `e` of a threshold may move across it |
| relative mode | as above with `e_i = 2^-(m+1)|v_i|`; sums within `2^-(m+1) x sum(|v_i|)` |

Two values that differed by less than the step may now be equal (a `UNIQUE_TS` series is not affected; a dup-allowing
series keeps both rows). **For totals over long periods, use the mean or the TWA (bounded by `e`) times the duration,
not a raw sum of a steady signal.**

### 5.4 Setting it: API, protocol, clients, CLI

**C API** (`include/tsdb.h`), new; `tsdb_abi_version` is bumped:

```c
typedef struct tsdb_lossy {
    uint8_t mode;       /* TSDB_LOSSY_NONE, _STEP10, _STEP2, _MANTISSA, _BOUND; _DEADBAND, _SWINGDOOR (phase E) */
    int8_t  exp;        /* STEP10: step = 10^-exp; STEP2: step = 2^-exp; MANTISSA: bits kept; BOUND: 0 */
    uint8_t from;       /* TSDB_LOSSY_FROM_TS (use from_ts), _FROM_NOW (the leader's clock), _FROM_ALL */
    uint8_t pad; uint32_t pad2;
    int64_t from_ts;    /* with TSDB_LOSSY_FROM_TS: in force for rows with ts >= from_ts (0 is an ordinary time) */
    double  band;       /* BOUND: error bound e > 0; DEADBAND/SWINGDOOR (phase E): declared band e; 0 otherwise */
    int64_t max_gap_ms; /* DEADBAND, SWINGDOOR (phase E): the forced-write interval; 0 in every other mode */
} tsdb_lossy;
int tsdb_series_set_lossy(tsdb *db, tsdb_sid id, const tsdb_lossy *l);
int tsdb_series_set_lossy_multi(tsdb *db, const tsdb_sid *ids, size_t n, const tsdb_lossy *l, size_t *done);
typedef struct tsdb_lossy_rule_result {       /* one per volume asked; status 0 recorded, TSDB_ERR_IO unknown */
    uint32_t volume; int32_t status;
    uint64_t matched, skipped_type, refused;  /* matched by name and type; left out for type; refused */
    tsdb_sid refused_ids[4];                  /* the first few refused, TSDB_SID_NONE past the count */
    int64_t  from_ts;                         /* the from_ts recorded there */
} tsdb_lossy_rule_result;
int tsdb_lossy_rule(tsdb *db, uint32_t volume, int sel, const char *pattern, const tsdb_lossy *l, int flags,
                    tsdb_lossy_rule_result *res, size_t cap, size_t *n);
int tsdb_series_lossy(tsdb *db, tsdb_sid id, int64_t ts, tsdb_lossy *out);   /* the entry in force at ts */
int tsdb_series_lossy_history(tsdb *db, tsdb_sid id, tsdb_lossy *out, size_t cap, size_t *n);
int tsdb_series_create_lossy(tsdb *db, const char *name, tsdb_type type, const char *path, uint32_t flags,
                             const tsdb_lossy *hist, size_t n, tsdb_sid *id);  /* 1 .. TSDB_LOSSY_HISTORY_MAX */
#define TSDB_LOSSY_ALL_VOLUMES 0xffffu        /* the wire's TSDB_VOL_ANY; never 0, which is a volume */
#define TSDB_LOSSY_HISTORY_MAX 1024           /* settings per series, the history a create carries included */
#define TSDB_WRITE_EXACT 1                    /* "store exactly": values stored as given, never rounded (5.6) */
/* tsdb_insert_values_ex, tsdb_insert_series_values_ex, tsdb_replace_range_ex: today's calls + uint32_t wflags */
```

- **Defaults.** Setting an existing series: `FROM_NOW` (the leader's `eng_now_ms`, which never goes back). Creating a
  series with a setting, and rules for future series: `FROM_ALL` (an archive imported into a new lossy series is
  rounded like the rest). A create may pass a whole history (the first entry `FROM_ALL` or `FROM_TS`, the rest
  `FROM_TS` in increasing order): that is how `tsdb import` and the site plan's central copy create a series that
  arrives with one (5.7, section 12). Its series has no row on any member, so every `from_ts` is recorded as given and
  its own history replaces whatever the matching rules would give it.
- **P1. A history only grows, in strictly increasing `from_ts`**, on every path. Refused with `TSDB_ERR_INVALID`:
  integer, counter, bool and state series; steps outside the type's table; a given `from_ts` at or below the newest
  recorded one (one the server picks is taken as one past it); a `from_ts` at `TSDB_TS_MAX`, given or picked (no row
  may have that timestamp, `include/tsdb.h:91-94`), so "one past" never overflows; a history longer than
  `TSDB_LOSSY_HISTORY_MAX` entries, rule entries included (so every exported history fits one create and one marker:
  1,024 x 24 bytes, far below one peer frame); a list naming one id twice (refused whole before anything is recorded);
  a non-zero `band` or `max_gap_ms` with a quantization mode; `DEADBAND` and `SWINGDOOR` until phase E. Mutants
  `fromtsmax` (the move saturates at `TSDB_TS_MAX` and the next finer change overflows), `multidup` (two records of one
  `from_ts`, and the next open fails).
- **The `_ex` calls** carry a write-flags word on every write tsdbd's `INSERT_VALUES` (`server/tsdbd.c:2173` packed,
  `:4681`) and `REPLACE_RANGE` (`:4877`) make, so the wire flag reaches the engine; `tsdb import` and the bindings too.
- **Rules for many series** copy retention's shape: a volume or all volumes, and a selector like the grants' (`all`,
  prefix, name, glob). `flags` says future series only, or also existing ones from `from_ts`. The newest setting wins
  from its `from_ts` on: a series created after rules starts with the newest matching rule's entry; a rule that
  includes existing series appends its entry to each; a later per-series setting appends its own; a history given at
  creation replaces what rules would give (5.5 derives every history from the file by exactly these rules).
- **P2. Only `TSDB_LOSSY_ALL_VOLUMES` (`TSDB_VOL_ANY` on the wire, `include/tsdb_protocol.h:394`) means all volumes**;
  every other number, 0 included, names one volume. Retention takes 0 as "all", which would make a rule refused on a
  single server's root impossible to resend to the root alone. On a cluster (volumes from 1) volume 0 is
  `TSDB_ERR_NOTFOUND`. Mutant `rulezeroall`.
- **P3. A rule matches by name and type**: only float series whose type's table holds the setting, at its recording,
  at later creates and at every open, so the answer never changes. A setting outside float64's table is refused; the
  reply counts names left out for their type. Mutant `ruleanytype` (an int64 series, and a float32 series under a step
  of 10^-12, get its entry).
- **P4. A rule never reorders a history and never makes an existing series finer.** A rule that includes existing
  series is refused (`TSDB_ERR_INVALID`, naming how many and the first few with their newest `from_ts`) when its
  `from_ts` is not above some matched series' newest `from_ts`, or when it is finer than the setting in force for any
  of them. A rule record has one `from_ts` for every series it matches, but a finer change needs a `from_ts` past each
  series' own newest row (5.6): one future-stamped row would push it into the future for all, and the search over
  thousands of series would hold every large write of the volume back. Finer changes go through the per-series or
  list form. A rule for future series only is never refused for this. So no rule takes the write locks of 5.6; it is
  ordered against series creation instead (5.5). Mutant `rulefrombelow`.
- **P5. A rule over several volumes is one rule per volume, not one transaction.** Each volume checks and records it
  alone; nothing is rolled back, and a recorded rule is safe to keep. What does not depend on a volume (mode, step
  against float64's table, `band`, `flags`) is checked once before any volume is asked. The call returns 0 when every
  volume recorded it, the first error when none did or may have, and `TSDB_ERR_PARTIAL` when some did or may have. A
  volume's `TSDB_ERR_IO` means "unknown" (the forward was written and its answer lost, tsdbd's internal
  `TSDB_ERR_INDETERMINATE`, `server/tsdbd.c:166-167`). **A rule is never sent again blindly where it may have been
  recorded**: a second copy is a second entry in every history it adds to. The CLI prints one line per volume, names
  the volumes to send it to again by number, and those of unknown outcome to look at first.
- **Protocol 17**: new ops `SERIES_LOSSY_SET` (55, one id), `SERIES_LOSSY_SET_MULTI` (56, up to 65,536 ids; a longer
  list goes as several frames, 5.6), `LOSSY_RULE` (57), `SERIES_LOSSY_GET` (58, the history of one series) and
  `SERIES_CREATE_LOSSY` (59, `SERIES_CREATE`'s body followed by a history of 1 to `TSDB_LOSSY_HISTORY_MAX` entries),
  after `SERIES_LIST` (54, `include/tsdb_protocol.h:350`). Each takes a shape `auth_ops` has, so it needs only its row:
  55 and 58 one id like `SET_RETENTION`, 56 a list like `SET_RETENTION_MULTI`, 57 no series like `SET_RETENTION_ALL`,
  59 a name like `SERIES_CREATE` (the check reads only the name, `server/auth.c:1391-1397`). **Routing branches by op,
  not by shape**, so two ops need their own branch: `route_decide` finds a volume by its path for `SERIES` and
  `SERIES_CREATE` alone (`server/tsdbd.c:3587-3604`), so 59 gets that branch, or a create through a non-leader reaches
  a replica's engine instead of being forwarded (mutant `createlossynoroute`); `req_volume` reads a volume field for
  `SET_RETENTION_ALL` alone and maps 0 to "any" (`:3218-3226`), so 57 gets its own, 0 kept a volume (P2), and a rule
  for one volume is forwarded and checked at its owner (`:6632`) like a write. 55 and 56 route by id like the retention
  ops, 58 like a read; a rule for all volumes goes to each volume leader in turn. `INSERT_VALUES` and `REPLACE_RANGE`
  get `TSDB_EXACT` = 8, the next free bit of their flags byte (`include/tsdb_protocol.h:416-418`); tsdbd refuses
  unknown bits today, so a client sends it only to a server whose HELLO said 17. `TSDB_PROTOCOL_MIN` stays 16. Each op
  needs a row in `auth_ops` (`tests/test_auth_ops.c` fails without it), `req_op_name` and a tenant request class.
- **P6. An op's own results travel only under status 0.** Every client reads the body of a non-zero reply as protocol
  13's error body or not at all (`include/tsdb_wire.h:243-278`, `:492-502`). So `LOSSY_RULE` answers status 0 with one
  record per volume asked, each with its own status (as `STATS_SERIES` does), and the clients derive the call's
  status. A non-zero status, with no records, only when nothing can have been recorded anywhere: a volume-independent
  refusal, no metadata copy, or every volume `UNAVAILABLE` / `MOVED` (one protocol-13 body entry per volume). **One
  `UNAVAILABLE` body per reply**: an op that built the whole body hands it in instead of tsdbd's generic entry for the
  request's volume (`server/tsdbd.c:1792-1802`). A forward whose body matters uses a relay that keeps it
  (`SET_RETENTION_ALL`'s discards it, `server/tsdbd.c:6252-6313`). Mutants `rulebodydrop` (remote volumes' counts read
  0), `rulepartialwire` (records under wire status `TSDB_ERR_PARTIAL`: the C client decodes protocol 13's body, the
  Java client throws without them), `ruleunavailextra` (two entries for one volume).
- **P7. `LAST_STATS` length follows the other side's HELLO, both ways.** tsdbd sends the longer 112-byte reply (5.8)
  only to a connection whose HELLO said 17 or more, and the 88-byte one to a protocol-16 client; a protocol-17 client
  takes 88 bytes from a protocol-16 server, its three new fields 0, which is right there (that build refuses a volume
  with `requires=lossy`). `STATS_SERIES` keeps its fixed 176-byte records for every client
  (`include/tsdb_protocol.h:431`); series info reads the history with op 58. Mutants `statsalways` (the long reply to
  every client), `stats112only` (a client accepts only 112 bytes and reports `CORRUPT`).
- **Rights** (decision D8): recommended, reuse `TSDB_RIGHT_RETENTION` (both decide what is kept) on the series for 55
  and 56, on `all` for 57; 59 needs `TSDB_RIGHT_CREATE` and `TSDB_RIGHT_RETENTION`; 58 needs `TSDB_RIGHT_READ`. A write
  with `TSDB_EXACT` needs the write's own rights **and** the setting's right on every series it writes: whoever may
  change the setting may bypass it, nobody else. Alternatives: a new `TSDB_RIGHT_PRECISION` (bit 64) or ADMIN.
- **P8. Rights before admission, as part of the one need.** Every right a request needs is checked before any admission
  gate answers for its volume, or a user short of it learns from `UNAVAILABLE` which volumes exist and are degraded. A
  `TSDB_EXACT` write's setting right is raised **inside** the need that `check_pre` and every `auth_ids` check (beside
  the create byte that raises `SERIES`'s need), never checked after: `check_pre`'s shortcut for rights on `all` would
  skip it for the usual ingest user (`R_INSERT` on `all`). A frame with one series short of it is refused whole. Op 56
  checks rights before volumes (`route_ids`, `auth_ids` with `R_RETENTION`, `cvol_refuse_ids_ex`: the inserts' order),
  and L4a swaps `SET_RETENTION_MULTI`'s two checks likewise (today volumes first, `server/tsdbd.c:4972`, `:4974`).
  Mutants `exactafterall` (a user without the right stores exactly), `exactlateright` (checked in the op's case: a
  volume below `min_isr` answers `UNAVAILABLE`), `multilateright` (56 checks volumes first).
- **All clients in one change**: C, Rust, Python, Java, the Java FFM client (`client/java-native`), the embedded
  bindings (`client/rust-embedded`, `client/python-embedded`, `client/java-embedded`), the cluster clients
  (`ClusterClient`, `TsdbClusterClient`, Python's `ClusterClient`), the pools (Rust's `Pool`, Python's over it), and the
  two servers built on the clients, tsdb-sql (`sql/`) and tsdb-mcp (`mcp/`); `make test-clients` green. Writers need no
  change: rounding happens in the server.
- **CLI**, on a directory and with `--server HOST:PORT[,...] [--login NAME --login-password-file F]`:
  - `tsdb ... series lossy NAME [--step 0.01 | --step2 -2 | --mantissa 12 | --relative 0.01% | off]
    [--from TS|now|all]`; `--list` and `--rule SELECTOR [--volume N]...` forms like `retention --list` / `--all`; a rule
    goes to every volume unless `--volume` names some (`--volume 0` is the root). `--step` accepts only steps of the
    type's table, parsed exactly, and says which exist. Every set and show prints the bound as `±e`
    (`step 0.01 (values within ±0.005)`, `relative ±0.0122%`).
  - **`--dry-run`**: reads the last N days (default 7; over `--server` through ordinary queries, encoded locally with
    the engine's codecs) and reports bytes now against bytes after rounding, the largest error, the step as a share of
    the observed range and of the typical change between neighbouring samples, and how many distinct values become
    equal. A real set with a step above 10% of the observed range (decision D19) is refused without `--force`. The
    same code as L0's tools.
  - Series info and listings show the mode and `±e`; `query` and `latest` print 5.8's warning.

### 5.5 On disk and in memory

**The `LOSSY` file.** A new per-volume append-only file. Record kinds:

- **series** (24 bytes): `[u32 check][u32 series][i64 from_ts][u8 mode][i8 exp][u16 flags][u32 0]`, a series' records
  in strictly increasing `from_ts`. One flag, **create** (bit 0): set on every record a create with a setting writes,
  clear on every later setting; any other bit fails the open. Without it the file could not tell a create's history
  (which replaces what rules would give) from a later setting (which adds to it).
- **rule** (variable, padded to 8 bytes): check, selector kind and pattern, `first_id` (the next local id when the rule
  was recorded: local ids are given out in order, so "created after the rule" is "local id >= `first_id`", decided at
  every open without a record per series), whether existing series are included, `from_ts`, mode, exp.
- **filter** (phase E, 40 bytes: check, series, `from_ts`, mode, the create flag, `e` as a float64, `max_gap_ms`,
  padding), under its own `requires=` word `lossyfilter`, so a build with phase Q only refuses such a volume by name.
  Whether phase E's marker kind also moves the compat triple is checked in phase E.

Invariants of the file and its histories:

- **S1. `LOSSY` keeps `CLASSES`' rules**: checksummed records, written and `fdatasync`ed (and the directory when the
  file is new) before the setting is used, fail-stop on a failed write or sync (an acknowledged setting must not vanish
  after a power loss, or later rows would be documented with the wrong bound), torn tail cut, a bad record before a
  valid one fails the open. Mutants `lossynosync`, `lossynodirsync`; crashfs at every step of a change and of a create.
- **S2. A storage that loses records under a running engine is reported**: the reopen after an outage compares the
  length the new engine applied with the old one's (`reval_logs`, `src/revalidate.c:164-178`, today `RETENTION` and
  `CLASSES` only), counts the bytes in `lost_log_bytes` and leaves the volume quiesced and DIVERGED until an operator
  accepts the loss; else rounded rows could read as exact. One change with the site plan's checks (`SITEHOLD`,
  `SITECUR`, `site=`; its LD-2, planted bugs `revalnosite`, `sitecurmerge`), by L2 or the site plan's track S2,
  whichever comes first. Mutant `revalnolossy` (`test_outage` cuts `LOSSY`).
- **S3. One derivation of every history from the file**, applying records in file order: a **rule** replaces the
  history of each id it matches at or above its `first_id` (so the newest matching rule wins at creation) and, when it
  includes existing series, appends its entry to those it matches below `first_id`; a **create-flagged series record**
  replaces the history if it is the first of its run and appends otherwise; **any other series record** appends. A
  create's run is contiguous and precedes every other record of its id; an append never breaks increasing `from_ts`;
  a file that breaks either is damage. **Every reader derives histories this way**: the writer's open and ops, a
  replica's apply, followers and read-only opens, snapshot installs, restore and `bkexport`. Test (L2): random
  sequences of plain creates, creates with one entry and with a history, rules (future only, including existing, some
  leaving series out for type), sets and list sets; after every step the writer's histories equal a reopen's, a
  replica's fed the log, a snapshot install's and a randomly reloading follower's. Mutant `createnoflag`.
- **S4. A rule's `first_id` agrees with the log.** A rule holds the SERIES `append_lock` from its check of existing
  names, through `first_id`, its marker and record, to its install; so every series below `first_id` has its create
  marker before the rule's and every later one after it, and a replica writes `first_id` as the marker gives it (a
  member built from a snapshot may hold later series already). A `first_id` above the SERIES count is damage at a
  writer's open. Cost: creates on the volume wait for one marker commit, one `fdatasync` and one glob match per
  existing series, once per rule (**to be measured** at 10^8 series); writes are not held. Mutant `rulenoseriesorder`.
- **S5. A create with a setting is one log record, written in a fixed order.** On a cluster leader it is **one**
  `MK_LOSSY` of the create kind carrying `MK_SERIES`'s content and the whole history, **with no `MK_SERIES`**: two
  markers are two WAL records (`src/memtable.c:1775-1788`), a catch-up window can end between them
  (`src/replica.c:3054`), and members would then disagree on the next create of that id. Order, under the SERIES
  `append_lock` then the `LOSSY` lock (held until the SERIES record is synced, so a create's records are the last ones
  at a crash): marker committed, `LOSSY` records synced (META's word first, M1), install, SERIES record synced, publish.
  **At a writer's open** a trailing run of create-flagged records all naming the id SERIES would give next is a remnant,
  cut like a torn tail; any other record naming an id SERIES lacks is damage. An existing name answers its id when its
  history is the one asked (a retried create), else `TSDB_ERR_INVALID`. Mutants `createseriesfirst` (a crash leaves a
  lossless series), `createorphankeep` (the next plain create gets the remnant's setting), `createtwomarkers` (a member
  fed up to the first of two markers and promoted diverges). Test: a create with several entries, crashed at every
  step, leaves the whole history or none.
- **S6. Every apply of `MK_LOSSY` takes the locks its leader-side op takes, in the same order** (a create and a rule
  the SERIES `append_lock` then the `LOSSY` lock; a set the `LOSSY` lock). A replica applies a create through the
  writer's create with the marker step left out, never through a helper that takes `append_lock` itself under the
  `LOSSY` lock (`eng_series_apply`, `src/db.c:1741-1744`) and matches rules as for a plain create. Mutant
  `replcreateplain`.
- **In memory**: a `has_lossy` flag (one relaxed load per write without settings); with settings, the distinct
  histories (usually a handful) in a small table, and per series a 2-byte index in a page table allocated only for id
  ranges holding a lossy series (the latest table's scheme, `src/internal.h:2197-2199`). Cost (**estimate**): nothing
  with an `all` rule only; 2 bytes x series covered otherwise (2 GB at the 1-billion-series target if every series is
  covered selectively); 24 bytes per series record on disk. Rules are re-evaluated at open (one glob match per series
  and rule, **to be measured** at 10^8 series). **S7. A series gets its entry before its id is published**, on the
  writer (before `src/series.c:631`) and on a replica (its plain create matches the rules there; a create's
  `MK_LOSSY` installs the marker's history and matches none), so no write sees it lossless.

**META and its `requires=` words.** META gets **`requires=lossy`** so an older binary refuses the volume by name. **No
`FORMAT_VERSION` bump**: no part, block or WAL byte changes.

- **M1. The word comes before the file and never goes.** Every member writes `requires=lossy` (tmp, fsync, rename,
  directory fsync) before it creates `LOSSY`, and never takes it out (5.10). **An open that finds `LOSSY` while META
  lacks the word fails, naming both; a read-only open fails only if a second read of META, after `LOSSY` is read, still
  lacks it** (a writer's first create writes the word, then `LOSSY`, between the open's two reads; the site plan's MT-1
  has the same rule), so a copy path that lost the word fails loudly in its tests. Mutants
  `lossynorequires` (a replica without the word), `restorestrips` (restore rebuilds the line from its own flags: the
  restored volume's offline open fails), `metawordtable` (the word in the parser but not in `meta_edit`'s table: the
  snapshot install drops it), `addcopieslossy` (the volume add copies the root's line: an empty volume says lossy).
- **M2. Every rewrite of META on an open engine takes one per-engine `meta_lock`** (`eng_meta_require`, `eng_meta_edit`;
  the feed's enable and disable and `v8_parts_account` move onto it), with the directory fsync through `eng_sync_dir`.
  Two rewrites at once lose one change: each renames a whole file it read before. Lock order: `meta_lock` under
  `flush_lock`, the caller's own locks (`LOSSY` lock, SERIES `append_lock` before it; the site plan's source lock) or a
  replica's applier locks;
  above `dir_sync_lock` and `fail_lock` only; never under `publish_lock`, `latest_rw`, `db->lock` or `buf_lock`. Shared
  with the site plan (its 5.9): L2 or its track S2a, whichever comes first. Mutant `metanolock` (a first setting racing
  a feed enable or `v8_parts_account` loses one word, and the next open fails).
- **M3. No META rewrite runs beside a still-open old engine at a promotion or demotion.** `chunkpeer_cluster_prepare`
  (which writes `requires=tier,ec` in a conversion, `server/chunkpeer_cluster.c:743-760`) runs today before the old
  engine is closed (`server/repld.c:2190`, `:3399`); it moves between the close and the open. Test: `test_cluster
  redund` with the old engine's merge thread held inside a META rewrite across the swap. Mutant `prepareopen`. Shared
  with the site plan (its MT-3, track S2).
- **M4. A writer outside the engine is removed, not locked against.** The first `tier add` writes `db_id=` into the
  root's META from another process, under `VOLUMES`' lock, which the engine does not take (`src/tiers.c:980-1046`,
  `src/volumes.c:2171-2191`). So the root's writer open gives META `db_id=` before any engine thread can rewrite it
  (a new root in the META it creates; an existing one after `LOCK`, under `VOLUMES`' lock), **synced whatever
  `opt.fsync` says** (a lost `db_id=` fails every later open once `TIERS` names a store). **It never mints one that a
  store expects**: a root whose `TIERS` names a store while META lacks `db_id=` still fails the open, writing nothing
  (`src/volumes.c:1130`: the stores carry the lost id, so a new one would make them foreign). An open refused with
  `TSDB_ERR_LOCKED` leaves the directory as it was. Shared with the site plan. Tests: a first `tier add` racing a
  writer's open (with and without `VOLUMES`), beside a first lossy setting, crashfs with `fsync = 0`. Mutants
  `dbidlate`, `dbidnolock`, `dbidnosync`, `dbidremint` (the writer open of `test_tiers`' strip case succeeds). Tests
  that assume a fresh root has no `db_id=` change with it: `tests/test_tiers.c:466-468`, `:619-628` with `:662-672`
  (the strip case removes the minted line from the META it saved), `:752-756` (a root without one is made by hand).
- **M5. Every reader of META reads the whole file** through one helper that returns NUL-terminated text (or refuses a
  META that fills its buffer), never a prefix; today several read 512 to 65,536 bytes (`src/db.c:572-579`,
  `src/ecpart.c:561-565`, `server/restore.c:1100-1119` and others), and both plans make META longer. **A rewrite
  writes back what it read, sized from it.** The readers found at `2255a4d3` are not a closed list: a source check in
  `make test` fails on a read of a file named `META` outside the helper (allow list: chunk stores' and disks' own
  `META`, fsync-only opens) and on a search for `"requires="` outside `src/feedfile.c`. Test: a META padded past
  64 KiB with an unknown line ahead of `requires=` survives open, reopen, `v8_parts_account`, a first setting, an `.ec`
  part open, a snapshot install and a restore. Mutants `metashortread`, `metanonul` (an unterminated buffer: an
  overread under `make asan`). Shared with the site plan.
- **M6. `requires=` is parsed only by `meta_requires_parse` and rewritten only by one function of
  `src/feedfile.c`.** The parser says whether it saw an unknown word whatever its buffer holds, and every caller refuses
  on that (today a 94-byte unknown word passes as known). The rewrite keeps every word it does not decide: the restore
  rebuilds only `cluster`, `replica`, `tier`, `ec`, `feed`; the volume add drops the per-volume words (`lossy`,
  `lossyfilter`, the site plan's `site` and its `site=` line). The parser's and writer's word tables agree, and the
  CLI's root whitelist (`tools/tsdb-cli.c:2142-2152`, `tier set` and `tier status`) asks the parser. `bkexport`'s
  scratch META writes `lossy` (and `lossyfilter`) with a `LOSSY` file. Mutants `reqshortbuf` (the snapshot install's
  96-byte copy cuts `ec`: an EC copy installs as plain), `requnknowndrop` (a 200-byte unknown word dropped and the open
  succeeds), `clitierwords` (`tier status` / `tier set` refused on a lossy root). Shared with the site plan.
- **M7. A copy of META is the bytes that were read.** `snap_make` reads META, then opens it again to copy
  (`src/snapshot.c:925-927`), so a rewrite in between leaves a META cut inside its `requires=` line; it writes the
  buffer it read instead. Shared with the site plan. Mutant `snapmetareopen`.

**Replication, snapshots, backups.**

- **C1. `MK_LOSSY` = 17** (after `MK_SESSION`, `MK_TYPE_LAST` moved) is appended like `MK_RETENTION`: marker first,
  naming the offset its record will have, then, once committed, the record, under the file's own lock. A second apply
  finds its record at that offset and checks it instead of appending (a restart applies again from its floor).
  **`MK_LOSSY` is not gated in `mk_type_admitted`** (`src/marker.c:54-61`): a replica syncs the segment holding its
  first `MK_LOSSY` before the apply writes the word into META, so a gate would make its open refuse its own log after
  a crash in between. An older binary never meets it (5.10). Mutants `lossygated`, `lossynomarker`.
  **A leader's own `MK_LOSSY` stays where a reopen applies it again until its effects (the word, its records, a
  create's SERIES record) are synced.** A replica syncs them before its position moves; a leader writes them after the
  commit, and a reopen as a replica (a failover, a restart) skips only segments at or below both RSTATE's `kept` and
  its commit floor (`src/replica.c:479-481`), while every flush saves `kept` (`src/memtable.c:2781-2785`). So from
  before the append until those syncs no flush names the marker's segment in `kept` or removes it; else a kill or power
  cut there leaves a member with neither, which serves rounded rows as exact if promoted. A finer change has this from
  `flush_lock` (W8; CLASS too, `src/classes.c:481-487`), **every other leader `MK_LOSSY` (W3, SR2) from a pin at its
  position** that the `kept` save and the removal respect, let go after the syncs or a refusal that appended nothing
  (a deposed leader's only at its engine's close); never from `flush_lock` for this plan's own markers (W4's order,
  S4; the site's GT-0 takes it before the `LOSSY` lock, never after). The floor is no guard: the replication driver
  saves it on its own as the commit point moves (`server/repld.c:2434-2447`). SERIES, STATE and RETENTION records
  follow their commit the same way today, under their own lock alone (`src/series.c:562-586`, `src/retention.c:734-791`):
  the same gap, older than this plan (O17). Test: a leader killed and power-cut with the sync held while a flush and a
  floor save run, for a finer change, a coarser set, a rule and a create, reopened as a replica and promoted: the entry
  is there. Mutant `lossykeptpast` (a W3 change without the pin).
- **C2. The snapshot barrier and the backup cut read SERIES's and `LOSSY`'s lengths together, under both locks** (SERIES
  `append_lock`, then the `LOSSY` lock, as creates and rules take them), today each under its own lock alone
  (`src/snapshot.c:630-645`, `src/bkcut.c:558-577`). `LOSSY` read first, a create between the reads leaves a copy
  with the series and not its setting (a backup restores it lossless for good); SERIES first, a setting for an id the
  copy's SERIES lacks (damage at open). The barrier's one nesting; it adds no lock-order edge, and the "never nested"
  comments and AGENTS.md's snapshot rule change. **A copy holds no finer record written after its cut** (W15): the cut
  notes `lossy_gen` in its hold (even there: a finer change holds `flush_lock` while odd, W8) and is made again
  (`SNAP_RETRY`, `BK_RETRY`) when the barrier finds it moved; the backup cut also takes `parts_v8` from the hold's part
  list, never from META read after it (`src/bkcut.c:952`, while `v8_parts_account`, `src/db.c:664`, may drop the line:
  a race that exists today). The same change serves site CUT-3. Mutants `lossysnaporder`, `lossysnapseriesfirst`,
  `lossysnapskip`, `copyfinerpastp`.
- **C3. `LOSSY` is in every list of dictionary names** (a search for `"RETENTION"` finds all but one): the backup
  cut's copy list and name check, the target store's (`bks_kind_name_ok`), `restore-data`'s two lists (the second is
  what its cleanup keeps), `bkexport`'s, `engine_file_name` (a volume add refuses a directory holding an engine's
  files), and the import's undo (`vname_engine`, `tools/dump.c:1167-1171`; CLASSES is missing there too). The search
  misses `tsdb DIR upgrade`'s scan (`up_scan`, `src/volumes.c:5062-5085`), which names no dictionary: it refuses a
  `LOSSY` file in the format-8 directory it carries over before writing anything (a newer release's file, as it does
  `.ec` names), since M1 would fail the upgraded volume's first open. Tests: a target store refusing the name fails the
  backup; a failed import into a lossy volume leaves no `LOSSY` file; such an upgrade is refused with nothing written.
- **A setting change of an existing series publishes MANIFEST** (a leader's and a replica's apply alike, as `ret_set`
  does for RETENTION, `src/retention.c:849`), so a follower shows it at its next poll even with no row after it.

**Followers and read-only opens** read SERIES and `LOSSY` without the writer's locks, often over NFS, so they rely on
the order of the writes: a create's `LOSSY` records before its SERIES record (lock held until it is synced), a rule's
record before every series created after it, every setting synced before any row is rounded with it (5.6). One engine
function (`eng_series_reload`, `src/manifest.c:970`, today SERIES only) reads both, and every reload of SERIES on a
follower or read-only open goes through it: the refresh at a MANIFEST change, the WAL tail, lookups on a read-only
handle, the read-only open, and any read of SERIES made to judge another file against it (the site plan's LD-1 for
`SITEHOLD`): ids it loads get their settings before they are published (F1, F4). Its invariants:

- **F1. An id is published only with its setting set.** Lookups find an id only once its entry is set, as a writer's
  create sets it before publishing. Mutants `publishbeforeset`, `lookupnolossy` (a lookup's reload reads SERIES alone:
  a series created lossy answers NONE).
- **F2. `LOSSY`'s bytes are judged against a SERIES count read after them.** Applied: rules whose `first_id` is at most
  that count and records of ids below it. The read stops (offset before the stop) only before a setting record newer
  than its MANIFEST (F7) and at a trailing run of create-flagged records all naming the id equal to the count, of any
  length: a create in flight or a remnant, never applied, so the writer's later cut never makes `LOSSY` shorter than a
  follower's offset. Anything else beyond the count, a file shorter than the applied offset, or a changed record before
  it **holds the view**. A count read before the bytes would make steady creates look like damage. Mutants
  `followlossyfirst`, `followpending`, `followrunhold`, `followjudgeearly`, `followrulehigh` (a rule applied above the
  count: a stale second SERIES read gives an older id the rule's entry; a writer's open of such a file must fail).
- **F3. Histories are derived in file order over every id the view holds, published or not.** An id whose name
  arrives after bytes were applied takes the newest applied matching rule's entry. Mutants `reloadnomatch` (a plain
  series under a selective rule reads as exact), `followrulelate` (rules applied to published ids only).
- **F4. Loaded and published are two counts; only the published one is visible.** Ids a second SERIES read loads wait,
  unpublished and found by no lookup, for the next reload, which publishes them even when it reads nothing new; their
  names are freed with the dictionary. Mutants `loadedstranded`, `loadedvisible` (also run under ASan).
- **F5. The hold is timed by the reading function itself, one timer for both files.** While held it answers "held"
  (`TSDB_ERR_STOPPED`, as the refresh does for a view it keeps): every caller keeps its view (the tail shows none of
  the held bytes and keeps its offset before them); nothing counts it in `st_follow_errors` or logs it. Past
  `follow_patience_ms` (`src/manifest.c:48`) it logs one line naming the file and offset and returns
  `TSDB_ERR_CORRUPT`, which callers pass on. SERIES's momentary failures (out-of-order NFS appends) use the same timer,
  in `series_bad_since`'s place. Mutants `lossyholdsilent` (left to existing timers, which never start at the tail),
  `tailswallowlossy` (the tail turns the failure into a wait; the line names the wrong file), `seriesuntimed` (a
  healthy follower fails at its first poll), `heldcounted`.
- **F6. A read-only open never fails on a held answer and never returns with its view held.** Each of its calls of the
  function retries a held answer every 10 ms until it clears or turns `TSDB_ERR_CORRUPT`, its first read included;
  with MANIFEST, its loop waits on the function's timer whatever `follow_version` says. Mutants `roopenheldempty` (a
  held first refresh opens an empty database), `roopenfirstfail`, `roopentailheld` (the loop waits only while
  `follow_version` is 0, and the tail's rows are missing).
- **F7. A view's settings are read after every row it shows** (an earlier read can miss the setting a row was rounded
  with), **and a finer one is applied only with a MANIFEST newer than it** (W15). So the refresh reads `LOSSY` after
  MANIFEST; the WAL tail after each read of new bytes (a setting change publishes no part) **unless `LOSSY` is as last
  applied** (size equal to the applied offset, last applied record unchanged, no hold; growth alone is not the test);
  the read-only open without MANIFEST once more after its replay; a shipper after the rows it ships (5.7). A series
  record without the create flag (creates have no rows, rules are never finer: P4) waits for a MANIFEST naming a
  `LOSSY` length past it (each names the length read before its part list; a setting change publishes one, 5.5, as a
  writer's open does, `src/db.c:1286`): the view and its tail stop before it, untimed and not a hold (F5, F6). Mutants
  `followtailnolossy`, `tailgrowonly`, `roopenlossyearly`, `followfinerearly`. Cost: an open, `fstat` and one-record
  `pread` per segment with new bytes; a lookup of an unknown name on a read-only handle also opens and `fstat`s
  `LOSSY`, per volume.
- Tests (L2): a follower refreshing during creates with a setting (several entries, changes between them, a writer
  killed between a create's `LOSSY` sync and its SERIES record) never shows a series without it, holds or reports
  damage; followers and read-only opens report a selective rule's bound for a plain series created under it (refresh,
  tail, lookup); a follower polling while a series is set coarser and written to, with no flush, reports every tailed
  row's bound from the new entry; a follower whose SERIES is shorter than it read for a moment keeps serving.

### 5.6 Where rounding happens, and changing the setting

**Where.**

- **W1. Rounding is an argument, decided only by the write entries that hold a caller's values**: small batches (into
  a per-thread scratch of at most `wal_max_batch_rows` values, before the WAL append and outside `buf_lock`; not
  `SCR_IN_*`, which belongs to the caller, `src/insert.c:25-26`), large inserts and replaces (in pieces of at most
  `SORT_CHUNK_ROWS` where values are handed to the part writer, on the already-sorted path as well as the sort chunks,
  so no copy of the whole input is made: a float64 insert of 10^9 rows would otherwise need 8 GB more), and phase 1
  of the leader's parallel insert. **A flush never rounds**: its rows were rounded before the WAL or stored exactly.
  Mutants `largeskip` (one large path not rounded, the sorted one included), `flushrounds` (a flush rounds a
  stored-exactly row).
- **W2. The "store exactly" flag reaches every call that may round, retries included** (the parallel insert's retry
  after a class switch, the small write's retry). Mutant `exactretry`.
- Cost: one pass over the values of lossy series (**estimate**: about 1 ns per value scalar, less vectorized); L3
  measures time **and memory** with `build/insert-bench` at 1 to 10^9 rows per call.

**Ordering a change against writes in flight.** A write reads the setting, rounds, then appends; a change can commit
in between. **Only a finer change needs ordering**: a row rounded with the older setting of a coarser change, or not
rounded at all, is within the new, larger bound.

- **W3. A change that makes no series finer takes no write lock and no `flush_lock`**: every rule (P4), every create
  (its series has no rows and no write can name its id before the install), and a per-series or list change that is
  coarser for each of its series. It takes the `LOSSY` lock (a rule and a create the SERIES `append_lock` first), checks
  under it that it is still not finer (found finer after all, it lets go and runs as a finer change), and keeps the
  order marker, commit, record, install; on a leader C1's pin keeps its marker's segment out of `kept`.
- **W4. `has_lossy` is set once and never cleared, by a volume's first setting (always a W3 change: every series
  starts at NONE), under `flush_lock` taken before any lock of the setting itself** (a replica's apply likewise), so a
  flush either builds the `wtail` entries of W11 or ran wholly before rounding began; set by a setting that then fails,
  it costs only those entries. **Lock order: `flush_lock` > `cls_rw` > `LOSSY` lock (W8), SERIES `append_lock` >
  `LOSSY` lock (W3, S5, S6); no lossy op takes `flush_lock` under either** (AGENTS.md's order gains them). Mutant
  `hasflagnested` (`flush_lock` taken under the `LOSSY` lock: a first setting racing a finer change deadlocks).
- **W5. The sequence count.** `lossy_gen` per volume is odd while a finer change is in flight and even otherwise;
  finer changes are serialized, and the count is odd only inside a change's write hold of `cls_rw` (W8), so a write
  that rounds under a read hold (W6, W7) always reads it even. A small write takes no `cls_rw`: it reads the count (g)
  before rounding and checks it **under `buf_lock`, in the same hold as its append**. It appends when (a) it rounded
  no value, (b) g is even and the count is still g, or (c) the count is odd and is g or g + 1 (the change in flight is
  the one g saw or the first after it) and none of its series is among that change's ids (published under `buf_lock`
  when the count turned odd). **A count read odd never counts as unchanged**: a write to a series the change makes
  finer rounded with the entry the change replaces, and its row may lie past the `from_ts` already searched.
  Otherwise it appends nothing, waits while the count is odd and its series are affected, and **rounds again from the
  caller's values**, never from the rounded copy (a second rounding). Writes to other series never wait. Mutants
  `gennocheck`, `genanymove` (appends after any count change when none of its series is in the change in flight: a
  whole finer change of its series ran between), `genoddpass` (passes (b) with g odd: a write to an affected series
  begun while a change is held odd appends a coarse row above its `from_ts`), `genunlocked` (`buf_lock` let go between
  the check and the append), `rerounded`.
- **W6. Large writes round inside their `cls_rw` read hold, which lasts until their parts are listed.** `cls_freeze`
  takes `cls_rw` when partition classes **or** `has_lossy` are on and returns whether it did; `cls_thaw` takes that
  answer; and that answer is the write's rounding decision. A write whose freeze took no hold rounds nothing and never
  reads `has_lossy` again in that call (its rows are unrounded, within any bound). Mutants `freezenoclass`,
  `freezereread`.
- **W7. Any path that lets go of `cls_rw` between rounding and publishing checks `lossy_gen` again**: the leader's
  parallel insert records it in phase 1 and compares it beside `cls_gen` at both places phase 2 publishes; a mismatch
  takes the existing retry, which inserts again from the caller's input. Mutant `p2nogen`.
- **W8. A finer change runs like a class switch** (`flush_lock`, `cls_rw` for writing with at most
  `CLS_SWITCH_WAIT_MS` of waiting, then the `LOSSY` lock, all held until the count is even again): count odd with the
  affected ids published, `from_ts` (W9), on a cluster leader `MK_LOSSY` committed, the record synced, then the entry
  installed and the count even. **No setting is visible** (to writes, `SERIES_LOSSY_GET` or statistics) **before its
  marker has committed and its record is synced**, and **any failure after the count turned odd makes it even again**
  with the old entry in force (a deposed leader answers `TSDB_ERR_INDETERMINATE`; the next leader's log decides). So
  every row of a series made finer was appended before the count turned odd (W9's search sees it: it lies below
  `from_ts`) or was rounded after the install; lying before the marker in log order is not enough. Mutants
  `lossyearly` (installed before commit and sync: a deposed leader serves a setting no member keeps), `lossygenstuck`
  (a refused change leaves the count odd).

**Rows already stored at later timestamps.** A row stamped in the future can be written before the change. After a
coarser change such a row has the finer rounding (or none), within the new bound. After a finer change or NONE it has
the coarser rounding, which the new entry would under-report. So:

- **W9. A finer change's `from_ts` lies past every row the series may hold and never below now.** It is one past the
  newest timestamp the series has anywhere (parts, memtables, WAL segments that may replay, dropped partitions not yet
  durably gone: the class switch's search, `src/classes.c:1323-1347`), and **never below the leader's `eng_now_ms`, on
  every role** (cluster leader, single server, a volume the site plan's shipper reads; no role test guards it). Why
  now: a replica merges expired rows away later than the leader, so a coarse row can lie in its part hidden only by
  the cutoff and come back into view when retention is lengthened, and a site's central copy keeps rows the site
  expired. Each such row expired under the cutoff of an earlier time, so it lies below that time's `eng_now_ms`, which
  never goes back (`src/retention.c:639-662`, across restarts through `CLOCK`, `:651-658`; across a failover as far
  as the members' clocks agree). The class switch's clamp, the current cutoff (`src/classes.c:1342-1347`), is not
  enough: a lengthened retention lowered it below rows that expired under the shorter one. A `FROM_TS` asked is moved
  up the same way; a past range is made more exact only by a rewrite with the store-exactly flag (D15). Mutants
  `lossyfinerearly`, `finernocutoff` (no clamp at now: a lagging replica reports an expired coarse row under the finer
  entry after retention is lengthened), `finerlivecut` (the clamp is the current cutoff).
- **W10. The search reads parts only through the SIGBUS guard.** Today `part_newest` reads the index in the bare
  mapping (`src/classes.c:941-946`), so a part going bad under it would kill the process inside the change's hold. A
  damaged, faulted or faulting part counts with its whole range's newest timestamp (`p->max_ts`): the change neither
  fails nor lands `from_ts` at or below a row. **Every read of a part's mapping this plan adds is guarded.** The search
  is the class switch's, so this covers the switch's T too. Test (L3, `test_busguard` engine mode). Mutants
  `finernoguard`, `finerfaultskip`.
- **W11. Every WAL segment that may still replay is under a `wtail` entry covering every row it holds, holds only
  unrounded rows, or on a leader lies below `wtail_from`.** Entries exist today only with partition classes on
  (`src/memtable.c:2906`); they are built when `has_lossy` is set too. A segment the open's replay cannot remove
  (`src/memtable.c:3780`, `:3796-3806`) gets an entry built from **every row the segment holds**, never from the
  memtable (the replay skips rows whose partition has a part from that segment; a later drop of that partition makes
  the row replay again). Mutants `wtailnoclass`, `openstucknotail` (also above a switch's T), `openstuckskipped`.
- **W12. On a leader, a finer change answers `TSDB_ERR_UNAVAILABLE` at once while the members' replay floor is unknown
  or below `wtail_from`**, having changed nothing (every promotion raises `wtail_from` to the log end,
  `src/memtable.c:2053-2057`; those positions may hold rows a member rounded coarsely before a failover). It never waits
  inside the call: a member down or a learner filling holds the floor for hours, and a request worker must not wait
  that long. Clients retry within their budget; the CLI says why. Mutants `finernofloor`, `finerwaits`. On a single
  server no change waits.

**Many series at once** (`SERIES_LOSSY_SET_MULTI`): each series gets its own record with its own `from_ts`, never one
shared value. The search of one series visits every listed part, and large writes wait for the whole write hold, so
the list runs in batches (consecutive runs in list order, never spanning two volumes), each one hold with its markers
and records; a batch that makes none of its series finer needs no hold. The batch size comes from L3's measurement so
one hold stays well under `CLS_SWITCH_WAIT_MS`.

- **W13. A call that recorded part of its work never answers a status the clients resend as "not applied"**
  (`UNAVAILABLE` and `MOVED` promise it, `include/tsdb_protocol.h:193-204`, and a resent list gives its changed series a
  second entry). A refusal before any batch was recorded answers the batch's own status; one after is
  `TSDB_ERR_PARTIAL` (protocol 13's body, one row per id, the bit set for each id not changed; in C, `*done`). **An
  unknown outcome is never answered as either**: a batch whose leader was deposed after its marker was appended answers
  `TSDB_ERR_INDETERMINATE`, which tsdbd never puts on the wire (it closes the connection, `server/tsdbd.c:1754-1764`),
  and the CLI names the ids of unknown outcome to look at before sending any again. Mutants `multiunavail`,
  `multiindetpartial`.
- **W14. A client keeps that contract across frames.** A long list goes as several frames in list order; an id
  named twice anywhere is refused before the first; once a frame recorded anything, a later failure makes the call
  `TSDB_ERR_PARTIAL` over the whole list; a frame refused `UNAVAILABLE` is resent alone within the budget (today's
  retention loops return the failing frame's status, right only for idempotent calls). **A cluster client's unit of
  `exec` is one frame of one volume** (`exec` reruns the whole call on `MOVED` or `UNAVAILABLE`,
  `client/rust/src/cluster.rs:586-690`); the duplicate check, grouping and mapping of `PARTIAL` rows back to the
  caller's indices are the client's. Mutants `multiframeraw`, `clusterexecwhole`, `clusterpartialdrop`.
- **W15. No view pairs its rows with a finer entry installed after it was taken.** W9 puts `from_ts` past the rows the
  series holds when the change runs, but a delete or replace and a merge, or a drop, since a view was taken can have
  removed a coarse row stamped past now that the view still shows (the read-only open meets the same race for CLASSES,
  `src/db.c:1236-1239`). So a query leaves out finer entries installed after its snapshot (A2), a follower applies a
  setting record only with a MANIFEST newer than it (F7), a snapshot or backup cut is made again when a finer change
  ran between its hold and its barrier (C2); a central site reads such a row under the finer entry until the site's
  delete reaches it (X1, O12). Test (in A2's, F7's and C2's tracks): each view taken, then such a row deleted and
  merged away and the series set finer: the view still reports the coarse bound.

With W3-W12 and W15, **a row's documented bound covers its real error in every view, with no window** (O12 aside).

**The bound reported for a range** (the rows read, which for a TWA reach past the range asked; for a declared filter the
time the answer stands for; 5.8, A3) comes from the history entries covering it, kept apart by kind (absolute and
relative are different units): the largest `step/2`, the largest `2^-(m+1)`, and which kinds occur. Each is a
conservative upper bound.

**Re-rounding old data** (`tsdb series requantize NAME --from --to`, a `replace_range` per partition) is a separate,
explicit command, never a side effect; whether it is built in phase Q is decision D11.

**Storing exactly in a lossy range** (repair, import): the store-exactly flag skips rounding. It needs the setting's
right besides the write's (P8, D8). The documented bound of that range stays as it was, still an upper bound. This is
how an operator undoes a too-coarse setting for a past range: set the series finer (or NONE) from now, and replace the
bad range with the raw data from its source with the flag (D15).

### 5.7 Interactions

- **LWW, duplicates, replace, delete**: unchanged. Rounding happens before the row exists; `replace_range` rounds its
  replacement rows with the setting in force at their timestamps.
- **Latest table, granule statistics, hour/day cuts, partition classes, settled/EC tier and digests**: all work on
  stored rows, identical on every member. Nothing changes; `tests/test_latest.c`'s comparison keeps holding.
- **Change feed, Pulsar sink, spool**: they carry stored values; **a setting is not an event of theirs** (a single
  server writes no `MK_LOSSY`, and a leader's is no feed event). **X1. A reader that must say which bound its rows have
  (today only the site plan's shipper) reads `tsdb_series_lossy_history` after the rows it ships** and sends what
  changed ahead of them. Every entry that rounded one of the rows was synced before the row was appended (W8), so a
  later read holds it; a later coarser entry covers them, a later finer one lies past them **except a coarse row stamped
  past now that a delete removed after it was shipped and before the change** (W15): central reads it under the finer
  entry until that delete applies there (open: site plan ST-1, Q10; O12). The history is in memory: no I/O. Test (L3,
  single server and cluster leader): a reader looping "rows, then history" beside coarser and finer changes with no
  flush documents every row with a bound at least its error.
- **Export** (`docs/export-format.md`): rows are exported as stored (rounded). A new **optional** record `LOSSY`
  carries a series' whole history (rule entries included, at most `TSDB_LOSSY_HISTORY_MAX`), **right after its SERIES
  record, before its STATES and CHUNK records** (L5 adds it to the format's record order). Stream version stays 1. The
  record precedes the rows, so **the exporter reads the history again after the series' rows and fails, naming the
  series, when it grew**: an entry added meanwhile may have rounded rows the stream documents with the older ones
  (mutant `exporthistonce`). An older reader skips the unknown optional record (`tools/dump.c:2208-2212`) and
  imports an **ordinary, unmarked** series holding the rounded values (its SERIES reader ignores anything else,
  `tools/dump.c:1763-1777`, so a field appended there buys nothing). This is accepted: the record stays optional so
  that export and import remain the way back to an older build (5.10), and the upgrade notes say the marker is lost
  there (D14).
- **Import invariants:**
  - **X2. A series with a `LOSSY` record, new in the target, is created with the stream's whole history in one step
    before any of its rows** (`SERIES_CREATE_LOSSY` with `--server`), its rows written as exported with the
    store-exactly path. The public set ops would record another history (a finer entry moved past the rows; a target
    rule at a plain create holding a later entry the stream's are refused against). So export then import is faithful
    byte for byte, history included. A server below protocol 17 refuses such a series, naming its protocol. Mutant
    `importhistlate`.
  - **X3. Nothing of a series changes at its SERIES record.** The importer only looks the name up and checks it there;
    its create, volume add and retention set (also with `--server`) and `--replace`'s retention set move to the next
    record this build knows (its `LOSSY` record, a `STATES` or `CHUNK` record, or its end record; unknown optional
    records skipped first), after that record's checks. Mutants `importretentionearly`, `importserverearly`.
  - **X4. A series without a `LOSSY` record** is created as `SERIES_CREATE` creates it (so a target rule for future
    series applies) and its rows are rounded once by the target's setting (the `FROM_ALL` default exists for this), also
    into an existing lossy series. **`--exact`** stores them unrounded instead, with the store-exactly flag and its
    right (D15's repair in import form).
  - **X5. A series with a `LOSSY` record, existing in the target** (`--merge`, `--replace`, a rerun) is stored exactly
    **only when the target's history documents every one of its rows with a bound at least as large as the stream's**
    (over a range holding every row of the series in the stream, reaching the stream's range end for a declared filter's
    entries, A3: the stream's setting is `NONE`, both are absolute modes with `target_abs >= stream_abs`, or both are
    `MANTISSA` with `target_rel >= stream_rel`); else the series is
    refused with one line naming both settings and the first range not covered, and none of its rows is written
    (rounding again would be two roundings). A rerun always passes. **The check comes before any row of the series is
    written or anything of it changes**: a file is read twice, so the verifying pass notes each such series' first and
    last timestamp (16 bytes per series) and the applying pass checks that span; a stream read once (stdin,
    `--no-verify`) checks over the header's range (everything, for a full export or `bkexport`) and its refusal says to
    save the stream to a file first. Mutants `importmergeany`, `importcheckrows` (a per-row check writes early rows
    before refusing), `importcheckheader` (a file checked over the header's range refuses an older export it should
    accept).
  - **X6. One batch, one way of writing.** Rows stored exactly and rows the target rounds never share a batch, and the
    batch's way is that of every row in it at every moment, the error path's write-out included: a series' check and
    the write of the batch come before the way changes. **Every row-writing call of the import carries the way**
    (the batch insert, and `--replace`'s single `tsdb_replace_range` at the series' end record, which becomes
    `tsdb_replace_range_ex`). Mutants `importbatchmix`, `importflagearly`, `importreplaceround`.

### 5.8 How answers say they are approximate (mandatory, in L4)

1. **Series info** and listings show the mode and the worst-case error as `±0.005`, from `SERIES_LOSSY_GET` (P7).
2. **Every query's statistics** carry the bound of what was read in three fields (one number cannot hold an absolute
   step, a relative width and a filter that leaves counts unbounded, and one multi-series call can mix them):
   - `max_abs_error` (double, value units): the largest `step/2` over step entries read; for a declared deadband or
     swinging door (phase E), its band `e`;
   - `max_rel_error` (double, a share): the largest `2^-(m+1)`; each value is within
     `max_rel_error x max(|v|, smallest normal float)` (the second term covers subnormals);
   - `lossy_flags` (u32 bits: `STEP` 1, `MANTISSA` 2, `DEADBAND` 4, `SWINGDOOR` 8).

   All 0 means exact. New fields at the end of `tsdb_query_stats` (24 bytes with a u32 of padding, ABI bump), in
   `LAST_STATS` for protocol-17 connections (112 bytes, P7), and in the forwarding tail. They are there from phase Q,
   so phase E changes neither the ABI nor the protocol. The CLI prints them after `query` (beside its elapsed time) and
   `latest` (which prints no statistics today): `values within ±0.005 (lossy)`, `values within ±0.0122% (lossy)`, both
   joined by "and", and for a filter `rows filtered (deadband ±0.5): counts, sums and plain means count kept rows only;
   use the TWA`; the clients give the same warning when a plain mean, count or sum is asked of such a series (6.4).
3. User docs with the table of 5.3, the sum warning and the steady-signal example land in L4.
4. Metrics (D12): `tsdb_lossy_series` per volume, and an estimate of value bytes saved.

Invariants of the three fields (A for "answers"):

- **A1. A largest value and a set of bits, never a sum, on every path that combines statistics**: noted into the run's
  statistics by atomic maximum and OR, and every fold (the engine's `qstats_fold`, `latest_acc`, the forwarding tail,
  the clients') takes maximum and OR where counters add. Mutants `boundstore` (stored, not raised: the series that ends
  last sets them), `latestsum` (`latest_acc` adds the errors of its chunks).
- **A2. The query of one series notes its bound once its own jobs have joined, on whatever thread runs it**, never
  inside a worker doing a piece of its work (those run with private statistics or none, `src/query.c:1606-1607`,
  `src/twa.c:470-471`). A helper of `tsdb_query_multi` runs whole series with the call's statistics and notes there.
  `tsdb_latest` computes them on the calling thread after its jobs return, over A3's range of each answer. **The bound
  counts no finer entry installed (on a follower, applied) after the snapshot or cut its rows come from** (W15).
  Mutants `latesthelper`, `multihelperbound`, `querylatefiner`.
- **A3. The range is every stored row whose value enters the answer**, never just the range asked and never the
  snapshot's read range: a TWA carries in the last reading before `start` (back to the retention cutoff when
  `max_gap_ms` is 0) and a linear TWA closes with the first reading at or after `end` (`src/twa.c:24-29`, `:896-897`).
  A wider range only over-reports and is allowed inside the range asked and those two readings. A later query that
  reads outside its range must say so the same way. **A declared filter's entries (phase E) are judged over the time
  the answer stands for, not over rows**: the readings a filter dropped are no rows, so an entry that starts after the
  last row read would be missed. For them the range is the range asked with those two readings, and for `tsdb_latest`
  from the returned row's timestamp to the end asked (every entry below the end when no row is returned): its value
  stands for the readings up to the end. Mutants `twaaskedrange`, `twasnaprange`, `filterrowsonly` (phase E: a deadband
  set after the last stored row, then `latest` and a count over the readings it dropped report exact).
- **A4. A call's statistics describe the whole call, never its last piece.** (a) **A run begins only where none is
  running** (`qs_begin`'s test, `src/volumes.c:3736`): a local-calendar call is one run when outermost and a piece of
  `tsdb_query_multi`'s run inside it. (b) **Every outermost call ends with statistics of its own, zeros when it ran no
  query or sent no request, whatever input made it so** (no id, every name missing, a limit of 0, an empty range, no
  series); a client answers zeros itself rather than ask a server that still holds the call before. (c) **A client
  call of several requests** (frames, probes, fallbacks) reads `LAST_STATS` after each and folds them. (d) **A probe
  notes no bound**: it hands its caller a timestamp or a type, not a value (its three lossy fields stay 0; local
  calendar probes in `src/calendar.c` run in an isolated `qstats` sink so they also preserve `group_local` granule-stats
  decode counts, whereas `src/multi.c` `trim_bounds` folds its non-lossy I/O counters into the multi-query run): a limit
  of 0 asking one row for the type, a local TWA's edge probes (which search the whole series). Mutants
  `localprobestats`, `localnestrun`, `latestemptystale`, `emptycallstale`, `clientemptystale`, `limitzerostale`,
  `emptyrangestale`, `multilastframe`, `multilocallast` (Java `multiLocal`'s fallback saves after each series),
  `twaprobebound`, `limitzeroprobe`.
- **A5. Forwarded queries and `QUERY_LATEST` carry them.** The forwarding tail grows from 96 to 120 bytes
  (`server/fwdreq.h:46`) inside L4a's `PL_CL_VERSION` bump; without it an answer read through a non-leader says
  "exact". tsdbd keeps `QUERY_LATEST`'s statistics for `LAST_STATS` (today only `query_op` ops,
  `server/tsdbd.c:5097-5102`) beside `query_op`, not inside it (a forward would then carry the last chunk's). A
  protocol-16 client's `LAST_STATS` then describes its latest call; the changelog says so. Mutants `tailnolossy`,
  `latestnostats`.
- **A6. Every surface that answers queries shows them.** The cluster clients and the pools gain a per-thread
  statistics call; each request folds the statistics of the connection that answered it, **read before the connection
  or slot goes back to the pool**, on every path (Java's single-series queries manage connections themselves; a call
  split by volume runs one `exec` per volume). tsdb-sql folds over **one statement's execution or one portal**, never
  the session, and sends a PostgreSQL notice ("values within ±0.005 (lossy)") before every `CommandComplete` **and
  every `PortalSuspended`** of an execution that read lossy rows, so it sends its query responses itself (pgwire 0.42.3
  sends rows and the completion with nothing between). tsdb-mcp returns the three fields with every query tool and
  its latest resource. The embedded bindings keep a copy after each call, `latest` included; Python embedded's
  `counter_total` moves to `query`. Mutants `clusterinlinestats`, `clusterlastexec`, `poollastquery`,
  `sqlnoticeearly`, `sqlnoticelastpart`, `sqlfoldsession`, `mcpresourcenostats`, `embedlatestnostats`,
  `countertotalnostats`, `clilatestsilent`.
- **A7. The list of surfaces is a check, not a list in this plan.** Each round of review found a surface the text
  lacked, so a check in `make test-clients` lists the public calls of every client and binding that send or run a query
  (`latest` included), the pools' calls, the CLI's commands and tsdb-mcp's tools and resources, and fails on one the
  statistics test has no case for. The test runs each after a query of a lossy series, over a lossy series, with every
  input that sends or runs nothing (zeros), and split into several requests, engine calls or pool workers (the fold).

### 5.9 Space: how to measure before building

Track L0 adds options to the existing tools, all read-only experiments:

- `build/codec-bench --quantize STEP|--mantissa M` and `build/type-bench --file F float32|float64 --quantize ...`: round
  with the reference `q`, encode as tsdb does, report bits per value, the codec picked, the decimal exceptions (0 for
  absolute steps) and the largest observed error (within the bound).
- Run over the seven generated sensor kinds (`tools/datasets.h`) at steps 10^-1..10^-4 and mantissa 8..20, and over
  the 17 hydraulic sensors and their psi variants (`bench/hydraulic/run.sh`) at one and two decimals fewer than the
  source, **reported side by side**, with a deadband / store-on-change column on the same data. Repeat 5 times, report
  means; today's lossless baseline is measured in the same run.
- Whole database: `build/tsdb-bench --series 100 --points 1000000` with every series lossy at a sensible step per kind,
  against the lossless run of the same day.
- WAL and replication: `tools/bench-cluster.sh --quick` peer bytes per row with and without (4.078 B/row for
  `replicas=3` in an older run, `AGENTS.md:2502`); columnar WAL records are zstd-compressed (`src/memtable.c:1581`),
  so rounded values should shrink them too (**to be measured**).
- Dividing-step misses of the probe gate (5.1), and summary entries: a few thousand encoded with `gix_encode`, bytes
  per entry (section 4, D10).

### 5.10 Upgrade and rollback

- **The compat triple changes.** Protocol 17 bumps `TSDB_PROTOCOL_VERSION`, so L4a bumps `PL_CL_VERSION` and updates
  `tests/data/compat.txt` (`make check-compat`). A cluster takes it in the maintenance window (stop all, install,
  start, `tsdb cluster upgrade finish`); L4a adds a `tests/upgrade/inplace.sh` case. The client floor stays 16: old
  clients keep working, `LAST_STATS` included (P7).
- **U1. No lossy setting before the cluster has committed to the new build.** Every op that logs `MK_LOSSY` (55, 56, 57
  and 59, from a client or `tsdb import --server`) is refused until `upgrade finish` has recorded a triple that knows
  the marker. The rule is "the op logs the marker", not a list: a later op that logs it joins the gate; 58 and a
  `TSDB_EXACT` write log none. The refusal is `TSDB_ERR_INVALID`, which no client retries (a retried `UNAVAILABLE` would
  spend the budget on a state only the operator ends); the log line and the CLI say "finish the upgrade first: tsdb
  cluster upgrade finish". So no marker or `LOSSY` file exists while the operator may still go back. Mutant
  `createbeforefinish` (59 left out).
- **Enabling lossy ends the in-place downgrade path for that volume**: `requires=lossy` stays even if every series is
  set back to NONE (the history still documents rows already rounded). The way back is export and import (5.7). An
  offline `tsdb DIR lossy forget` (removing `LOSSY` durably, then the word, in that order because of M1, under the
  directory's `LOCK`) is decision D14.
- Tests: the previous binary refuses a volume with `requires=lossy`, naming it; a cluster before `upgrade finish`
  refuses 55, 56, 57 and 59 with `TSDB_ERR_INVALID`, sent once by every client, and no member holds a `LOSSY` file or
  the word afterwards; after finish it accepts them; a protocol-17 client of each language reads `LAST_STATS` from a
  protocol-16 server.

### 5.11 Optional codec work (only if L0 numbers justify it)

Each needs a new flag in an existing block kind, hence a `FORMAT_VERSION` bump (AGENTS.md "on-disk format"):

- **Common factor in integer streams** (`BLK_INT_FOR`, `BLK_F64_DECIMAL`, `BLK_DECIMAL_BP`): divide deltas by their
  greatest common divisor per vector. Steps such as 0.05 or 0.5 then cost what 0.01 or 0.1 cost; it also helps
  lossless integer data with a fixed increment.
- **Trailing-zero shift** in `BLK_DELTA_BP` and byte split: makes mantissa truncation pay in every codec.

### 5.12 Failure model

What the design assumes can go wrong, and what holds then:

| fault | what holds | where |
|---|---|---|
| process crash or kill -9 at any step of a write, a change, a create, a rule | rows are rounded before the WAL, so a replay gives the same bits; a change is either whole (marker, record, install) or absent; a create leaves its whole history or a remnant the next writer's open cuts | Q1, W8, S5 |
| power loss (unsynced bytes lost, directory operations reordered) | `LOSSY` and META's word are synced before anything relies on them, a leader's before its flush can mark the marker's segment applied; `db_id=` is synced at the root's open whatever `fsync` says | S1, M1, M4, C1 |
| a failed write or sync | fail-stop, as for `CLASSES` | S1 |
| storage rolled back under a running engine (NFS outage) | the reopen counts `LOSSY`'s lost bytes and leaves the volume DIVERGED | S2 |
| leader deposed during a change or a list | `TSDB_ERR_INDETERMINATE` (connection closed), never "not applied"; the next leader's log decides | W8, W13 |
| failover, a member promoted with a partial log | a create is one record; finer changes wait for the replay floor; the clamp at now holds across the failover as far as the members' clocks agree | S5, W12, W9 |
| a replica whose merges lag the leader's, retention lengthened later | a finer `from_ts` is never below the leader's now, so expired coarse rows stay under the older entry | W9 |
| follower on NFS seeing appends of SERIES and `LOSSY` out of order or torn | the view holds, timed by one patience, then reports the file by name | F2, F5, F6 |
| a part file cut short or a disk error under the mapping | the finer-change search reads through the SIGBUS guard and counts the part whole | W10 |
| mixed builds in one cluster | refused at HELLO; lossy ops refused until `upgrade finish` | 5.10, U1 |
| a forward written and its answer lost | that volume's outcome is "unknown" (`TSDB_ERR_IO`), never resent blindly | P5, W13 |
| clock steps back on a single server | `eng_now_ms` never goes back, across restarts too (`CLOCK`) | W9 |
| a site restored from backup, its `LOSSY` shorter than the central copy's | the link's whole-history frame is refused, never a no-op, until the operator records central's entries at the site | SR3 |

**Not covered** (open, section 14): a site's finer entry below central rows stamped past the change's now (O12); the
class switch's search reads parts unguarded until L3 lands (O13).

## 6. Option 2: deadband and swinging door

### 6.1 What it would give

Fewer rows means fewer timestamps too. The measured exact-equality version (`docs/roadmap.md:142`): slow float32 0.09x
and doors 0.007-0.03x of the size of keeping every row, but only 0.2-0.9x with exactly regular timestamps ("they
already cost 0.03 bits a row"), and *larger* (up to 1.16x) on 14 of 17 real hydraulic sensors; a client-side filter
costs about 1 ns a row. A deadband `e` moves more series into the winning case, but for a regular-clock series the gain
over **quantization at the same `e`** is small (**estimate**): quantization already turns a near-constant signal into
runs of equal values, which cost almost nothing, and keeps every timestamp. L0 measures both on the same data.

### 6.2 What it does to answers

| query kind | with deadband `e` (anchor: last stored row) / swinging door `e` |
|---|---|
| raw rows | only kept rows; a reader must interpolate (step for deadband, linear for swinging door) |
| count, sum, plain mean | change meaning: they count and sum kept rows only. No bound. A plain mean is biased toward the times the value changed |
| min, max | within `e` |
| TWA step (deadband) / TWA linear (swinging door) | within `e` |
| LTTB | over kept rows |
| latest | value within `e`; timestamp can be as old as the forced-write interval (`max_gap`) |
| spread | no bound (row-weighted) |

### 6.3 Why the filtering is not in the engine

- **Determinism.** Deadband decides from "the last stored row": at the leader a memtable row decided under `buf_lock`;
  concurrent writers, large inserts straight to parts and backfills make "last" ambiguous. Swinging door must hold a
  pending point not yet stored: lost at a crash or failover, or logged anyway (removing most of the saving).
- **It already has a home.** The decision of 2026-10-26 puts store on change in the clients and the Pulsar connector
  with "no engine or format change"; a deadband is that filter with a threshold. At a remote site it runs in the
  writers there, so site and central copy hold the same rows; in the shipper only the live lane filters (it samples).
- **Reads already fit**: TWA step and linear exist; interpolation at query time is planned (`docs/roadmap.md:143`).

### 6.4 But the server records it

A filtered series must not look like an unfiltered one. The client or connector, when it enables a filter, sets a
**declared** `LOSSY` entry (mode `DEADBAND` or `SWINGDOOR`, with `e` and `max_gap`) through the same ops as
quantization (the operator can set it too): `tsdb_lossy`'s `band` and `max_gap_ms`, there from phase Q (5.4), and the
filter record phase E adds (5.5). The server does not filter; it stores and reports the declaration (5.8), and the CLI
and clients warn when a plain mean, count or sum is asked of such a series and suggest the TWA. This reopens the
roadmap's wording "exact equality only by default (a deadband threshold would be lossy compression)": decision D18.

### 6.5 Scope

Store on change is **not built**. Phase E (section 9) builds it first, then the deadband and swinging door, in every
writer, the spool too (`client/tsdb_spool.c` and its counterparts). The filters never need `q` (D13).

## 7. Option 3: downsampling by age

### 7.1 Two ways to build it

- **(a) Derived series** (continuous aggregates, recording rules): a background job writes per-interval
  count/sum/min/max into other series and retention deletes the raw rows. No engine or format change, but names
  multiply, every query must know where to look, late rows need re-aggregation, and rollups stay "Not planned" because
  DataHub covers them (`docs/roadmap.md:173-177`).
- **(b) Summary granules** (recommended if built in the engine): a granule index entry with count, nulls, min, max,
  sum, m2, first, last and the step/linear areas (existing fields) and **no row payload**; every query that answers a
  whole granule from statistics answers it the same way. The interval's two end rows are kept in the entry, so raw
  reads can return two **real** rows per interval (D7).

### 7.2 The canonical summary (identical bits)

Float sums and spreads are combined granule by granule, and their last bits depend on how rows were grouped into parts
(`include/tsdb.h:672-675`). Each replica merges on its own. So:

- **One definition**: the summary of an interval is computed by one function: decode the interval's rows (after
  `UNIQUE_TS` replacement and tombstones), then combine them row by row in (timestamp, then the query engine's order of
  duplicates) order. The on-the-fly view and the physical rewrite call the same code.
- **Not the same as before**: an aligned bucket over a summarized range may differ in the last bits from the answer the
  same query gave before the horizon passed. The docs say so.
- **In a cluster, the rewrite is leader-made** (recommended): the leader computes summary granules and ships them with a
  marker, as a settle ships objects with `MK_COLD`; replicas apply them. Replica-equality checks (`replicas_equal`,
  `rep_check`) and the `MK_DIGEST` logical digest cover summary granules. Rejected as the default: each member
  computing the canonical summary itself (it needs a proof that every member decodes the same rows in the same order).

### 7.3 Rules (option b)

- **Setting**: per series or by rule, `summarize_after` (an age) and `interval` (1 min .. 1 day, aligned to UTC). **The
  interval divides both a day and the base `partition_ms`**, so summaries never cross day or partition edges:
  `partition_ms` is fixed at creation and may be shorter than a day (`include/tsdb.h:109-112`; jepsen uses an hour,
  `tests/jepsen/jepsen.c:221`), and every partition, of any class, starts at a multiple of it (`src/classes.c:70-79`,
  `:100`). Any other interval is refused where it is set, for a rule per volume (P5); D2's oracle runs on a database
  with hour partitions (mutant `summarycrosspart`: a day interval taken there). Stored in the same `LOSSY` file and
  marker as quantization (another record mode). **The horizon must exceed the longest backlog a writer can deliver
  late** (the configured Pulsar retention and the clients' spool size; production buffers writes in Pulsar through
  outages of hours); the setting is refused below a minimum of several days.
- **Logical view first, physical rewrite later**: like retention, the *answer* for a range older than the horizon (by
  `eng_now_ms`) is defined as "the canonical summaries of its rows", computed on the fly where the rewrite has not run.
- **Writes below the horizon** (D6): inserts, replaces and partial deletes are refused with a definite error (time
  areas do not add up, and a `UNIQUE_TS` replacement of a summarized row is impossible). **Whole-interval deletes are
  allowed.** The Pulsar sink sends definite refusals to its dead-letter topic and carries on; it gets a separate
  dead-letter reason and metric for "below the summary horizon".
- **Retention inside an interval**: an interval is expired only when all of it is past the cutoff; one that straddles
  the cutoff is answered whole (at most one interval kept longer). TWA's carried-in reading stops at the interval's
  start. Tested in D2's oracle.
- **The rewrite** runs beside the TTL rewrite (`ttl_select_locked`, `src/merge.c:961`): a whole partition key, every
  interval older than the horizon and closed (no row in a memtable or a WAL segment that may replay: the `wtail` rule)
  becomes one summary granule; later merges copy them verbatim. A settled `.ec` part is a barrier as today; summarizing
  settled data goes through the R10 re-encode path, leader-made on a cluster EC volume.
- **Format**: a new kind of index entry (zero-length blocks plus a flag in `GF_FLAGS`): a `FORMAT_VERSION` bump to the
  next free version (12 today; `requires=summary` alone would be a weaker guard), `gix_parse`, `tests/test_gindex.c`,
  `fuzz_part`, `pw_copy_fits`, the stats sweeper and the class rate measurement (summarized partitions are left out, or
  a series would jump to a longer class).
- **Types**: float32, float64, int64, counter (integer sums stay exact). Not bool and state in the first version.

### 7.4 What each query returns over summarized ranges

| query kind | aligned buckets of k x interval | finer or unaligned buckets (D5) |
|---|---|---|
| count, sum, mean, min, max, spread | the canonical summaries combined; may differ from earlier answers in the last bits | **refused by default** (a definite error naming the interval); with an opt-in "approximate" option, each interval counts whole in the bucket of its start, and the reply says so |
| TWA | as above | refused; approximate: error up to the interval's (max - min) at bucket edges |
| first / last | as above | refused; approximate: interval whole |
| raw rows | two real rows per interval (first and last), or none (D7) | same |
| LTTB | over the summary points (first/last, and min/max without their timestamps) | same |
| latest | exact (the last row's value and timestamp are kept) | exact |

The reply the client sees carries "rows answered from summaries" and whether the approximate option moved any
interval, and the query statistics count it next to `granules_from_stats` (`include/tsdb.h:928`).

### 7.5 Export / import

Summaries are not rows: a new **non-optional** record kind `SUMMARY` (an older reader must refuse, or it would import
a series silently missing its old data); the importer writes them as summary granules, refused into a series without
the setting.

## 8. Other ideas considered, and mechanisms rejected

### 8.1 Ideas not in this plan

- **Timestamp rounding** (snap jittered clocks to their grid): timestamps are about 2 of 9.3 bits per row in the older
  big run. Lossy in time, collides with `UNIQUE_TS` replacement, and the lossless timestamp encoder for jittered clocks
  (`docs/roadmap.md:148`) attacks the same bits.
- **Lossy compression inside codecs** (the codec chooses a coarser scale per block): the error would depend on the block
  layout and differ between replicas and merges. Rounding belongs to the series, once.
- **Lossy encoding in the site shipper only**: rejected with the site plan's D11 (section 12).

### 8.2 Mechanisms considered and rejected (from the reviews)

| considered | why rejected | instead |
|---|---|---|
| gate lossy ops on `cluster_versions_mixed()` | it compares the builds of UP members only (`server/cluster.c:3724-3762`, `:6994-7008`): right after the maintenance window's restart every UP member runs the new build, so it says "not mixed" before `upgrade finish`, with a member that was down still on the old one; and builds with different triples cannot form a cluster at all | refuse until `upgrade finish` (U1) |
| a jepsen "either setting" window for every change | not needed for finer changes, which W5-W9 close | an allowance for coarser changes only (section 9) |
| a history entry recording NONE over a past range | it would under-report rows still stored rounded there unless all were replaced in the same step | the store-exactly flag (D15) |
| `flush_lock` around a non-finer leader `MK_LOSSY` (C1), or for the first setting inside its locks (W4) | under the `LOSSY` lock it deadlocks with W8 (`flush_lock` > `cls_rw` > `LOSSY` lock); before the SERIES `append_lock` it stops flushes across a rule's match of every series (S4) | a pin keeps the segment out of `kept` (C1); `has_lossy` set under `flush_lock` before the setting's locks (W4) |
| install a setting in the marker path's hook, before commit | a deposed leader would serve a setting no member keeps; an error before the hook left the count odd | install after commit and sync (W8) |
| bump `lossy_gen` after the append only | leaves a window between the newest-row search and the append in which coarse rows land above `from_ts` | the odd count held across the change (W5) |
| gate `MK_LOSSY` on `requires=lossy` | a replica's crash between its WAL sync and its apply would make its open refuse its own log | admitted on every volume (C1) |
| a metadata op writing `requires=lossy` into every replica first | not needed: the upgrade gate already keeps the marker from older binaries | the apply writes the word (M1) |
| expand a finer rule into per-series records | an `all` rule over 10^9 series would write that many records and search each under the volume's write hold | refuse finer rules (P4); list form in batches |
| a create as two markers (`MK_SERIES` then `MK_LOSSY`) | a catch-up window can end between them, and members then disagree | one create marker (S5) |
| SERIES record first in a create | a crash leaves a lossless series that a retried create answers | `LOSSY` records first (S5) |
| read `LOSSY` before SERIES (snapshot, follower), or one lock at a time | either a series without its setting or a setting without its series | both lengths under both locks (C2); count read after (F2) |
| publish MANIFEST at a create | not needed once every SERIES reload reads `LOSSY` | F1, F7 |
| the class switch's cutoff clamp for `from_ts` | a retention lengthened before the change lowers it below expired rows | the clamp at now (W9) |
| wait inside the call for the replay floor | holds a request worker for minutes or hours | `UNAVAILABLE` at once (W12) |
| a lock inside the engine against `tier add` | it cannot reach another process | write `db_id=` at the root's open (M4) |
| hold `meta_lock` across `snap_make`'s two opens of META | writing what was read needs no lock | M7 |
| a field appended to the export's SERIES record | older readers ignore it, so it buys nothing | an optional `LOSSY` record (5.7) |
| a non-optional export record | closes the way back to an older build | optional, the loss documented (D14) |
| volume 0 meaning "all volumes", as retention has it | a rule refused on the root could not be resent to the root alone | only `TSDB_VOL_ANY` (P2) |
| statistics noted only on the calling thread | ties a largest value to a thread when what decides is how it is combined | atomic maximum and OR wherever it runs (A1, A2) |
| per-row coverage check at import | a stream read once writes batches before a later row is found uncovered | check over the span before any row (X5) |
| each member computing summaries itself | needs a proof that all decode the same rows in the same order | leader-made summaries (7.2) |

## 9. Build plan (tracks)

Each track follows `.claude/skills/tsdb-tracks/` (targeted tests per track, the full gates weekly). **Before phase Q
starts:** read `design-site-replication.md` again and confirm section 12. **Every track first rereads section 13 and
checks its code against each hazard there.**

**Phase Q: quantization** (7 tracks; dependencies: L1 after L0's go; L2 after L1; L3 after L2 (it rounds by L2's table
and `has_lossy`, and orders writes against L2's `lossy_gen` and finer changes); L4a after L3; L4b after L4a; L5 after
L4b. L2's shared changes with the site plan go to L2 or the site plan's track S2, S2a or S2b, whichever comes first.)
**A track's tests use only what it and the tracks before it build**, so jepsen `--lossy` (it sends op 59 and the set ops
through tsdbd) runs in L4a. **L4a and L4b reach main in one merge**: a protocol change reaches every client in one
commit (AGENTS.md). The C client's side of the five ops, `TSDB_EXACT` and both `LAST_STATS` lengths (P7) is L4a's: that
client's HELLO says the shared header's version (`client/tsdb_client.c:1953`) and it refuses a `LAST_STATS` reply of any
other length (`:2767`), so L4a's bump without it breaks every test of L4a that runs through it.

| track | size (**estimate**) | content | invariants and tests |
|---|---|---|---|
| **L0 measure** (no engine change) | small | 5.9: `--quantize`/`--mantissa` in `codec-bench` and `type-bench`; `bench/lossy/run.sh` over `datasets.h` and the hydraulic set side by side with today's baseline; a deadband/store-on-change column; summary-entry size; a short results table for the owner | the tools' round-trip checks: every value within its bound, 0 decimal exceptions at absolute steps, signals crossing zero included |
| **L1 quantizer** | small-medium | `src/quant.[ch]`: scalar reference on the codecs' tables and rebuild functions, per-level vector versions; `LV_SRC`, `src/levels.h`, `tools/check-isa.sh`, the embedded bindings' vendored sources | Q1-Q7; section 10; exhaustive float32 for one scale in `make test` outside sanitizers, all scales in `make quant-exhaustive`, sampled under `make asan` / `make tsan`; `test_levels` at v2/v3/v4 and `rounding_modes`; `fuzz_quant`; mutants `qnonearest`, `qtrunc`, `qfma`, `qmulmode`, `qnull`, `qnegzero`, `qcarryinf`, `qbigk` |
| **L2 settings and replication** | medium-large | the `LOSSY` file, its derivation and create order, `requires=lossy` and every META rule, the in-memory table, `MK_LOSSY`, snapshot / backup / restore / export paths, followers and read-only opens, P1-P4 (refusals, rules, cap), `lossy_gen` and the finer-change `from_ts` with the list form in batches | S1-S7, M1-M7, C1-C3, F1-F7, P1, P3, P4, W15 for copies and followers; `tests/test_lossy.c` (records, rules, history, refusals, rules against `first_id` at open; a rule over every volume of a single server that one volume refuses is recorded on the others, and when the root refused it, resent to volume 0 alone it lands there only; a finer list change over series with future rows at different times records one `from_ts` per series); crashfs at every step of a change and of a create; `fuzz_lossy` on the file and the marker payload (`tests/fuzz/fuzz_marker.c`); `test_snapshot`, `test_cbackup`, `test_bkexport` with a `LOSSY` file (a cut held between the two old barrier reads during a create restores its setting; restored and exported volumes keep the word); `test_upgrade` with a `LOSSY` file in the format-8 fixture (C3); `tsdb DIR tier add` on a lossy root; a first setting made while the feed is enabled and while a merge drops `parts_v8=1` keeps every word; mutants named in those invariants |
| **L3 apply on write** | medium | W1-W12: rounding on every write path as an argument, the store-exactly flag, the sequence count, `cls_freeze`/`cls_thaw` with `has_lossy`, the parallel insert's phase-2 check, `wtail` with `has_lossy` and for stuck segments, the leader's replay-floor refusal, the guarded search; zero cost without lossy series | W1-W12, W15, X1; every write path (small batch, large insert, leader parallel insert, replace, each with sorted and unsorted input) stores `q(v)`, and a flush leaves stored-exactly rows as they were; a replica's WAL bytes and COMMIT files equal the leader's; a change racing small and large writes (every stored row's bound covers its error), including a finer change that runs whole between a small write's read and its append, a small write stamped past `from_ts` to an affected series, begun while the finer change is held with the count odd, and a first setting between a large write's freeze and its rounding, with partition classes on and off and on a replicated leader with a change held between the two phases of a parallel insert; `insert-bench` time and memory at 10^8 and 10^9 rows; its bugs planted in L4a's jepsen (below) |
| **L4a server ops, compat** | medium | protocol 17 ops, `auth_ops`, routing and forwarding, the rule fan-out (P2, P5, P6), `TSDB_ERR_PARTIAL` for lists (W13), rights (P8), the upgrade gate (U1), `PL_CL_VERSION` and `compat.txt`, the three fields in the engine, `LAST_STATS`, the forwarding tail and `QUERY_LATEST` (A1-A5), `SERIES_CREATE_LOSSY`, metrics; the C client's side of these (above) | P2, P5-P8, U1, W13, A1-A5 (A2's part of W15); jepsen `--lossy` (below); `tests/test_auth_ops.c`, `make check-compat`, `tests/upgrade/inplace.sh`; `test_fwd` (the tail's round trip and length); `test_cluster`: a set, a create with a history (59) and a rule for one volume (57) through a non-leader (each forwarded, answered after commit; `createlossynoroute`), queries of a step series, a mantissa series and both in one `QUERY_MULTI` through a non-leader, `QUERY_LATEST` of more than 65,536 ids on the owner and through a non-leader; a rule over all volumes with one refusing and one leader down, and with a forward's answer lost (`TSDB_ERR_IO` for that volume, nothing resent); a list whose second batch is refused for the replay floor, or whose second batch's leader is deposed after its marker; TWA (step, linear, `tsdb_query_twa` and `TSDB_MULTI_TWA`, `max_gap_ms` 0 and above) whose carried-in or closing reading is rounded; the local-calendar calls alone and inside `tsdb_query_multi` |
| **L4b clients, CLI, docs** | medium-large | the other clients and bindings and the C client's frames and folds (W14, A4, A6, A7), the cluster clients' list call and statistics, the pools, tsdb-sql's notice and tsdb-mcp's fields, the CLI (directory and `--server`, rules, `--dry-run`, `±e`, the warning after `query` and `latest`), user docs with the table of 5.3 | W14, A4, A6, A7, P7; `make test-clients`, `make check-version`, `tools/check-exports.sh`, `tests/integration/run.py --only matrix` with a lossy series through every client, `tests/test_cli_lossy.sh` (dry-run numbers, the refusal without `--force`); lists of more than 65,536 ids through every client and both cluster clients (two frames, a `MOVED` once, a later frame refused); `QUERY_MULTI` of more than 65,536 series whose last frame is exact; cluster-client statistics from many threads at once; tsdb-sql statements streaming lazily over several batches, by the simple and extended protocol and a portal executed in parts |
| **L5 export/import** | small | the optional `LOSSY` record and `docs/export-format.md`'s record order, X2-X6, the downgrade note | X2-X6; `tests/test_export.c` byte-for-byte round trip, history included (finer, mode switches, NONE, rows up to the newest timestamp, an unrounded row) into a database whose rule for future series matches the names, also with `--server`; `--merge` into finer, lossless and equal histories; a read-once `--merge` covered early and not later with small `batch_rows`; a file `--replace` whose target history turns finer between the passes (a test hook) refused with nothing deleted; `--server` against a protocol-16 server; a full export and a `bkexport` stream taken before the target series was made finer, from a file and read once; lossy and lossless series of one type into one lossy target; a series whose history grows while its rows are exported (refused, `exporthistonce`); a lossy series of no rows; an unknown optional record between SERIES and `LOSSY`; the 0.12.1 import of a stream with a `LOSSY` record imports the rows unmarked |

**Jepsen for lossy series** (in L4a; it checks L3's rounding). The `kv` workload writes `(float)id`
(`tests/jepsen/jepsen.c:2336-2347`), a whole number naming the write; every step finer than 1 leaves it unchanged, so
rounding bugs would leave no trace. With `--lossy`:

- a share of the series are lossy, created with their setting (`SERIES_CREATE_LOSSY`: no row stored unrounded before
  it), steps 0.01 and 0.1, changed mid-run between them. **Their keys move on with the run, stamped ahead of the
  server's clock**, so rows land above each change's `from_ts` after it (W9 puts a finer `from_ts` past the newest row
  and past now; `kv`'s keys are fixed from `T0` in 2023, `tests/jepsen/jepsen.c:219`, so otherwise no row would fall
  under a finer entry and `gennocheck` would go uncaught);
- a write's value is `v = id x 0.1 + d(id)`, `d` a known function with `0.005 < |d| < 0.05`: rounded to 0.1 it is
  `id x 0.1`, rounded to 0.01 it is off the 0.1 grid, so the stored value names the write **and** the step applied;
  `id` stays below 2^23 / 10 so the values are exact in float32's range of whole steps;
- the checker computes the expected `k` with its own exact decimal arithmetic (independent of the engine's `q`) and
  the expected bits with 5.1's rebuild rule;
- violations: a value off every allowed grid (raw bytes came back from the WAL), a step other than the one documented
  for the row's timestamp (allowance: after a change to a coarser step, rows whose write began before it may have the
  finer one, on either side of it in the log), or a value that differs between reads, restarts, failovers or replicas;
- under kill, power and eio, and in `jepsen-cluster` kv under kill and partition (a promoted replica must answer the
  leader's bits). The selftest plants `quantafterwal`, `replicaquant` and `gennocheck` and requires a violation.

**Phase E: store on change and deadband in the writers** (after Q; can run beside D): store on change (exact equality,
forced write after `max_gap`), then deadband and swinging door, in the C, Rust, Python, Java and Java FFM clients, the
Pulsar connector and the spool; each sets the declared `LOSSY` entry (6.4), stored as the filter record under
`requires=lossyfilter`. Tests: a property test that every dropped reading lies within `e` of the step (deadband) or
linear (swinging door) reconstruction; step and linear TWA of filtered and unfiltered data within `e`; identical
decisions in every client on the same input (shared test vectors); the three fields of `latest`, a count and a TWA over
readings dropped after the last stored row (A3, `filterrowsonly`), and an import `--merge` of such a stream into a
target without that entry (refused, X5). Size (**estimate**): 2-3 tracks.

**Phase D: downsampling** (only after the owner's go, on L0 numbers)

| track | content | tests |
|---|---|---|
| **D0 design review** | settle D5-D7 and D10; summary entry size and query speed on summarized data | numbers |
| **D1 summary granules** | format bump, gindex flag, part writer and readers, merge copy rules, stats sweeper | `test_gindex`, `fuzz_part`, `test_damage` (a summary flag on a normal granule and the reverse are CORRUPT), `test_levels` |
| **D2 logical view** | horizon, the canonical summary function, bucket rules and the approximate option, retention per interval, reply and statistics fields | an oracle: answers under the logical view == answers after the physical rewrite, bit for bit, at random horizons; retention cutoffs inside intervals; `test_threads` (every thread count), `test_latest` |
| **D3 age rewrite** | merge selection, close rule, refusal of partial writes below the horizon, whole-interval deletes, the sink's dead-letter reason | crashfs at every step of a rewrite and of the open after it; `test_failstop`; `test_classes` (no class jump); jepsen `classes` and `kv` with a short horizon (checked against the canonical summaries of acknowledged rows); mutants `sumopen` (rewrites an interval not closed), `sumlate` (accepts a write below the horizon), `sumtwa` (adds a late row's area), `sumpartialdel` (accepts a partial-interval delete) |
| **D4 tier and cluster** | leader-made summaries with a marker; R10 re-encode path for settled data; replica-equality and `MK_DIGEST` cover summary granules | `test_ecapply`, `test_cluster reencode` with summaries, a replica-equality test after a failover mid-rewrite |
| **D5 export and clients** | `SUMMARY` record, settings and the approximate option in every client | `test_export`, `make test-clients` |

Rough size (**estimate**): Q is 7 tracks (L1 and L3 careful), E 2-3 tracks, D 6 tracks (D1-D3 large).

## 10. Test details for the quantizer

- **Bound**: for random and edge values (0, -0.0, the largest finite value, values just below every power of two,
  smallest and largest normals, subnormals, exact half steps and one to three ulps either side, values just inside and
  outside the `|k|` limits, NaN payloads, both null patterns, +/-inf) and every allowed setting of both types:
  `|q(v) - v| <= bound` (5.1's, ulp terms included; the largest ulp term per type and scale is reported), checked
  exactly on the bit patterns or with an exactly computed rounding error ("two-sum"; no x87 `long double`, which arm64
  lacks, `src/ext80.h`).
- **Finite stays finite** in both modes; **zero** gives +0.0 (Q5); **idempotent** bitwise; **monotone** on sorted
  random pairs; **untouched** NaN, inf and nulls bitwise.
- **Codec match**: 8192 rounded values per block, at every allowed scale of both types and at the edges of the `k`
  limits, signals crossing zero included: every value exact at the setting's scale, and the test records the scale and
  block kind the encoder picked. For fractional steps the chosen scale must have zero exceptions; for dividing steps a
  missed scale is reported, not failed, until L0 decides on the probe.
- **Exhaustive float32**: all 2^32 inputs for scale 10^-2 in `make test` outside sanitizer builds (multithreaded:
  **estimate** under a minute), a sampled 2^24 under `make asan` and `make tsan`, all scales and mantissa widths in a
  manual `make quant-exhaustive`.
- **CPU levels and rounding modes**: the vector versions against the scalar reference at v2, v3, v4, under all four
  rounding modes (`tests/test_levels.c:1091`).
- **Query property test**: random series, random settings; every query kind of 5.3 (range, sample and population
  spreads included) on the lossy series against the same query on an unrounded twin, within the table's bounds; count,
  nulls, timestamps exactly equal. A steady-signal case checks that the sum's error does reach close to `n x e` while
  the mean stays within `e` (so the docs' warning stays true).

## 11. Decisions for the owner

| # | question | recommendation |
|---|---|---|
| D1 | Build lossy compression (now a plan row, `docs/roadmap.md:152`), and take rollups off "Not planned" (`:173-177`)? | Yes for quantization (opt-in). Deadband as a client filter declared on the server. Downsampling: decide after L0 numbers |
| D2 | Absolute steps only `10^-d` and `2^-b` (no codec change), or any step (common-factor codec flag, format bump)? | Powers only in v1; add the flag only if users need steps like 0.05 and L0 shows the gain |
| D3 | Setting history keyed by timestamp or by write time? Default start? | By timestamp. Default "now" when setting an existing series; "all timestamps" for create-with-setting and rules for new series |
| D4 | Allow int64? | No in v1 (no gain without D2's flag); never for counters, bool, state |
| D5 | Downsampled ranges with finer or unaligned buckets | Refuse by default; an opt-in "approximate" option counts each interval whole, and the reply says so |
| D6 | Writes below the summary horizon | Refuse inserts, replaces and partial deletes; allow whole-interval deletes; horizon above Pulsar retention and spool size, minimum several days |
| D7 | Raw reads of summarized ranges: the two real end rows per interval, or nothing? | The two end rows (they are real data) |
| D8 | Who may change a series' lossy setting? | Reuse `TSDB_RIGHT_RETENTION` (on the series; on `all` for rules); alternatives: a new right, or ADMIN |
| D9 | Protocol 17 with client floor 16 | Yes; but the cluster triple changes (`PL_CL_VERSION`), so clusters take it in a maintenance window, and every op that logs `MK_LOSSY` (55, 56, 57, 59) is refused `INVALID` until `upgrade finish` |
| D10 | Downsampling in the engine (summary granules) or left to DataHub (derived series)? | Decide on L0's summary-entry size and customer need; the engine route costs a format bump and leader-made summaries |
| D11 | Build `requantize` (shrink data already stored) in phase Q? | Later; not needed for the first release |
| D12 | Metrics | Yes: `tsdb_lossy_series` per volume and an estimate of value bytes saved, in L4a |
| D13 | Where the rounding function lives (licence split) | In `src/` (AGPL), with the engine. Clients never round, and the phase E filters do not need it; if a client ever must, it reimplements against shared test vectors, so no AGPL code moves into an Apache directory |
| D14 | Enabling lossy ends the in-place downgrade for that volume. Offer an offline `tsdb DIR lossy forget`? Keep the export's `LOSSY` record optional (an older build imports the rows unmarked) or make it non-optional (an older build refuses the stream)? | No forget in v1: the way back is export and import, with the record optional and the loss of the marker on the older build documented in the upgrade notes |
| D15 | Can an operator undo a too-coarse setting for a past range? | Yes, through the store-exactly write flag (needing D8's right besides the write's) and the raw data from the source; the documented bound stays conservative |
| D16 | Bulk and default settings | Yes from the start: a list op and rules (all, prefix, name, glob) for existing and future series, like retention |
| D17 | How answers say they are approximate | Mandatory in the first user-visible track: `±e` in series info and listings, `max_abs_error`, `max_rel_error` and `lossy_flags` in every query's statistics (forwarded queries and `QUERY_LATEST` included), printed by the CLI |
| D18 | Record deadband/swinging-door filtering on the server (reopens the wording of `docs/roadmap.md:142`)? | Yes: a declared `LOSSY` mode, reported like quantization, with warnings on plain means and counts |
| D19 | Dry-run guard | Refuse a step above 10% of the observed range without `--force` |

## 12. Site replication

Checked against `design-site-replication.md` section 11 (and the invariants of its 5.5 and 5.9 named below), section
5.16 and decision D11. D11: lossy data **only in the live lane** by default; lossy bulk **only through this plan's
quantization, applied when the site writes the row**, so both copies hold the same values and the setting travels
with the series. Rejected there: lossy encoding in the shipper only (the central copy would differ from the site,
breaking that plan's R3 and its digests, and once the site expires its data the lossless original is gone). This plan
follows it:

- **SR1. A lossy central copy exists only because the series is lossy at the site.** The site's leader rounds before
  its WAL (Q1); the shipper carries the stored bits; the SERIES frame carries the history (site plan 5.3 and section
  11 item 2); central equals site and the exact digests hold. The shipper never calls `q`.
- **SR2. The central site creates such a series with the whole history its SERIES frame carries, in one step, before
  any of its rows** (a create with a history, 5.4, in S5's order, 5.5, with the create flag set, so no central rule
  enters it, S3; followers read its several `LOSSY` records before the SERIES record as a create in progress, F2). It
  records the site's later entries **as given, `from_ts` included**, through an internal "record as given" path, never
  the public set ops (W9's move of `from_ts` was the site leader's to make); such a record publishes MANIFEST (5.5), so
  central followers read it. A series the site created plainly under a rule arrives with that rule's entry. **Such a
  create or record is durable on its own, before the frame that carried it commits** (on a cluster leader its own
  `MK_LOSSY`, S5): a crash or failover between the two leaves the series and its entries on every member with the
  frame not applied. The resend then finds the series and its entries (entries held are no-ops, SR3) and never runs
  the site plan's one-time check again: its GT-0 runs only while META lacks `requires=site`, and its pass must be
  durable on **every** member before the link's first `MK_LOSSY`, also one that never applies the opening commit (a
  killed leader rejoining with RSTATE past it: the word is durable before RSTATE's `done` or `kept` passes the commit,
  the commit floor being no guard; no snapshot or backup cut falls between that commit and the word, since the site's
  leader holds `flush_lock`, which the cuts take, until the word is durable); else that member, promoted with a
  non-empty `LOSSY` and no `requires=site`, refuses every batch for good (as C1 for this plan's own markers).
  `MK_LOSSY` needs no site flag.
- **SR3. A history entry can arrive twice** (an exact cut copies `LOSSY` to a length read after P; a restarted shipper
  resends; bootstrap, resync and key batches carry every entry, and under a diode the first batch naming a series after
  each key batch), judged by its position in the site's history, which the frame carries: an entry already held (same
  position, `from_ts` and step) is a no-op, one that differs at the same position is refused, one at the next position
  is recorded, and **one further on (a hole: an entry was lost on the way) refuses the frame, alarmed, recording
  nothing** (planted bug `historyhole`: such an entry is appended); a replica's second apply of `MK_LOSSY` does the same
  by record offset (C1). **A frame that carries a series' whole history carries its length too (0 included), and central
  holding more entries than that is a history that went back**: a site restored from backup (which `feed new-id` makes a
  new source, site plan 5.12; P1 holds on each copy, and a whole-file restore is the one way a history shrinks). It is
  refused as the site plan's `SITE_DIVERGED`, alarmed with the series and both lengths, nothing applied, **never a
  no-op**: rows the restored site rounds under its older entry would read onshore under a later, finer one (planted bug
  `historyrollback`: the shorter history taken as held). **The way back is the operator's**: central's later entries
  recorded at the site as given (a series made after the backup: a create with central's whole history, 5.4), under the
  finer change's rules there (W5-W8, and W9's search, not its clamp at now, which held when the entry was made: a finer
  entry only where its `from_ts` lies past every row the series holds at the site, which the restore may have brought
  back; so the step takes only central's own entries, never one typed in), and the two histories are one again; done
  offline with `feed new-id`, before the restored site writes or ships (site plan 5.12), so it never sends a frame
  central must refuse. A history the restored site has already changed otherwise, or a finer entry W9 refuses there, has
  no way back for that series but a new site (site plan D21). **A central series mirrors exactly one source series**
  (positions are that series'), so two source series never map to one central name (site plan MP-1). **What this plan
  needs of the link: no row reaches central before central holds the entry in force at its timestamp and every one
  before it, after a loss the receiver skipped too** (site plan DI-2, DI-3): the first frame naming a series after such
  a skip carries its whole history, with its length. A frame that carries no entry for a series cannot show that one was
  lost; a row rounded under the lost entry would read with the older bound.
- **SR4. Never round twice**: central applies the bits as received, through a path that never rounds (the site apply
  builds its own parts with the part writer, site plan AP-11; rows the site stored unrounded arrive unchanged). A
  different, coarser central setting for a shipped series is refused by default with a line naming both settings (an
  import is less strict, X5); if the owner ever allows it, it is documented as a second lossy step. **A rule on a site
  volume is refused**, for future series too (a plain site series would get a central entry the site never recorded).
- **SR5. These refusals belong to the ops, not to the right they need**: 55, 56, 57 and 59 (and their engine calls) are
  refused by name on a site volume (also a detached one whose META says `requires=site`: settings come from the site,
  so a re-add needs no new check, site plan D14, GT-0) to everyone but its link (the internal record-as-given path is
  never refused), after every rights check like every admission gate (P8), so a user without the right gets
  `TSDB_ERR_DENIED` (site plan GT-2, planted bug `sitegaterights`); op 56 checks `route_ids`, `auth_ids` with
  `R_RETENTION`, `cvol_refuse_ids_ex`, then the site gate. The refusal is `TSDB_ERR_READONLY`, which tsdbd never
  rewrites into `UNAVAILABLE` or `MOVED` (site plan GT-3), in 59's case too: built from `SERIES_CREATE`'s, it must not
  take the gate's refusal for a replica's, which that case rewrites (`server/tsdbd.c:4491-4494`). D8 shares
  `TSDB_RIGHT_RETENTION` with retention, which a site volume still takes from the central operator (site plan D4), so
  a gate keyed on rights would refuse central retention or let lossy settings through.
- **SR6.** The site's exact cuts copy `LOSSY` with its length read with SERIES's under both locks and no finer record
  after the hold (C2, W15), while CLASSES and RETENTION are held at P (site plan CUT-2, CUT-3: the cut holds P's finer entries, and a piece's
  SERIES frame carries the cut's own history, never the live one). Later entries reach the
  shipper through its read of the history after the rows, never through the feed (X1). `bkexport`'s scratch META
  carries only the words the exported volume needs (`lossy`, `lossyfilter` with a `LOSSY` file); never `site`, since
  `bkexport` skips `SITECUR` and `SITEHOLD` (site plan SB-3).
- **Rows only the central copy holds.** W9's clamp at `eng_now_ms` on every role keeps every row stamped before the
  change under the older entry whatever the retention has become. Open (site plan Q10, O12): a finer `from_ts` below
  central rows stamped **past the change's now** (a site `drop_before` with a future boundary, a site delete before the
  change whose frame central has not applied yet (X1), a held delete whose clock ran more than `archive_age` ahead,
  RS-7's rows kept onshore past a site restore, unseen by W9's search there). The site plan's recommended clamp at the
  site holds only with RS-7's floors (past central's newest row, which only central knows): a restored site is handed
  them (as its Q11's file could) before a finer change.
- **Size on the link**: batches and zstd-compressed columnar WAL records shrink with the values; **to be measured** in
  L0 and the site plan's M0. Codec-compressed inserts (`docs/roadmap.md:147`, about 5x on the wire) are lossless and
  stack with it.
- **Summaries over the link**: the site plan defers a preview lane (its 5.16) because it needs this plan's marking; if
  it and phase D are built, it could reuse 7.2's canonical summary and the same `LOSSY` record.
- **Shared changes**, one change for both plans by whichever of L2 and the site plan's tracks S2a, S2 and S2b comes
  first, with both plans' planted bugs (this plan's named in its invariants): M2-M7, and M1's and M6's volume add and
  restore (the site's MT-1 to MT-5; its `volumeaddsite`, `restorenosite`); S2 (its LD-2: `revalnosite`,
  `sitecurmerge`); C1's pin, if the site's GT-0 keeps its word's segment out of `kept` the same way.

## 13. Build hazards found in review

Each line is a trap a round of review found in an earlier text of this plan. A builder must not fall into it; the
invariant or mutant that guards it is named.

**META**
- Every reader of META reads the whole file through the one NUL-terminating helper, never a fixed buffer (M5).
- `requires=` is parsed only by `meta_requires_parse`, never from a fixed buffer; it says if a word is unknown (M6).
- Every rewrite of `requires=` goes through one function that keeps the words it does not decide (M6, `restorestrips`).
- A new word goes into both word tables, the CLI asks the parser, and a per-volume word is never copied (M6).
- Every live META rewrite takes `meta_lock` and syncs the directory through `eng_sync_dir`, never a raw fsync (M2).
- A copy of META writes the bytes read, never opens the file again (M7, `snapmetareopen`).
- A rewrite in a promotion or demotion runs between the old engine's close and the new one's open (M3, `prepareopen`).
- A writer in another process is removed, not locked against: no in-engine lock reaches it (M4).
- A write a later open depends on is synced whatever `opt.fsync` says; a refused open creates nothing (M4).
- An id minted at open never replaces one a `TIERS` store expects: that open still fails (M4, `dbidremint`).
- Lists of "every reader" or "every caller" are enforced by a source check, not trusted from a search (M5, A7).

**Files and markers**
- A new engine file goes into every list of dictionary names (search `"RETENTION"`), the import's undo and the
  upgrade's scan, which the search misses, included (C3).
- A file a running engine relies on is compared in `reval_logs` after an outage (S2, `revalnolossy`).
- One logical change that touches two files is one log record (S5, `createtwomarkers`).
- An apply takes its leader-side op's locks in the same order; never through a helper that takes a lock itself (S6).
- Never gate a marker on a META word its own apply writes; a second apply checks its record, never appends (C1).
- No mark that makes a reopen skip a marker (RSTATE's `kept` and `done`) passes it before its effects are synced on
  that member, a leader's own markers and a site's opening commit included: a pin, or `flush_lock` only where the op
  holds it anyway (W8) or the site plan's GT-0 takes it for its opening commit (order `jr_serial` > `flush_lock` >
  `LOSSY` lock, the check nested inside), never taken under the SERIES `append_lock` or the `LOSSY` lock; the commit
  floor is no guard, a leader's driver saves it on its own (C1, W4, `lossykeptpast`, `hasflagnested`; SR2).
- A site's entry is judged by its position (one past the next is a hole); a shorter whole history is refused (SR3).
- A clamp at a restored site counts RS-7's floors, which only central knows, not only the site's numbers (section 12).
- Never assume a partition is a day: `partition_ms` is chosen at creation and may be shorter (7.3).
- Install a setting only after its marker commits and its record is synced; any failure evens the count (W8).
- Files changed together inside holds of both locks are copied with both lengths read under both locks (C2).
- A crash remnant is known by its shape (a trailing run for the next id, any length); only a writer cuts it (S5, F2).
- A record's meaning is in the record (the create flag), never inferred from what precedes it (S3, `createnoflag`).

**Followers and read-only opens**
- Read `LOSSY` after SERIES, and judge it against a SERIES count read after it (F2, `followjudgeearly`).
- An id is published only with its setting set, on every reload path; loaded is not published (F1, F4).
- Rules apply in file order to every id the view holds, published or not (F3, `followrulelate`).
- The hold's timer lives in the reading function, one for both files; a held answer is no error, never counted (F5).
- A read-only open never fails on a held answer and never returns with its view held (F6).
- The tail re-reads settings unless `LOSSY` is exactly as last applied, not only when it grew (F7, `tailgrowonly`).
- Settings are read after every row a view shows; a finer one waits for a MANIFEST newer than it (F7, W15).

**Writes and changes**
- Rounding is an argument passed from the entry that holds the caller's values; a flush never rounds (W1).
- The store-exactly flag reaches every call that may round, and a retry rounds from the caller's values (W2, W5).
- The small write checks the count in its append's `buf_lock` hold; a move of two or more is "round again" (W5).
- A count read odd passes only for series outside that change, and only while it is in flight (W5, `genoddpass`).
- `cls_freeze` returns whether it took the lock; that answer decides rounding; never re-read `has_lossy` (W6).
- A path that lets go of `cls_rw` between rounding and publishing checks the count again (W7, `p2nogen`).
- No copy of a whole large input and no large fresh memory under `buf_lock`; the sorted path rounds in pieces too (W1).
- The finer clamp is `eng_now_ms` on every role, never the current cutoff, never behind a role test (W9).
- A finer `from_ts` lies past the rows the writer holds, not past an older view's: never pair it with one (W15).
- A `wtail` entry is built from its segment's rows, also for a segment the open's replay could not remove (W11).
- A request worker never waits for the replay floor; it answers `UNAVAILABLE` (W12, `finerwaits`).
- Every read of a part's mapping the plan adds is SIGBUS-guarded; a faulted part counts with `max_ts` (W10).
- A `from_ts` reaching `TSDB_TS_MAX`, and a list naming an id twice, are refused before anything is recorded (P1).

**Protocol, rights, clients**
- Only `TSDB_VOL_ANY` means "all volumes" (P2, `rulezeroall`).
- Routing branches by op: an op naming its volume by a path or a field gets its own branch (5.4, `createlossynoroute`).
- A right is part of the one need checked before every gate and volume check, never after `check_pre`'s shortcut (P8).
- An op's own results travel only under status 0, one `UNAVAILABLE` body per reply, by a relay that keeps it (P6).
- A partly recorded call never answers `UNAVAILABLE` or `MOVED`; an unknown outcome never answers either (W13).
- A call split into frames keeps the whole-call contract; a cluster client's `exec` unit is one frame (W14).
- Reply lengths follow the other side's HELLO version, both ways (P7).
- The protocol bump and the C client's side of it land together; L4a and L4b reach main in one merge (section 9).
- A track's tests use only what it and earlier tracks build; jepsen `--lossy` needs L4a's ops (section 9).
- A peer-protocol structure changes only inside a `PL_CL_VERSION` bump (A5).
- The upgrade gate is "the op logs `MK_LOSSY`", not a list (U1, `createbeforefinish`).

**Statistics**
- Error fields fold by maximum and OR on every path, never added or stored (A1, `boundstore`, `latestsum`).
- A bound is noted where a series' work joined, and counts no finer entry newer than its snapshot (A2, W15).
- The range for the bound is every row whose value enters the answer (A3, `twaaskedrange`, `twasnaprange`); for a
  declared filter, the time the answer stands for, `latest` up to its end, never only rows (A3, `filterrowsonly`).
- A run begins only where none runs; every outermost call ends with its own statistics; probes note no bound (A4).
- Read a pooled connection's statistics before it goes back (A6, `poollastquery`).
- Keep `QUERY_LATEST`'s statistics beside `query_op`, not by adding it to `query_op` (A5).
- A SQL notice goes before every `CommandComplete` and `PortalSuspended`, folded per statement (A6).

**Import and tests**
- A coverage check precedes every row of the series, over the rows' own span when the file allows (X5).
- One batch, one way of writing, and every row-writing call carries it (X6).
- An export reads a series' history again after its rows and fails if it grew: they may need the newer entry (5.7).
- Create a series with its whole history before its rows, never by the set ops; nothing changes at SERIES (X2, X3).
- A jepsen workload for lossy series moves its keys with the run, ahead of the server's clock (section 9).

## 14. Open questions and unverified assumptions

| # | question or assumption | check in |
|---|---|---|
| O1 | How much quantization saves on real and synthetic data (every **estimate** of sections 1, 4, 5.1) | **Measured in L0** (`bench/lossy/README.md`) |
| O2 | How often a dividing step misses its scale because of the probe gate; whether L1 must change the probe | **Measured in L0** (`bench/lossy/README.md` §3: 0 misses on normal walks; 15/16 f64 `walk(>2^31 u1)` and 8 f32 `2^8..2^10` gate misses) |
| O3 | Summary entry size (50-90 bytes estimated) and the break-even interval | **Measured in L0** (`bench/lossy/README.md` §4: 22-39 B single f32, 49-52 B mixed f32, 72 B mixed f64; break-even 42-62 rows lossless, 87-128 quantized) |
| O4 | WAL and peer bytes per row with rounded values | **Measured in L0** (`bench/lossy/README.md` §5: WAL -18% f32 / -24.3% f64 at batch 1000; cluster `replicas=3` peer -18.9%, disk -26.1%) |
| O5 | One glob match per series and rule at open, and a rule's check of existing names, at 10^8 series | L2 |
| O6 | Whether the replication driver needs a case for `MK_LOSSY` beside `MK_CLASS` (`server/repld.c:942`) | L2 |
| O7 | That no cluster volume holds a v8 part (so `v8_parts_account` never rewrites META there today) | L2 |
| O8 | Rounding cost per value, scalar and vectorized; memory at 10^9 rows per call | L3 |
| O9 | The list form's batch size that keeps one hold well under `CLS_SWITCH_WAIT_MS` | L3 |
| O10 | Whether phase E's filter marker kind moves the compat triple | phase E |
| O11 | The exhaustive float32 test runs in under a minute multithreaded | L1 |
| O12 | Site plan Q10: a site's finer entry below central rows stamped past the change's now (a future-boundary drop, a site delete before the change whose frame central has not applied yet (X1, W15), a held delete with a fast clock, RS-7's rows kept past a site restore, whose floors only central knows: section 12) | site plan, owner |
| O13 | The class switch's search reads part indexes unguarded today; L3's guard fixes it, until then it is the owner's | L3, owner |
| O14 | Which `FORMAT_VERSION` phase D takes (12 is taken by Option B `BLK_QUANT_STEP`; 13 is next free) | D0 |
| O15 | Whether readers of the change feed other than the site shipper will ever need to say a row's bound (X1: today only the shipper does) | owner |
| O16 | How a restored site gets central's histories for SR3's way back when no path leads from central to it (a diode). See site plan Q11 (recommended: a file per site written by the central operator with `tsdb site status`, recorded at the site with `feed new-id` before it writes or ships) | site plan Q11, owner |
| O17 | Whether L2's pin (C1) also closes the same window for SERIES, STATE and RETENTION (a leader's record written after its commit while a flush marks the segment applied), or a task of its own does; found in round 28, not checked by a test yet | L2, owner |

## Appendix A. Review history

Two reviews of the first version, then Gemini through `agy` on both staged plans, 30 rounds on 2026-12-16 and -17.
Each finding was checked against the code of its day (`e9ba6e7b`, `1fdbabb2`, `2255a4d3`) and accepted; many fixed wider.

| round | findings for this plan | class of issue |
|---|---:|---|
| first version (2 reviews) | 32 | facts, rights, forget, store-exact flag, index entry size |
| 1 to 7 | 30 (6, 5, 4, 6, 2, 3, 4) | cross-plan (D11), in-flight ordering, `LAST_STATS` length, dividing steps, export record; marker admission and recovery, install timing, `wtail` without classes, record sizes; error reporting (forwarding tail, three fields), finer rules, glossary; small-write ordering, `QUERY_LATEST` statistics, `first_id`, create crash order, file lists; copy barriers (one lock at a time), restore dropping the word; import order, volume add copying words; concurrent META rewrites, followers, leader replay floor, import check per row |
| 8 to 14 | 31 (4, 4, 4, 4, 10, 3, 2) | follower pending ids, META at promotion, `snap_make`'s second open, finer clamp (cutoff); `db_id=` lock, create remnant shape, follower rule matching; follower judging order, publish before setting, shipper and feed, import retention; create flag, follower rule application, rules reordering a history, rules on any type; follower rule above count, multi-volume rule, float64 bound, helpers, sorted path, fixed META reads; lists stated by example (TWA readings, partial lists, META readers); results under an error status |
| 15 to 21 | 40 (1, 7, 5, 8, 5, 6, 8) | volume 0 meaning "all"; unknown outcomes, follower timing, fixed buffers, rights after admission, stuck segment; empty read-only view, list op's rights, site gate on rights, client frames; create in two records, rights shortcut, tail hold, statistics of a piece, surfaces, rollback; nested runs, parser buffers, import range, cluster-client paths, loaded and published ids; stuck segment from memtable, clamp at now, unnamed surfaces, one META reader, probes; SIGBUS in the search, SERIES timer, replica create apply, single replace, pools, inputs |
| 22 | (not passed) | the same class: new interactions at the level of call order and code paths |
| 23 | 1 (+2 shared) | a count read odd taken as unchanged (W5, W8); shared: a create durable before its frame (SR2, site GT-0), an entry lost under a diode (SR3, site DI-2) |
| 24 | 2 (+1 shared) | a history that goes back at a site restore taken as held (SR3), a summary interval against partitions shorter than a day (7.3); shared: two source series under one central name (SR3, site MP-1) |
| 25 | 2 (+1 shared) | tracks whose tests need what a later track builds (jepsen before the ops, a protocol bump without its C client), a filter's bound judged at stored rows only (A3, X5); shared: a SERIES read again to judge `SITEHOLD` must set settings first (F intro, site LD-1) |
| 26 | 2 (+1 shared) | a claim that routing needs no per-op branch (57, 59: 5.4), stale citations (`cluster_versions_mixed`, the AVX2 trick, `REPLACE_RANGE`, an upgrade scan a search misses: 8.2, Q3, C3); shared: 59's case taking the site gate's `READONLY` for a replica's (SR5, site GT-3) |
| 27 | 0 (2 for the site plan only) | none here: the site plan's RS-7 (a cursor proof that passes for a predecessor whose last frame is unfinished) and AP-4 (`cseq` raised only on the applying source, not on the entries its commit closes or retires); this plan's mentions of RS-7 (5.12, section 12, O12) still hold, and SR2's records are durable before the frame commits, never in its intent, so AP-4's tie cannot reach `LOSSY`; widened: Q10's recommended clamp holds only with RS-7's floors, which only central knows (section 12, O12) |
| 28 | 2 (+1 shared) | stale citations (`src/db.c`, `Makefile`, `src/memtable.c`: section 3, Q3, 5.9); tests that assume a fresh root has no `db_id=`, widened: never minted where a `TIERS` store expects one (M4); shared: a member that skips the site's opening commit (SR2, site GT-0), widened: a leader's own marker effect written after its commit while a flush marks the segment applied, older in SERIES, STATE, RETENTION (C1, O17); not here: RS-3's floor and `SITEHOLD`'s scope (site plan only; section 12 still holds) |
| 29 | 1 (+1 shared) | a lock-order contradiction: the first setting (always a W3 change) said to take `flush_lock`, and C1's `kept` guard given by `flush_lock` alone, which W3 does not take (deadlock with W8 inside the `LOSSY` lock, flushes stopped across a rule's match before it): a pin instead, the order stated (W3, W4, C1, 8.2); shared: the commit floor named as a guard, which a leader's driver saves on its own (section 13, site GT-0); not here: owner and release records against AP-5's cap (site plan only) |
| 30 | 0 (+1 shared; 3 for the site plan only) | shared: a finer entry written after a view, copy or cut taken as lying past every row in it (F7, C2; site CUT-3), while a delete and merge (or a drop) of a future-stamped coarse row moves it below rows the view still holds; widened to every view, stated once as W15: a query's snapshot (A2), a follower (a finer record waits for a MANIFEST newer than it), snapshots and backup cuts (made again when `lossy_gen` moved), the shipper's rows at central (X1, open in O12); found beside it, the opposite pairing: an export reading the history before rows a coarser change may round (5.7); not here: an IDLE frame before a source's bootstrap (its 5.9), `parts_v8=1` in a cut's META (CUT-2), a diode's first source joined without a watermark (WM-3, DI-3) |

**Condensed after round 22** from over 3,000 lines of mechanism, keeping every requirement, decision, number,
alternative, test and mutant: mechanisms became invariants with tests (Q, P, S, M, C, F, W, A, X, U, SR), traps
section 13, rejected mechanisms 8.2, the failure model 5.12, unchecked items section 14.
