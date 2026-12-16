#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Maintenance-window backup-export / import-server migration test (docs/design-cluster-data.md §10.6, §14.2; P2):
#
# Runs against a 3-node base cluster and a format-bump build (default `disk`, configurable via `--kind disk|meta|peer|all`):
#   1. Creates 2 replicated volumes (`metrics` and `events`), populates series across all 5 types (float64, float32,
#      int64, bool, state with state-name strings), nulls, special floats (-0.0, NaN payloads, +-Inf), int64 extremes,
#      retention, replaces, and deletes — recording an exact in-memory oracle of acknowledged writes before backup.
#   2. Runs `tsdb cluster backup` into a scratch target directory, writes a post-backup sentinel series (confirming
#      the backup cut at P), then stops all base servers.
#   3. Verifies the offline backup (`backup list` + `backup verify`) and runs base `tsdb cluster backup export` to
#      produce a portable `.tsdbdump` stream (checked with `import --check`).
#   4. Initializes a fresh 3-node cluster with the bump binaries, creates `metrics` and `events` by name, runs bump
#      `tsdb import --server` with `--volume metrics=metrics --volume events=events`, and runs `upgrade finish`.
#   5. Queries every series across both volumes from the new bump cluster and asserts bit-for-bit equality against the
#      oracle at backup (and asserts the post-backup sentinel series is absent).
#
# Usage:
#   tests/upgrade/window.sh [SCRATCH_DIR] [BASE_DIR] [UPGRADE_DIR] [--kind disk|meta|peer|all] \
#       [--selftest-mutant dropvol|netimpskiprow]
set -u
cd "$(dirname "$0")/../.."

SCRATCH_ROOT=""
BASE_DIR=""
UPGRADE_DIR=""
KINDS_ARG="disk"
SELFTEST_MUTANT=""

pos=()
while [ $# -gt 0 ]; do
    case "$1" in
    --kind)
        [ $# -ge 2 ] || { echo "window.sh: --kind requires an argument" >&2; exit 2; }
        KINDS_ARG="$2"
        shift 2
        ;;
    --kind=*)
        KINDS_ARG="${1#--kind=}"
        shift
        ;;
    --selftest-mutant)
        [ $# -ge 2 ] || { echo "window.sh: --selftest-mutant requires an argument" >&2; exit 2; }
        SELFTEST_MUTANT="$2"
        shift 2
        ;;
    --selftest-mutant=*)
        SELFTEST_MUTANT="${1#--selftest-mutant=}"
        shift
        ;;
    -h|--help)
        sed -n '3,22p' "$0"
        exit 0
        ;;
    -*)
        echo "window.sh: unknown option: $1" >&2
        exit 2
        ;;
    *)
        pos+=("$1")
        shift
        ;;
    esac
done

SCRATCH_ROOT=${pos[0]:-${TMPDIR:-/tmp}}
BASE_DIR=${pos[1]:-${BASE_DIR:-}}
if [ -z "$BASE_DIR" ]; then
    if [ -x build-upgrade-base/tsdbd ]; then
        BASE_DIR=build-upgrade-base
    else
        BASE_DIR=build
    fi
fi
UPGRADE_DIR=${pos[2]:-${UPGRADE_DIR:-build-upgrade}}
IO_BACKEND=${IO:-epoll}
CC_BIN=${CC:-cc}
LDLIBS_ARG=${LDLIBS:--lzstd -lpthread -lm}

MUT_DROPVOL=0
if [ -n "$SELFTEST_MUTANT" ]; then
    case "$SELFTEST_MUTANT" in
    dropvol)
        MUT_DROPVOL=1
        ;;
    netimpskiprow)
        export TSDB_TEST_NETIMP_MUTANT=netimpskiprow
        ;;
    *)
        echo "window.sh: unknown --selftest-mutant '$SELFTEST_MUTANT' (expected dropvol or netimpskiprow)" >&2
        exit 2
        ;;
    esac
fi

case "$KINDS_ARG" in
all) KINDS=(disk meta peer) ;;
disk|meta|peer) KINDS=("$KINDS_ARG") ;;
*) echo "window.sh: invalid --kind '$KINDS_ARG' (expected disk, meta, peer, or all)" >&2; exit 2 ;;
esac

mkdir -p "$SCRATCH_ROOT" || exit 1
scratch=$(mktemp -d "${SCRATCH_ROOT%/}/tsdb-p2-window.XXXXXX") || exit 1
PIDS=()

valid_pid() {
    local pid="$1"
    case $pid in ''|*[!0-9]*|0*|1) return 1 ;; esac
    [ "$pid" -gt 1 ]
}

stop_pid() {
    local pid="$1"
    valid_pid "$pid" || return 0
    if kill -0 "$pid" 2>/dev/null; then
        kill "$pid" 2>/dev/null || true
        for _ in $(seq 50); do
            kill -0 "$pid" 2>/dev/null || break
            sleep 0.1
        done
        if kill -0 "$pid" 2>/dev/null; then
            kill -9 "$pid" 2>/dev/null || true
        fi
        wait "$pid" 2>/dev/null || true
    fi
}

CLEANED=0
cleanup() {
    [ "$CLEANED" -eq 0 ] || return 0
    CLEANED=1
    trap - EXIT
    trap '' INT TERM
    for pid in ${PIDS[@]+"${PIDS[@]}"}; do
        stop_pid "$pid"
    done
    rm -rf "${scratch:?}"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

fail() {
    echo "upgrade/window.sh: FAIL: $*" >&2
    for f in "$scratch"/*.log "$scratch"/*.err; do
        [ -f "$f" ] || continue
        echo "--- $f ---" >&2
        tail -n 30 "$f" >&2
    done
    exit 1
}

wait_port_file() {
    local pf="$1" child="$2"
    for _ in $(seq 150); do
        if [ -s "$pf" ]; then
            read -r _cport fpid _mport _pport < "$pf"
            if [ "$fpid" = "$child" ] && [ -n "${_cport:-}" ] && [ -n "${_pport:-}" ]; then
                return 0
            fi
        fi
        kill -0 "$child" 2>/dev/null || fail "tsdbd pid $child exited before writing $pf"
        sleep 0.1
    done
    fail "timed out waiting for port file $pf"
}

cport_of() { cut -d' ' -f1 "$1"; }
pport_of() { cut -d' ' -f4 "$1"; }

# ---- 0. Verify binaries and build small C client helper ----

[ -x "$BASE_DIR/tsdbd" ] || fail "missing executable $BASE_DIR/tsdbd"
[ -x "$BASE_DIR/tsdb" ]  || fail "missing executable $BASE_DIR/tsdb"
for k in "${KINDS[@]}"; do
    [ -x "$UPGRADE_DIR/$k/tsdbd" ] || fail "missing executable $UPGRADE_DIR/$k/tsdbd"
    [ -x "$UPGRADE_DIR/$k/tsdb" ]  || fail "missing executable $UPGRADE_DIR/$k/tsdb"
done

LIBCLIENT=${LIBTSDBCLIENT:-}
if [ -z "$LIBCLIENT" ] || [ ! -f "$LIBCLIENT" ]; then
    if [ -f "$BASE_DIR/libtsdbclient.a" ]; then
        LIBCLIENT="$BASE_DIR/libtsdbclient.a"
    elif [ -f "${B:-build}/libtsdbclient.a" ]; then
        LIBCLIENT="${B:-build}/libtsdbclient.a"
    else
        make -s -j4 B="$scratch/clib" "$scratch/clib/libtsdbclient.a" >/dev/null \
            || fail "failed to build libtsdbclient.a"
        LIBCLIENT="$scratch/clib/libtsdbclient.a"
    fi
fi

cat > "$scratch/helper.c" <<'EOF'
#define _GNU_SOURCE
#include "tsdb.h"
#include "tsdb_client.h"

#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <math.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static int64_t wall_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int64_t mono_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void sleep_ms(int64_t ms)
{
    struct timespec ts = {(time_t)(ms / 1000), (long)(ms % 1000) * 1000000L};
    while (ms > 0 && nanosleep(&ts, &ts) != 0 && errno == EINTR)
        ;
}

static tsdbc *connect_retry(const char *nodes)
{
    tsdbc_options co = {.connect_ms = 5000};
    int64_t dl = mono_ms() + 30000;
    tsdbc *c = NULL;
    int rc = TSDB_ERR_IO;
    while (mono_ms() < dl) {
        rc = tsdbc_connect_nodes(nodes, &co, &c);
        if (rc == 0) {
            tsdbc_set_timeout(c, 30000);
            return c;
        }
        sleep_ms(200);
    }
    fprintf(stderr, "helper: connect %s: %s\n", nodes, tsdbc_strerror(rc));
    exit(1);
}

static void die_cli(const char *what, int rc)
{
    fprintf(stderr, "helper: %s: %s (%d)\n", what, tsdbc_strerror(rc), rc);
    exit(1);
}

static void set_bit(uint8_t *bm, size_t i, bool v)
{
    if (v)
        bm[i >> 3] |= (uint8_t)(1u << (i & 7));
    else
        bm[i >> 3] &= (uint8_t)~(1u << (i & 7));
}

static bool get_bit(const uint8_t *bm, size_t i)
{
    return (bm[i >> 3] >> (i & 7)) & 1;
}

static void seed_vol(tsdbc *c, FILE *ora, const char *vol, const char *pfx, size_t n, int64_t base_ts)
{
    static const char *const st_m[] = {"idle", "running", "paused", "fault/overheat", "stopped"};
    static const char *const st_e[] = {"cold", "warm", "hot"};
    const char *const *st_names = strcmp(vol, "events") == 0 ? st_e : st_m;
    size_t nst = strcmp(vol, "events") == 0 ? 3 : 5;
    int64_t ret_long = 30LL * 86400000LL;
    int64_t ret_short = 15LL * 86400000LL;

    int64_t *ts = malloc(n * sizeof *ts);
    double *f64 = malloc(n * sizeof *f64);
    float *f32 = malloc(n * sizeof *f32);
    int64_t *i64 = malloc(n * sizeof *i64);
    uint8_t *bv = malloc(n * sizeof *bv);
    uint32_t *sv = malloc(n * sizeof *sv);
    uint8_t *v_f64 = calloc((n + 7) / 8, 1);
    uint8_t *v_f32 = calloc((n + 7) / 8, 1);
    uint8_t *v_i64 = calloc((n + 7) / 8, 1);
    uint8_t *v_b = calloc((n + 7) / 8, 1);
    uint8_t *v_s = calloc((n + 7) / 8, 1);
    bool *del = calloc(n, sizeof *del);
    if (!ts || !f64 || !f32 || !i64 || !bv || !sv || !v_f64 || !v_f32 || !v_i64 || !v_b || !v_s || !del)
        exit(1);

    for (size_t i = 0; i < n; i++) {
        ts[i] = base_ts + (int64_t)i * 1000;
        bool ok = (i % 11) != 3;
        set_bit(v_f64, i, ok);
        set_bit(v_f32, i, ok);
        set_bit(v_i64, i, ok);
        set_bit(v_b, i, ok);
        set_bit(v_s, i, ok);
        if (i == 0) {
            f64[i] = -0.0;
            f32[i] = -0.0f;
            i64[i] = INT64_MAX;
        } else if (i == 1) {
            uint64_t nan64 = 0x7ff8000000001234ull;
            uint32_t nan32 = 0x7fc01234u;
            memcpy(&f64[i], &nan64, 8);
            memcpy(&f32[i], &nan32, 4);
            i64[i] = INT64_MIN + 1;
        } else if (i == 2) {
            f64[i] = INFINITY;
            f32[i] = -INFINITY;
            i64[i] = 0;
        } else {
            f64[i] = (double)(i % 1000) * 0.125 - 50.0;
            f32[i] = (float)(i % 500) * 0.25f - 25.0f;
            i64[i] = (int64_t)(i * 7919) - 100000;
        }
        bv[i] = (uint8_t)((i / 3) & 1);
    }

    char name[128];
    tsdb_sid id;
    int rc;

    /* 1. FLOAT64: initial insert + replace [10..24] (incl. NULLs) + delete [50..74] */
    snprintf(name, sizeof name, "%s.f64", pfx);
    if ((rc = tsdbc_series_create_ex(c, name, TSDB_FLOAT64, vol, TSDB_SERIES_UNIQUE_TS, &id)) != 0) die_cli(name, rc);
    if ((rc = tsdbc_set_retention(c, id, ret_long)) != 0) die_cli("ret f64", rc);
    tsdb_values cf64 = {TSDB_FLOAT64, f64, v_f64};
    if ((rc = tsdbc_insert_series_values(c, id, ts, &cf64, n)) != 0) die_cli(name, rc);
    {
        size_t r0 = 10, rn = 15;
        int64_t rts[15];
        double rf64[15];
        uint8_t rv[2] = {0};
        for (size_t k = 0; k < rn; k++) {
            size_t idx = r0 + k;
            rts[k] = ts[idx];
            bool ok = (k % 4) != 1;
            set_bit(rv, k, ok);
            rf64[k] = ok ? (9000.5 + (double)k * 0.25) : 0.0;
            set_bit(v_f64, idx, ok);
            f64[idx] = rf64[k];
        }
        tsdb_values cr = {TSDB_FLOAT64, rf64, rv};
        if ((rc = tsdbc_insert_series_values(c, id, rts, &cr, rn)) != 0) die_cli("replace f64", rc);
        if ((rc = tsdbc_delete_range(c, id, ts[50], ts[75])) != 0) die_cli("delete f64", rc);
    }
    fprintf(ora, "SERIES %s type=%d retention=%" PRId64 "\n", name, (int)TSDB_FLOAT64, ret_long);
    for (size_t i = 0; i < n; i++) {
        if (i >= 50 && i < 75) continue;
        if (!get_bit(v_f64, i)) {
            fprintf(ora, "%" PRId64 "\tNULL\n", ts[i]);
        } else {
            uint64_t bits;
            memcpy(&bits, &f64[i], 8);
            fprintf(ora, "%" PRId64 "\tf64:%016" PRIx64 "\n", ts[i], bits);
        }
    }

    /* 2. FLOAT32: initial insert + replace [10..19] + delete [100..119] */
    snprintf(name, sizeof name, "%s.f32", pfx);
    if ((rc = tsdbc_series_create_ex(c, name, TSDB_FLOAT32, vol, TSDB_SERIES_UNIQUE_TS, &id)) != 0) die_cli(name, rc);
    int64_t f32_ret = strcmp(vol, "metrics") == 0 ? ret_short : 0;
    if (f32_ret && (rc = tsdbc_set_retention(c, id, f32_ret)) != 0) die_cli("ret f32", rc);
    tsdb_values cf32 = {TSDB_FLOAT32, f32, v_f32};
    if ((rc = tsdbc_insert_series_values(c, id, ts, &cf32, n)) != 0) die_cli(name, rc);
    {
        size_t r0 = 10, rn = 10;
        int64_t rts[10];
        float rf32[10];
        uint8_t rv[2] = {0};
        for (size_t k = 0; k < rn; k++) {
            size_t idx = r0 + k;
            rts[k] = ts[idx];
            bool ok = (k % 3) != 0;
            set_bit(rv, k, ok);
            rf32[k] = ok ? (-42.5f + (float)k) : 0.0f;
            set_bit(v_f32, idx, ok);
            f32[idx] = rf32[k];
        }
        tsdb_values cr = {TSDB_FLOAT32, rf32, rv};
        if ((rc = tsdbc_insert_series_values(c, id, rts, &cr, rn)) != 0) die_cli("replace f32", rc);
        if ((rc = tsdbc_delete_range(c, id, ts[100], ts[120])) != 0) die_cli("delete f32", rc);
    }
    fprintf(ora, "SERIES %s type=%d retention=%" PRId64 "\n", name, (int)TSDB_FLOAT32, f32_ret);
    for (size_t i = 0; i < n; i++) {
        if (i >= 100 && i < 120) continue;
        if (!get_bit(v_f32, i)) {
            fprintf(ora, "%" PRId64 "\tNULL\n", ts[i]);
        } else {
            uint32_t bits;
            memcpy(&bits, &f32[i], 4);
            fprintf(ora, "%" PRId64 "\tf32:%08" PRIx32 "\n", ts[i], bits);
        }
    }

    /* 3. INT64: initial insert + replace [15..24] + delete [80..94] */
    snprintf(name, sizeof name, "%s.i64", pfx);
    if ((rc = tsdbc_series_create_ex(c, name, TSDB_INT64, vol, TSDB_SERIES_UNIQUE_TS, &id)) != 0) die_cli(name, rc);
    tsdb_values ci64 = {TSDB_INT64, i64, v_i64};
    if ((rc = tsdbc_insert_series_values(c, id, ts, &ci64, n)) != 0) die_cli(name, rc);
    {
        size_t r0 = 15, rn = 10;
        int64_t rts[10], ri64[10];
        uint8_t rv[2] = {0};
        for (size_t k = 0; k < rn; k++) {
            size_t idx = r0 + k;
            rts[k] = ts[idx];
            bool ok = k != 5;
            set_bit(rv, k, ok);
            ri64[k] = ok ? ((int64_t)k * -1000000LL + 77) : 0;
            set_bit(v_i64, idx, ok);
            i64[idx] = ri64[k];
        }
        tsdb_values cr = {TSDB_INT64, ri64, rv};
        if ((rc = tsdbc_insert_series_values(c, id, rts, &cr, rn)) != 0) die_cli("replace i64", rc);
        if ((rc = tsdbc_delete_range(c, id, ts[80], ts[95])) != 0) die_cli("delete i64", rc);
    }
    fprintf(ora, "SERIES %s type=%d retention=0\n", name, (int)TSDB_INT64);
    for (size_t i = 0; i < n; i++) {
        if (i >= 80 && i < 95) continue;
        if (!get_bit(v_i64, i))
            fprintf(ora, "%" PRId64 "\tNULL\n", ts[i]);
        else
            fprintf(ora, "%" PRId64 "\ti64:%" PRId64 "\n", ts[i], i64[i]);
    }

    /* 4. BOOL: initial insert + replace [20..29] + delete [130..144] */
    snprintf(name, sizeof name, "%s.bool", pfx);
    if ((rc = tsdbc_series_create_ex(c, name, TSDB_BOOL, vol, TSDB_SERIES_UNIQUE_TS, &id)) != 0) die_cli(name, rc);
    tsdb_values cb = {TSDB_BOOL, bv, v_b};
    if ((rc = tsdbc_insert_series_values(c, id, ts, &cb, n)) != 0) die_cli(name, rc);
    {
        size_t r0 = 20, rn = 10;
        int64_t rts[10];
        uint8_t rb[10];
        uint8_t rv[2] = {0};
        for (size_t k = 0; k < rn; k++) {
            size_t idx = r0 + k;
            rts[k] = ts[idx];
            bool ok = k != 2;
            set_bit(rv, k, ok);
            rb[k] = (uint8_t)(k & 1);
            set_bit(v_b, idx, ok);
            bv[idx] = rb[k];
        }
        tsdb_values cr = {TSDB_BOOL, rb, rv};
        if ((rc = tsdbc_insert_series_values(c, id, rts, &cr, rn)) != 0) die_cli("replace bool", rc);
        if ((rc = tsdbc_delete_range(c, id, ts[130], ts[145])) != 0) die_cli("delete bool", rc);
    }
    fprintf(ora, "SERIES %s type=%d retention=0\n", name, (int)TSDB_BOOL);
    for (size_t i = 0; i < n; i++) {
        if (i >= 130 && i < 145) continue;
        if (!get_bit(v_b, i))
            fprintf(ora, "%" PRId64 "\tNULL\n", ts[i]);
        else
            fprintf(ora, "%" PRId64 "\tbool:%u\n", ts[i], (unsigned)bv[i]);
    }

    /* 5. STATE: initial insert + replace [25..34] + delete [150..169] */
    snprintf(name, sizeof name, "%s.state", pfx);
    if ((rc = tsdbc_series_create_ex(c, name, TSDB_STATE, vol, TSDB_SERIES_UNIQUE_TS, &id)) != 0) die_cli(name, rc);
    int64_t st_ret = strcmp(vol, "events") == 0 ? ret_short : ret_long;
    if ((rc = tsdbc_set_retention(c, id, st_ret)) != 0) die_cli("ret state", rc);
    uint32_t codes[8];
    for (size_t k = 0; k < nst; k++)
        if ((rc = tsdbc_state(c, id, st_names[k], &codes[k])) != 0) die_cli("state", rc);
    for (size_t i = 0; i < n; i++)
        sv[i] = codes[i % nst];
    tsdb_values cs = {TSDB_STATE, sv, v_s};
    if ((rc = tsdbc_insert_series_values(c, id, ts, &cs, n)) != 0) die_cli(name, rc);
    {
        size_t r0 = 25, rn = 10;
        int64_t rts[10];
        uint32_t rsv[10];
        uint8_t rv[2] = {0};
        for (size_t k = 0; k < rn; k++) {
            size_t idx = r0 + k;
            rts[k] = ts[idx];
            bool ok = k != 7;
            set_bit(rv, k, ok);
            rsv[k] = codes[(k + 1) % nst];
            set_bit(v_s, idx, ok);
            sv[idx] = rsv[k];
        }
        tsdb_values cr = {TSDB_STATE, rsv, rv};
        if ((rc = tsdbc_insert_series_values(c, id, rts, &cr, rn)) != 0) die_cli("replace state", rc);
        if ((rc = tsdbc_delete_range(c, id, ts[150], ts[170])) != 0) die_cli("delete state", rc);
    }
    fprintf(ora, "SERIES %s type=%d retention=%" PRId64 "\n", name, (int)TSDB_STATE, st_ret);
    for (size_t i = 0; i < n; i++) {
        if (i >= 150 && i < 170) continue;
        if (!get_bit(v_s, i)) {
            fprintf(ora, "%" PRId64 "\tNULL\n", ts[i]);
        } else {
            size_t idx = (size_t)-1;
            for (size_t k = 0; k < nst; k++) {
                if (sv[i] == codes[k]) { idx = k; break; }
            }
            if (idx == (size_t)-1) exit(1);
            fprintf(ora, "%" PRId64 "\tstate:%s\n", ts[i], st_names[idx]);
        }
    }

    free(ts); free(f64); free(f32); free(i64); free(bv); free(sv);
    free(v_f64); free(v_f32); free(v_i64); free(v_b); free(v_s); free(del);
}

typedef struct dump_ctx {
    tsdbc *scli;
    tsdb_sid id;
    char state_cache[64][256];
    bool state_have[64];
} dump_ctx;

static int dump_cb(void *arg, const int64_t *ts, const tsdb_values *col, size_t n)
{
    dump_ctx *d = arg;
    for (size_t i = 0; i < n; i++) {
        if (col->valid && !((col->valid[i >> 3] >> (i & 7)) & 1)) {
            printf("%" PRId64 "\tNULL\n", ts[i]);
            continue;
        }
        switch (col->type) {
        case TSDB_FLOAT32: {
            uint32_t bits;
            memcpy(&bits, (const uint8_t *)col->values + i * 4, 4);
            printf("%" PRId64 "\tf32:%08" PRIx32 "\n", ts[i], bits);
            break;
        }
        case TSDB_FLOAT64: {
            uint64_t bits;
            memcpy(&bits, (const uint8_t *)col->values + i * 8, 8);
            printf("%" PRId64 "\tf64:%016" PRIx64 "\n", ts[i], bits);
            break;
        }
        case TSDB_INT64:
            printf("%" PRId64 "\ti64:%" PRId64 "\n", ts[i], ((const int64_t *)col->values)[i]);
            break;
        case TSDB_BOOL:
            printf("%" PRId64 "\tbool:%u\n", ts[i], (unsigned)((const uint8_t *)col->values)[i]);
            break;
        case TSDB_STATE: {
            uint32_t code = ((const uint32_t *)col->values)[i];
            const char *sn = NULL;
            char buf[256];
            if (code < 64 && d->state_have[code]) {
                sn = d->state_cache[code];
            } else {
                int rc = tsdbc_state_name(d->scli, d->id, code, buf, sizeof buf);
                if (rc) {
                    fprintf(stderr, "helper: state_name %u: %s\n", code, tsdbc_strerror(rc));
                    return 1;
                }
                if (code < 64) {
                    snprintf(d->state_cache[code], sizeof d->state_cache[code], "%s", buf);
                    d->state_have[code] = true;
                    sn = d->state_cache[code];
                } else {
                    sn = buf;
                }
            }
            printf("%" PRId64 "\tstate:%s\n", ts[i], sn);
            break;
        }
        }
    }
    return 0;
}

static int cmd_seed_oracle(const char *nodes, const char *oracle_path)
{
    FILE *ora = fopen(oracle_path, "w");
    if (!ora) {
        fprintf(stderr, "helper: fopen %s: %s\n", oracle_path, strerror(errno));
        return 1;
    }
    tsdbc *c = connect_retry(nodes);
    int64_t base_ts = wall_ms() - 3600000LL;
    seed_vol(c, ora, "metrics", "metrics", 400, base_ts);
    seed_vol(c, ora, "events", "events", 250, base_ts + 500000LL);
    tsdbc_close(c);
    if (fclose(ora) != 0)
        return 1;
    return 0;
}

static int cmd_post_backup(const char *nodes)
{
    tsdbc *c = connect_retry(nodes);
    tsdb_sid id;
    int rc = tsdbc_series_create(c, "metrics.after_backup", TSDB_FLOAT64, "metrics", &id);
    if (rc) die_cli("after_backup create", rc);
    int64_t t = wall_ms();
    double v = 123.456;
    tsdb_values cv = {TSDB_FLOAT64, &v, NULL};
    if ((rc = tsdbc_insert_series_values(c, id, &t, &cv, 1)) != 0)
        die_cli("after_backup insert", rc);
    tsdbc_close(c);
    return 0;
}

static int cmd_dump_server(const char *nodes, int nser, char **ser)
{
    tsdbc *c = connect_retry(nodes);
    tsdbc *sc = connect_retry(nodes);
    for (int i = 0; i < nser; i++) {
        int64_t dl = mono_ms() + 30000;
        for (;;) {
            tsdb_sid id;
            tsdb_type t;
            int64_t ret = 0;
            int rc = tsdbc_series(c, ser[i], 0, &id);
            if (rc == 0) rc = tsdbc_series_type(c, id, &t);
            if (rc == 0) rc = tsdbc_get_retention(c, id, &ret);
            if (rc == TSDB_ERR_IO && mono_ms() < dl) {
                tsdbc_close(c);
                sleep_ms(200);
                c = connect_retry(nodes);
                continue;
            }
            if (rc != 0) {
                fprintf(stderr, "helper: %s: %s\n", ser[i], tsdbc_strerror(rc));
                tsdbc_close(sc);
                tsdbc_close(c);
                return 1;
            }
            printf("SERIES %s type=%d retention=%" PRId64 "\n", ser[i], (int)t, ret);
            dump_ctx ctx = {.scli = sc, .id = id};
            rc = tsdbc_query_values(c, id, TSDB_TS_MIN, TSDB_TS_MAX, NULL, dump_cb, &ctx);
            if (rc != 0) {
                fprintf(stderr, "helper: query %s: %s\n", ser[i], tsdbc_strerror(rc));
                tsdbc_close(sc);
                tsdbc_close(c);
                return 1;
            }
            break;
        }
    }
    tsdbc_close(sc);
    tsdbc_close(c);
    return 0;
}

static int cmd_check_missing(const char *nodes, int nser, char **ser)
{
    tsdbc *c = connect_retry(nodes);
    int bad = 0;
    for (int i = 0; i < nser; i++) {
        tsdb_sid id;
        int rc = tsdbc_series(c, ser[i], 0, &id);
        if (rc != TSDB_ERR_NOTFOUND) {
            fprintf(stderr, "helper: expected %s NOTFOUND, got %s\n", ser[i], tsdbc_strerror(rc));
            bad = 1;
        }
    }
    tsdbc_close(c);
    return bad;
}

int main(int argc, char **argv)
{
    if (argc == 4 && strcmp(argv[1], "seed-oracle") == 0)
        return cmd_seed_oracle(argv[2], argv[3]);
    if (argc == 3 && strcmp(argv[1], "post-backup") == 0)
        return cmd_post_backup(argv[2]);
    if (argc >= 4 && strcmp(argv[1], "dump-server") == 0)
        return cmd_dump_server(argv[2], argc - 3, argv + 3);
    if (argc >= 4 && strcmp(argv[1], "check-missing") == 0)
        return cmd_check_missing(argv[2], argc - 3, argv + 3);
    return 2;
}
EOF

SAN_FLAGS=""
if nm "$LIBCLIENT" 2>/dev/null | grep -q __tsan_init; then
    SAN_FLAGS="-fsanitize=thread"
elif nm "$LIBCLIENT" 2>/dev/null | grep -q __asan_init; then
    SAN_FLAGS="-fsanitize=address -fsanitize=undefined"
fi
# shellcheck disable=SC2086
"$CC_BIN" -O2 -g -std=gnu11 $SAN_FLAGS -Iinclude -Iclient -o "$scratch/helper" "$scratch/helper.c" \
    "$LIBCLIENT" $LDLIBS_ARG || fail "compiling helper failed"
H="$scratch/helper"

SERIES=(
    metrics.f64 metrics.f32 metrics.i64 metrics.bool metrics.state
    events.f64 events.f32 events.i64 events.bool events.state
)

me=${BASHPID:-$(exec sh -c 'echo $PPID')}
mkdir -p "$scratch/nosys"

start_3node_cluster() {
    local tag="$1" tsdbd_bin="$2" tsdb_bin="$3" sec="$4"
    local cdir="$scratch/$tag"
    mkdir -p "$cdir"
    "$tsdb_bin" cluster secret "$sec" >"$cdir/secret.out" 2>&1 || fail "$tag: cluster secret failed"
    local -a pids=() clis=() peers=()
    for i in 1 2 3; do
        mkdir -p "$cdir/n$i/data" "$cdir/n$i/state"
        "$tsdb_bin" disk init "$cdir/n$i/data:nvme" >/dev/null 2>&1 || fail "$tag: disk init n$i failed"
        TSDB_DISK_SYSROOT="$scratch/nosys" "$tsdbd_bin" --cluster --role compute,storage,coordinator --no-auth --io "$IO_BACKEND" \
            --disk "$cdir/n$i/data:nvme" --allow-shared-device --state-dir "$cdir/n$i/state" \
            --rack "rack$i" --cluster-secret-file "$sec" --port 0 --peer-port 0 \
            --port-file "$cdir/n$i/port" --exit-with-parent="$me" >"$scratch/${tag}_n$i.log" 2>&1 &
        local pid=$!
        PIDS+=("$pid")
        pids+=("$pid")
        wait_port_file "$cdir/n$i/port" "$pid"
        clis+=("127.0.0.1:$(cport_of "$cdir/n$i/port")")
        peers+=("127.0.0.1:$(pport_of "$cdir/n$i/port")")
    done

    "$tsdb_bin" cluster init "${peers[0]}" --secret-file "$sec" --node-timeout-ms 2000 --heartbeat-ms 200 \
        --voter-replace-s 600 >"$cdir/init.out" 2>&1 || fail "$tag: cluster init failed: $(cat "$cdir/init.out")"
    "$tsdb_bin" cluster node add "${peers[0]}" "${peers[1]}" --secret-file "$sec" >"$cdir/add2.out" 2>&1 \
        || fail "$tag: node add 2 failed"
    "$tsdb_bin" cluster node add "${peers[0]}" "${peers[2]}" --secret-file "$sec" >"$cdir/add3.out" 2>&1 \
        || fail "$tag: node add 3 failed"

    local ready=0 st=""
    for _ in $(seq 200); do
        st=$("$tsdb_bin" cluster status --json "${peers[0]}" --secret-file "$sec" 2>/dev/null || true)
        if [ -n "$st" ] && printf '%s\n' "$st" | python3 -I -c '
import json, sys
d = json.load(sys.stdin)
q = d.get("quorum") or {}
ms = d.get("members") or []
up = [m for m in ms if m.get("state") == "up"]
ok = (
    q.get("has_quorum") is True
    and (q.get("raft_leader") or 0) >= 1
    and len(q.get("voters") or []) == 3
    and len(q.get("learners") or []) == 0
    and q.get("voters_up") == 3
    and len(up) == 3
    and len(ms) == 3
)
sys.exit(0 if ok else 1)
' 2>/dev/null; then
            ready=1
            break
        fi
        sleep 0.1
    done
    [ "$ready" -eq 1 ] || fail "$tag: cluster did not reach 3 UP voters with leader: $st"

    C_PIDS=("${pids[@]}")
    C_PEER1="${peers[0]}"
    C_PEERS=("${peers[@]}")
    C_CLI_NODES="${clis[0]},${clis[1]},${clis[2]}"
}

add_replicated_vol() {
    local tsdb_bin="$1" peer="$2" sec="$3" vname="$4"
    "$tsdb_bin" cluster volume add "$peer" "$vname" --replicas 3 --secret-file "$sec" \
        >"$scratch/vol_${vname}.out" 2>&1 || fail "volume add $vname failed: $(cat "$scratch/vol_${vname}.out")"
    local ok=0
    for _ in $(seq 200); do
        local all_nodes_ok=1
        local px
        for px in "${C_PEERS[@]}"; do
            if ! "$tsdb_bin" cluster status volumes --json "$px" --secret-file "$sec" 2>/dev/null | python3 -I -c '
import json, sys
vs = {v["name"]: v for v in json.load(sys.stdin).get("volumes", [])}
v = vs.get(sys.argv[1], {})
reps = v.get("replicas") or []
ok = (
    (v.get("leader") or 0) > 0
    and len(v.get("isr") or []) == 3
    and v.get("health") == "ok"
    and len(reps) == 3
    and all((r.get("open_gen") or 0) >= 1 for r in reps)
)
sys.exit(0 if ok else 1)
' "$vname" 2>/dev/null; then
                all_nodes_ok=0
                break
            fi
        done
        if [ "$all_nodes_ok" -eq 1 ]; then
            ok=1
            break
        fi
        sleep 0.1
    done
    [ "$ok" -eq 1 ] || fail "volume $vname did not reach healthy ISR=3 on all 3 nodes"
}

for kind in "${KINDS[@]}"; do
    bump_tsdbd="$UPGRADE_DIR/$kind/tsdbd"
    bump_tsdb="$UPGRADE_DIR/$kind/tsdb"
    echo "upgrade/window.sh: running window migration for kind=$kind (io=$IO_BACKEND)"

    # 1. Start 3-node base cluster, create `metrics` + `events`, populate & record oracle.
    base_sec="$scratch/${kind}_base.secret"
    start_3node_cluster "${kind}_base" "$BASE_DIR/tsdbd" "$BASE_DIR/tsdb" "$base_sec"
    add_replicated_vol "$BASE_DIR/tsdb" "$C_PEER1" "$base_sec" metrics
    add_replicated_vol "$BASE_DIR/tsdb" "$C_PEER1" "$base_sec" events

    oracle="$scratch/${kind}_oracle.dump"
    "$H" seed-oracle "$C_CLI_NODES" "$oracle" >"$scratch/${kind}_seed.err" 2>&1 \
        || fail "$kind: seed-oracle failed: $(cat "$scratch/${kind}_seed.err")"
    "$H" dump-server "$C_CLI_NODES" "${SERIES[@]}" >"$scratch/${kind}_pre_bk.dump" \
        || fail "$kind: pre-backup dump-server failed"
    diff -u "$oracle" "$scratch/${kind}_pre_bk.dump" \
        || fail "$kind: base cluster did not match oracle before backup"

    # 2. Take cluster backup, write post-backup sentinel, and stop all base servers.
    bk_dir="$scratch/${kind}_backup"
    mkdir -p "$bk_dir"
    "$BASE_DIR/tsdb" cluster backup "$C_PEER1" --to "$bk_dir" --secret-file "$base_sec" \
        >"$scratch/${kind}_backup.out" 2>"$scratch/${kind}_backup.err" \
        || fail "$kind: cluster backup failed: $(cat "$scratch/${kind}_backup.err")"

    "$H" post-backup "$C_CLI_NODES" >"$scratch/${kind}_postbk.err" 2>&1 \
        || fail "$kind: post-backup write failed"

    for pid in "${C_PIDS[@]}"; do
        stop_pid "$pid"
    done

    # 3. Verify offline backup and export portable TSDBDUMP stream with base CLI.
    "$BASE_DIR/tsdb" cluster backup list "$bk_dir" >"$scratch/${kind}_bklist.out" 2>&1 \
        || fail "$kind: backup list failed"
    "$BASE_DIR/tsdb" cluster backup verify "$bk_dir" >"$scratch/${kind}_bkverify.out" 2>&1 \
        || fail "$kind: backup verify failed"

    dump_file="$scratch/${kind}_window.tsdbdump"
    exp_args=("$bk_dir" -o "$dump_file")
    if [ "$MUT_DROPVOL" -eq 1 ]; then
        # Planted failure: drop `events` volume from the exported stream.
        exp_args+=(--volumes metrics)
    fi
    "$BASE_DIR/tsdb" cluster backup export "${exp_args[@]}" \
        >"$scratch/${kind}_bkexp.out" 2>"$scratch/${kind}_bkexp.err" \
        || fail "$kind: cluster backup export failed: $(cat "$scratch/${kind}_bkexp.err")"

    "$bump_tsdb" import --check "$dump_file" >"$scratch/${kind}_impchk.out" 2>"$scratch/${kind}_impchk.err" \
        || fail "$kind: bump tsdb import --check failed: $(cat "$scratch/${kind}_impchk.err")"

    # 4. Initialize fresh 3-node bump cluster, create volumes by name, import --server, upgrade finish.
    bump_sec="$scratch/${kind}_bump.secret"
    start_3node_cluster "${kind}_bump" "$bump_tsdbd" "$bump_tsdb" "$bump_sec"
    add_replicated_vol "$bump_tsdb" "$C_PEER1" "$bump_sec" metrics
    add_replicated_vol "$bump_tsdb" "$C_PEER1" "$bump_sec" events

    "$bump_tsdb" import --server "$C_CLI_NODES" "$dump_file" \
        --volume metrics=metrics --volume events=events \
        >"$scratch/${kind}_import.out" 2>"$scratch/${kind}_import.err" \
        || fail "$kind: bump tsdb import --server failed: $(cat "$scratch/${kind}_import.err")"

    "$bump_tsdb" cluster upgrade finish "$C_PEER1" --secret-file "$bump_sec" \
        >"$scratch/${kind}_finish.out" 2>"$scratch/${kind}_finish.err" \
        || fail "$kind: upgrade finish failed: $(cat "$scratch/${kind}_finish.err")"

    "$bump_tsdb" cluster status "$C_PEER1" --secret-file "$bump_sec" \
        >"$scratch/${kind}_final_st.out" 2>&1 || fail "$kind: final cluster status failed"
    grep -q '^group voters 1,2,3 learners -$' "$scratch/${kind}_final_st.out" \
        || fail "$kind: new bump cluster not 3 UP voters: $(cat "$scratch/${kind}_final_st.out")"

    # 5. Query every series across both volumes bit-for-bit and verify equality against the oracle.
    "$H" dump-server "$C_CLI_NODES" "${SERIES[@]}" >"$scratch/${kind}_actual.dump" \
        || fail "$kind: dump-server on new bump cluster failed"
    diff -u "$oracle" "$scratch/${kind}_actual.dump" \
        || fail "$kind: imported data on bump cluster differed from oracle at backup"

    "$H" check-missing "$C_CLI_NODES" metrics.after_backup \
        || fail "$kind: post-backup sentinel series unexpectedly appeared in migrated cluster"

    for pid in "${C_PIDS[@]}"; do
        stop_pid "$pid"
    done
    PIDS=()
done

echo "upgrade/window.sh: ok (${KINDS[*]})"
