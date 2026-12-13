#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# End-to-end test of `tsdb import --server` (v0.11.0 P2: importing an export stream into a running cluster
# over the C client):
#
# - Exports a stream from an embedded DB holding all 5 types (float64, float32, int64, bool, state), nulls,
#   NaN payloads, -0.0, int64 extremes, state names, retention, and two volumes.
# - Imports into a fresh embedded DB and into a 3-node cluster (replicas=3, two cluster volumes) both with
#   --no-auth and with login/auth enabled, then queries every series raw from both and compares byte-for-byte.
# - Verifies --check works unchanged, --replace with --server is refused, passwords in argv are refused,
#   unmapped volumes fail before writing anything, existing-series modes (--skip-existing, --merge, error,
#   type mismatch) work, a denied user is refused whole (nothing written), a volume leader killed with
#   kill -9 mid-import still lets the import complete cleanly and compare equal, and the netimpskiprow mutant
#   is caught by both the trailer count check and the byte-for-byte comparison.
#
#   B=build tests/test_netimport.sh [scratch dir]
set -u
cd "$(dirname "$0")/.."
B=${B:-build}
T=$B/tsdb
D_BIN=$B/tsdbd
CC_BIN=${CC:-cc}
LDLIBS_ARG=${LDLIBS:--lzstd -lpthread -lm}

scratch=$(mktemp -d "${1:-${TMPDIR:-/tmp}}/tsdb-netimport.XXXXXX") || exit 1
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

kill9_pid() {
    local pid="$1"
    valid_pid "$pid" || fail "kill9_pid: refusing invalid pid '$pid'"
    kill -9 "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
}

stop_all() {
    for pid in "${PIDS[@]}"; do
        stop_pid "$pid"
    done
    PIDS=()
}

cleanup() {
    stop_all
    command rm -rf "${scratch:?}"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

fail() {
    echo "test_netimport: FAIL: $*" >&2
    for f in "$scratch"/*.log "$scratch"/*.err; do
        [ -f "$f" ] || continue
        echo "--- $f ---" >&2
        tail -n 25 "$f" >&2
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

# ---- Build small C helper (seed embedded DBs, bit-exact raw dump from embedded & cluster) ----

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
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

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

static void die_rc(const char *what, int rc)
{
    fprintf(stderr, "helper: %s: %s (%d)\n", what, tsdb_strerror(rc), rc);
    exit(1);
}

static void seed_series_set(tsdb *db, const char *vol, const char *pfx, size_t n, int64_t base_ts)
{
    static const char *const st_v0[] = {"idle", "running", "paused", "fault/overheat", "stopped"};
    static const char *const st_v1[] = {"cold", "warm", "hot"};
    const char *const *st_names = vol ? st_v1 : st_v0;
    size_t nst = vol ? 3 : 5;
    int64_t ret_long = 30LL * 86400000LL;
    int64_t ret_short = 15LL * 86400000LL;

    int64_t *ts = malloc(n * sizeof *ts);
    double *f64 = malloc(n * sizeof *f64);
    float *f32 = malloc(n * sizeof *f32);
    int64_t *i64 = malloc(n * sizeof *i64);
    uint8_t *bv = malloc(n * sizeof *bv);
    uint32_t *sv = malloc(n * sizeof *sv);
    uint8_t *valid = calloc((n + 7) / 8, 1);
    if (!ts || !f64 || !f32 || !i64 || !bv || !sv || !valid)
        exit(1);

    for (size_t i = 0; i < n; i++) {
        ts[i] = base_ts + (int64_t)i * 1000;
        bool ok = (i % 13) != 4;
        if (ok)
            valid[i >> 3] |= (uint8_t)(1u << (i & 7));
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

    snprintf(name, sizeof name, "%s.f64", pfx);
    if ((rc = tsdb_series_create_ex(db, name, TSDB_FLOAT64, vol, TSDB_SERIES_UNIQUE_TS, &id)) != 0) die_rc(name, rc);
    if ((rc = tsdb_set_retention(db, id, ret_long)) != 0) die_rc("ret f64", rc);
    tsdb_values vf64 = {TSDB_FLOAT64, f64, valid};
    if ((rc = tsdb_insert_series_values(db, id, ts, &vf64, n)) != 0) die_rc(name, rc);

    snprintf(name, sizeof name, "%s.f32", pfx);
    if ((rc = tsdb_series_create_ex(db, name, TSDB_FLOAT32, vol, TSDB_SERIES_UNIQUE_TS, &id)) != 0) die_rc(name, rc);
    if (!vol && (rc = tsdb_set_retention(db, id, ret_short)) != 0) die_rc("ret f32", rc);
    tsdb_values vf32 = {TSDB_FLOAT32, f32, valid};
    if ((rc = tsdb_insert_series_values(db, id, ts, &vf32, n)) != 0) die_rc(name, rc);

    snprintf(name, sizeof name, "%s.i64", pfx);
    if ((rc = tsdb_series_create_ex(db, name, TSDB_INT64, vol, TSDB_SERIES_UNIQUE_TS, &id)) != 0) die_rc(name, rc);
    tsdb_values vi64 = {TSDB_INT64, i64, valid};
    if ((rc = tsdb_insert_series_values(db, id, ts, &vi64, n)) != 0) die_rc(name, rc);

    snprintf(name, sizeof name, "%s.bool", pfx);
    if ((rc = tsdb_series_create_ex(db, name, TSDB_BOOL, vol, TSDB_SERIES_UNIQUE_TS, &id)) != 0) die_rc(name, rc);
    tsdb_values vb = {TSDB_BOOL, bv, valid};
    if ((rc = tsdb_insert_series_values(db, id, ts, &vb, n)) != 0) die_rc(name, rc);

    snprintf(name, sizeof name, "%s.state", pfx);
    if ((rc = tsdb_series_create_ex(db, name, TSDB_STATE, vol, TSDB_SERIES_UNIQUE_TS, &id)) != 0) die_rc(name, rc);
    if ((rc = tsdb_set_retention(db, id, vol ? ret_short : ret_long)) != 0) die_rc("ret state", rc);
    uint32_t codes[8];
    for (size_t k = 0; k < nst; k++)
        if ((rc = tsdb_state(db, id, st_names[k], &codes[k])) != 0) die_rc("state", rc);
    for (size_t i = 0; i < n; i++)
        sv[i] = codes[i % nst];
    tsdb_values vs = {TSDB_STATE, sv, valid};
    if ((rc = tsdb_insert_series_values(db, id, ts, &vs, n)) != 0) die_rc(name, rc);

    free(ts); free(f64); free(f32); free(i64); free(bv); free(sv); free(valid);
}

static int cmd_seed(const char *dir, const char *vol2, const char *p0, const char *p1, size_t n)
{
    mkdir(vol2, 0755);
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0;
    o.create_volumes = 0;
    tsdb *db;
    int rc = tsdb_open(dir, &o, &db);
    if (rc) die_rc("open", rc);
    uint32_t vnum;
    if ((rc = tsdb_volume_add(db, vol2, &vnum)) != 0) die_rc("volume_add", rc);
    int64_t base_ts = wall_ms() - 3600000LL - (int64_t)n * 1000;
    seed_series_set(db, NULL, p0, n, base_ts);
    seed_series_set(db, vol2, p1, n, base_ts);
    if ((rc = tsdb_close(db)) != 0) die_rc("close", rc);
    return 0;
}

static int cmd_seed_mismatch(const char *dir)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0;
    tsdb *db;
    int rc = tsdb_open(dir, &o, &db);
    if (rc) die_rc("open", rc);
    tsdb_sid id;
    if ((rc = tsdb_series_create(db, "v0.f64", TSDB_INT64, NULL, &id)) != 0) die_rc("create", rc);
    int64_t t = wall_ms() - 60000, v = 42;
    tsdb_values col = {TSDB_INT64, &v, NULL};
    if ((rc = tsdb_insert_series_values(db, id, &t, &col, 1)) != 0) die_rc("insert", rc);
    if ((rc = tsdb_close(db)) != 0) die_rc("close", rc);
    return 0;
}

/* Multi-slice im_write test: 70003 rows (> 65536, non-multiple of 8) with NULLs at slice boundaries 65535/65536. */
static int cmd_seed_slice(const char *dir)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0;
    tsdb *db;
    int rc = tsdb_open(dir, &o, &db);
    if (rc) die_rc("open", rc);
    tsdb_sid id;
    if ((rc = tsdb_series_create(db, "slice.f64", TSDB_FLOAT64, NULL, &id)) != 0) die_rc("create", rc);
    size_t n = 70003;
    int64_t *ts = malloc(n * sizeof *ts);
    double *v = malloc(n * sizeof *v);
    uint8_t *valid = calloc((n + 7) / 8, 1);
    if (!ts || !v || !valid) exit(1);
    int64_t base = wall_ms() - (int64_t)n * 1000 - 60000;
    for (size_t i = 0; i < n; i++) {
        ts[i] = base + (int64_t)i * 1000;
        bool is_null = (i == 0 || i == 7 || i == 65534 || i == 65535 || i == 65536 || i == 65537 || i == n - 1 ||
                        (i % 1009) == 3);
        if (!is_null)
            valid[i >> 3] |= (uint8_t)(1u << (i & 7));
        v[i] = is_null ? 0.0 : (double)i * 0.5 + 1.25;
    }
    tsdb_values col = {TSDB_FLOAT64, v, valid};
    if ((rc = tsdb_insert_series_values(db, id, ts, &col, n)) != 0) die_rc("insert", rc);
    free(ts); free(v); free(valid);
    if ((rc = tsdb_close(db)) != 0) die_rc("close", rc);
    return 0;
}

/* Many small float64 series (name.NNNNN), n rows each: an import of them creates every series long before its rows
 * go out, because a batch holds 65,536 rows. */
static int cmd_seed_many(const char *dir, size_t nser, size_t n)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0;
    tsdb *db;
    int rc = tsdb_open(dir, &o, &db);
    if (rc) die_rc("open", rc);
    int64_t base = wall_ms() - 3600000;
    for (size_t s = 0; s < nser; s++) {
        char name[32];
        snprintf(name, sizeof name, "g.%05zu", s);
        tsdb_sid id;
        if ((rc = tsdb_series_create_ex(db, name, TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &id)) != 0) die_rc("create", rc);
        int64_t ts[16];
        double v[16];
        for (size_t i = 0; i < n && i < 16; i++) {
            ts[i] = base + (int64_t)i * 1000;
            v[i] = (double)s + (double)i * 0.25;
        }
        tsdb_values col = {TSDB_FLOAT64, v, NULL};
        if ((rc = tsdb_insert_series_values(db, id, ts, &col, n)) != 0) die_rc("insert", rc);
    }
    if ((rc = tsdb_close(db)) != 0) die_rc("close", rc);
    return 0;
}

/* Cross-volume same-type flush: two consecutive TSDB_FLOAT64 series in two different volumes. */
static int cmd_seed_xvol(const char *dir, const char *vol2)
{
    mkdir(vol2, 0755);
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0;
    o.create_volumes = 0;
    tsdb *db;
    int rc = tsdb_open(dir, &o, &db);
    if (rc) die_rc("open", rc);
    uint32_t vnum;
    if ((rc = tsdb_volume_add(db, vol2, &vnum)) != 0) die_rc("volume_add", rc);
    tsdb_sid id0, id1;
    if ((rc = tsdb_series_create(db, "xv0.f64", TSDB_FLOAT64, NULL, &id0)) != 0) die_rc("xv0", rc);
    if ((rc = tsdb_series_create(db, "xv1.f64", TSDB_FLOAT64, vol2, &id1)) != 0) die_rc("xv1", rc);
    int64_t ts[25], base = wall_ms() - 60000;
    double v0[25], v1[25];
    uint8_t valid[4] = {0};
    for (int i = 0; i < 25; i++) {
        ts[i] = base + i * 1000;
        if (i % 5 != 2)
            valid[i >> 3] |= (uint8_t)(1u << (i & 7));
        v0[i] = 10.0 + i;
        v1[i] = 200.0 + i * 0.25;
    }
    tsdb_values c0 = {TSDB_FLOAT64, v0, valid}, c1 = {TSDB_FLOAT64, v1, valid};
    if ((rc = tsdb_insert_series_values(db, id0, ts, &c0, 25)) != 0) die_rc("ins xv0", rc);
    if ((rc = tsdb_insert_series_values(db, id1, ts, &c1, 25)) != 0) die_rc("ins xv1", rc);
    if ((rc = tsdb_close(db)) != 0) die_rc("close", rc);
    return 0;
}

/* Regression seed for MUST-FIX #1 (NULL-to-non-NULL corruption under --skip-existing when im->n % 8 != 0):
 * sk.a (5 non-null f64 rows -> im->n = 5), sk.mid (10 non-null f64 rows -> skipped), sk.b (5 f64 rows
 * starting with NULLs at indices 0, 1, 2 -> land at batch positions d = 5, 6, 7). */
static int cmd_seed_skipnull(const char *dir)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0;
    tsdb *db;
    int rc = tsdb_open(dir, &o, &db);
    if (rc) die_rc("open", rc);
    tsdb_sid ida, idm, idb;
    if ((rc = tsdb_series_create(db, "sk.a", TSDB_FLOAT64, NULL, &ida)) != 0) die_rc("sk.a", rc);
    if ((rc = tsdb_series_create(db, "sk.mid", TSDB_FLOAT64, NULL, &idm)) != 0) die_rc("sk.mid", rc);
    if ((rc = tsdb_series_create(db, "sk.b", TSDB_FLOAT64, NULL, &idb)) != 0) die_rc("sk.b", rc);
    int64_t base = wall_ms() - 120000;
    int64_t t5[5], t10[10];
    double va[5] = {1.0, 2.0, 3.0, 4.0, 5.0};
    double vm[10] = {10, 11, 12, 13, 14, 15, 16, 17, 18, 19};
    double vb[5] = {0.0, 0.0, 0.0, 99.5, 100.5};
    uint8_t valid_b[1] = {(1u << 3) | (1u << 4)}; /* indices 0, 1, 2 are NULL */
    for (int i = 0; i < 5; i++) t5[i] = base + i * 1000;
    for (int i = 0; i < 10; i++) t10[i] = base + i * 1000;
    tsdb_values ca = {TSDB_FLOAT64, va, NULL}, cm = {TSDB_FLOAT64, vm, NULL}, cb = {TSDB_FLOAT64, vb, valid_b};
    if ((rc = tsdb_insert_series_values(db, ida, t5, &ca, 5)) != 0) die_rc("ins sk.a", rc);
    if ((rc = tsdb_insert_series_values(db, idm, t10, &cm, 10)) != 0) die_rc("ins sk.mid", rc);
    if ((rc = tsdb_insert_series_values(db, idb, t5, &cb, 5)) != 0) die_rc("ins sk.b", rc);
    if ((rc = tsdb_close(db)) != 0) die_rc("close", rc);
    return 0;
}

typedef struct dump_ctx {
    tsdb *db;
    tsdbc *scli; /* separate connection for tsdbc_state_name while query stream is active */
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
            if (d->db) {
                const char *sn = tsdb_state_name(d->db, d->id, code);
                if (!sn) {
                    fprintf(stderr, "helper: unknown state code %u\n", code);
                    return 1;
                }
                printf("%" PRId64 "\tstate:%s\n", ts[i], sn);
            } else {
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
            }
            break;
        }
        }
    }
    return 0;
}

static int cmd_dump_embedded(const char *dir, int nser, char **ser)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.read_only = 1;
    o.merge_threads = 0;
    tsdb *db;
    int rc = tsdb_open(dir, &o, &db);
    if (rc) die_rc("open", rc);
    for (int i = 0; i < nser; i++) {
        tsdb_sid id;
        tsdb_type t;
        int64_t ret = 0;
        if ((rc = tsdb_series_lookup(db, ser[i], &id)) != 0) die_rc(ser[i], rc);
        if ((rc = tsdb_series_type(db, id, &t)) != 0) die_rc("type", rc);
        if ((rc = tsdb_get_retention(db, id, &ret)) != 0) die_rc("ret", rc);
        printf("SERIES %s type=%d retention=%" PRId64 "\n", ser[i], (int)t, ret);
        dump_ctx ctx = {.db = db, .id = id};
        if ((rc = tsdb_query_values(db, id, TSDB_TS_MIN, TSDB_TS_MAX, NULL, dump_cb, &ctx)) != 0)
            die_rc("query", rc);
    }
    tsdb_close(db);
    return 0;
}

static tsdbc *connect_retry(const char *nodes, const char *user, const char *pwfile)
{
    tsdbc_options co = {.connect_ms = 5000};
    if (strcmp(user, "-") != 0) {
        co.user = user;
        co.password_file = pwfile;
        co.require_auth = 1;
    }
    int64_t dl = mono_ms() + 30000;
    tsdbc *c = NULL;
    int rc = TSDB_ERR_IO;
    while (mono_ms() < dl) {
        rc = tsdbc_connect_nodes(nodes, &co, &c);
        if (rc == 0) {
            tsdbc_set_timeout(c, 30000);
            return c;
        }
        if (rc == TSDB_ERR_AUTH || rc == TSDB_ERR_INVALID)
            break;
        sleep_ms(200);
    }
    fprintf(stderr, "helper: connect %s: %s\n", nodes, tsdbc_strerror(rc));
    exit(1);
}

static int cmd_dump_server(const char *nodes, const char *user, const char *pwfile, int nser, char **ser)
{
    tsdbc *c = connect_retry(nodes, user, pwfile);
    tsdbc *sc = connect_retry(nodes, user, pwfile);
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
                c = connect_retry(nodes, user, pwfile);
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

static int cmd_check_missing(const char *nodes, const char *user, const char *pwfile, int nser, char **ser)
{
    tsdbc *c = connect_retry(nodes, user, pwfile);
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

static int cmd_wait_series(const char *nodes, const char *user, const char *pwfile, const char *name, int timeout_ms)
{
    tsdbc *c = connect_retry(nodes, user, pwfile);
    int64_t dl = mono_ms() + timeout_ms;
    while (mono_ms() < dl) {
        tsdb_sid id;
        int rc = tsdbc_series(c, name, 0, &id);
        if (rc == 0) {
            tsdbc_close(c);
            return 0;
        }
        if (rc == TSDB_ERR_IO) {
            tsdbc_close(c);
            sleep_ms(100);
            c = connect_retry(nodes, user, pwfile);
            continue;
        }
        sleep_ms(30);
    }
    tsdbc_close(c);
    return 1;
}

static int cmd_create_series(const char *nodes, const char *user, const char *pwfile, const char *vol, const char *name)
{
    tsdbc *c = connect_retry(nodes, user, pwfile);
    tsdb_sid id;
    int rc = tsdbc_series_create(c, name, TSDB_FLOAT64, vol, &id);
    tsdbc_close(c);
    if (rc != 0) {
        fprintf(stderr, "helper: create-series %s: %s\n", name, tsdbc_strerror(rc));
        return 1;
    }
    return 0;
}

int main(int argc, char **argv)
{
    if (argc < 2)
        return 2;
    if (strcmp(argv[1], "seed") == 0 && argc == 7)
        return cmd_seed(argv[2], argv[3], argv[4], argv[5], (size_t)strtoull(argv[6], NULL, 10));
    if (strcmp(argv[1], "seed-many") == 0 && argc == 5)
        return cmd_seed_many(argv[2], (size_t)strtoull(argv[3], NULL, 10), (size_t)strtoull(argv[4], NULL, 10));
    if (strcmp(argv[1], "seed-mismatch") == 0 && argc == 3)
        return cmd_seed_mismatch(argv[2]);
    if (strcmp(argv[1], "seed-slice") == 0 && argc == 3)
        return cmd_seed_slice(argv[2]);
    if (strcmp(argv[1], "seed-xvol") == 0 && argc == 4)
        return cmd_seed_xvol(argv[2], argv[3]);
    if (strcmp(argv[1], "seed-skipnull") == 0 && argc == 3)
        return cmd_seed_skipnull(argv[2]);
    if (strcmp(argv[1], "create-series") == 0 && argc == 7)
        return cmd_create_series(argv[2], argv[3], argv[4], argv[5], argv[6]);
    if (strcmp(argv[1], "dump-embedded") == 0 && argc >= 4)
        return cmd_dump_embedded(argv[2], argc - 3, argv + 3);
    if (strcmp(argv[1], "dump-server") == 0 && argc >= 6)
        return cmd_dump_server(argv[2], argv[3], argv[4], argc - 5, argv + 5);
    if (strcmp(argv[1], "check-missing") == 0 && argc >= 6)
        return cmd_check_missing(argv[2], argv[3], argv[4], argc - 5, argv + 5);
    if (strcmp(argv[1], "wait-series") == 0 && argc == 7)
        return cmd_wait_series(argv[2], argv[3], argv[4], argv[5], atoi(argv[6]));
    return 2;
}
EOF

SAN_FLAGS=""
if nm "$B/libtsdbclient.a" 2>/dev/null | grep -q __tsan_init; then
    SAN_FLAGS="-fsanitize=thread"
elif nm "$B/libtsdbclient.a" 2>/dev/null | grep -q __asan_init; then
    SAN_FLAGS="-fsanitize=address -fsanitize=undefined"
fi
# shellcheck disable=SC2086
"$CC_BIN" -O2 -g -std=gnu11 $SAN_FLAGS -Iinclude -Iclient -o "$scratch/helper" "$scratch/helper.c" \
    "$B/libtsdbclient.a" "$B/libtsdb.a" $LDLIBS_ARG \
    || fail "compiling helper failed"
H="$scratch/helper"

SERIES=(v0.f64 v0.f32 v0.i64 v0.bool v0.state v1.f64 v1.f32 v1.i64 v1.bool v1.state)

# ---- 1. Export stream from embedded DB + --check + fresh embedded import ----

src_db="$scratch/src_db"
src_vol2="$scratch/src_vol2"
dump="$scratch/export.tsdbdump"
"$H" seed "$src_db" "$src_vol2" v0 v1 2000 || fail "seed failed"
"$T" "$src_db" export -o "$dump" 2>"$scratch/export.err" || fail "export failed"

# --check works both without <dir> and with <dir>
"$T" import --check "$dump" 2>"$scratch/check1.err" || fail "tsdb import --check failed"
"$T" "$src_db" import --check "$dump" 2>"$scratch/check2.err" || fail "tsdb <dir> import --check failed"

# Import into fresh embedded DB and dump every series bit-for-bit
emb_db="$scratch/emb_db"
emb_vol2="$scratch/emb_vol2"
"$T" "$emb_db" import "$dump" --volume "$src_vol2=$emb_vol2" --create-volumes 2>"$scratch/emb_imp.err" \
    || fail "embedded import failed"
"$H" dump-embedded "$emb_db" "${SERIES[@]}" > "$scratch/emb.dump" || fail "dump-embedded failed"

# Type-mismatch stream for negative test
mm_db="$scratch/mm_db"
mm_dump="$scratch/mm.tsdbdump"
"$H" seed-mismatch "$mm_db" || fail "seed-mismatch failed"
"$T" "$mm_db" export -o "$mm_dump" 2>"$scratch/mm_exp.err" || fail "mm export failed"

# Separate small stream for mutant verification (distinct series names so no collision)
mut_db="$scratch/mut_db"
mut_vol2="$scratch/mut_vol2"
mut_dump="$scratch/mut.tsdbdump"
mut_emb="$scratch/mut_emb"
mut_emb_v2="$scratch/mut_emb_v2"
MUT_SERIES=(m0.f64 m0.f32 m0.i64 m0.bool m0.state m1.f64 m1.f32 m1.i64 m1.bool m1.state)
"$H" seed "$mut_db" "$mut_vol2" m0 m1 200 || fail "seed mut failed"
"$T" "$mut_db" export -o "$mut_dump" 2>"$scratch/mut_exp.err" || fail "mut export failed"
"$T" "$mut_emb" import "$mut_dump" --volume "$mut_vol2=$mut_emb_v2" --create-volumes 2>"$scratch/mut_eimp.err" \
    || fail "mut embedded import failed"
"$H" dump-embedded "$mut_emb" "${MUT_SERIES[@]}" > "$scratch/mut_emb.dump" || fail "dump mut embedded failed"

# Larger dataset for mid-import leader kill -9 test
big_db="$scratch/big_db"
big_vol2="$scratch/big_vol2"
big_dump="$scratch/big.tsdbdump"
big_emb="$scratch/big_emb"
big_emb_v2="$scratch/big_emb_v2"
BIG_SERIES=(k0.f64 k0.f32 k0.i64 k0.bool k0.state k1.f64 k1.f32 k1.i64 k1.bool k1.state)
"$H" seed "$big_db" "$big_vol2" k0 k1 35000 || fail "seed big failed"
"$T" "$big_db" export -o "$big_dump" 2>"$scratch/big_exp.err" || fail "big export failed"
"$T" "$big_emb" import "$big_dump" --volume "$big_vol2=$big_emb_v2" --create-volumes 2>"$scratch/big_eimp.err" \
    || fail "big embedded import failed"
"$H" dump-embedded "$big_emb" "${BIG_SERIES[@]}" > "$scratch/big_emb.dump" || fail "dump big embedded failed"

# Multi-slice im_write dataset (70003 rows > NET_BATCH_ROWS=65536, NULLs at slice boundaries 65535/65536)
slice_db="$scratch/slice_db"
slice_dump="$scratch/slice.tsdbdump"
slice_emb="$scratch/slice_emb"
"$H" seed-slice "$slice_db" || fail "seed-slice failed"
"$T" "$slice_db" export -o "$slice_dump" 2>"$scratch/slice_exp.err" || fail "slice export failed"
"$T" "$slice_emb" import "$slice_dump" 2>"$scratch/slice_eimp.err" || fail "slice embedded import failed"
"$H" dump-embedded "$slice_emb" slice.f64 > "$scratch/slice_emb.dump" || fail "dump slice embedded failed"

# Cross-volume same-type flush dataset (two consecutive TSDB_FLOAT64 series across two volumes)
xvol_db="$scratch/xvol_db"
xvol_vol2="$scratch/xvol_vol2"
xvol_dump="$scratch/xvol.tsdbdump"
xvol_emb="$scratch/xvol_emb"
xvol_emb_v2="$scratch/xvol_emb_v2"
"$H" seed-xvol "$xvol_db" "$xvol_vol2" || fail "seed-xvol failed"
"$T" "$xvol_db" export -o "$xvol_dump" 2>"$scratch/xvol_exp.err" || fail "xvol export failed"
"$T" "$xvol_emb" import "$xvol_dump" --volume "$xvol_vol2=$xvol_emb_v2" --create-volumes 2>"$scratch/xvol_eimp.err" \
    || fail "xvol embedded import failed"
"$H" dump-embedded "$xvol_emb" xv0.f64 xv1.f64 > "$scratch/xvol_emb.dump" || fail "dump xvol embedded failed"

# Regression dataset for NULL-to-non-NULL corruption under --skip-existing when im->n % 8 != 0
skipnull_db="$scratch/skipnull_db"
skipnull_dump="$scratch/skipnull.tsdbdump"
skipnull_emb="$scratch/skipnull_emb"
"$H" seed-skipnull "$skipnull_db" || fail "seed-skipnull failed"
"$T" "$skipnull_db" export -o "$skipnull_dump" 2>"$scratch/skipnull_exp.err" || fail "skipnull export failed"
"$T" "$skipnull_emb" import "$skipnull_dump" 2>"$scratch/skipnull_eimp.err" || fail "skipnull embedded import failed"
"$H" dump-embedded "$skipnull_emb" sk.a sk.b > "$scratch/skipnull_emb.dump" || fail "dump skipnull embedded failed"

# Helper to start a 3-node cluster.
# Args: tag auth_mode(noauth|auth) [root_pwfile]
declare -a NPID NCLI NPEER
start_cluster() {
    local tag="$1" mode="$2" rpw="${3:-}"
    local cdir="$scratch/$tag"
    local sec="$cdir/cluster.secret"
    mkdir -p "$cdir" "$scratch/nosys"
    "$T" cluster secret "$sec" >"$cdir/secret.out" 2>&1 || fail "$tag: cluster secret failed"
    local me=${BASHPID:-$(exec sh -c 'echo $PPID')}
    local auth_flag=()
    [ "$mode" = "noauth" ] && auth_flag=(--no-auth)
    for i in 1 2 3; do
        mkdir -p "$cdir/n$i/data" "$cdir/n$i/state"
        "$T" disk init "$cdir/n$i/data:nvme" >/dev/null 2>&1 || fail "$tag: disk init n$i failed"
        TSDB_DISK_SYSROOT="$scratch/nosys" "$D_BIN" --cluster --role compute,storage,coordinator "${auth_flag[@]}" --io epoll \
            --disk "$cdir/n$i/data:nvme" --allow-shared-device --state-dir "$cdir/n$i/state" \
            --rack "rack$i" --cluster-secret-file "$sec" --port 0 --peer-port 0 \
            --port-file "$cdir/n$i/port" --exit-with-parent="$me" >"$scratch/${tag}_n$i.log" 2>&1 &
        local pid=$!
        PIDS+=("$pid")
        NPID[$i]=$pid
        wait_port_file "$cdir/n$i/port" "$pid"
        NCLI[$i]="127.0.0.1:$(cport_of "$cdir/n$i/port")"
        NPEER[$i]="127.0.0.1:$(pport_of "$cdir/n$i/port")"
    done
    local init_args=(cluster init "${NPEER[1]}" --secret-file "$sec" --node-timeout-ms 1500 --heartbeat-ms 200 --voter-replace-s 600)
    if [ "$mode" = "auth" ]; then
        init_args+=(--superuser root --password-file "$rpw")
    fi
    "$T" "${init_args[@]}" >"$cdir/init.out" 2>&1 || fail "$tag: cluster init failed: $(cat "$cdir/init.out")"
    "$T" cluster node add "${NPEER[1]}" "${NPEER[2]}" --secret-file "$sec" >/dev/null || fail "$tag: node add 2 failed"
    "$T" cluster node add "${NPEER[1]}" "${NPEER[3]}" --secret-file "$sec" >/dev/null || fail "$tag: node add 3 failed"
    local ready=0
    for _ in $(seq 200); do
        if "$T" cluster status "${NPEER[1]}" --secret-file "$sec" 2>/dev/null | grep -q '^group voters 1,2,3 learners -$'; then
            ready=1
            break
        fi
        sleep 0.1
    done
    [ "$ready" -eq 1 ] || fail "$tag: cluster did not reach 3 voters"
    C_SEC="$sec"
    C_SERVERS="${NCLI[1]},${NCLI[2]},${NCLI[3]}"
}

add_vol_isr3() {
    local vname="$1"
    "$T" cluster volume add "${NPEER[1]}" "$vname" --replicas 3 --secret-file "$C_SEC" >/dev/null \
        || fail "volume add $vname failed"
    local ok=0
    for _ in $(seq 200); do
        if "$T" cluster status volumes --json "${NPEER[1]}" --secret-file "$C_SEC" 2>/dev/null | python3 -I -c '
import json, sys
vs = {v["name"]: v for v in json.load(sys.stdin)["volumes"]}
v = vs.get(sys.argv[1], {})
sys.exit(0 if v.get("leader", 0) > 0 and len(v.get("isr", [])) == 3 else 1)
' "$vname" 2>/dev/null; then
            ok=1
            break
        fi
        sleep 0.1
    done
    [ "$ok" -eq 1 ] || fail "volume $vname did not reach ISR=3"
}

leader_of_vol() {
    local vname="$1"
    "$T" cluster status volumes --json "${NPEER[1]}" --secret-file "$C_SEC" 2>/dev/null | python3 -I -c '
import json, sys
vs = {v["name"]: v for v in json.load(sys.stdin)["volumes"]}
print(vs[sys.argv[1]]["leader"])
' "$vname"
}

# ---- 2. 3-node cluster (--no-auth, replicas=3, two cluster volumes) ----

start_cluster noauth noauth
add_vol_isr3 cvol0
add_vol_isr3 cvol1
add_vol_isr3 mvol0
add_vol_isr3 mvol1
add_vol_isr3 kvol0
add_vol_isr3 kvol1

# 2a. Refusal checks before writing anything
"$T" import --server "$C_SERVERS" "$dump" --volume =cvol0 --volume "$src_vol2=cvol1" --replace \
    2>"$scratch/ref_replace.err"
rc=$?
[ "$rc" -eq 2 ] || fail "--replace with --server: exit $rc, want 2"
grep -qi "replace" "$scratch/ref_replace.err" || fail "--replace error unclear: $(cat "$scratch/ref_replace.err")"

"$T" import --server "$C_SERVERS" --login root --password hunter2 "$dump" --volume =cvol0 --volume "$src_vol2=cvol1" \
    2>"$scratch/ref_pw.err"
rc=$?
[ "$rc" -eq 2 ] || fail "--password in argv: exit $rc, want 2"
grep -qi "command line" "$scratch/ref_pw.err" || fail "--password error unclear: $(cat "$scratch/ref_pw.err")"

# Duplicate --volume mapping refused with exit 2
"$T" import --server "$C_SERVERS" "$dump" --volume =cvol0 --volume =cvol1 --volume "$src_vol2=cvol1" \
    2>"$scratch/ref_dupvol.err"
rc=$?
[ "$rc" -eq 2 ] || fail "duplicate --volume: exit $rc, want 2"
grep -qi "duplicate" "$scratch/ref_dupvol.err" || fail "duplicate --volume error unclear: $(cat "$scratch/ref_dupvol.err")"

# Unmapped non-empty volume MUST fail before writing anything
"$T" import --server "$C_SERVERS" "$dump" --volume =cvol0 2>"$scratch/ref_unmap.err"
rc=$?
[ "$rc" -eq 1 ] || fail "unmapped volume: exit $rc, want 1"
grep -qi "mapping\|--volume" "$scratch/ref_unmap.err" || fail "unmapped volume error unclear: $(cat "$scratch/ref_unmap.err")"
"$H" check-missing "$C_SERVERS" - - "${SERIES[@]}" || fail "unmapped volume wrote data before failing"

# Unmapped root volume on a cluster MUST also fail before writing anything
"$T" import --server "$C_SERVERS" "$dump" --volume "$src_vol2=cvol1" 2>"$scratch/ref_unmap_root.err"
rc=$?
[ "$rc" -eq 1 ] || fail "unmapped root volume on cluster: exit $rc, want 1"
"$H" check-missing "$C_SERVERS" - - "${SERIES[@]}" || fail "unmapped root volume wrote data before failing"

# 2b. Import into 3-node cluster (--no-auth) & byte-for-byte compare with embedded DB
"$T" import --server "$C_SERVERS" "$dump" --volume =cvol0 --volume "$src_vol2=cvol1" 2>"$scratch/imp_noauth.err" \
    || fail "no-auth import failed"
"$H" dump-server "$C_SERVERS" - - "${SERIES[@]}" > "$scratch/noauth.dump" || fail "dump-server noauth failed"
cmp -s "$scratch/emb.dump" "$scratch/noauth.dump" \
    || { diff -u "$scratch/emb.dump" "$scratch/noauth.dump" | head -n 40 >&2; fail "no-auth cluster data != embedded DB"; }

# 2c. Existing series handling: error by default, --skip-existing, --merge, type mismatch
"$T" import --server "$C_SERVERS" "$dump" --volume =cvol0 --volume "$src_vol2=cvol1" 2>"$scratch/imp_dup.err"
rc=$?
[ "$rc" -eq 1 ] || fail "duplicate import without --skip-existing/--merge: exit $rc, want 1"

"$T" import --server "$C_SERVERS" "$dump" --volume =cvol0 --volume "$src_vol2=cvol1" --skip-existing \
    2>"$scratch/imp_skip.err" || fail "--skip-existing failed"
grep -q "10 skipped" "$scratch/imp_skip.err" || fail "--skip-existing did not report 10 skipped: $(cat "$scratch/imp_skip.err")"

"$T" import --server "$C_SERVERS" "$dump" --volume =cvol0 --volume "$src_vol2=cvol1" --merge \
    2>"$scratch/imp_merge.err" || fail "--merge failed"
"$H" dump-server "$C_SERVERS" - - "${SERIES[@]}" > "$scratch/merge.dump" || fail "dump-server after merge failed"
cmp -s "$scratch/emb.dump" "$scratch/merge.dump" || fail "data changed after --merge"

"$T" import --server "$C_SERVERS" "$mm_dump" --volume =cvol0 --merge 2>"$scratch/imp_mm.err"
rc=$?
[ "$rc" -eq 1 ] || fail "type mismatch with --merge: exit $rc, want 1"
grep -qi "exists as float64.*int64" "$scratch/imp_mm.err" \
    || fail "type mismatch message unclear: $(cat "$scratch/imp_mm.err")"

# 2c-extra. Edge-case coverage:
# (a) Multi-slice im_write (off > 0): 70003 rows with --batch-rows 100000 and NULLs at slice boundaries 65535/65536
"$T" import --server "$C_SERVERS" "$slice_dump" --volume =cvol0 --batch-rows 100000 \
    2>"$scratch/imp_slice.err" || fail "multi-slice import failed"
"$H" dump-server "$C_SERVERS" - - slice.f64 > "$scratch/slice_srv.dump" || fail "dump-server slice failed"
cmp -s "$scratch/slice_emb.dump" "$scratch/slice_srv.dump" \
    || { diff -u "$scratch/slice_emb.dump" "$scratch/slice_srv.dump" | head -n 40 >&2; fail "multi-slice cluster data != embedded DB"; }

# (b) Cross-volume same-type flush: consecutive TSDB_FLOAT64 series across cvol0 and cvol1
"$T" import --server "$C_SERVERS" "$xvol_dump" --volume =cvol0 --volume "$xvol_vol2=cvol1" \
    2>"$scratch/imp_xvol.err" || fail "cross-volume same-type import failed"
"$H" dump-server "$C_SERVERS" - - xv0.f64 xv1.f64 > "$scratch/xvol_srv.dump" || fail "dump-server xvol failed"
cmp -s "$scratch/xvol_emb.dump" "$scratch/xvol_srv.dump" \
    || { diff -u "$scratch/xvol_emb.dump" "$scratch/xvol_srv.dump" | head -n 40 >&2; fail "cross-volume same-type cluster data != embedded DB"; }

# (c) Regression test for NULL-to-non-NULL corruption under --skip-existing when im->n % 8 != 0:
# pre-create sk.mid on cvol0 so --skip-existing skips it between sk.a (5 rows) and sk.b (starts with NULLs)
"$H" create-series "$C_SERVERS" - - cvol0 sk.mid || fail "create-series sk.mid failed"
"$T" import --server "$C_SERVERS" "$skipnull_dump" --volume =cvol0 --skip-existing \
    2>"$scratch/imp_skipnull.err" || fail "skipnull --skip-existing import failed"
"$H" dump-server "$C_SERVERS" - - sk.a sk.b > "$scratch/skipnull_srv.dump" || fail "dump-server skipnull failed"
cmp -s "$scratch/skipnull_emb.dump" "$scratch/skipnull_srv.dump" \
    || { diff -u "$scratch/skipnull_emb.dump" "$scratch/skipnull_srv.dump" | head -n 40 >&2; fail "skipnull regression: NULL corrupted after skipped series"; }

# 2d. Verify netimpskiprow mutant is caught by BOTH count check AND byte-for-byte comparison
# (Skipped when caller already runs the whole script with TSDB_TEST_NETIMP_MUTANT set, where 2b already failed.)
if [ -z "${TSDB_TEST_NETIMP_MUTANT:-}" ]; then
    TSDB_TEST_NETIMP_MUTANT=netimpskiprow "$T" import --server "$C_SERVERS" "$mut_dump" \
        --volume =mvol0 --volume "$mut_vol2=mvol1" 2>"$scratch/mut_check.err"
    rc=$?
    [ "$rc" -eq 1 ] || fail "netimpskiprow mutant: exit $rc, want 1"
    grep -qi "count mismatch" "$scratch/mut_check.err" \
        || fail "netimpskiprow mutant did not fail count check: $(cat "$scratch/mut_check.err")"
    "$H" dump-server "$C_SERVERS" - - "${MUT_SERIES[@]}" > "$scratch/mut_srv.dump" \
        || fail "dump-server for mutant verification failed"
    if cmp -s "$scratch/mut_emb.dump" "$scratch/mut_srv.dump"; then
        fail "netimpskiprow mutant was NOT caught by byte-for-byte comparison"
    fi
fi

# 2e. Mid-import leader kill -9 test (idempotent LWW failover)
lead=$(leader_of_vol kvol0)
[ -n "$lead" ] && [ "$lead" -ge 1 ] && [ "$lead" -le 3 ] || fail "bad leader for kvol0: '$lead'"
lead_pid=${NPID[$lead]}

"$T" import --server "$C_SERVERS" "$big_dump" --volume =kvol0 --volume "$big_vol2=kvol1" --batch-rows 2048 \
    2>"$scratch/imp_kill.err" &
imp_pid=$!
PIDS+=("$imp_pid")

# Wait until Pass 2 has created the first series on the cluster, then kill -9 the volume leader mid-import!
"$H" wait-series "$C_SERVERS" - - k0.f64 15000 || fail "k0.f64 did not appear during big import"
still_running=0
if kill -0 "$imp_pid" 2>/dev/null; then
    still_running=1
fi
kill9_pid "$lead_pid"

wait "$imp_pid" || fail "import failed after leader kill -9 (err: $(cat "$scratch/imp_kill.err"))"
[ "$still_running" -eq 1 ] || fail "import finished before leader kill -9 fired; increase dataset size"

# Query from the 2 surviving nodes and verify exact byte-for-byte equality with embedded DB
SURV=""
for i in 1 2 3; do
    [ "$i" -eq "$lead" ] && continue
    SURV="${SURV:+$SURV,}${NCLI[$i]}"
done
"$H" dump-server "$SURV" - - "${BIG_SERIES[@]}" > "$scratch/big_srv.dump" \
    || fail "dump-server after leader kill failed"
cmp -s "$scratch/big_emb.dump" "$scratch/big_srv.dump" \
    || { diff -u "$scratch/big_emb.dump" "$scratch/big_srv.dump" | head -n 40 >&2; fail "post-kill cluster data != embedded DB"; }

stop_all

# 2f. An import cut off by a server outage longer than its retry budget (TSDB_TEST_NET_RETRY_BUDGET_MS): the series
# of the unsent batch exist on the server with no rows. The tool must say so and name --merge, the plain rerun's
# message must offer --merge for resuming, and --merge must end with every row there. --skip-existing, the option a
# rerun would try, would report success with the rows missing.
many_n=12000
many_db="$scratch/many_db"
many_dump="$scratch/many.tsdbdump"
"$H" seed-many "$many_db" "$many_n" 5 || fail "seed-many failed"
"$T" "$many_db" export -o "$many_dump" 2>"$scratch/many_exp.err" || fail "many export failed"
MANY_SERIES=()
for i in $(seq 0 $((many_n - 1))); do MANY_SERIES+=("$(printf 'g.%05d' "$i")"); done
"$H" dump-embedded "$many_db" "${MANY_SERIES[@]}" > "$scratch/many_emb.dump" || fail "dump many embedded failed"

start_standalone() {
    local sdb="$scratch/sa_db" pf="$scratch/sa.port"
    rm -f "$pf"
    local me=${BASHPID:-$(exec sh -c 'echo $PPID')}
    "$D_BIN" --dir "$sdb" --no-auth --io epoll --port 0 --port-file "$pf" --exit-with-parent="$me" \
        >>"$scratch/standalone.log" 2>&1 &
    SA_PID=$!
    PIDS+=("$SA_PID")
    local ready=0 cport fpid
    for _ in $(seq 150); do
        if [ -s "$pf" ]; then
            read -r cport fpid _ < "$pf"
            if [ "$fpid" = "$SA_PID" ] && [ -n "${cport:-}" ]; then
                ready=1
                break
            fi
        fi
        kill -0 "$SA_PID" 2>/dev/null || fail "standalone tsdbd exited before writing $pf"
        sleep 0.1
    done
    [ "$ready" -eq 1 ] || fail "timed out waiting for port file $pf"
    SA_ADDR="127.0.0.1:$cport"
}

mkdir -p "$scratch/sa_db"
start_standalone
TSDB_TEST_NET_RETRY_BUDGET_MS=3000 "$T" import --server "$SA_ADDR" "$many_dump" 2>"$scratch/imp_cut.err" &
imp_pid=$!
PIDS+=("$imp_pid")
"$H" wait-series "$SA_ADDR" - - g.00100 15000 || fail "g.00100 did not appear during the many-series import"
kill -0 "$imp_pid" 2>/dev/null || fail "import finished before the server was killed; increase the series count"
kill9_pid "$SA_PID"
wait "$imp_pid"
rc=$?
[ "$rc" -eq 1 ] || fail "cut-off import: exit $rc, want 1 (err: $(tail -n 5 "$scratch/imp_cut.err"))"
grep -q -- "--merge" "$scratch/imp_cut.err" \
    || fail "cut-off import did not tell the operator to rerun with --merge: $(tail -n 5 "$scratch/imp_cut.err")"
grep -q -- "empty or partly written" "$scratch/imp_cut.err" \
    || fail "cut-off import did not say its series may be empty: $(tail -n 5 "$scratch/imp_cut.err")"

start_standalone
"$T" import --server "$SA_ADDR" "$many_dump" 2>"$scratch/imp_cut2.err"
rc=$?
[ "$rc" -eq 1 ] || fail "plain rerun: exit $rc, want 1"
grep -q -- "pass --merge (also to resume an interrupted import)" "$scratch/imp_cut2.err" \
    || fail "the 'exists' message does not offer --merge to resume: $(tail -n 3 "$scratch/imp_cut2.err")"
"$T" import --server "$SA_ADDR" "$many_dump" --merge 2>"$scratch/imp_cut3.err" \
    || fail "--merge rerun failed: $(tail -n 5 "$scratch/imp_cut3.err")"
"$H" dump-server "$SA_ADDR" - - "${MANY_SERIES[@]}" > "$scratch/many_srv.dump" || fail "dump-server many failed"
cmp -s "$scratch/many_emb.dump" "$scratch/many_srv.dump" \
    || { diff "$scratch/many_emb.dump" "$scratch/many_srv.dump" | head -n 10 >&2; fail "rows missing after the --merge rerun"; }
stop_all

# ---- 3. 3-node cluster WITH auth/login enabled ----

pw() { printf '%s\n' "$2" > "$scratch/$1.pw"; chmod 600 "$scratch/$1.pw"; }
pw root root-secret
pw importer imp-secret
pw denied denied-secret
pw norights norights-secret

start_cluster auth auth "$scratch/root.pw"
add_vol_isr3 avol0
add_vol_isr3 avol1

"$T" cluster user add "${NPEER[1]}" importer --password-file "$scratch/importer.pw" --secret-file "$C_SEC" >/dev/null \
    || fail "cluster user add importer failed"
"$T" cluster user grant "${NPEER[1]}" importer all read,write,create,retention --secret-file "$C_SEC" >/dev/null \
    || fail "cluster user grant importer failed"

"$T" cluster user add "${NPEER[1]}" denied --password-file "$scratch/denied.pw" --secret-file "$C_SEC" >/dev/null \
    || fail "cluster user add denied failed"
"$T" cluster user grant "${NPEER[1]}" denied prefix:other/ read,write,create,retention --secret-file "$C_SEC" >/dev/null \
    || fail "cluster user grant denied failed"

"$T" cluster user add "${NPEER[1]}" norights --password-file "$scratch/norights.pw" --secret-file "$C_SEC" >/dev/null \
    || fail "cluster user add norights failed"

# Wait briefly so all 3 nodes have applied the new users
sleep 0.5

# 3a. Denied users are refused whole (nothing written)
"$T" import --server "$C_SERVERS" --login denied --password-file "$scratch/denied.pw" \
    "$dump" --volume =avol0 --volume "$src_vol2=avol1" 2>"$scratch/imp_denied.err"
rc=$?
[ "$rc" -eq 1 ] || fail "denied user: exit $rc, want 1"
grep -qi "denied" "$scratch/imp_denied.err" || fail "denied user error unclear: $(cat "$scratch/imp_denied.err")"

"$T" import --server "$C_SERVERS" --login norights --password-file "$scratch/norights.pw" \
    "$dump" --volume =avol0 --volume "$src_vol2=avol1" 2>"$scratch/imp_norights.err"
rc=$?
[ "$rc" -eq 1 ] || fail "norights user: exit $rc, want 1"
grep -qi "denied" "$scratch/imp_norights.err" || fail "norights user error unclear: $(cat "$scratch/imp_norights.err")"

# Wrong password refused
"$T" import --server "$C_SERVERS" --login importer --password-file "$scratch/denied.pw" \
    "$dump" --volume =avol0 --volume "$src_vol2=avol1" 2>"$scratch/imp_badpw.err"
rc=$?
[ "$rc" -eq 1 ] || fail "wrong password: exit $rc, want 1"

# Verify nothing was written by any denied attempt
"$H" check-missing "$C_SERVERS" root "$scratch/root.pw" "${SERIES[@]}" \
    || fail "denied user wrote data before failing"

# 3b. Authorized user imports cleanly and compares byte-for-byte equal to embedded DB
"$T" import --server "$C_SERVERS" --login importer --password-file "$scratch/importer.pw" \
    "$dump" --volume =avol0 --volume "$src_vol2=avol1" 2>"$scratch/imp_auth.err" \
    || fail "authorized auth import failed"
"$H" dump-server "$C_SERVERS" importer "$scratch/importer.pw" "${SERIES[@]}" > "$scratch/auth.dump" \
    || fail "dump-server auth failed"
cmp -s "$scratch/emb.dump" "$scratch/auth.dump" \
    || { diff -u "$scratch/emb.dump" "$scratch/auth.dump" | head -n 40 >&2; fail "auth cluster data != embedded DB"; }

# 3c. Explicit CLI --password-file takes precedence over client.login.password.file in config
printf 'client.login.password.file = %s\n' "$scratch/denied.pw" > "$scratch/bad.properties"
chmod 600 "$scratch/bad.properties"
"$T" --config "$scratch/bad.properties" import --server "$C_SERVERS" --login importer \
    --password-file "$scratch/importer.pw" "$dump" --volume =avol0 --volume "$src_vol2=avol1" --skip-existing \
    2>"$scratch/imp_cfg_pw.err" \
    || fail "explicit CLI --password-file was overridden by config client.login.password.file"

stop_all
echo "test_netimport: ok"
exit 0
