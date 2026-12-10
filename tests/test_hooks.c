/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Tests for neutral server extension hooks (libtsdbd_core.a, server/tsdbd_hooks.h, auth_ext_ops):
 *   1. Extra CLI options, .properties config keys, and --config-keys output
 *   2. Lifecycle callbacks (on_open, on_start, on_closing, on_stop)
 *   3. Request observer fast-path toggle (req_observe_flag) and on_req_done delivery
 *   4. Pre-request admission (on_req_admit) and 1:1 on_req_exit balance on accept vs reject
 *   5. Connection auth/close hooks (on_conn_auth limit enforcement & balanced on_conn_close)
 *   6. External credential provider (auth_ext_ops: SCRAM login, scoped prefix grants, instant revocation)
 *   7. QUERY_MULTI (VALUES) CANCEL / deadline always emits its closing END frame (no protocol truncation)
 */
#define _GNU_SOURCE
#include "auth.h"
#include "harness.h"
#include "tsdb.h"
#include "tsdb_client.h"
#include "tsdb_crypto.h"
#include "tsdb_protocol.h"
#include "tsdbd_hooks.h"
#include "users.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static int failures;
#define CHECK(cond)                                                                                                \
    do {                                                                                                           \
        if (!(cond)) {                                                                                             \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond);                              \
            failures++;                                                                                            \
        }                                                                                                          \
    } while (0)

typedef struct shared_state {
    atomic_bool observe_on;
    atomic_bool reject_writes;
    atomic_bool ext_revoked;
    atomic_uint query_timeout_ms;
    atomic_int conn_limit;

    atomic_int open_calls;
    atomic_int start_calls;
    atomic_int closing_calls;
    atomic_int stop_calls;

    atomic_int obs_calls;
    atomic_ullong obs_ingested_rows;
    atomic_int obs_queries;
    atomic_bool obs_saw_ext_user;

    atomic_int admit_ok;
    atomic_int admit_rejected;
    atomic_int exit_calls;

    atomic_int conn_active;
    atomic_int conn_authed;
    atomic_int conn_rejected;
    atomic_int conn_closed;

    atomic_int ext_logins;

    char ext_tag[64];
    user_verifier ext_verifier;
} shared_state;

static shared_state *g_st;

/* ------------------------------------------------------------ stub hooks */

static const struct option hook_opts[] = {
    {"ext-tag", required_argument, 0, 0x200},
};

static const struct cfg_key hook_keys[] = {
    {"ext.tag", "ext-tag", CFG_STR, 0, NULL, "", "Test extension tag."},
};

static int h_on_opt(void *ctx, int val, const char *arg)
{
    shared_state *s = ctx;
    if (val == 0x200) {
        snprintf(s->ext_tag, sizeof s->ext_tag, "%s", arg ? arg : "");
        return 0;
    }
    return 2;
}

static int h_on_open(void *ctx, const tsdbd_start_info *info)
{
    shared_state *s = ctx;
    (void)info;
    atomic_fetch_add(&s->open_calls, 1);
    return 0;
}

static int h_on_start(void *ctx, const tsdbd_start_info *info)
{
    shared_state *s = ctx;
    (void)info;
    atomic_fetch_add(&s->start_calls, 1);
    return 0;
}

static void h_on_closing(void *ctx)
{
    shared_state *s = ctx;
    atomic_fetch_add(&s->closing_calls, 1);
}

static void h_on_stop(void *ctx)
{
    shared_state *s = ctx;
    atomic_fetch_add(&s->stop_calls, 1);
}

static void h_on_req_done(void *ctx, const tsdbd_req_info *info)
{
    shared_state *s = ctx;
    if (info->user && strcmp(info->user, "key:sensor-01") == 0)
        atomic_store_explicit(&s->obs_saw_ext_user, true, memory_order_release);
    atomic_fetch_add(&s->obs_ingested_rows, info->ingested_rows);
    if (info->op_name && strncmp(info->op_name, "QUERY", 5) == 0)
        atomic_fetch_add(&s->obs_queries, 1);
    atomic_fetch_add(&s->obs_calls, 1);
}

static int h_on_req_admit(void *ctx, const tsdbd_admit_info *info, void **tok_out, uint32_t *timeout_ms_out)
{
    shared_state *s = ctx;
    if (atomic_load(&s->reject_writes) && info->is_write) {
        atomic_fetch_add(&s->admit_rejected, 1);
        return TSDB_ERR_READONLY;
    }
    atomic_fetch_add(&s->admit_ok, 1);
    *tok_out = (void *)(uintptr_t)0x1234;
    if (info->is_query) {
        uint32_t tmo = atomic_load(&s->query_timeout_ms);
        if (tmo > 0)
            *timeout_ms_out = tmo;
    }
    return 0;
}

static void h_on_req_exit(void *ctx, void *tok, int rc)
{
    shared_state *s = ctx;
    (void)rc;
    if (tok == (void *)(uintptr_t)0x1234)
        atomic_fetch_add(&s->exit_calls, 1);
}

static int h_on_conn_auth(void *ctx, uint16_t slot, const char *user_name)
{
    shared_state *s = ctx;
    (void)slot;
    if (user_name && strcmp(user_name, "root") == 0) {
        atomic_fetch_add(&s->conn_authed, 1);
        return 0;
    }
    int lim = atomic_load(&s->conn_limit);
    int cur = atomic_fetch_add(&s->conn_active, 1) + 1;
    if (lim > 0 && cur > lim) {
        atomic_fetch_sub(&s->conn_active, 1);
        atomic_fetch_add(&s->conn_rejected, 1);
        return TSDB_ERR_UNAVAILABLE;
    }
    atomic_fetch_add(&s->conn_authed, 1);
    return 0;
}

static void h_on_conn_close(void *ctx, uint16_t slot)
{
    shared_state *s = ctx;
    (void)slot;
    atomic_fetch_add(&s->conn_closed, 1);
    if (atomic_load(&s->conn_active) > 0)
        atomic_fetch_sub(&s->conn_active, 1);
}

static int ext_lookup(void *ctx, const char *name, user **out_user, char *tenant_prefix, size_t tp_cap)
{
    shared_state *s = ctx;
    if (atomic_load(&s->ext_revoked))
        return TSDB_ERR_NOTFOUND;
    bool is_admin_ext = strcmp(name, "key:admin-01") == 0;
    if (strcmp(name, "key:sensor-01") != 0 && !is_admin_ext)
        return TSDB_ERR_NOTFOUND;
    user *u = calloc(1, sizeof *u);
    if (!u)
        return TSDB_ERR_NOMEM;
    u->uid = AUTH_EXT_UID_BASE + (is_admin_ext ? 2u : 1u);
    u->flags = 0;
    snprintf(u->name, sizeof u->name, "%s", name);
    u->has_verifier = true;
    u->v = s->ext_verifier;
    u->batch = 1;
    uint8_t rights = is_admin_ext ? (R_READ | R_INSERT | R_CREATE | R_ADMIN) : (R_READ | R_INSERT | R_CREATE);
    if (user_change_grant(u, SEL_PREFIX, "t_a/", 4, rights, true) != 0) {
        user_release(u);
        return TSDB_ERR_NOMEM;
    }
    if (tenant_prefix && tp_cap > 0)
        snprintf(tenant_prefix, tp_cap, "t_a/");
    *out_user = u;
    return 0;
}

static int ext_check_fresh(void *ctx, uint32_t uid, const char *name, uint64_t gen)
{
    shared_state *s = ctx;
    (void)uid;
    (void)name;
    (void)gen;
    return atomic_load(&s->ext_revoked) ? TSDB_ERR_AUTH : 0;
}

static void ext_on_login(void *ctx, uint32_t uid, const char *name)
{
    shared_state *s = ctx;
    (void)uid;
    (void)name;
    atomic_fetch_add(&s->ext_logins, 1);
}

static void make_verifier(const char *pw, user_verifier *v)
{
    memset(v, 0, sizeof *v);
    v->iterations = ITER_MIN;
    v->salt_len = 16;
    for (int i = 0; i < 16; i++)
        v->salt[i] = (uint8_t)(0x31 + i);
    tsdb_scram_keys(pw, strlen(pw), v->salt, v->salt_len, v->iterations, NULL, v->stored_key, v->server_key);
}

static void nap_ms(int ms)
{
    struct timespec t = {ms / 1000, (long)(ms % 1000) * 1000000};
    nanosleep(&t, NULL);
}

#define AWAIT_COND(cond, max_ms)                                                                                   \
    do {                                                                                                           \
        int waited_ = 0;                                                                                           \
        while (!(cond) && waited_ < (max_ms)) {                                                                    \
            nap_ms(10);                                                                                            \
            waited_ += 10;                                                                                         \
        }                                                                                                          \
        CHECK(cond);                                                                                               \
    } while (0)

static size_t tcp_buf_max(const char *path, size_t fallback)
{
    FILE *f = fopen(path, "r");
    if (!f)
        return fallback;
    unsigned long long a = 0, b = 0, c = 0;
    int got = fscanf(f, "%llu %llu %llu", &a, &b, &c);
    fclose(f);
    return got == 3 && c > 0 ? (size_t)c : fallback;
}

static int slow_raw_cb(void *ctx, const int64_t *ts, const float *vals, size_t n)
{
    (void)ts;
    (void)vals;
    size_t *cnt = ctx;
    bool first = (*cnt == 0);
    *cnt += n;
    /* Pause once on the first chunk for 2 s (> server's 1 s event-loop tick) so the server fills its
     * output + loopback TCP buffers, blocks in out_wait, and fires query_deadline_ms; then drain at full speed. */
    if (first)
        nap_ms(2000);
    return 0;
}

static int slow_values_cb(void *ctx, const int64_t *ts, const tsdb_values *col, size_t n)
{
    (void)ts;
    (void)col;
    size_t *cnt = ctx;
    bool first = (*cnt == 0);
    *cnt += n;
    /* Same one-shot 2 s pause as slow_raw_cb. */
    if (first)
        nap_ms(2000);
    return 0;
}

static int dummy_values_cb(void *ctx, const int64_t *ts, const tsdb_values *col, size_t n)
{
    (void)ts;
    (void)col;
    size_t *cnt = ctx;
    *cnt += n;
    return 0;
}

static int multi_cancel_cb(void *ctx, const tsdb_series_result *r)
{
    (void)r;
    size_t *cnt = ctx;
    (*cnt)++;
    return 1; /* trigger TSDB_OP_CANCEL mid-stream; server MUST still send the closing END frame */
}

static void setup_users_and_tenants(const char *dir, const char *tfile)
{
    users us;
    user_verifier rv;
    make_verifier("rootpass", &rv);
    if (users_open(&us, dir, true) != 0) {
        fprintf(stderr, "users_open failed\n");
        exit(1);
    }
    uint32_t uid = 0;
    if (users_create(&us, 0, "root", USER_SUPERUSER, &rv, &uid) != 0) {
        fprintf(stderr, "users_create root failed\n");
        exit(1);
    }
    user_verifier bv;
    make_verifier("tbpass", &bv);
    if (users_create(&us, 0, "t_b/user", 0, &bv, &uid) != 0 ||
        users_grant(&us, 0, "t_b/user", SEL_PREFIX, "t_b/", 4, R_READ | R_INSERT | R_CREATE) != 0) {
        fprintf(stderr, "users_create t_b/user failed\n");
        exit(1);
    }
    users_close(&us);

    FILE *f = fopen(tfile, "w");
    if (!f) {
        perror("fopen tenants");
        exit(1);
    }
    fprintf(f, "t_a/\nt_b/\n");
    fclose(f);
}

int main(int argc, char **argv)
{
    const char *base = argc > 1 ? argv[1] : "/tmp";
    char dir[PATH_MAX - 64], tfile[PATH_MAX], cfgfile[PATH_MAX], pf[PATH_MAX], logf[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/tsdb-hooks-%d", base, (int)getpid());
    snprintf(tfile, sizeof tfile, "%s/tenants.txt", dir);
    snprintf(cfgfile, sizeof cfgfile, "%s/tsdbd.properties", dir);
    snprintf(logf, sizeof logf, "%s/server.log", dir);
    if (mkdir(dir, 0700) != 0) {
        perror("mkdir");
        return 1;
    }

    g_st = mmap(NULL, sizeof *g_st, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (g_st == MAP_FAILED) {
        perror("mmap");
        return 1;
    }
    memset(g_st, 0, sizeof *g_st);
    make_verifier("ext-secret-123", &g_st->ext_verifier);

    setup_users_and_tenants(dir, tfile);

    /* Write a .properties file exercising the extra config key `ext.tag`. */
    FILE *cf = fopen(cfgfile, "w");
    CHECK(cf != NULL);
    if (cf) {
        fprintf(cf, "ext.tag = from-config-file\n");
        fclose(cf);
        chmod(cfgfile, 0600);
    }

    static auth_ext_ops ext_ops;
    ext_ops = (auth_ext_ops){
        .lookup = ext_lookup,
        .check_fresh = ext_check_fresh,
        .on_login = ext_on_login,
        .ctx = g_st,
    };

    tsdbd_hooks hooks = {
        .prog_name = "tsdbd-hooktest",
        .extra_opts = hook_opts,
        .extra_nopts = sizeof hook_opts / sizeof hook_opts[0],
        .extra_keys = hook_keys,
        .extra_nkeys = sizeof hook_keys / sizeof hook_keys[0],
        .on_opt = h_on_opt,
        .on_open = h_on_open,
        .on_start = h_on_start,
        .on_closing = h_on_closing,
        .on_stop = h_on_stop,
        .req_observe_flag = &g_st->observe_on,
        .on_req_done = h_on_req_done,
        .on_req_admit = h_on_req_admit,
        .on_req_exit = h_on_req_exit,
        .on_conn_auth = h_on_conn_auth,
        .on_conn_close = h_on_conn_close,
        .ext_auth = &ext_ops,
        .ctx = g_st,
    };

    /* 1. Verify --config-keys emits the extra key in a subprocess. */
    {
        int pfd[2];
        CHECK(pipe(pfd) == 0);
        pid_t kp = fork();
        if (kp == 0) {
            close(pfd[0]);
            dup2(pfd[1], 1);
            close(pfd[1]);
            char *kargv[] = {"tsdbd-hooktest", "--config-keys", NULL};
            int krc = tsdbd_run(2, kargv, &hooks);
            fflush(stdout);
            _exit(krc);
        }
        close(pfd[1]);
        char buf[32768];
        size_t got = 0;
        ssize_t r;
        while (got + 1 < sizeof buf && (r = read(pfd[0], buf + got, sizeof buf - 1 - got)) > 0)
            got += (size_t)r;
        buf[got] = '\0';
        close(pfd[0]);
        int st = 0;
        waitpid(kp, &st, 0);
        CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);
        CHECK(strstr(buf, "`ext.tag`") != NULL);
    }

    /* 2. Start embedded server child with config file + hooks. */
    th_portfile(pf, sizeof pf, dir);
    char follow[64];
    th_follow_me(follow, sizeof follow);
    const char *io_env = getenv("TSDBD_IO");
    pid_t pid = fork();
    if (pid == 0) {
        int fd = open(logf, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd >= 0) {
            dup2(fd, 2);
            close(fd);
        }
        char *sargv[32];
        int k = 0;
        sargv[k++] = "tsdbd-hooktest";
        sargv[k++] = "--config";
        sargv[k++] = cfgfile;
        sargv[k++] = "--dir";
        sargv[k++] = dir;
        sargv[k++] = "--tenants";
        sargv[k++] = tfile;
        sargv[k++] = "--port";
        sargv[k++] = "0";
        sargv[k++] = "--port-file";
        sargv[k++] = pf;
        sargv[k++] = "--workers";
        sargv[k++] = "1";
        sargv[k++] = "--no-fsync";
        sargv[k++] = follow;
        if (io_env && *io_env) {
            sargv[k++] = "--io";
            sargv[k++] = (char *)io_env;
        }
        sargv[k] = NULL;
        _exit(tsdbd_run(k, sargv, &hooks));
    }

    int port = th_await(pf, pid, 10000);
    if (port <= 0) {
        fprintf(stderr, "th_await failed: %s\n", th_why);
        return 1;
    }
    CHECK(strcmp(g_st->ext_tag, "from-config-file") == 0);
    CHECK(atomic_load(&g_st->open_calls) == 1);
    CHECK(atomic_load(&g_st->start_calls) == 1);

    /* 3. Connect as root; while observe_on == false, on_req_done must stay 0. */
    tsdbc *rc = NULL;
    CHECK(tsdbc_connect_auth("127.0.0.1", port, "root", "rootpass", &rc) == 0 && rc != NULL);
    tsdb_sid sa = 0, sb = 0;
    CHECK(tsdbc_series_create(rc, "t_a/temp", TSDB_FLOAT64, NULL, &sa) == 0);
    CHECK(tsdbc_series_create(rc, "t_b/temp", TSDB_FLOAT64, NULL, &sb) == 0);
    CHECK(atomic_load(&g_st->obs_calls) == 0);

    /* 4. Enable request observer and verify delivery + admission/exit balance. */
    atomic_store(&g_st->observe_on, true);
    int64_t ts[10];
    double vals[10];
    for (int i = 0; i < 10; i++) {
        ts[i] = 1700000000000LL + i * 1000;
        vals[i] = (double)i;
    }
    tsdb_values col = {TSDB_FLOAT64, vals, NULL};
    CHECK(tsdbc_insert_series_values(rc, sa, ts, &col, 10) == 0);
    AWAIT_COND(atomic_load(&g_st->obs_calls) >= 1 && atomic_load(&g_st->obs_ingested_rows) == 10, 5000);
    AWAIT_COND(atomic_load(&g_st->admit_ok) == atomic_load(&g_st->exit_calls), 5000);

    /* 5. Admission rejection: reject writes with TSDB_ERR_READONLY, exit_calls stays balanced. */
    atomic_store(&g_st->reject_writes, true);
    int wrc = tsdbc_insert_series_values(rc, sa, ts, &col, 10);
    CHECK(wrc == TSDB_ERR_READONLY);
    AWAIT_COND(atomic_load(&g_st->admit_rejected) >= 1 &&
                   atomic_load(&g_st->admit_ok) == atomic_load(&g_st->exit_calls),
               5000);
    atomic_store(&g_st->reject_writes, false);

    /* 6. External auth + connection limit + scoped prefix + instant revocation. */
    atomic_store(&g_st->conn_limit, 1);
    tsdbc *ec1 = NULL, *ec2 = NULL;
    CHECK(tsdbc_connect_auth("127.0.0.1", port, "key:sensor-01", "ext-secret-123", &ec1) == 0 && ec1 != NULL);
    CHECK(atomic_load(&g_st->ext_logins) == 1);

    /* 2nd concurrent connection from ext user must be rejected by on_conn_auth,
     * and ext_ops->on_login MUST NOT fire for the rejected login. */
    CHECK(tsdbc_connect_auth("127.0.0.1", port, "key:sensor-01", "ext-secret-123", &ec2) != 0 && ec2 == NULL);
    CHECK(atomic_load(&g_st->conn_rejected) == 1);
    CHECK(atomic_load(&g_st->ext_logins) == 1);

    /* External principals holding R_ADMIN on their own prefix are still refused user-admin ops with DENIED
     * (never hitting USERS / disconnecting with AUTH), and the connection stays usable afterwards. */
    tsdbc_user *ulist = NULL;
    size_t nulist = 0;
    atomic_store(&g_st->conn_limit, 0);
    tsdbc *ec_adm = NULL;
    CHECK(tsdbc_connect_auth("127.0.0.1", port, "key:admin-01", "ext-secret-123", &ec_adm) == 0 && ec_adm != NULL);
    CHECK(tsdbc_user_list(ec_adm, &ulist, &nulist) == TSDB_ERR_DENIED);
    CHECK(tsdbc_user_create(ec_adm, "t_a/ext_sub", "subpass123", 0, 0) == TSDB_ERR_DENIED);
    CHECK(tsdbc_insert_series_values(ec_adm, sa, ts, &col, 10) == 0);
    tsdbc_close(ec_adm);
    atomic_store(&g_st->conn_limit, 1);

    /* Scoped access: t_a/ allowed, t_b/ denied. */
    CHECK(tsdbc_insert_series_values(ec1, sa, ts, &col, 10) == 0);
    AWAIT_COND(atomic_load_explicit(&g_st->obs_saw_ext_user, memory_order_acquire), 5000);
    CHECK(tsdbc_insert_series_values(ec1, sb, ts, &col, 10) == TSDB_ERR_DENIED);

    /* Instant revocation via ext_check_fresh. */
    atomic_store(&g_st->ext_revoked, true);
    int rev_rc = tsdbc_insert_series_values(ec1, sa, ts, &col, 10);
    CHECK(rev_rc == TSDB_ERR_AUTH || rev_rc == TSDB_ERR_IO);
    tsdbc_close(ec1);
    for (int i = 0; i < 40 && atomic_load(&g_st->conn_active) > 0; i++)
        nap_ms(25);
    CHECK(atomic_load(&g_st->conn_active) == 0);
    CHECK(atomic_load(&g_st->conn_closed) >= 1);

    /* Re-enable ext user and verify new connection succeeds once slot freed. */
    atomic_store(&g_st->ext_revoked, false);
    CHECK(tsdbc_connect_auth("127.0.0.1", port, "key:sensor-01", "ext-secret-123", &ec2) == 0 && ec2 != NULL);
    if (ec2)
        tsdbc_close(ec2);
    atomic_store(&g_st->conn_limit, 0);

    /* 7. Regression check for CANCEL on QUERY_MULTI (VALUES and LTTB): server MUST deliver closing END frame
     * and keep the connection usable afterwards. */
    tsdb_sid ms[64];
    int64_t mts[512];
    double mvals[512];
    for (int j = 0; j < 512; j++) {
        mts[j] = 1700000000000LL + j * 1000;
        mvals[j] = (double)j;
    }
    tsdb_values mcol = {TSDB_FLOAT64, mvals, NULL};
    for (int i = 0; i < 64; i++) {
        char nm[64];
        snprintf(nm, sizeof nm, "t_a/m_%02d", i);
        CHECK(tsdbc_series_create(rc, nm, TSDB_FLOAT64, NULL, &ms[i]) == 0);
        CHECK(tsdbc_insert_series_values(rc, ms[i], mts, &mcol, 512) == 0);
    }
    tsdb_multi_query mq = {0};
    mq.kind = TSDB_MULTI_VALUES;
    mq.start = 0;
    mq.end = 1800000000000LL;
    size_t mcnt = 0;
    int mrc = tsdbc_query_multi(rc, &mq, ms, 64, NULL, multi_cancel_cb, &mcnt);
    CHECK(mrc == TSDB_ERR_STOPPED);
    CHECK(mcnt >= 1);

    mq.kind = TSDB_MULTI_LTTB;
    mq.threshold = 64;
    mcnt = 0;
    mrc = tsdbc_query_multi(rc, &mq, ms, 64, NULL, multi_cancel_cb, &mcnt);
    CHECK(mrc == TSDB_ERR_STOPPED);
    CHECK(mcnt >= 1);

    /* 8. Query deadline actually fires mid-stream on a large multi-chunk QUERY_VALUES when the client pauses
     *    on the first chunk. Size the result past 2 * (OUT_CAP + OUT_PIECE) (18 MiB) + loopback TCP autotuned
     *    buffers so the worker is forced into out_wait across the 1 s event-loop tick. */
    tsdb_sid sl = 0;
    CHECK(tsdbc_series_create(rc, "t_a/slow", TSDB_FLOAT64, NULL, &sl) == 0);
    enum { BIG_N = 100000, CHUNK_ROWS = 16384 };
    size_t rmem = tcp_buf_max("/proc/sys/net/ipv4/tcp_rmem", 6u << 20);
    size_t wmem = tcp_buf_max("/proc/sys/net/ipv4/tcp_wmem", 4u << 20);
    size_t pipe_bytes = (18u << 20) + rmem + wmem;
    if (pipe_bytes > (128u << 20))
        pipe_bytes = 128u << 20;
    size_t target_bytes = pipe_bytes + (32u << 20);
    if (target_bytes < (72u << 20))
        target_bytes = 72u << 20;
    int slow_val_batches = (int)((target_bytes + (size_t)BIG_N * 16 - 1) / ((size_t)BIG_N * 16));
    int slow_raw_batches = (int)((target_bytes + (size_t)BIG_N * 12 - 1) / ((size_t)BIG_N * 12));
    int64_t *bts = malloc(BIG_N * sizeof *bts);
    double *bv = malloc(BIG_N * sizeof *bv);
    CHECK(bts && bv);
    for (int j = 0; j < slow_val_batches; j++) {
        for (int i = 0; i < BIG_N; i++) {
            bts[i] = 1700000000000LL + ((int64_t)j * BIG_N + i) * 10;
            bv[i] = (double)(i & 1023);
        }
        tsdb_values bcol = {TSDB_FLOAT64, bv, NULL};
        CHECK(tsdbc_insert_series_values(rc, sl, bts, &bcol, BIG_N) == 0);
    }
    free(bts);
    free(bv);
    atomic_store(&g_st->query_timeout_ms, 50); /* fires on the 1 s event-loop tick */
    size_t scnt = 0;
    int s_rc = tsdbc_query_values(rc, sl, 0, 1800000000000LL, NULL, slow_values_cb, &scnt);
    CHECK(s_rc == TSDB_ERR_STOPPED);
    CHECK(scnt + CHUNK_ROWS < (size_t)slow_val_batches * BIG_N);

    /* Same deadline check for QUERY_RAW (covers raw_cb cancellation & STOPPED mapping). */
    tsdb_sid sl_f32 = 0;
    CHECK(tsdbc_series_create(rc, "t_a/slow_f32", TSDB_FLOAT32, NULL, &sl_f32) == 0);
    int64_t *rts = malloc(BIG_N * sizeof *rts);
    float *rv = malloc(BIG_N * sizeof *rv);
    CHECK(rts && rv);
    atomic_store(&g_st->query_timeout_ms, 0);
    for (int j = 0; j < slow_raw_batches; j++) {
        for (int i = 0; i < BIG_N; i++) {
            rts[i] = 1700000000000LL + ((int64_t)j * BIG_N + i) * 10;
            rv[i] = (float)(i & 1023);
        }
        CHECK(tsdbc_insert_series(rc, sl_f32, rts, rv, BIG_N) == 0);
    }
    free(rts);
    free(rv);
    atomic_store(&g_st->query_timeout_ms, 50);
    scnt = 0;
    s_rc = tsdbc_query_raw(rc, sl_f32, 0, 1800000000000LL, slow_raw_cb, &scnt);
    CHECK(s_rc == TSDB_ERR_STOPPED);
    CHECK(scnt + CHUNK_ROWS < (size_t)slow_raw_batches * BIG_N);
    atomic_store(&g_st->query_timeout_ms, 0);

    /* Connection MUST remain usable after both CANCEL and deadline cancellation. */
    size_t vcnt = 0;
    CHECK(tsdbc_query_values(rc, sa, 0, 1800000000000LL, NULL, dummy_values_cb, &vcnt) == 0);
    CHECK(vcnt >= 10);

    /* 9. Regression checks for query_stats_forget() and QUERY_LATEST scan accounting (0.11.0 fix):
     *    With --workers 1, the single worker scans a flushed series for root/t_a, then refuses 5 queries from
     *    t_b/user (which must see 0 in LAST_STATS and 0 scan counts in STATS_TENANTS). Also verify QUERY_LATEST
     *    with > TSDB_LATEST_FRAME_IDS ids counts in STATS_TENANTS scan counters. */
    CHECK(tsdbc_flush(rc) == 0);
    vcnt = 0;
    CHECK(tsdbc_query_values(rc, sl, 0, 1800000000000LL, NULL, dummy_values_cb, &vcnt) == 0);
    CHECK(vcnt > 0);
    tsdb_query_stats qscan = {0};
    CHECK(tsdbc_last_query_stats(rc, &qscan) == 0);
    CHECK(qscan.rows_decoded > 0 && qscan.bytes_read > 0);

    tsdbc *tbc = NULL;
    CHECK(tsdbc_connect_auth("127.0.0.1", port, "t_b/user", "tbpass", &tbc) == 0 && tbc != NULL);
    for (int i = 0; i < 5; i++)
        CHECK(tsdbc_query_values(tbc, sl, 0, 1800000000000LL, NULL, dummy_values_cb, &vcnt) == TSDB_ERR_DENIED);
    tsdb_query_stats qref = {0};
    CHECK(tsdbc_last_query_stats(tbc, &qref) == 0);
    CHECK(qref.rows_decoded == 0 && qref.bytes_read == 0 && qref.result_rows == 0);

    /* QUERY_LATEST scan accounting (bounded + multi-batch > TSDB_LATEST_FRAME_IDS) via key:sensor-01 (t_a/). */
    tsdbc *tac = NULL;
    CHECK(tsdbc_connect_auth("127.0.0.1", port, "key:sensor-01", "ext-secret-123", &tac) == 0 && tac != NULL);
    tsdb_latest_result lr2[2];
    tsdb_latest_opts lo = {.end = 1700000005000LL};
    tsdb_sid pair[2] = {sa, sl};
    CHECK(tsdbc_latest(tac, pair, 2, &lo, lr2) == 0 && lr2[0].status == 0 && lr2[1].status == 0);
    enum { NL = 2 * TSDB_LATEST_FRAME_IDS + 10 };
    tsdb_sid *many = malloc(NL * sizeof *many);
    tsdb_latest_result *mlr = malloc(NL * sizeof *mlr);
    CHECK(many && mlr);
    for (int i = 0; i < NL; i++)
        many[i] = (i & 1) ? sl : sa;
    CHECK(tsdbc_latest(tac, many, NL, NULL, mlr) == 0 && mlr[NL - 1].status == 0);
    free(many);
    free(mlr);
    /* Refused query right after QUERY_LATEST must also see zero LAST_STATS. */
    CHECK(tsdbc_query_values(tbc, sl, 0, 1800000000000LL, NULL, dummy_values_cb, &vcnt) == TSDB_ERR_DENIED);
    CHECK(tsdbc_last_query_stats(tbc, &qref) == 0);
    CHECK(qref.rows_decoded == 0 && qref.bytes_read == 0 && qref.result_rows == 0);

    /* Verify STATS_TENANTS by-caller counters: t_a/ includes QUERY_LATEST scans, t_b/ has 0 scans. */
    tsdbc_tenant_result tr;
    const char *tnames[2] = {"t_a/", "t_b/"};
    CHECK(tsdbc_tenant_stats(rc, tnames, 2, TSDB_TSTATS_CALLER, 0, &tr) == 0 && tr.nrows == 2);
    CHECK(tr.rows[0].has_caller && tr.rows[0].caller.result_rows >= (uint64_t)(2 + NL) &&
          tr.rows[0].caller.rows_decoded > 0 && tr.rows[0].caller.bytes_read > 0);
    CHECK(tr.rows[1].has_caller && tr.rows[1].caller.rows_decoded == 0 && tr.rows[1].caller.bytes_read == 0 &&
          tr.rows[1].caller.result_rows == 0 && tr.rows[1].caller.denied_requests >= 6);
    tsdbc_tenant_result_free(&tr);
    tsdbc_close(tac);
    tsdbc_close(tbc);

    tsdbc_close(rc);

    /* 10. Graceful shutdown & lifecycle verification via bounded th_stop(). */
    int hung = 0;
    int wst = th_stop(pid, 10000, &hung);
    CHECK(!hung && WIFEXITED(wst) && WEXITSTATUS(wst) == 0);
    CHECK(atomic_load(&g_st->closing_calls) == 1);
    CHECK(atomic_load(&g_st->stop_calls) == 1);
    CHECK(atomic_load(&g_st->admit_ok) == atomic_load(&g_st->exit_calls));

    /* 11. Hook extra_opts validation: val < 0x200, flag != NULL, and built-in name collisions must be refused (exit 2). */
    {
        static int dummy_flag = 0;
        static const struct option bad_val_opt[] = {{"bad-val", no_argument, 0, 0x1ff}};
        static const struct option bad_col_opt[] = {{"port", required_argument, 0, 0x210}};
        static const struct option bad_flg_opt[] = {{"bad-flag", no_argument, &dummy_flag, 0x211}};
        const struct option *cases[3] = {bad_val_opt, bad_col_opt, bad_flg_opt};
        for (int ci = 0; ci < 3; ci++) {
            pid_t cp = fork();
            CHECK(cp >= 0);
            if (cp == 0) {
                int dn = open("/dev/null", O_WRONLY);
                if (dn >= 0) {
                    dup2(dn, STDERR_FILENO);
                    close(dn);
                }
                tsdbd_hooks bh = {0};
                bh.prog_name = "tsdbd-bad-opt";
                bh.extra_opts = cases[ci];
                bh.extra_nopts = 1;
                char *bargv[] = {"tsdbd-bad-opt", "--no-config", "--version", NULL};
                _exit(tsdbd_run(3, bargv, &bh));
            }
            if (cp > 0) {
                int st = 0;
                CHECK(waitpid(cp, &st, 0) == cp && WIFEXITED(st) && WEXITSTATUS(st) == 2);
            }
        }
    }

    munmap(g_st, sizeof *g_st);
    unlink(pf);
    unlink(cfgfile);
    unlink(tfile);
    unlink(logf);
    char rmcmd[PATH_MAX + 32];
    snprintf(rmcmd, sizeof rmcmd, "rm -rf '%s'", dir);
    if (system(rmcmd) != 0)
        fprintf(stderr, "warning: cleanup failed for %s\n", dir);

    if (failures) {
        fprintf(stderr, "test_hooks: %d failures\n", failures);
        return 1;
    }
    printf("test_hooks: ok\n");
    return 0;
}
